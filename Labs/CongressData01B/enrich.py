"""Official metadata adapters, scoped to hash-verified observations."""

from core import *


def load_api():
    records = {}
    log = {}
    for folder in [CAP, OUT / "supp"]:
        for route, e in read(folder / "index.json").items():
            log[route] = e.copy()
            if "sha256" not in e:
                continue
            b = (folder / e["sha256"]).read_bytes()
            if sha(b) != e["sha256"]:
                raise ValueError(route)
            obj = json.loads(b)
            records[route] = obj
            log[route]["shape"] = {
                k: (
                    sorted(v[0])
                    if isinstance(v, list) and v
                    else sorted(v) if isinstance(v, dict) else []
                )
                for k, v in obj.items()
                if k != "request"
            }
            log[route]["count"] = obj.get("pagination", {}).get("count")
    write(OUT / "coverage.json", log)
    return records, log


def bill(route, records, log, votes):
    _, term, t, n = route.split("/")
    doc = f"{term}:{t}:{n}"
    b = records[route]["bill"]
    assert (
        str(b["number"]) == n and str(b["congress"]) == term and b["type"].lower() == t
    )
    result = dict(
        id=doc,
        title=b["title"],
        sponsors=b["sponsors"],
        officialRecord=b,
        provenance=[log[route]["sha256"]],
        type="measure",
        votes=[],
    )
    for suffix, key in [
        ("titles", "titles"),
        ("actions", "actions"),
        ("amendments", "amendments"),
        ("summaries", "summaries"),
        ("relatedbills", "relatedBills"),
        ("text", "textVersions"),
        ("cosponsors", "cosponsors"),
        ("committees", "committees"),
    ]:
        path = route + "/" + suffix
        obj = records[path]
        items = list(obj[key])
        total = obj["pagination"]["count"]
        result["provenance"].append(log[path]["sha256"])
        if total > len(items) and obj["pagination"].get("next"):
            path += "?offset=" + str(len(items))
            items += records[path][key]
            result["provenance"].append(log[path]["sha256"])
        if len(items) != total:
            result.setdefault("incomplete", {})[key] = [len(items), total]
        if key == "amendments":
            assert len({x["url"] for x in items}) == len(items)
        result[key] = items
    result["officialSummaries"] = result.pop("summaries")
    result["existingAI"] = []
    for v in votes:
        link = links(v)
        if link["document"] == doc:
            result["votes"].append([v["id"], link["questionRole"]])
            if v["bill"].get("ai_summary"):
                result["existingAI"].append([v["id"], v["bill"]["ai_summary"]])
    result["actionReferences"] = [
        r for x in result["actions"] for r in x.get("recordedVotes", [])
    ]
    return result


def enrich():
    records, log = load_api()
    votes, members = feeds()
    documents = []
    for route in ["bill/119/hr/4464", "bill/119/hr/1", "bill/118/hr/1"]:
        doc = bill(route, records, log, votes)
        documents.append(doc)
        write(OUT / ("C/legislation/" + doc["id"].replace(":", "-") + ".json"), doc)
    for route, x in records.items():
        k = route.split("/")[0]
        if k not in ("nomination", "amendment", "treaty") or k not in x:
            continue
        ident = route.split("/")
        docid = ":".join(
            [
                ident[1],
                {"nomination": "pn", "treaty": "tdoc"}.get(k, ident[-2]),
                ident[-1],
            ]
        )
        ref = records.get(route + "/actions", {}).get("actions")
        write(
            OUT / ("C/legislation/" + docid.replace(":", "-") + ".json"),
            dict(
                id=docid,
                type=k,
                record=x[k],
                actions=ref,
                source=log[route],
                actionSource=log.get(route + "/actions"),
                votes=[
                    [v["id"], links(v)]
                    for v in votes
                    if docid in [links(v)["document"], links(v)["amendment"]]
                ],
            ),
        )
    cases = []
    for s, n, a in [(1, 187, 40), (2, 122, 175)]:
        route = f"amendment/119/hamdt/{a}/actions"
        actions = records[route]["actions"]
        for roll in (n, n + 1):
            key = f"119-{s}-H-{roll}"
            v = next(x for x in votes if x["id"] == key)
            path = f"house-vote/119/{s}/{roll}"
            api = records[path]["houseRollCallVote"]
            assert (
                int(api["amendmentNumber"]) == a
                and api["voteQuestion"] == v["question"]
            )
            evidence = [
                x
                for x in actions
                if any(
                    r["rollNumber"] == roll
                    and r["sessionNumber"] == s
                    and r["chamber"] == "House"
                    for r in x.get("recordedVotes", [])
                )
            ]
            if roll == n + 1:
                assert any(
                    "on agreeing to" in x.get("text", "").lower() for x in evidence
                )
            cases.append(
                dict(
                    id=key,
                    result=v["result"],
                    question=v["question"],
                    link=links(v),
                    xml=v["source_sha256"],
                    api=log[path]["sha256"],
                    actionHash=log[route]["sha256"],
                    actions=evidence,
                )
            )
    write(OUT / "relationships.json", cases)
    record = "daily-congressional-record/172/193"
    articles = records[record + "/articles"]["articles"]
    write(
        OUT / "C/legislation/record-172-193.json",
        dict(
            issue=records[record]["issue"],
            sections=articles,
            sources=[log[record], log[record + "/articles"]],
        ),
    )
    intervals = []
    for path, x in records.items():
        if not path.startswith("member/"):
            continue
        m = x["member"]
        bio = m["bioguideId"]
        assert path == "member/" + bio
        for k in ("terms", "partyHistory", "leadership"):
            for row in m.get(k, []):
                if row.get("congress", 119) not in [118, 119]:
                    continue
                intervals.append(
                    dict(
                        person=bio,
                        kind=k,
                        precision="year" if "startYear" in row else "congress",
                        start=row.get("startYear"),
                        end=row.get("endYear"),
                        record=row,
                        evidence=log[path]["sha256"],
                        status="observed",
                    )
                )
    write(OUT / "intervals.json", intervals)
    for bio in set([r["person"] for r in intervals] + ["O000019"]):
        write(
            OUT / f"C/people/{bio}.json",
            dict(
                id=bio,
                observedRoster=members.get(bio),
                intervals=[r for r in intervals if r["person"] == bio],
                history=[
                    p.name for p in sorted((OUT / "C/history" / bio).glob("*.json"))
                ],
                sponsored=[
                    d["id"]
                    for d in documents
                    if any(x["bioguideId"] == bio for x in d["sponsors"])
                ],
                cosponsored=[
                    d["id"]
                    for d in documents
                    if any(x.get("bioguideId") == bio for x in d["cosponsors"])
                ],
                scope="three bills only",
            ),
        )
    print(
        len(log),
        sum(x["attempts"] for x in log.values()),
        len(records),
        len(intervals),
        [(c["id"], c["link"]["questionRole"], c["result"]) for c in cases],
    )


if __name__ == "__main__":
    enrich()
