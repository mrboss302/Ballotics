"""Independent verifier for an artifact release. Does not call either vote parser."""

import json, sys
from pathlib import Path
from collections import Counter
from hashlib import sha256
import xml.etree.ElementTree as ET


def read(p):
    return json.loads(p.read_bytes())


def check(ok, key):
    if not ok:
        raise ValueError(key)


def verify(out, raw):
    report = {}
    manifest = read(out / "manifest.json")
    for name, checksum in manifest["candidate"].items():
        check(sha256((out / name).read_bytes()).hexdigest() == checksum, name)
    votes = {v["id"]: v for v in read(out / "latest-votes.json")["votes"]}
    previous = {v["id"]: v for v in read(Path("latest-votes.json"))["votes"]}
    check(previous.keys() <= votes.keys(), "baseline loss")
    diffs = []
    for s in [1, 2]:
        index = read(raw / f"{s}.json")
        for h, label in [("H", "clerk"), ("S", "senate")]:
            rolls = index[label]
            check(rolls is not None, "missing inventory")
            tally = Counter(inventory=len(rolls))
            miss = []
            for n in rolls:
                key = f"119-{s}-{h}-{n}"
                path = raw / f"{key}.xml"
                if key not in votes or not path.exists():
                    miss.append(n)
                    continue
                v = votes[key]
                data = path.read_bytes()
                check(sha256(data).hexdigest() == v["source_sha256"], key)
                xml = ET.fromstring(data)
                if h == "H":
                    ballots = [
                        (
                            x.find("legislator").attrib["name-id"],
                            x.findtext("vote"),
                            x.find("legislator").attrib["party"],
                        )
                        for x in xml.iter("recorded-vote")
                    ]
                    check(
                        v["question"] == xml.findtext("./vote-metadata/vote-question"),
                        key,
                    )
                    total = xml.find("./vote-metadata/vote-totals/totals-by-vote")
                    if total is None:
                        check(
                            Counter(x[1] for x in ballots)
                            == Counter(
                                {
                                    x.findtext("candidate"): int(
                                        x.findtext("candidate-total")
                                    )
                                    for x in xml.iter("totals-by-candidate")
                                    if int(x.findtext("candidate-total"))
                                }
                            ),
                            key,
                        )
                    else:
                        check(
                            [
                                int(total.findtext(k + "-total"))
                                for k in ["yea", "nay", "present", "not-voting"]
                            ]
                            == [
                                v["totals"][k]
                                for k in ["yeas", "nays", "present", "not_voting"]
                            ],
                            key,
                        )
                else:
                    ballots = [
                        (
                            x.findtext("lis_member_id"),
                            x.findtext("vote_cast"),
                            x.findtext("party"),
                        )
                        for x in xml.iter("member")
                    ]
                    check(
                        [
                            int(xml.findtext("count/" + k) or 0)
                            for k in ["yeas", "nays", "present", "absent"]
                        ]
                        == [
                            v["totals"][k]
                            for k in ["yeas", "nays", "present", "not_voting"]
                        ],
                        key,
                    )
                check(
                    len(ballots) == len(v["member_votes"]) == len(v["ballot_evidence"]),
                    key,
                )
                pos = Counter(x[1] for x in ballots)
                check(
                    v["totals"]
                    == dict(
                        yeas=pos["Yea"] + pos["Aye"],
                        nays=pos["Nay"] + pos["No"],
                        present=pos["Present"],
                        not_voting=pos["Not Voting"],
                    ),
                    key,
                )
                old = previous.get(key)
                for source, cast, party in ballots:
                    bio, affiliation, _, status = v["ballot_evidence"][source]
                    check(v["member_votes"][bio] == cast and affiliation == party, key)
                    if old and old["member_votes"]:
                        prior = old["member_votes"].get(
                            bio, old["member_votes"].get(source)
                        )
                        if prior != cast:
                            diffs.append([key, source, prior, cast])
                tally.update(
                    dict(
                        votes=1,
                        ballots=len(ballots),
                        retained=int(bool(old)),
                        aggregate_fields=(
                            sum(
                                old["totals"][k] != count
                                for k, count in v["totals"].items()
                            )
                            if old
                            else 0
                        ),
                        aggregate_votes=int(bool(old and old["totals"] != v["totals"])),
                        restored_questions=int(
                            bool(old and not old["question"] and v["question"])
                        ),
                    )
                )
            report[f"119-{s}-{h}"] = dict(tally, missing=miss)
    report["position_changes"] = diffs
    (out / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report)[:1200])
    check(not diffs, "review position revisions")
    return report


if __name__ == "__main__":
    verify(Path("shadow/candidate"), Path("shadow/raw"))
