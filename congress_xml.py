"""Validate roll identity, disjoint total structures and the complete ballot multiset."""

from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
import re, json
from pathlib import Path
import xml.etree.ElementTree as ET
from congress_sources import require, url, EAST
from scraper import make_vote_record

FIX = Path(__file__).parent / "Labs/CongressData01A/fixtures"
HISTORY = {
    x["source_id"]: x["bioguide_id"]
    for x in json.loads((FIX / "identity-crosswalk-research.json").read_text())[
        "records"
    ]
}
HISTORICAL_TERMS = {
    x["bioguideId"]: {int(t["congress"]) for t in x["terms"]}
    for x in json.loads((FIX.parent / "evidence/history.json").read_text()).values()
}
FIELDS = ("yeas", "nays", "present", "not_voting")
PARTY = {"Republican": "R", "Democratic": "D", "Independent": "I"}
LABEL = {
    "Yea": "yeas",
    "Aye": "yeas",
    "Nay": "nays",
    "No": "nays",
    "Present": "present",
    "Not Voting": "not_voting",
    "Guilty": "yeas",
    "Not Guilty": "nays",
}


def text(node, key):
    return (node.findtext(key) or "").strip()


def counts(node, house):
    tags = (
        ("yea-total", "nay-total", "present-total", "not-voting-total")
        if house
        else ("yeas", "nays", "present", "absent")
    )
    result = {}
    for key, tag in zip(FIELDS, tags):
        require(len(node.findall(tag)) == 1, "missing or duplicate count")
        raw = text(node, tag)
        require(raw.isdigit() or (not house and not raw), "invalid count")
        result[key] = int(raw or 0)
    return result


def ballot_counts(votes, candidates=None):
    actual = Counter(votes)
    if candidates is not None:
        require(
            actual == Counter({k: v for k, v in candidates.items() if v}),
            "candidate mismatch",
        )
    else:
        require(set(actual) <= LABEL.keys(), "unknown position")
    return {k: sum(n for v, n in actual.items() if LABEL.get(v) == k) for k in FIELDS}


def identity(raw, house, mapping, roster):
    if not re.fullmatch("[A-Z][0-9]{6}" if house else "S[0-9]{3,4}", raw):
        return raw, "malformed"
    choices = {raw} if house else set(mapping.get(raw, ()))
    if raw in HISTORY:
        choices.add(HISTORY[raw])
    if len(choices) > 1:
        return raw, "ambiguous"
    if not choices:
        return raw, "pending"
    bio = next(iter(choices))
    return bio, (
        "current"
        if bio in roster
        else "former" if bio in HISTORY.values() else "pending"
    )


def parse(data, key, mapping, roster):
    c, s, h, n = key.split("-")
    house = h == "H"
    root = ET.fromstring(data)
    m = root.find("vote-metadata") if house else root
    require(root.tag == ("rollcall-vote" if house else "roll_call_vote"))
    require(
        text(m, "congress") == c
        and text(m, "session") == (s + ("st" if s == "1" else "nd") if house else s)
        and int(text(m, "rollcall-num" if house else "vote_number")) == int(n),
        "wrong roll",
    )
    parties = {}
    candidates = None
    details = {}
    if house:
        totals = m.find("vote-totals")
        for row in totals.findall("totals-by-party"):
            p = text(row, "party")
            require(p and p not in parties)
            parties[p] = counts(row, True)
        for row in totals.findall("totals-by-candidate"):
            if candidates is None:
                candidates = {}
            name = text(row, "candidate")
            require(name and name not in candidates)
            candidates[name] = int(text(row, "candidate-total"))
        require(len(totals.findall("totals-by-vote")) == int(candidates is None))
        overall = (
            counts(totals.find("totals-by-vote"), True) if candidates is None else None
        )
        question, result, desc, measure = [
            text(m, k)
            for k in ("vote-question", "vote-result", "vote-desc", "legis-num")
        ]
        bill = re.fullmatch(r"([a-zA-Z. ]+?)\s*(\d+)", measure)
        bt, bn = (bill[1].replace(".", "").strip(), bill[2]) if bill else ("", "")
        stamp = datetime.strptime(
            text(m, "action-date") + " " + m.find("action-time").get("time-etz"),
            "%d-%b-%Y %H:%M",
        )
        details.update(
            vote_type=text(m, "vote-type"),
            amendment_number=text(m, "amendment-num"),
            required_votes="2/3" if "2/3" in text(m, "vote-type") else "1/2",
        )
        rows = root.findall("vote-data/recorded-vote")
    else:
        overall = counts(m.find("count"), False)
        question, result, desc, bt, bn = [
            text(m, k)
            for k in (
                "question",
                "vote_result",
                "vote_title",
                "document/document_type",
                "document/document_number",
            )
        ]
        stamp = datetime.strptime(
            " ".join(text(m, "vote_date").split()), "%B %d, %Y, %I:%M %p"
        )
        details.update(
            required_votes=text(m, "majority_requirement"),
            amendment_number=text(m, "amendment/amendment_number"),
            amendment_purpose=text(m, "amendment/amendment_purpose"),
            tie_breaker_vote=text(m, "tie_breaker/tie_breaker_vote"),
            tie_breaker_by_whom=text(m, "tie_breaker/by_whom"),
        )
        rows = root.findall("members/member")
    require(question and result and rows, "incomplete detail")
    require(house or len(m.findall("count")) == 1)
    require(
        len(root.findall("vote-data" if house else "members")) == 1, "ballot container"
    )
    require(not house or len(m.findall("vote-totals")) == 1)
    require(
        1789 + 2 * (int(c) - 1) <= stamp.year <= 1791 + 2 * (int(c) - 1), "wrong date"
    )
    votes = {}
    evidence = {}
    groups = defaultdict(list)
    for row in rows:
        if house:
            person = row.find("legislator")
            raw, party, state = [
                person.get(k, "").strip() for k in ("name-id", "party", "state")
            ]
            cast = text(row, "vote")
        else:
            raw, party, state, cast = [
                text(row, k) for k in ("lis_member_id", "party", "state", "vote_cast")
            ]
        require(raw and cast and raw not in evidence, "missing or duplicate ballot")
        bio, status = identity(raw, house, mapping, roster)
        require(bio not in votes, "duplicate identity")
        votes[bio] = cast
        evidence[raw] = [bio, party, state, status]
        groups[party].append(cast)
    actual = ballot_counts(votes.values(), candidates)
    if overall is not None:
        require(overall == actual, "ballot mismatch")
    for party, subtotal in parties.items():
        require(
            subtotal == ballot_counts(groups[PARTY.get(party, party)]), "party mismatch"
        )
    record = make_vote_record(
        chamber="House" if house else "Senate",
        congress=int(c),
        session=int(s),
        roll_call_number=int(n),
        date=stamp.replace(tzinfo=EAST).isoformat(),
        question=question,
        result=result,
        vote_description=desc,
        bill_type=bt,
        bill_number=bn,
        source_url=url(int(c), int(s), h, int(n)),
        member_votes=votes,
        totals=actual,
        extra_details=details,
    )
    record["service_exclusions"] = {
        bio: "no matching term in authenticated history"
        for bio in votes
        if bio in HISTORICAL_TERMS
        and int(c) not in HISTORICAL_TERMS[bio]
        and bio not in roster
    }
    record.update(
        source_sha256=sha256(data).hexdigest(),
        party_totals=parties,
        candidate_totals=candidates,
        ballot_evidence=evidence,
        official_totals=overall,
    )
    if house:
        record.update(measure=measure, amendment_author=text(m, "amendment-author"))
    else:
        record.update(
            documents=[
                {
                    x.tag: (x.text or "").strip()
                    for x in doc
                    if x.tag
                    in (
                        "document_type",
                        "document_number",
                        "document_name",
                        "document_title",
                    )
                }
                for doc in m.findall("document")
            ],
            modified=text(m, "modify_date"),
            question_text=text(m, "vote_question_text"),
        )
    return record
