"""Frozen workload. Paths relative to this laboratory."""

from pathlib import Path
import json, hashlib, sys, os, gzip, collections, sqlite3, re

P = Path(__file__).resolve().parent
ROOT = P.parents[1]
BASE = ROOT.parent / "Congress-0.1A"
APP = ROOT.parent / "Ballotics-4.0/Alpha-0.3D"
PRE = (
    ROOT.parent
    / "Ballotics-Congress-Research/Labs/CongressionalDataQualification/evidence"
)
OUT = P / "out"
CAP = OUT / "capture"


def read(p):
    return json.loads(Path(p).read_bytes())


def data(x):
    return json.dumps(
        x, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def write(p, x):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(x if isinstance(x, bytes) else data(x))


pin = read(ROOT / "congress-bootstrap.json")
ED = BASE / "editions/119" / pin["edition"]
RAW = BASE / "shadow/closeout/qualified/retained/shadow/raw"
sys.path.insert(0, str(APP / "Tools"))
sys.path.insert(0, str(ROOT))
try:
    import ValidateCongressGeography as geo
    from publish import node, signed
except ModuleNotFoundError:
    geo = None

    def missing(*args, **kwargs):
        raise RuntimeError("Mount the qualified Alpha 0.3D tools for publication")

    node = signed = missing
from congress_release import valid


def feeds():
    for k, h in pin["candidate"].items():
        if sha((ROOT / k).read_bytes()) != h:
            raise ValueError("production drift")
    return (
        read(ROOT / "latest-votes.json")["votes"],
        read(ROOT / "latest-members.json")["members"],
    )


def role(q, t):
    q = q.lower()
    if "previous question" in q:
        return "previous-question"
    if "recommit" in q:
        return "recommit"
    if "cloture" in q:
        return "cloture"
    if t == "pn":
        return "confirmation" if q == "on the nomination" else "nomination-procedure"
    if "treaty" in q:
        return "treaty-related"
    if q in ("on the amendment", "on agreeing to the amendment"):
        return "amendment-decision"
    if "amendment" in q or t == "samdt":
        return "amendment-consideration"
    if (
        "on passage" in q
        or "and pass" in q
        or q
        in (
            "on the joint resolution",
            "on agreeing to the resolution",
            "on the resolution",
        )
    ):
        return "passage-question"
    if "motion" in q:
        return "procedure"
    return "context" if t else "unresolved"


def links(v):
    b = v["bill"]
    t = re.sub("[^a-z]", "", b["type"].lower())
    n = str(b["number"])
    r = role(v["question"], t)
    key = v["id"]
    measure = (
        f"119:{t}:{n}"
        if n and t in "hr hres hjres hconres s sres sjres sconres pn".split()
        else None
    )
    extra = {
        "119-1-H-187": 40,
        "119-1-H-188": 40,
        "119-2-H-122": 175,
        "119-2-H-123": 175,
    }
    a = (v.get("amendment") or {}).get("number", "")
    amendment = None
    if key in extra:
        amendment = "119:hamdt:" + str(extra[key])
    elif re.fullmatch(r"S\.Amdt\. \d+", str(a)):
        amendment = "119:samdt:" + a.split()[-1]
    if r == "amendment-decision" and v["result"].lower() in (
        "agreed to",
        "amendment agreed to",
        "passed",
    ):
        r = "amendment-passage"
    return dict(
        questionRole=r,
        document=measure,
        amendment=amendment,
        amendmentRole=(
            ("context" if r == "previous-question" else r) if amendment else None
        ),
        sourceNumber=a,
        authority=v["source_url"],
    )


def normalize(v):
    key = v["id"]
    h = {"House": "H", "Senate": "S"}[v["chamber"]]
    if key != f"119-{v['session']}-{h}-{v['roll_call_number']}" or not valid(v):
        raise ValueError(key)
    if sha((RAW / (key + ".xml")).read_bytes()) != v["source_sha256"]:
        raise ValueError("source")
    common = {
        k: x for k, x in v.items() if k not in ("member_votes", "ballot_evidence")
    }
    rows = [
        [src, bio, v["member_votes"][bio], party, state, status]
        for src, (bio, party, state, status) in sorted(v["ballot_evidence"].items())
    ]
    return dict(schema=1, vote=common, ballots=rows, relationship=links(v))


def restore(c):
    return dict(
        c["vote"],
        member_votes={x[1]: x[2] for x in c["ballots"]},
        ballot_evidence={
            s: [b, p, st, status] for s, b, cast, p, st, status in c["ballots"]
        },
    )


def summary(v):
    return {
        k: v[k]
        for k in "id session chamber question date result totals candidate_totals source_sha256".split()
    } | {"relationship": links(v)}


def group(v):
    return v["id"][:7]


def index(votes):
    seen = set()
    history = collections.defaultdict(list)
    pages = collections.defaultdict(list)
    for v in votes:
        k = v["id"]
        if k in seen:
            raise ValueError("duplicate vote")
        seen.add(k)
        pages[group(v)].append(summary(v))
        for src, (bio, p, state, status) in v["ballot_evidence"].items():
            history[(bio, group(v))].append([k, v["member_votes"][bio], p, state, src])
    return pages, history


def maps(c, vintage, assignments=None):
    v = c["vote"]
    rows = []
    if (
        v["congress"] != 119
        or vintage["congress"] != 119
        or sha(data(vintage)) != sha((OUT / "geography.json").read_bytes())
    ):
        raise ValueError("boundary mismatch")
    for src, bio, cast, party, state, status in c["ballots"]:
        if state == "XX":
            state = None
        district = (assignments or {}).get((v["id"], bio))
        if district is not None:
            if v["chamber"] != "House" or not any(
                j["state"] == state and j["seatKey"] == district
                for j in vintage["joins"]
            ):
                raise ValueError("seat mismatch")
        rows.append([bio, party, cast, state, district])
    return dict(
        vote=v["id"],
        chamber=v["chamber"],
        congress=119,
        geography=sha(data(vintage)),
        rows=rows,
    )
