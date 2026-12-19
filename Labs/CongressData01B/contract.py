"""Generate explicit JSON Schema 2020-12 definitions and evidence fixtures."""

from core import *


def obj(**fields):
    return dict(type="object", required=list(fields), properties=fields)


def ref(name):
    return {"$ref": "#/$defs/" + name}


def arr(x):
    return dict(type="array", items=x)


S = {"type": "string"}
I = dict(type="integer", minimum=0)
N = {"type": ["string", "null"]}
O = {"type": "object"}
H = dict(type="string", pattern="^[a-f0-9]{64}$")
B = dict(type="string", pattern="^[A-Z][0-9]{6}$")
K = dict(type="string", pattern=r"^[1-9][0-9]*-[1-9][0-9]*-[HS]-[1-9][0-9]*$")
U = dict(type="string", pattern="^https://")
V = {"enum": ["House", "Senate"]}
precision = {"enum": ["day", "year", "congress", "instant", "unknown"]}
status = {"enum": ["observed", "verified", "inferred", "unknown", "excluded"]}
counts = dict(type="object", additionalProperties=I)
interval = obj(
    person=B,
    kind=S,
    precision=precision,
    start={"type": ["integer", "string", "null"]},
    end={"type": ["integer", "string", "null"]},
    evidence=S,
    status=status,
)
role = {
    "enum": "previous-question recommit cloture confirmation nomination-procedure treaty-related amendment-decision amendment-consideration amendment-passage passage-question procedure context unresolved".split()
}
defs = dict(
    Congress=obj(number=I, starts=S, ends=S),
    Chamber=obj(congress=I, name=V),
    Session=obj(congress=I, chamber=V, number=I, starts=N, ends=N),
    Seat=obj(
        id=S,
        seatKey=S,
        state=S,
        type=S,
        chamber={"enum": ["house", "senate"]},
        boundaryVintage=N,
        occupancy=O,
    ),
    District=obj(congress=I, boundary=S, featureKey=S, state=S, district=I),
    Delegation=obj(congress=I, state=S, seats=arr(S)),
    Vacancy=obj(seat=S, observedAt=S, evidence=S),
    Composition=obj(composition=O, rosterAsOf=S, roster=S, vacancies=arr(S)),
    Person=obj(bioguide_id=B, name=O),
    Identifier=obj(person=B, namespace=S, value=S, evidence=S),
    Service=interval,
    Party=interval,
    Occupancy=interval
    | {
        "required": interval["required"] + ["seat"],
        "properties": interval["properties"] | {"seat": S},
    },
    Leadership=interval,
    Committee=obj(code=S, name=S, rank=S),
    Totals=obj(yeas=I, nays=I, present=I, not_voting=I),
    Ballot=dict(
        type="array",
        prefixItems=[S, B, S, S, S, {"enum": ["current", "former"]}],
        minItems=6,
        maxItems=6,
    ),
    Vote=obj(
        id=K,
        congress=I,
        chamber=V,
        session=I,
        roll_call_number=I,
        date=S,
        question=S,
        vote_type=S,
        result=S,
        required_votes=S,
        totals=ref("Totals"),
        party_totals=dict(type="object", additionalProperties=counts),
        candidate_totals={"anyOf": [counts, {"type": "null"}]},
        source_url=U,
        source_sha256=H,
        service_exclusions=O,
    ),
    Relationship=obj(
        questionRole=role, document=N, amendment=N, amendmentRole=N, authority=U
    ),
    Canonical=obj(
        schema={"const": 1},
        vote=ref("Vote"),
        ballots=arr(ref("Ballot")) | {"minItems": 1},
        relationship=ref("Relationship"),
    ),
    Measure=obj(
        id=S,
        title=S,
        sponsors=arr(O),
        officialSummaries=arr(ref("Summary")),
        textVersions=arr(ref("Text")),
        relatedBills=arr(O),
        actions=arr(O),
        cosponsors=arr(O),
        provenance=arr(H),
    ),
    Action=obj(actionDate=S, type=S),
    Summary=obj(actionDate=S, text=S),
    Text=obj(type=S, formats=arr(O)),
    Sponsorship=obj(bioguideId=B),
    Cosponsorship=obj(bioguideId=B, sponsorshipDate=S),
    Related=obj(congress=I, number=S, type=S),
    Source=obj(url=U, status=I, sha256=H, at=S),
    Revision=obj(
        source=S, retrievedAt=S, publishedAt=N, hash=H, previous=N, validation=S
    ),
    Discrepancy=obj(id=K, field=S, evidence=arr(S), resolution=S),
    Correction=obj(id=K, prior=H, replacement=H, reason=S),
    Explanation=obj(
        origin={
            "enum": [
                "official-text",
                "official-summary",
                "source-commentary",
                "existing-AI",
            ]
        },
        revision=H,
        available=dict(type="boolean"),
        body=N,
    ),
)
for kind, tag in [
    ("Amendment", "amendment"),
    ("Nomination", "nomination"),
    ("Treaty", "treaty"),
]:
    defs[kind] = obj(
        id=S,
        type={"const": tag},
        record=(arr(O) | {"minItems": 1}) if kind == "Treaty" else O,
        source=ref("Source"),
    )
schema = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$defs": defs,
    "$ref": "#/$defs/Canonical",
}


def fixtures():
    write(P / "schema-v1.json", schema)
    senate = "https://www.senate.gov/senators/NewSenators.htm"
    house = "https://clerk.house.gov/Members/ViewMemberOaths"
    clerk = "https://clerk.house.gov/member_info/Terms_of_Service.pdf"
    facts = [
        ("K000401", "party-I", "2026-03-09", None, clerk),
        ("H001104", "appointment-oath", "2025-01-21", None, senate),
        ("J000312", "delayed-oath", "2025-01-14", None, senate),
        ("F000484", "special-election-oath", "2025-04-02", None, house),
        (
            "V000137",
            "resignation",
            None,
            "2025-01-10",
            "https://www.senate.gov/states/OH/timeline.htm",
        ),
    ]
    r = read(OUT / "roster.json")
    events = [
        dict(
            person=k,
            kind=t,
            start=a,
            end=b,
            precision="day",
            evidence=u,
            status="verified",
        )
        for k, t, a, b, u in facts
    ]
    fixture = dict(
        events=events,
        vacancies=[
            dict(seat=k, observedAt=r["observedAt"], evidence=r["edition"])
            for k in read(OUT / "overview.json")["vacancies"]
        ],
        exclusions=["G000578"],
        nonvoting=[s["id"] for s in r["seats"] if s["type"] != "voting"],
        pilot=["118", "119"],
    )
    write(P / "fixtures/intervals.json", fixture)
    for key in ("119-2-H-96", "119-2-S-329", "119-1-H-2"):
        write(P / f"fixtures/{key}.json", read(OUT / f"canonical/{key}.json"))
    write(P / "fixtures/overview.json", read(OUT / "overview.json"))
    write(
        P / "fixtures/relationships.json",
        [
            {k: v for k, v in c.items() if k != "actions"}
            for c in read(OUT / "relationships.json")
        ],
    )


if __name__ == "__main__":
    fixtures()
