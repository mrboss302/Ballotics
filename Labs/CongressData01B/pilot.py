"""Dated evidence, delivery fixtures and immutable research receipts."""

from core import *


def pilot():
    roster = read(OUT / "roster.json")
    g = read(OUT / "geography.json")
    assert geo.compatible(g, roster)
    votes, _ = feeds()

    def roll(k):
        return next(x for x in votes if x["id"] == k)

    k = "119-2-H-96"
    v = roll(k)
    person = "K000401"
    term = next(
        x
        for x in read(OUT / "intervals.json")
        if x["person"] == person
        and x["kind"] == "terms"
        and x["record"]["congress"] == 119
    )
    seat = next(s for s in roster["seats"] if s["occupancy"]["memberId"] == person)
    assert (
        term["record"]["district"] == seat["district"] == 3
        and term["record"]["stateCode"] == seat["state"] == "CA"
    )
    assert seat["occupancy"]["swornOn"] <= v["date"][:10]
    view = maps(normalize(v), g)
    # Separate the pilot join from verified polygon assignments.
    view["inferred"] = [
        dict(
            bio=person,
            seat=seat["seatKey"],
            basis=[term["evidence"], roster["edition"]],
            precision="congress",
            reason="no continuous dated occupancy proof",
        )
    ]
    write("fixtures/house-map.json", view)
    write("fixtures/senate-map.json", read(OUT / "maps/119-2-S-329.json"))
    write(
        "fixtures/member-history.json",
        dict(
            person=person,
            scope="119-2-H first 20 observed entries",
            rows=read(OUT / "C/history/K000401/119-2-H.json")[:20],
        ),
    )
    write(
        "fixtures/measure.json",
        {
            k: v
            for k, v in read(OUT / "C/legislation/119-hr-4464.json").items()
            if k in ("id", "title", "votes", "actionReferences", "provenance")
        },
    )
    write(
        "fixtures/service.json",
        [
            r
            for r in read(OUT / "intervals.json")
            if r["person"] in ["G000578", "M001190", "K000401", "T000250", "M000355"]
        ],
    )
    write(
        "fixtures/coverage.json",
        dict(
            edition=pin["edition"],
            sessions=read(OUT / "build.json")["counts"],
            canonical=read(OUT / "build.json")["canonicalDigest"],
            ballots=read(OUT / "build.json")["ballots"],
            historicalHouseIndex=collections.Counter(
                str(x["sessionNumber"]) for x in read(OUT / "118-index.json")
            ),
            historicalBallotsQualified=False,
        ),
    )
    # Small, repeatable public assertions. No local timing or environment evidence.
    b = read(OUT / "bench.json")
    write(
        "fixtures/transfer.json",
        dict(
            gzipLevel=6,
            sizes=b["sizes"],
            updates=b["updates"],
            journeys={
                k: [
                    {
                        name: r[name]
                        for name in (
                            "journey",
                            "bytes",
                            "gzip",
                            "requests",
                            "disk",
                            "hits",
                            "answer",
                        )
                    }
                    for r in rows
                ]
                for k, rows in b["runs"][0].items()
            },
        ),
    )
    write(
        "fixtures/api-shapes.json",
        {
            k: {
                name: v.get(name)
                for name in ("status", "sha256", "at", "keys", "count")
            }
            for k, v in read(OUT / "coverage.json").items()
        },
    )


if __name__ == "__main__":
    pilot()
