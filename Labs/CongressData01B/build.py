from core import *
import PublishCongressVotes as native
import time


def build():
    start = time.monotonic()
    votes, members = feeds()
    roster = json.loads(
        geo.publication(geo.RUNTIME / "Congress")["congress/roster.json"]
    )
    g = json.loads(
        geo.publication(geo.RUNTIME / "CongressGeography")[
            "congress-geo/compatibility.json"
        ]
    )
    assert geo.compatible(g, roster)
    write(OUT / "geography.json", g)
    write(OUT / "roster.json", roster)
    pages, hist = index(votes)
    overview = dict(
        congress=119,
        session=2,
        sourceEdition=pin["edition"],
        votesAsOf=read(ROOT / "latest-votes.json")["metadata"]["generated_at"],
        rosterAsOf=roster["observedAt"],
        roster=roster["edition"],
        composition=roster["expectedCounts"],
        vacancies=[
            s["id"] for s in roster["seats"] if s["occupancy"]["status"] == "vacant"
        ],
        leadership=[
            (k, m["leadership"]["position"])
            for k, m in members.items()
            if m["leadership"]["position"]
        ],
        leadershipAsOf=read(ROOT / "latest-members.json")["metadata"]["last_updated"],
        recent=[summary(v) for v in votes[:20]],
    )
    write(OUT / "overview.json", overview)
    write(OUT / "A.json", (ROOT / "latest-votes.json").read_bytes())

    def put(name, values):
        write(OUT / (name + ".json"), dict(votes=values))

    for k, page in pages.items():
        put("B/" + k, [v for v in votes if group(v) == k])
        put("C/pages/" + k, page)
    put("C/recent", [summary(v) for v in votes[:20]])
    for (bio, k), h in hist.items():
        write(OUT / f"C/history/{bio}/{k}.json", h)
    ledger = {}
    for v in votes:
        c = normalize(v)
        key = v["id"]
        assert restore(c) == v
        write(OUT / f"canonical/{key}.json", c)
        ledger[key] = [v["source_sha256"], sha(data(c))]
        put("C/detail/" + key, [v | {"relationship": c["relationship"]}])
        if key in ["119-2-H-96", "119-2-H-327", "119-2-S-329", "119-1-H-2"]:
            write(OUT / f"maps/{key}.json", maps(c, g))
    write(OUT / "ledger.json", ledger)
    old = [
        r for r in read(PRE / "authenticated-vote-index.json") if r["congress"] == 118
    ]
    assert len({(x["sessionNumber"], x["rollCallNumber"]) for x in old}) == len(old)
    write(OUT / "118-index.json", old)
    t = time.monotonic()
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "votes.db"
        receipt = native.compile_edition(ED, RAW, db)
        write(OUT / "D.sqlite", db.read_bytes())
        write(OUT / "db-receipt.json", receipt)
    stats = dict(
        dbSeconds=time.monotonic() - t,
        totalSeconds=time.monotonic() - start,
        counts={k: len(x) for k, x in pages.items()},
        historicalIndex=len(old),
        canonicalDigest=sha(data(ledger)),
        histories=len(hist),
        ballots=sum(map(len, hist.values())),
    )
    print(stats)
    write(OUT / "build.json", stats)


if __name__ == "__main__":
    build()
