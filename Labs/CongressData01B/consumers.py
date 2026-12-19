"""Independent projections against one immutable signed catalog."""

from publication import *


def accept(v, expected):
    if (
        v["id"] != expected["id"]
        or v["source_sha256"] != expected["source_sha256"]
        or not valid(v)
    ):
        raise ValueError("wrong detail")
    return v


def ballotics(reader, h, remote):
    (feed,) = reader.select("votes", h, ["C/recent.json"], remote)
    card = json.loads(feed)["votes"][0]
    m = reader.manifest(h, "votes")
    row = json.loads(reader.object(m, "C/detail/" + card["id"] + ".json", remote))[
        "votes"
    ][0]
    v = accept(row, card)
    return dict(
        id=v["id"],
        question=v["question"],
        totals=v["totals"],
        party=v["party_totals"],
        source=v["source_sha256"],
        edition=h,
    )


def record(reader, h, key, remote):
    path = "C/detail/" + key + ".json"
    (blob,) = reader.select("votes", h, [path], remote)
    v = json.loads(blob)["votes"][0]
    if key != v["id"] or not valid(v):
        raise ValueError("wrong citation")
    return dict(
        id=key,
        url=v["source_url"],
        source=v["source_sha256"],
        relationship=v["relationship"],
        edition=h,
        ballots=len(v["member_votes"]),
    )


def pair(reader, channels, remote):
    (r,) = reader.select("roster", channels["roster"], ["roster.json"], remote)
    (g,) = reader.select("geo", channels["geo"], ["geography.json"], remote)
    if not geo.compatible(json.loads(g), json.loads(r)):
        raise ValueError("incompatible map")
    return json.loads(r)["edition"]


def history(reader, channels, remote):
    path = "C/history/K000401/119-"
    h = channels["votes"]
    values = reader.select("votes", h, [path + "1-H.json", path + "2-H.json"], remote)
    return sorted(x[0] for b in values for x in json.loads(b))


def hybrid(reader, channels, remote):
    # Mount only independently verified, matching SQLite. Missing database falls back to static pages.
    try:
        (b,) = reader.select("database", channels["database"], ["D.sqlite"], remote)
    except (FileNotFoundError, KeyError, ValueError):
        return history(reader, channels, remote)
    db = sqlite3.connect(
        (reader.root / sha(b)).as_uri() + "?mode=ro&immutable=1", uri=True
    )
    try:
        ed = db.execute(
            "select value from metadata where key='sourceEdition'"
        ).fetchone()[0]
        if ed != reader.manifest(channels["votes"], "votes", remote)["sourceEdition"]:
            raise ValueError("stale archive")
        return [
            v[0]
            for v in db.execute(
                "select id from ballots b join identities i on b.identity_id=i.row_id join votes v on v.row_id=b.vote_id where member_id='K000401' order by id"
            )
        ]
    finally:
        db.close()


def exercise():
    import statistics

    config = read(OUT / "channels.json")
    channels = config["editions"]
    remote = OUT / "objects"
    h = channels["votes"]
    with tempfile.TemporaryDirectory() as tmp:
        r = Reader(Path(tmp) / "a", config["pin"])
        other = Reader(Path(tmp) / "b", config["pin"])
        a = ballotics(r, h, remote)
        citation = record(other, h, a["id"], remote)
        assert all(a[k] == citation[k] for k in ("edition", "id", "source"))
        assert record(other, h, a["id"], None) == citation
        assert ballotics(r, h, None) == a
        roster = pair(r, channels, remote)
        results = {}
        for name, fn in [("lazy", history), ("hybrid", hybrid)]:
            times = []
            for i in range(6):
                t = time.perf_counter()
                actual = fn(r, channels, remote if not i else None)
                times.append(1000 * (time.perf_counter() - t))
                if not i and name == "lazy":
                    expected = actual
                assert actual == expected and len(expected) == 742
            results[name] = times
        assert hybrid(r, {**channels, "database": "0" * 64}, None) == expected
        write(
            OUT / "clients.json",
            dict(ballotics=a, record=citation, roster=roster, signedHistoryMs=results),
        )
        print({k: statistics.median(v[1:]) for k, v in results.items()})


if __name__ == "__main__":
    exercise()
