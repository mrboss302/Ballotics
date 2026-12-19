"""Rehearse a second immutable release with an explicitly simulated question revision."""

from publication import *


def demonstrate():
    key = "119-1-H-187"
    detail = "C/detail/" + key + ".json"
    page = "C/pages/119-1-H.json"
    paths = ["overview.json", "C/recent.json", detail, page]
    overrides = {}
    for name in (detail, page):
        o = read(OUT / name)
        v = next(v for v in o["votes"] if v["id"] == key)
        old = v["source_sha256"]
        v["question"] += " [synthetic correction]"
        v["source_sha256"] = sha(b"synthetic")
        overrides[name] = data(o)
    with tempfile.TemporaryDirectory() as t:
        k = Path(t) / "signer"
        pub = node("generate", k)
        remote = OUT / "simulated"
        client = Reader(Path(t) / "cache", pub)
        a = archive(remote, "votes", 1, paths, k)
        first = client.select("votes", a, paths, remote)
        ref = archive(remote, "votes", 2, paths, k, a, overrides)
        before = set(client.root.iterdir())
        second = client.select("votes", ref, paths, remote)
        added = set(client.root.iterdir()) - before
        assert (
            first[:2] == second[:2] and first[2] != second[2] and first[3] != second[3]
        )
        assert client.select("votes", a, paths, rollback=True) == first
        receipt = dict(
            pin=pub,
            previous=a,
            current=ref,
            artificial=True,
            changed=[detail, page],
            newObjects=len(added),
            gzip=sum(len(gzip.compress(p.read_bytes(), 6, mtime=0)) for p in added),
            correction=dict(
                id=key,
                prior=old,
                replacement=sha(b"synthetic"),
                reason="synthetic question change",
            ),
            offlineRollback=True,
        )
        retain(remote / sha(data(receipt)), data(receipt))
        write(OUT / "revision.json", receipt)


if __name__ == "__main__":
    demonstrate()
