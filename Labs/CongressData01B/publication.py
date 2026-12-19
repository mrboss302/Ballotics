"""Local, isolated signed catalogs. PublicationKit envelope, lab-only payload."""

from core import *
import base64, time, tempfile


def retain(p, b):
    p.parent.mkdir(exist_ok=True, parents=True)
    try:
        with p.open("xb") as f:
            f.write(b)
    except FileExistsError:
        if p.read_bytes() != b:
            raise ValueError("immutable object conflict")


def checked(b, h):
    if sha(b) != h:
        raise ValueError("object mismatch")
    return b


def store(folder, b):
    h = sha(b)
    retain(folder / h, b)
    return h


def archive(folder, name, seq, paths, private, previous=None, overrides=None):
    files = {}
    for path in paths:
        blob = (overrides or {}).get(path)
        if blob is None:
            blob = (OUT / path).read_bytes()
        files[path] = store(folder, blob)
    groups = collections.defaultdict(dict)
    for k, h in files.items():
        bucket = k.split("/")[1] if k.startswith("C/") else "base"
        if bucket in ("detail", "history"):
            bucket += "-" + sha(k.encode())[:2]
        groups[bucket][k] = h
    shards = {b: store(folder, data(items)) for b, items in groups.items()}
    m = dict(
        schema=1,
        minReader=1,
        channel=name,
        congress=119,
        sequence=seq,
        issued=int(time.time()),
        expires=int(time.time()) + 86400,
        asOf=(
            read(OUT / "overview.json")["votesAsOf"]
            if name in ("votes", "database")
            else None
        ),
        sourceEdition=pin["edition"],
        coverage=(
            read(OUT / "build.json")["counts"]
            if name in ("votes", "database")
            else "pilot"
        ),
        previous=previous,
        shards=shards,
    )
    return store(folder, signed(m, "release", private, "lab"))


class Reader:
    def __init__(self, root, pin):
        self.root = root
        root.mkdir(exist_ok=True)
        self.pin = pin

    def get(self, h, remote=None):
        if not re.fullmatch("[0-9a-f]{64}", h):
            raise ValueError("invalid digest")
        p = self.root / h
        if p.exists() and sha(p.read_bytes()) == h:
            return p.read_bytes()
        if not remote:
            raise FileNotFoundError(h)
        blob = checked((remote / h).read_bytes(), h)
        if p.exists():
            p.unlink()
        retain(p, blob)
        return blob

    def manifest(self, h, channel, remote=None):
        e = json.loads(self.get(h, remote))
        b = base64.b64decode(e["payload"], validate=True)
        if e["key"] != "lab":
            raise ValueError("signer")
        node(
            "verify",
            self.pin,
            e["signature"],
            input=b"Ballotics Publication Kit release v1\n" + b,
        )
        m = json.loads(b)
        if (
            m["channel"] != channel
            or m["schema"] != 1
            or m["minReader"] > 1
            or m["congress"] != 119
            or m["expires"] <= time.time()
            or m["issued"] > time.time()
            or m["sourceEdition"] != pin["edition"]
        ):
            raise ValueError("compatibility")
        return m

    def object(self, m, path, remote=None):
        bucket = path.split("/")[1] if path.startswith("C/") else "base"
        if bucket in ("detail", "history"):
            bucket += "-" + sha(path.encode())[:2]
        files = json.loads(self.get(m["shards"][bucket], remote))
        return self.get(files[path], remote)

    def select(self, channel, h, required, remote=None, rollback=False):
        if channel not in (
            "votes",
            "database",
            "roster",
            "geo",
            "legislation",
            "history",
        ):
            raise ValueError("channel")
        p = self.root / (channel + ".json")
        state = read(p) if p.exists() else dict(high=0, known=[])
        m = self.manifest(h, channel, remote)
        if rollback:
            if h not in state["known"]:
                raise ValueError("unknown rollback")
        elif h != state.get("active") and (
            m["sequence"] <= state["high"] or m["previous"] != state.get("active")
        ):
            raise ValueError("stale or mixed")
        if not required:
            raise ValueError("empty operation")
        blobs = [self.object(m, k, remote) for k in required]
        state.update(
            active=h,
            high=max(state["high"], m["sequence"]),
            known=sorted(set(state["known"] + [h])),
        )
        with tempfile.NamedTemporaryFile(dir=self.root, delete=False) as f:
            f.write(data(state))
            f.flush()
            os.fsync(f.fileno())
        os.replace(f.name, p)
        return blobs


def run():
    paths = ["overview.json", "C/recent.json"]
    by = {
        "votes": paths
        + [
            str(f.relative_to(OUT))
            for k in ("pages", "detail", "history")
            for f in sorted((OUT / "C" / k).rglob("*.json"))
        ],
        "database": ["D.sqlite"],
        "roster": ["roster.json"],
        "geo": ["geography.json"],
        "history": ["intervals.json"],
        "legislation": [
            str(f.relative_to(OUT))
            for f in sorted((OUT / "C/legislation").glob("*.json"))
        ],
    }
    with tempfile.TemporaryDirectory() as tmp:
        key = Path(tmp) / "lab.pem"
        public = node("generate", key)
        remote = OUT / "objects"
        editions = {k: archive(remote, k, 1, v, key) for k, v in by.items()}
        reader = Reader(Path(tmp) / "client", public)
        metrics = {}
        for k, h in editions.items():
            wanted = paths if k == "votes" else by[k][:1]
            before = set(reader.root.iterdir())
            reader.select(k, h, wanted, remote)
            fetched = [p for p in set(reader.root.iterdir()) - before if not p.suffix]
            metrics[k] = [
                len(fetched),
                sum(p.stat().st_size for p in fetched),
                sum(len(gzip.compress(p.read_bytes(), 6, mtime=0)) for p in fetched),
            ]
        write(
            OUT / "channels.json",
            dict(pin=public, editions=editions, bootstrap=metrics),
        )
        retain(
            OUT / "archives" / sha((OUT / "channels.json").read_bytes()),
            (OUT / "channels.json").read_bytes(),
        )
        print(metrics)


if __name__ == "__main__":
    run()
