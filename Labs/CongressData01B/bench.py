"""Sequential localhost cold and warm journeys with a verified 64 MiB cache."""

from core import *
import threading, time, statistics, csv, shutil, tempfile, requests
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import unquote
from functools import lru_cache
from contextlib import closing


@lru_cache(maxsize=100)
def wire(k):
    return gzip.compress((OUT / k).read_bytes(), compresslevel=6, mtime=0)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        path = unquote(self.path[1:])
        if path not in allowed:
            self.send_error(404)
            return
        body = wire(path)
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Client:
    def __init__(self, root):
        self.root = root
        self.cache = collections.OrderedDict()
        self.online = True
        self.rows = []
        self.db = None

    def get(self, k):
        h = allowed[k]
        p = self.root / h
        if p.exists() and sha(p.read_bytes()) == h:
            self.hits += 1
            self.cache.move_to_end(h)
        else:
            if not self.online:
                raise ConnectionError(k)
            r = requests.get(url + k, timeout=15)
            r.raise_for_status()
            self.requests += 1
            self.compressed += len(r.content)
            blob = gzip.decompress(r.content)
            self.raw += len(blob)
            if sha(blob) != h:
                raise ValueError(k)
            if len(blob) > 64 * 1024**2:
                raise ValueError("object exceeds limit")
            self.cache.pop(h, None)
            while sum(self.cache.values()) + len(blob) > 64 * 1024**2:
                (self.root / self.cache.popitem(last=False)[0]).unlink()
            write(p, blob)
            self.cache[h] = len(blob)
        t = time.perf_counter()
        if k == "D.sqlite":
            if self.db is None:
                self.db = sqlite3.connect(p.as_uri() + "?mode=ro&immutable=1", uri=True)
            value = self.db
        else:
            value = read(p)
        self.decode += (time.perf_counter() - t) * 1000
        return value

    def step(self, name, fn):
        self.decode = self.hits = self.requests = self.raw = self.compressed = (
            self.query
        ) = 0
        t = time.perf_counter()
        result = fn()
        self.rows.append(
            dict(
                journey=name,
                ms=(time.perf_counter() - t) * 1000,
                decodeMs=self.decode,
                queryMs=self.query,
                hits=self.hits,
                requests=self.requests,
                bytes=self.raw,
                gzip=self.compressed,
                disk=sum(self.cache.values()),
                answer=sha(data(result)),
            )
        )

    def journey(self, mode):
        def act(op):
            if op == "overview":
                return self.get("composition.json")["composition"]
            if op == "map":
                return (
                    self.get("geography.json")["congress"],
                    self.get("maps/119-2-S-329.json")["rows"],
                )
            if op == "legend":
                return self.get("C/legislation/119-hr-4464.json")["id"]
            args = {
                "feed": ["2-H", "2-S"],
                "detail": ["2-S"],
                "ballots": ["2-S"],
                "history": ["2-H", "1-H"],
                "prior": ["1-H", "1-S"],
                "search": ["1-H", "1-S", "2-H", "2-S"],
                "switch": ["2-H"],
            }[op]
            if mode == "D":
                db = self.get("D.sqlite")
                sql = {
                    "feed": "select id from votes order by date desc,id desc limit 20",
                    "detail": "select question from votes where id='119-2-S-329'",
                    "ballots": "select member_id,raw from ballots b join identities i on b.identity_id=i.row_id join categories c on b.category_id=c.row_id where vote_id=(select row_id from votes where id='119-2-S-329') order by member_id",
                    "history": "select id from ballots b join identities i on b.identity_id=i.row_id join votes v on v.row_id=b.vote_id where member_id='K000401' order by id",
                    "prior": "select id from votes where session=1 order by date desc,id desc limit 20",
                    "search": "select id from votes where lower(question) like '%cloture%' order by id",
                    "switch": "select id from votes where chamber='H' and session=2 order by date desc,id desc limit 20",
                }[op]
                start = time.perf_counter()
                items = db.execute(sql).fetchall()
                self.query = (time.perf_counter() - start) * 1000
                return items if op == "ballots" else [x[0] for x in items]
            if mode == "A":
                rows = self.get("A.json")["votes"]
            elif mode == "C" and op == "history":
                history = [
                    self.get("C/history/K000401/119-" + a + ".json") for a in args
                ]
                start = time.perf_counter()
                value = sorted(r[0] for h in history for r in h)
                self.query = (time.perf_counter() - start) * 1000
                return value
            elif mode == "C" and op in ("detail", "ballots", "feed"):
                rows = self.get(
                    "C/recent.json" if op == "feed" else "C/detail/119-2-S-329.json"
                )["votes"]
            else:
                rows = [
                    r
                    for a in args
                    for r in self.get(
                        ("B/" if mode == "B" else "C/pages/") + "119-" + a + ".json"
                    )["votes"]
                ]
            start = time.perf_counter()
            if op == "history":
                value = sorted(v["id"] for v in rows if "K000401" in v["member_votes"])
            elif op == "search":
                value = sorted(
                    v["id"] for v in rows if "cloture" in v["question"].lower()
                )
            elif op in ("detail", "ballots"):
                v = next(v for v in rows if v["id"] == "119-2-S-329")
                value = (
                    [v["question"]]
                    if op == "detail"
                    else sorted(v["member_votes"].items())
                )
            else:
                value = [
                    v["id"]
                    for v in sorted(
                        rows, key=lambda r: (r["date"], r["id"]), reverse=True
                    )
                    if v["id"][4:7] in args
                ][:20]
            self.query = (time.perf_counter() - start) * 1000
            return value

        for op in [
            "overview",
            "feed",
            "detail",
            "ballots",
            "history",
            "prior",
            "search",
            "switch",
            "map",
            "legend",
        ]:
            self.step(op, lambda: act(op))
        self.step("repeat", lambda: act("detail"))
        self.online = False
        self.step("offline", lambda: act("history"))
        self.online = True
        if self.db:
            self.db.close()
            self.db = None
        victim = {
            "A": "A.json",
            "B": "B/119-2-S.json",
            "C": "C/detail/119-2-S-329.json",
            "D": "D.sqlite",
        }[mode]
        write(self.root / allowed[victim], b"truncated")
        self.step("recovery", lambda: act("detail"))
        if self.db:
            self.db.close()
        return self.rows


def update():
    # Counterfactual predecessor without S329, plus a synthetic title correction in an older question.
    full = read(OUT / "A.json")
    newest = full["votes"][0]
    assert newest["id"] == "119-2-S-329"
    past = next(r for r in full["votes"] if r["id"] == "119-1-H-187")

    def cost(b):
        return len(gzip.compress(b, compresslevel=6, mtime=0))

    def amount(names):
        return sum(cost((OUT / p).read_bytes()) for p in names)

    paths = [
        "C/detail/119-2-S-329.json",
        "C/recent.json",
        "C/pages/119-2-S.json",
        "overview.json",
    ] + ["C/history/" + bio + "/119-2-S.json" for bio in newest["member_votes"]]
    prev = full["votes"][1:]
    pages, hist = index(prev)
    for name in paths[4:]:
        assert read(OUT / name)[1:] == hist[(name.split("/")[2], "119-2-S")]
    changes = {"add": {}, "correction": {}}
    import copy

    def stats(row, mode, blobs):
        changes[row][mode] = dict(
            files=len(blobs), gzip=sum(map(cost, blobs)), raw=sum(map(len, blobs))
        )

    for mode, names in {
        "A": ["A.json"],
        "B": ["B/119-2-S.json"],
        "C": paths,
        "D": ["D.sqlite"],
    }.items():
        stats("add", mode, [(OUT / n).read_bytes() for n in names])
    for mode, names in {
        "A": ["A.json"],
        "B": ["B/119-1-H.json"],
        "C": ["C/detail/119-1-H-187.json", "C/pages/119-1-H.json"],
    }.items():
        blobs = []
        for name in names:
            o = read(OUT / name)
            v = next(r for r in o["votes"] if r["id"] == past["id"])
            v["question"] += " [synthetic correction]"
            v["source_sha256"] = sha(b"synthetic")
            blobs.append(
                json.dumps(o, separators=(",", ":"), ensure_ascii=False).encode()
                if mode == "A"
                else data(o)
            )
        stats("correction", mode, blobs)
    with tempfile.TemporaryDirectory() as temp:
        p = Path(temp) / "db"
        shutil.copy(OUT / "D.sqlite", p)
        with closing(sqlite3.connect(p)) as db:
            db.execute(
                "update votes set question=question||' [synthetic correction]',source_hash=? where id=?",
                (sha(b"synthetic"), past["id"]),
            )
            db.commit()
        stats("correction", "D", [p.read_bytes()])
    return changes


if __name__ == "__main__":
    write(
        OUT / "composition.json",
        {k: v for k, v in read(OUT / "overview.json").items() if k != "recent"},
    )
    files = [
        OUT / "composition.json",
        OUT / "A.json",
        OUT / "D.sqlite",
        OUT / "overview.json",
        OUT / "geography.json",
        *OUT.glob("maps/*.json"),
        *OUT.glob("B/*.json"),
        *OUT.glob("C/**/*.json"),
    ]
    allowed = {str(p.relative_to(OUT)): sha(p.read_bytes()) for p in files}
    size = {}
    for prefix in ("A", "B", "C", "D", "C/history", "C/pages", "C/detail"):
        group_files = [p for p in files if str(p.relative_to(OUT)).startswith(prefix)]
        size[prefix] = dict(
            files=len(group_files),
            raw=sum(p.stat().st_size for p in group_files),
            gzip=sum(
                len(gzip.compress(p.read_bytes(), compresslevel=6, mtime=0))
                for p in group_files
            ),
        )
    srv = HTTPServer(("127.0.0.1", 0), Handler)
    url = f"http://127.0.0.1:{srv.server_port}/"
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    runs = []
    for i in range(3):
        result = {}
        for mode in "ABCD":
            wire.cache_clear()
            with tempfile.TemporaryDirectory() as t:
                result[mode] = Client(Path(t)).journey(mode)
        for rows in zip(*result.values()):
            assert len({r["answer"] for r in rows}) == 1, rows
        runs.append(result)
    srv.shutdown()
    srv.server_close()
    write(OUT / "bench.json", dict(sizes=size, runs=runs, updates=update()))
