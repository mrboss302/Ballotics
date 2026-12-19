from core import *
from publication import Reader, store, archive, retain, checked
from contract import schema
from jsonschema import Draft202012Validator as Check, ValidationError
from subprocess import CalledProcessError
import tempfile, unittest, copy


def check(name, x):
    Check(schema | {"$ref": "#/$defs/" + name}).validate(x)


class Domain(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.v, cls.m = feeds()

    def test_schema(self):
        Check.check_schema(schema)
        self.assertEqual(read("schema-v1.json"), schema)
        for v in self.v:
            check("Vote", v)
        for f in Path("fixtures").glob("119*.json"):
            check("Canonical", read(f))
        for v in read(OUT / "intervals.json"):
            check("Service", v)
        for v in read("fixtures/intervals.json")["events"]:
            check("Service", v)
        for v in read("fixtures/intervals.json")["vacancies"]:
            check("Vacancy", v)
        for s in read(OUT / "roster.json")["seats"]:
            check("Seat", s)
        for m in self.m.values():
            check("Person", m)
        for path in (OUT / "C/legislation").glob("*.json"):
            doc = read(path)
            if "type" in doc:
                check(doc["type"].title(), doc)
        bad = read("fixtures/119-2-H-96.json")
        bad["ballots"][0][1] = "?"
        with self.assertRaises(ValidationError):
            check("Canonical", bad)

    def test_lossless(self):
        ledger = read(OUT / "ledger.json")
        self.assertEqual(len(ledger), 1730)
        for v in self.v:
            c = normalize(v)
            self.assertEqual(restore(c), v)
            self.assertEqual(ledger[v["id"]], [v["source_sha256"], sha(data(c))])
            self.assertEqual(c, read(OUT / "canonical" / (v["id"] + ".json")))
            self.assertEqual(len({r[0] for r in c["ballots"]}), len(c["ballots"]))
            self.assertEqual(len({r[1] for r in c["ballots"]}), len(c["ballots"]))

    def test_reject(self):
        v = self.v[0]
        with self.assertRaises(ValueError):
            index([v, v])
        for patch in [
            dict(id="119-1-S-329"),
            dict(totals={}),
            dict(member_votes={}),
            dict(source_sha256="0" * 64),
        ]:
            with self.assertRaises(ValueError):
                normalize(v | patch)

    def test_identity(self):
        row = lambda k: read(OUT / "canonical" / (k + ".json"))
        self.assertEqual(
            restore(row("119-2-H-96"))["ballot_evidence"]["K000401"][1], "I"
        )
        self.assertEqual(
            restore(row("119-2-S-64"))["ballot_evidence"]["S419"][0], "M001190"
        )
        self.assertNotIn("M001190", self.m)
        self.assertIn("G000578", row("119-1-H-1")["vote"]["service_exclusions"])
        self.assertEqual(
            sum(row("119-1-H-2")["vote"]["candidate_totals"].values()), 434
        )
        self.assertEqual(row("119-2-H-327")["vote"]["totals"]["yeas"], 401)

    def test_service(self):
        intervals = read(OUT / "intervals.json")
        terms = lambda b: {
            r["record"]["congress"]
            for r in intervals
            if r["kind"] == "terms" and r["person"] == b
        }
        self.assertEqual(terms("M001190"), {118, 119})
        self.assertEqual(terms("G000578"), {118})
        self.assertEqual(
            {
                r["record"]["partyAbbreviation"]
                for r in intervals
                if r["person"] == "K000401" and r["kind"] == "partyHistory"
            },
            {"I", "R"},
        )
        self.assertTrue(
            any(
                r["kind"] == "leadership"
                and r["person"] == "T000250"
                and r["record"]["type"] == "Majority Leader"
                for r in intervals
            )
        )
        f = read("fixtures/intervals.json")
        self.assertEqual(len(f["vacancies"]), 3)
        self.assertEqual(len(f["nonvoting"]), 6)
        self.assertEqual(
            [e["start"] for e in f["events"] if e["person"] == "H001104"],
            ["2025-01-21"],
        )

    def test_relationships(self):
        cases = read(OUT / "relationships.json")
        self.assertEqual(
            [c["link"]["questionRole"] for c in cases],
            [
                "previous-question",
                "amendment-passage",
                "previous-question",
                "amendment-decision",
            ],
        )
        for c in cases[::2]:
            self.assertEqual(c["link"]["amendmentRole"], "context")
            self.assertTrue(
                any(
                    "previous question" in r.get("text", "").lower()
                    for r in c["actions"]
                )
            )
        self.assertEqual(role("On the Cloture Motion", "pn"), "cloture")
        self.assertEqual(role("On the Nomination", "pn"), "confirmation")
        self.assertEqual(role("On Motion to Recommit", "hr"), "recommit")
        bill = read(OUT / "C/legislation/119-hr-4464.json")
        self.assertEqual(len(bill["officialSummaries"]), 3)
        self.assertIn(327, [v["rollNumber"] for v in bill["actionReferences"]])
        self.assertEqual(
            len(read(OUT / "C/legislation/119-hr-1.json")["amendments"]), 493
        )

    def test_boundary(self):
        g = read(OUT / "geography.json")
        r = read(OUT / "roster.json")
        self.assertTrue(geo.compatible(g, r))
        self.assertFalse(geo.compatible(g | {"rosterBoundaryVintage": "other"}, r))
        c = read("fixtures/119-2-S-329.json")
        with self.assertRaises(ValueError):
            maps(c, g | {"congress": 120})
        a = maps(c, g)
        self.assertEqual(a, read(OUT / "maps/119-2-S-329.json"))
        self.assertEqual(len(a["rows"]), 100)
        self.assertTrue(all(row[4] is None for row in a["rows"]))

    def test_database(self):
        db = sqlite3.connect("file:out/D.sqlite?mode=ro", uri=True)
        self.assertEqual(db.execute("pragma integrity_check").fetchone(), ("ok",))
        count = 0
        for v in self.v:
            rows = db.execute(
                "select i.source_id,i.member_id,c.raw,i.party,i.state from ballots b join identities i on b.identity_id=i.row_id join categories c on c.row_id=b.category_id join votes v on v.row_id=b.vote_id where v.id=?",
                (v["id"],),
            ).fetchall()
            count += len(rows)
            self.assertEqual(
                sorted(rows),
                sorted(
                    (k, x[0], v["member_votes"][x[0]], x[1], x[2])
                    for k, x in v["ballot_evidence"].items()
                ),
            )
        db.close()
        self.assertEqual(count, 419562)

    def test_navigation(self):
        b = read(OUT / "bench.json")
        for run in b["runs"]:
            for items in zip(*run.values()):
                self.assertEqual(len({i["answer"] for i in items}), 1)
                for x in items:
                    self.assertLessEqual(x["disk"], 64 * 1024**2)
                    if x["journey"] in ("offline", "repeat"):
                        self.assertEqual(x["requests"], 0)
                    if x["journey"] == "recovery":
                        self.assertEqual(x["requests"], 1)
        self.assertLess(
            b["updates"]["add"]["C"]["gzip"], b["updates"]["add"]["A"]["gzip"] / 10
        )


class Releases(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        p = Path(self.tmp.name)
        self.src = p / "source"
        self.key = p / "key"
        pub = node("generate", self.key)
        self.r = Reader(p / "cache", pub)
        self.paths = ["overview.json", "C/recent.json"]
        self.a = archive(self.src, "votes", 1, self.paths, self.key)
        self.old = self.r.select("votes", self.a, self.paths, self.src)
        self.b = archive(
            self.src,
            "votes",
            2,
            self.paths,
            self.key,
            self.a,
            {"C/recent.json": data({"votes": []})},
        )

    def current(self):
        return read(self.r.root / "votes.json")["active"]

    def test_atomic(self):
        h = sha(data({"votes": []}))
        p = self.src / h
        original = p.read_bytes()
        p.unlink()
        with self.assertRaises(FileNotFoundError):
            self.r.select("votes", self.b, self.paths, self.src)
        self.assertEqual(self.current(), self.a)
        self.assertEqual(self.r.select("votes", self.a, self.paths), self.old)
        p.write_bytes(self.old[1])
        with self.assertRaises(ValueError):
            self.r.select("votes", self.b, self.paths, self.src)
        self.assertEqual(self.current(), self.a)
        p.write_bytes(original)
        self.r.select("votes", self.b, self.paths, self.src)
        with self.assertRaises(ValueError):
            self.r.select("votes", self.a, self.paths, self.src)
        self.assertEqual(self.current(), self.b)
        self.assertEqual(
            self.r.select("votes", self.a, self.paths, rollback=True), self.old
        )
        self.assertEqual(self.current(), self.a)

    def test_signature(self):
        bad = read(self.src / self.b)
        bad["signature"] = "AA=="
        with self.assertRaises(CalledProcessError):
            self.r.select("votes", store(self.src, data(bad)), self.paths, self.src)
        for change in [
            dict(minReader=2),
            dict(schema=2),
            dict(expires=1),
            dict(previous="a" * 64),
            dict(channel="geo"),
            dict(sourceEdition="b" * 64),
        ]:
            m = self.r.manifest(self.b, "votes", self.src)
            h = store(self.src, signed(m | change, "release", self.key, "lab"))
            with self.assertRaises(ValueError):
                self.r.select("votes", h, self.paths, self.src)
            self.assertEqual(self.current(), self.a)

    def test_independent(self):
        with self.assertRaises(FileNotFoundError):
            self.r.select("geo", "0" * 64, ["geography.json"], self.src)
        self.assertEqual(self.r.select("votes", self.a, self.paths), self.old)
        with self.assertRaises(ValueError):
            retain(self.src / self.a, b"changed")

    def test_channels(self):
        config = read(OUT / "channels.json")
        cache = Reader(Path(self.tmp.name) / "user", config["pin"])
        h = config["editions"]["votes"]
        remote = OUT / "objects"
        (feed,) = cache.select("votes", h, ["C/recent.json"], remote)
        key = json.loads(feed)["votes"][0]["id"]
        (detail,) = cache.select("votes", h, ["C/detail/" + key + ".json"], remote)
        self.assertEqual(
            json.loads(detail)["votes"][0],
            read(OUT / ("C/detail/" + key + ".json"))["votes"][0],
        )


class Integration(unittest.TestCase):
    def test_signed_revision(self):
        rev = read(OUT / "revision.json")
        check("Correction", rev["correction"])
        self.assertTrue(rev["offlineRollback"])
        self.assertEqual(len(rev["changed"]), 2)

    def test_map_and_assignment(self):
        c = read("fixtures/119-2-H-96.json")
        g = read(OUT / "geography.json")
        key = ("119-2-H-96", "K000401")
        with self.assertRaises(ValueError):
            maps(c, g, {key: "house:AK00:119"})
        with self.assertRaises(ValueError):
            maps(c, g | {"rosterBoundaryVintage": "x"})
        row = next(
            r for r in maps(c, g, {key: "house:CA03:119"})["rows"] if r[0] == "K000401"
        )
        self.assertEqual(row, ["K000401", "I", "Yea", "CA", "house:CA03:119"])
        self.assertTrue(
            all(r[4] is None for r in read("fixtures/house-map.json")["rows"])
        )

    def test_profiles_and_availability(self):
        self.assertIn("119:hr:4464", read(OUT / "C/people/O000019.json")["sponsored"])
        self.assertEqual(
            read(OUT / "C/legislation/119-hr-1.json")["incomplete"]["relatedBills"],
            [35, 39],
        )
        self.assertEqual(len(read(OUT / "118-index.json")), 1241)
        r = read(OUT / "clients.json")
        self.assertEqual(r["ballotics"]["source"], r["record"]["source"])
        self.assertEqual(r["ballotics"]["edition"], r["record"]["edition"])

    def test_archive(self):
        from publication import Reader

        x = read(OUT / "channels.json")
        with tempfile.TemporaryDirectory() as d:
            reader = Reader(Path(d), x["pin"])
            for channel, h in x["editions"].items():
                m = reader.manifest(h, channel, OUT / "objects")
                for indexhash in m["shards"].values():
                    for name, digest in json.loads(
                        reader.get(indexhash, OUT / "objects")
                    ).items():
                        self.assertEqual(
                            checked((OUT / "objects" / digest).read_bytes(), digest),
                            (OUT / name).read_bytes(),
                        )


if __name__ == "__main__":
    unittest.main()
