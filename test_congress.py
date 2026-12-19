import os, shutil, tempfile, unittest, subprocess
from pathlib import Path
from datetime import datetime
from unittest.mock import patch, Mock
from contextlib import redirect_stdout
from io import StringIO
import xml.etree.ElementTree as ET
import json, requests

from congress_release import (
    load,
    V,
    M,
    STATE,
    valid,
    member_stage,
    reconcile,
    unique,
    inventory_keys,
    digest,
    atomic_write,
)
from congress_sources import fetch, inventory, term, sessions
from congress_xml import FIX, parse, identity
from congress_publish import git, prepare
from members_scraper import is_vacant_house_seat, parse_house_members


def fixture(n, h="H", s=2):
    return (FIX / (f"{2024+s}-roll{n:03}.xml" if h == "H" else f"{n}.xml")).read_bytes()


def record(n=327, h="H", s=2, b=None):
    return parse(b or fixture(n, h, s), f"119-{s}-{h}-{n}", {}, {})


class XML(unittest.TestCase):
    def test_overall_not_party(self):
        v = record()
        self.assertEqual(list(v["totals"].values()), [401, 0, 0, 32])
        self.assertEqual(
            list(v["party_totals"]["Republican"].values()), [197, 0, 0, 21]
        )
        self.assertEqual(v["question"], "On Motion to Suspend the Rules and Pass")
        self.assertNotEqual(v["question"], v["vote_description"])

    def test_order(self):
        root = ET.fromstring(fixture(327))
        t = root.find("vote-metadata/vote-totals")
        t[:] = list(reversed(t[:]))
        self.assertEqual(record(b=ET.tostring(root))["totals"], record()["totals"])

    def test_speaker_and_quorum(self):
        self.assertEqual(record(2, s=1)["candidate_totals"]["Johnson (LA)"], 218)
        self.assertEqual(record(1, s=1)["totals"]["present"], 433)

    def test_opening_quorum_service_exception(self):
        v = record(1, s=1)
        self.assertEqual(v["member_votes"]["G000578"], "Not Voting")
        self.assertIn("G000578", v["service_exclusions"])
        self.assertEqual(v["ballot_evidence"]["G000578"][3], "former")

    def test_kiley(self):
        secondary = load(FIX / "kiley.json")["ballot"]
        self.assertEqual(secondary["voteParty"], "R")
        self.assertEqual(record(96)["ballot_evidence"][secondary["bioguideID"]][1], "I")

    def test_aye_no(self):
        b = fixture(327).replace(b">Yea<", b">Aye<")
        self.assertEqual(record(b=b)["totals"]["yeas"], 401)

    def test_incomplete_and_duplicates(self):
        for h, n, path in [("H", 327, "vote-data"), ("S", 162, "members")]:
            for duplicate in [True, False]:
                root = ET.fromstring(fixture(n, h))
                rows = root.find(path)
                if duplicate:
                    rows.append(rows[0])
                else:
                    rows.remove(rows[0])
                with self.assertRaises(ValueError):
                    record(n, h, b=ET.tostring(root))
            with self.assertRaises(ET.ParseError):
                record(n, h, b=b"<xml")

    def test_wrong_roll(self):
        with self.assertRaises(ValueError):
            record(b=fixture(96))

    def test_recovered(self):
        for n, y in [(162, 51), (163, 52)]:
            v = record(n, "S")
            self.assertEqual(len(v["member_votes"]), 100)
            self.assertEqual(list(v["totals"].values()), [y, 99 - y, 0, 1])

    def test_missing_is_not_empty(self):
        for b in (b"", b"<present>?</present>"):
            with self.assertRaises(ValueError):
                record(162, "S", b=fixture(162, "S").replace(b"<present/>", b))

    def test_vp(self):
        v = record(9, "S")
        self.assertEqual(v["tie_breaker"]["vote"], "Yea")
        self.assertIn("Vice President", v["tie_breaker"]["by_whom"])
        self.assertEqual(v["totals"]["yeas"], 50)

    def test_special_senate(self):
        root = ET.fromstring(fixture(162, "S"))
        voters = root.find("members")
        voters[:] = voters[:2]
        for k, v in [("yeas", "1"), ("nays", "0"), ("absent", "1")]:
            root.find("count/" + k).text = v
        voters[0].find("vote_cast").text = "Yea"
        voters[1].find("vote_cast").text = "Not Voting"
        for question in [
            "On the Cloture Motion",
            "On the Nomination",
            "Confirmation",
            "Treaty",
            "Quorum",
        ]:
            root.find("question").text = question
            self.assertTrue(valid(record(162, "S", b=ET.tostring(root))))
        voters[1].find("vote_cast").text = "Paired"
        with self.assertRaises(ValueError):
            record(162, "S", b=ET.tostring(root))

    def test_legacy_shape(self):
        def compare(old, new):
            self.assertEqual(type(old), type(new))
            if isinstance(old, dict):
                for k, x in old.items():
                    if k != "member_votes":
                        compare(x, new[k])

        old = unique(load(V)["votes"])
        for v in (record(), record(162, "S")):
            if v["id"] in old:
                # Compare published rows at the same stage on either side of bootstrap.
                key = v["id"]
                title = v["vote_description"]
                prefix, roll = key.rsplit("-", 1)
                rows, retry, _ = reconcile(
                    {key: old[key]}, {prefix + "-": [int(roll)]}, lambda _: v, {}, 1
                )
                self.assertFalse(retry)
                self.assertEqual(rows[key]["source_title"], title)
                compare(old[key], rows[key])


class Identity(unittest.TestCase):
    def test_history(self):
        self.assertEqual(identity("S419", False, {}, {}), ("M001190", "former"))
        self.assertEqual(identity("S440", False, {}, {}), ("A000383", "former"))
        self.assertEqual(
            identity("S419", False, {"S419": {"A000000"}}, {})[1], "ambiguous"
        )
        self.assertEqual(identity("S999", False, {}, {}), ("S999", "pending"))
        self.assertEqual(identity("?", True, {}, {}), ("?", "malformed"))
        self.assertEqual(identity("C001127", True, {}, {"C001127": 1})[1], "current")

    def test_qualified_vacancy(self):
        info = ET.fromstring(
            "<member-info><footnote>Vacancy due to resignation</footnote></member-info>"
        )
        self.assertTrue(is_vacant_house_seat(info))
        ET.SubElement(info, "lastname").text = "Smith"
        self.assertFalse(is_vacant_house_seat(info))

    def test_duplicate_members(self):
        row = "<member><member-info><bioguideid>B000001</bioguideid></member-info></member>"
        self.assertEqual(
            parse_house_members(ET.fromstring("<members>" + row * 2 + "</members>"))[1][
                "duplicate_bioguide"
            ],
            1,
        )


class Recovery(unittest.TestCase):
    def test_gap_failure_and_retry(self):
        v = record(162, "S")
        later = record(163, "S")
        inv = {"119-2-S-": [162, 163]}
        rows, retry, _ = reconcile({}, inv, {later["id"]: later}.__getitem__, {}, 3)
        self.assertEqual(list(rows), [later["id"]])
        self.assertIn(v["id"], retry)
        rows, retry, _ = reconcile(
            rows, inv, {x["id"]: x for x in [v, later]}.__getitem__, retry, 4
        )
        self.assertEqual(len(rows), 2)
        self.assertFalse(retry)
        self.assertEqual(rows, reconcile(rows, inv, rows.__getitem__, {}, 4)[0])
        self.assertEqual(rows, reconcile(rows, inv, lambda k: None, {}, 4)[0])
        with self.assertRaises(ValueError):
            unique([v, v])

    def test_isolation(self):
        for v, failed in [(record(), "119-2-S-"), (record(162, "S"), "119-2-H-")]:
            inv = {failed: None, v["id"][:8]: [v["roll_call_number"]]}
            rows, _, report = reconcile({}, inv, lambda k: v, {}, 2)
            self.assertIn(v["id"], rows)
            self.assertEqual(report[failed], "inventory unavailable")

    def test_member_failure(self):
        with tempfile.TemporaryDirectory() as d, patch(
            "congress_release.build_member_database", side_effect=TimeoutError
        ):
            self.assertIn("retained", member_stage(Path(d), 119))
            self.assertEqual(digest(M), digest(Path(d) / M))

    def test_inventory(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(inventory(119, 2, True))
        self.assertEqual(
            inventory_keys(119, 2, dict(clerk=[2, 4], api=[4, 5]), "H")["119-2-H-"],
            [2, 4, 5],
        )
        self.assertEqual(
            inventory_keys(119, 2, dict(clerk=[2], api=None), "H")["119-2-H-"], [2]
        )

    @patch("congress_sources.time.sleep")
    @patch("congress_sources.requests.get")
    def test_backoff(self, get, sleep):
        def reply(code, b):
            return Mock(status_code=code, headers={"Retry-After": "7"}, content=b)

        get.side_effect = [reply(429, b""), reply(503, b""), reply(200, b"{}")]
        with patch.dict(os.environ, CONGRESS_API_KEY="test-marker"), redirect_stdout(
            StringIO()
        ) as log:
            self.assertEqual(
                fetch("https://api.congress.gov/v3/test", json.loads, "test", True), {}
            )
        self.assertNotIn("test-marker", log.getvalue())
        self.assertEqual(sleep.call_args.args, (7,))
        get.side_effect = [
            requests.Timeout(),
            requests.ConnectionError(),
            reply(200, b"["),
        ]
        self.assertIsNone(fetch("https://test.example", json.loads, "test"))

    @patch("congress_sources.time.sleep")
    @patch("congress_sources.requests.get")
    def test_partial_pagination(self, get, sleep):
        get.return_value = Mock(
            status_code=200,
            content=json.dumps(
                dict(
                    houseRollCallVotes=[
                        dict(congress=119, sessionNumber=2, rollCallNumber=1)
                    ],
                    pagination={"count": 2},
                )
            ).encode(),
        )
        with patch.dict(os.environ, CONGRESS_API_KEY="test-marker"):
            self.assertIsNone(inventory(119, 2, True))
        self.assertEqual(get.call_count, 4)


class Transition(unittest.TestCase):
    def test_noon(self):
        for year, c in [(2023, 118), (2025, 119), (2027, 120)]:
            for date, expected in [
                (f"{year-1}-12-31T23:59:59", c - 1),
                (f"{year}-01-01T00:00:00", c - 1),
                (f"{year}-01-03T16:59:59", c - 1),
                (f"{year}-01-03T17:00:00", c),
                (f"{year}-01-04T00:00:00", c),
            ]:
                self.assertEqual(
                    term(datetime.fromisoformat(date + "+00:00")), expected
                )

    def test_session_dates(self):
        meta = load(FIX / "authenticated-current-congress.json")["congress"]
        meta["sessions"][2]["startDate"] = "2026-01-05"
        self.assertEqual(
            sessions(meta, datetime.fromisoformat("2026-01-04T14:00:00+00:00")),
            {"S": 2},
        )

    def test_occupancy(self):
        data = load(FIX / "transition-fixture-v1.json")
        for check in data["checks"]:
            self.assertEqual(
                sorted(seated(data["rows"], check["at"])), sorted(check["expected"])
            )
        row = data["rows"][0]
        for method in ("appointment", "specialElection"):
            row["occupancy"]["method"] = method
            row["occupancy"]["swornOn"] = "2025-02-03"
            self.assertFalse(seated([row], "2025-02-02T00:00:00Z"))
            self.assertTrue(seated([row], "2025-02-04T00:00:00Z"))
        self.assertFalse(seated([row], "2026-10-01T00:00:00Z"))

    def test_roll_reset(self):
        v = record()
        self.assertEqual(len(unique([v, dict(v, id="120-1-H-327")])), 2)


def seated(rows, at):
    result = []
    for row in rows:
        t, o = row["term"], row["occupancy"]
        if (
            t["starts"] <= at < t["ends"]
            and o["effectiveFrom"] <= at < (o["effectiveUntil"] or t["ends"])
            and o["status"] == "sworn"
            and (o["swornOn"] or "") <= at[:10]
        ):
            result.append(o["memberId"] + ":" + o["affiliation"])
    return result


class Publication(unittest.TestCase):
    def test_interrupted(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / V
            atomic_write(p, {"old": True})
            with patch("os.replace", side_effect=OSError), self.assertRaises(OSError):
                atomic_write(p, {})
            self.assertEqual(load(p), {"old": True})

    def test_transaction(self):
        old = Path.cwd()
        with tempfile.TemporaryDirectory() as d:
            try:
                os.chdir(d)
                git("init", "-q")
                git("config", "user.name", "Test")
                git("config", "user.email", "test@example.org")
                atomic_write(Path(V), dict(metadata=dict(version=2), votes=[]))
                git("add", V)
                git("commit", "-qm", "rollback point")
                base = git("rev-parse", "HEAD")
                before = digest(V)
                p = Path("stage")
                atomic_write(p / V, dict(metadata=dict(version=2), votes=[record()]))
                atomic_write(
                    p / "manifest.json",
                    dict(candidate={V: digest(p / V)}, baseline={V: before}),
                )
                with self.assertRaises(ValueError):
                    prepare(p, "obsolete")
                self.assertEqual(prepare(p, base), [V])
                git("commit", "-qm", "publication")
                with self.assertRaises(ValueError):
                    prepare(p, base)
                git("revert", "--no-edit", "HEAD")
                self.assertEqual(before, digest(V))
                atomic_write(p / V, {})
                with self.assertRaises(ValueError):
                    prepare(p, git("rev-parse", "HEAD"))
                self.assertEqual(before, digest(V))
            finally:
                os.chdir(old)


class Pipeline(unittest.TestCase):
    def test_bounded_queue(self):
        calls = []

        def unavailable(k):
            calls.append(k)
            raise requests.Timeout

        inventory = {"119-2-H-": list(range(1, 141))}
        _, pending, _ = reconcile({}, inventory, unavailable, {}, 0)
        self.assertEqual(len(calls), 80)
        self.assertEqual(len(pending), 140)
        reconcile({}, inventory, unavailable, pending, 1)
        self.assertGreater(len(set(calls)), 80)

    def test_outages_and_transition(self):
        from congress_release import run

        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            shutil.copyfile(M, base / M)
            old = record()
            atomic_write(
                base / V,
                {
                    "metadata": {"version": 2, "congress": 119, "session": 2},
                    "votes": [old],
                    "errors": [],
                },
            )
            for failed in ("H", "S"):
                c = 120
                # Controlled synthetic year and ID reset for a fresh term.
                calendar = dict(
                    number=c,
                    sessions=[
                        dict(chamber=x, number=1, startDate="2027-01-03")
                        for x in ("House", "Senate")
                    ],
                )

                def get(url, reader, key, *args):
                    if key == "sessions":
                        return calendar
                    if key == "cvc":
                        return None
                    if "-S-" in key:
                        return reader(
                            fixture(162, "S")
                            .replace(b"<congress>119", b"<congress>120")
                            .replace(b"<session>2", b"<session>1")
                            .replace(b"2026", b"2027")
                        )
                    return reader(
                        fixture(1, s=1)
                        .replace(b"<congress>119", b"<congress>120")
                        .replace(b"2025", b"2027")
                    )

                index = dict(
                    clerk=None if failed == "H" else [1],
                    api=None,
                    senate=None if failed == "S" else [162],
                )
                target = base / failed
                with patch("congress_release.fetch", side_effect=get), patch(
                    "congress_release.discover", return_value=index
                ), patch("congress_release.evidence", side_effect=ValueError):
                    manifest = run(
                        target,
                        now=datetime.fromisoformat("2027-01-03T17:00:00+00:00"),
                        source=base,
                    )
                self.assertIn("held", manifest["results"]["members"])
                self.assertEqual(manifest["results"]["derived"], "ValueError")
                data = unique(load(target / V)["votes"])
                self.assertEqual(old, data[old["id"]])
                self.assertIn("120-1-S-162" if failed == "H" else "120-1-H-1", data)
                self.assertEqual(len(data), 2)

    def test_failed_refresh_is_durable(self):
        old = record(162, "S")
        rows, retry, _ = reconcile(
            {old["id"]: old}, {"119-2-S-": [162]}, lambda k: None, {}, 1
        )
        self.assertEqual(retry[old["id"]]["state"], "renew validation")
        self.assertEqual(rows[old["id"]], old)
        self.assertFalse(
            reconcile(rows, {"119-2-S-": [162]}, lambda k: record(162, "S"), retry, 2)[
                1
            ]
        )
