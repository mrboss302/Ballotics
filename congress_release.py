"""Stage a v2 release. Git is the transaction boundary across files."""

import json, shutil, tempfile, sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import xml.etree.ElementTree as ET

from congress_sources import API, CVC, discover, fetch, term, sessions, require, url
from congress_xml import FIX, parse, ballot_counts
from members_scraper import atomic_write, build_member_database, validate_members

V = "latest-votes.json"
M = "latest-members.json"
STATE = "congress-retry.json"


def load(file):
    return json.loads(Path(file).read_bytes())


def digest(file):
    return sha256(Path(file).read_bytes()).hexdigest()


def mapping(rosters, cvc):
    ids = defaultdict(set)
    for roster in rosters:
        for bio, member in roster.items():
            lis = member.get("senate_data", {}).get("lis_member_id")
            if lis:
                ids[lis].add(bio)
    if cvc is not None:
        for x in cvc.findall("senator"):
            if x.get("lis_member_id") and x.findtext("bioguideId"):
                ids[x.get("lis_member_id")].add(x.findtext("bioguideId").strip())
    return ids


def unique(rows):
    indexed = {v["id"]: v for v in rows}
    require(len(indexed) == len(rows), "duplicate roll")
    return indexed


def valid(v):
    try:
        return (
            bool(
                v["member_votes"]
                and v["question"]
                and v["result"]
                and len(v["source_sha256"]) == 64
            )
            and v["id"]
            == f"{v['congress']}-{v['session']}-{v['chamber'][0]}-{v['roll_call_number']}"
            and all(type(n) is int and n >= 0 for n in v["totals"].values())
            and all(
                isinstance(v[field], str)
                for field in (
                    "date",
                    "question",
                    "result",
                    "required_votes",
                    "vote_description",
                    "vote_type",
                    "source_url",
                )
            )
            and all(
                isinstance(v[key], dict)
                for key in (
                    "amendment",
                    "bill",
                    "tie_breaker",
                    "member_votes",
                    "ballot_evidence",
                )
            )
            and v["totals"]
            == ballot_counts(v["member_votes"].values(), v["candidate_totals"])
            and (
                v["official_totals"] == v["totals"] or v["candidate_totals"] is not None
            )
            and len(v["ballot_evidence"]) == len(v["member_votes"])
            and {x[0] for x in v["ballot_evidence"].values()} == set(v["member_votes"])
        )
    except (KeyError, TypeError, ValueError):
        return False


def reconcile(old, inventory, get, prior, day, full=False):
    rows = old.copy()
    retry = prior.copy()
    outcomes = {}
    for prefix, rolls in inventory.items():
        if rolls is None:
            outcomes[prefix] = "inventory unavailable"
            continue
        ids = {prefix + str(n) for n in rolls}
        absent = sorted(k for k in old if k.startswith(prefix) and k not in ids)
        changed = 0
        failures = []
        # Limit detail traffic without allowing a failing high roll to starve older gaps.
        budget = len(rolls) if full else 80
        pending = sorted(n for n in rolls if (prefix + str(n)) in retry)
        if pending:
            start = (day * 37) % len(pending)
            pending = pending[start:] + pending[:start]
        for n in dict.fromkeys(pending + sorted(rolls, reverse=True)):
            k = prefix + str(n)
            previous = old.get(k)
            if (
                not full
                and k not in retry
                and valid(previous)
                and n < max(rolls) - 4
                and n % 28 != day % 28
            ):
                continue
            if budget <= 0:
                retry.setdefault(
                    k,
                    dict(
                        state="renew validation" if valid(previous) else "discovered",
                        failure="budget",
                    ),
                )
                continue
            budget -= 1
            try:
                v = get(k)
                require(valid(v) and v["id"] == k, "incomplete")
                v["source_title"] = v["vote_description"]
                if (
                    previous
                    and previous["vote_description"]
                    and previous["vote_description"].startswith(v["vote_description"])
                    and v["vote_description"]
                ):
                    v["vote_description"] = previous["vote_description"]
                if (
                    previous
                    and previous["bill"]["ai_summary"]
                    and (
                        previous["vote_description"] == v["vote_description"]
                        or (
                            v["bill"]["number"]
                            and all(
                                previous["bill"][field] == v["bill"][field]
                                for field in ("type", "number")
                            )
                            and previous["question"] == v["question"]
                        )
                    )
                ):
                    v["bill"]["ai_summary"] = previous["bill"]["ai_summary"]
                rows[k] = v
                changed += int(previous != v)
                retry.pop(k, None)
            except Exception as e:
                retry[k] = dict(
                    state=(
                        "renew validation"
                        if valid(previous)
                        else "incomplete" if previous else "discovered"
                    ),
                    failure=type(e).__name__,
                )
                failures.append(k)
        outcomes[prefix] = dict(
            changed=changed, failed=failures, retained_outside_index=absent
        )
    return rows, retry, outcomes


def inventory_keys(c, s, inv, chambers):
    result = {}
    if "H" in chambers:
        result[f"{c}-{s}-H-"] = (
            sorted(set(inv["clerk"] or []) | set(inv["api"] or []))
            if inv["clerk"] is not None or inv["api"] is not None
            else None
        )
    if "S" in chambers:
        result[f"{c}-{s}-S-"] = inv["senate"]
    return result


def evidence(out, old, rows, retry, results):
    ledger = []
    fields = []
    pending = Counter()
    counts = Counter()
    for k, v in sorted(rows.items()):
        if not valid(v):
            continue
        prior = old.get(k)
        before = prior["totals"] if prior else {}
        for raw, (bio, party, state, status) in v["ballot_evidence"].items():
            counts[status] += 1
            if status not in ("current", "former"):
                pending[(raw, bio, status)] += 1
        changes = []
        if prior:
            for field, num in v["totals"].items():
                if before[field] != num:
                    changes.append(field)
                    fields.append(
                        dict(id=k, field=field, before=before[field], after=num)
                    )
        reason = (
            "inventory backfill"
            if not prior
            else (
                "empty recovery"
                if not prior["member_votes"]
                else "party subtotal" if changes else "source revalidation"
            )
        )
        ledger.append(
            dict(
                id=k,
                reason=reason,
                before=before,
                after=v["totals"],
                ballots=ballot_counts(
                    v["member_votes"].values(), v["candidate_totals"]
                ),
                official=v["official_totals"],
                candidate=v["candidate_totals"],
                original_url=prior and prior["source_url"],
                source=v["source_url"],
                sha256=v["source_sha256"],
                old_question=prior and prior["question"],
                question=v["question"],
                supersedes=prior and prior.get("source_sha256"),
            )
        )
    for name, data in [
        ("votes", ledger),
        ("fields", fields),
        (
            "unresolved",
            [
                dict(raw=r, bio=b, status=s, count=n)
                for (r, b, s), n in sorted(pending.items())
            ],
        ),
        (
            "recovery",
            dict(
                added=sorted(rows.keys() - old.keys()),
                recovered=[
                    k
                    for k, v in old.items()
                    if not v["member_votes"] and valid(rows[k])
                ],
                retry=retry,
            ),
        ),
        (
            "outcomes",
            dict(results=results, joins=counts, validated=len(ledger), total=len(rows)),
        ),
    ]:
        atomic_write(out / (name + ".json"), data)


def member_stage(out, c):
    dest = out / M
    if not dest.exists():
        shutil.copyfile(M, dest)
    if c != 119:
        return "held for verified service and leadership"
    try:
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / M
            shutil.copyfile(dest, p)
            if not build_member_database(str(p), api_key=""):
                return "retained"
            data = load(p)
            require(not validate_members(data["members"])["error_count"])
            for x in data["members"].values():
                if x["chamber"] == "House":
                    require(
                        x["house_data"]["sworn_date"]
                        and x["house_data"]["sworn_date"]
                        <= datetime.now(timezone.utc).strftime("%Y%m%d")
                    )
            if digest(dest) != digest(p):
                atomic_write(dest, data)
            return "validated"
    except Exception as e:
        return "retained " + type(e).__name__


def run(out, raw=None, refresh=True, now=None, source=Path(".")):
    out.mkdir(exist_ok=True, parents=True)
    now = now or datetime.now(timezone.utc)
    c = term(now)
    base = load(source / V)
    old = unique(base["votes"])
    results = {}
    if refresh:
        results["members"] = member_stage(out, c)
    else:
        if not (out / M).exists():
            shutil.copyfile(M, out / M)
        results["members"] = "captured"
    roster = load(out / M)["members"]
    if raw:
        cvc = ET.parse(raw / "cvc.xml").getroot()
        meta = load(raw / "sessions.json")
    else:
        cvc = fetch(CVC, ET.fromstring, "cvc")
        meta = fetch(
            API + "congress/current?format=json",
            lambda b: json.loads(b)["congress"],
            "sessions",
            True,
        )
    ids = mapping([load(M)["members"], roster], cvc)
    if (
        not isinstance(meta, dict)
        or meta.get("number") != c
        or not meta.get("sessions")
    ):
        meta = load(FIX / "authenticated-current-congress.json")["congress"]
    active = sessions(meta, now) if meta["number"] == c else {}
    inventories = {}
    prior = load(source / STATE) if (source / STATE).exists() else {}
    selected = set(active.values())
    if not raw and active:
        selected.update(int(k.split("-")[1]) for k in prior if k.startswith(f"{c}-"))
        if now.day == 1:
            selected.update(v["session"] for v in old.values() if v["congress"] == c)
    for s in ([1, 2] if raw else sorted(selected)):
        inv = load(raw / f"{s}.json") if raw else discover(c, s)
        results[f"sources-{s}"] = {
            name: len(inv[name]) if inv[name] is not None else None
            for name in ("clerk", "api", "senate")
        }
        atomic_write(out / f"inventory-{s}.json", inv)
        inventories.update(
            inventory_keys(
                c,
                s,
                inv,
                (
                    "HS"
                    if raw or s not in active.values()
                    else [h for h, num in active.items() if num == s]
                ),
            )
        )

    def get(k):
        def decode(b):
            v = parse(b, k, ids, roster)
            if not raw:
                path = out / "xml" / v["source_sha256"]
                path.parent.mkdir(exist_ok=True)
                path.write_bytes(b)
            return v

        if raw:
            return decode((raw / (k + ".xml")).read_bytes())
        a, b, h, d = k.split("-")
        return fetch(url(int(a), int(b), h, int(d)), decode, k)

    rows, retry, status = reconcile(
        old, inventories, get, prior, now.toordinal(), bool(raw)
    )
    results.update(status)
    for prefix, rolls in inventories.items():
        if rolls is None:
            continue
        for n in rolls:
            k = prefix + str(n)
            if k not in rows and k not in retry:
                retry[k] = {"state": "discovered"}

    atomic_write(out / STATE, retry)
    # Initial migration must never carry forward known malformed records.
    ready = all(valid(v) for v in rows.values()) and bool(active)
    # Retain legacy session metadata while chambers disagree. Every roll has its own session.
    legacy = (
        next(iter(active.values()))
        if len(set(active.values())) == 1
        else base["metadata"]["session"]
    )
    if ready:
        if rows != old:
            base["metadata"].update(
                congress=c,
                session=legacy,
                chamber_sessions=active,
                generated_at=now.isoformat().replace("+00:00", "Z"),
            )
            base["votes"] = sorted(
                rows.values(), key=lambda x: (x["date"], x["id"]), reverse=True
            )
            base["errors"] = [e for e in base["errors"] if e.get("item_id") not in rows]
            atomic_write(out / V, base)
        else:
            shutil.copyfile(source / V, out / V)
        require(unique(load(out / V)["votes"]) == rows)
    results["votes"] = "validated" if ready else "held"
    try:
        evidence(out, old, rows, retry, results)
    except Exception as e:
        results["derived"] = type(e).__name__
    manifest = dict(
        baseline={f: digest(source / f) for f in (M, V)},
        candidate={
            f: digest(out / f)
            for f in (M, V, STATE)
            if (out / f).exists() and (f != V or ready)
        },
        results=results,
    )
    atomic_write(out / "manifest.json", manifest)
    return manifest


def main():
    out = Path("shadow/candidate")
    raw = Path("shadow/raw") if "--replay" in sys.argv else None
    with tempfile.TemporaryDirectory() as snapshot:
        if raw:
            raw = shutil.copytree(raw, Path(snapshot) / "raw")
        stage(out, raw)


def stage(out, raw):
    now = datetime.now(timezone.utc)
    if raw:
        # Replays stay anchored to the observation even after the next term begins.
        now = datetime.fromisoformat(
            load(raw / "observation.json")["at"].replace("Z", "+00:00")
        )
    reuse = "--captured-members" in sys.argv
    if reuse:
        require(raw and (raw / M).is_file(), "missing captured members")
        out.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(raw / M, out / M)
        require(not validate_members(load(out / M)["members"])["error_count"])
    manifest = run(out, raw, refresh=not reuse, now=now)
    if raw:
        require(V in manifest["candidate"], "initial repair incomplete")
        second = Path("shadow/repeated")
        second.mkdir(exist_ok=True)
        shutil.copyfile(out / M, second / M)
        repeat = run(second, raw, False, now=now, source=out)
        require(
            repeat["candidate"] == manifest["candidate"], "non-idempotent candidate"
        )
        atomic_write(
            out / "repeat.json", dict(identical=True, checksums=repeat["candidate"])
        )
    print(json.dumps(manifest["results"])[:700])
