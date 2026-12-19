"""Official inventories and bounded transport. Keys never enter URLs or diagnostics."""

import os, json, time, re, requests
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

EAST = ZoneInfo("America/New_York")
API = "https://api.congress.gov/v3/"
SEN = "https://www.senate.gov/legislative/LIS/"
CVC = "https://www.senate.gov/legislative/LIS_MEMBER/cvc_member_data.xml"


def term(now):
    if not now.tzinfo:
        raise ValueError("timezone required")
    year = now.astimezone(EAST).year
    start = year if year % 2 else year - 1
    if now < datetime(start, 1, 3, 12, tzinfo=EAST):
        start -= 2
    return (start - 1789) // 2 + 1


def sessions(meta, now):
    if meta["number"] != term(now):
        raise ValueError("term mismatch")
    day = now.astimezone(EAST).date().isoformat()
    return {
        x["chamber"][0]: x["number"]
        for x in sorted(meta["sessions"], key=lambda x: x["startDate"])
        if x["startDate"] <= day <= x.get("endDate", "9999")
    }


def require(ok, reason="invalid structure"):
    if not ok:
        raise ValueError(reason)


def fetch(url, read, ref, api=False):
    key = os.getenv("CONGRESS_API_KEY")
    if api and not key:
        return None
    for attempt in range(1, 4):
        event = dict(source=url.split("/")[2], record=ref, attempt=attempt)
        delay = 2 ** (attempt - 1)
        status = None
        try:
            r = requests.get(
                url,
                headers={"X-Api-Key": key} if api else {},
                timeout=20,
                allow_redirects=not api,
            )
            status = r.status_code
            if status in (429, 503) and "Retry-After" in r.headers:
                v = r.headers["Retry-After"]
                delay = max(
                    delay,
                    (
                        int(v)
                        if v.isdigit()
                        else parsedate_to_datetime(v).timestamp() - time.time()
                    ),
                )
            require(status == 200)
            out = read(r.content)
            print(json.dumps(dict(event, outcome="validated")), flush=True)
            return out
        except Exception as exc:
            retry = (
                attempt < 3
                and delay <= 60
                and (status in (None, 200, 408, 429) or status >= 500)
            )
            print(
                json.dumps(
                    dict(
                        event,
                        http=status,
                        reason=type(exc).__name__,
                        outcome="retry" if retry else "deferred",
                    )
                ),
                flush=True,
            )
            if not retry:
                return None
            time.sleep(delay)


def inventory(c, s, api):
    year = 1788 + 2 * (c - 1) + s
    rolls = set()
    expected = None
    for page in range(1, 501):
        if api:
            url = f"{API}house-vote/{c}/{s}?format=json&limit=250&offset={len(rolls)}"
        else:
            url = (
                f"https://clerk.house.gov/Votes/MemberVotes?Page={page}&CongressNum={c}&Session={s}"
                + ("st" if s == 1 else "nd")
            )

        def parse(data):
            if api:
                j = json.loads(data)
                rows = j["houseRollCallVotes"]
                count = int(j["pagination"]["count"])
                ids = {
                    int(x["rollCallNumber"])
                    for x in rows
                    if int(x["congress"]) == c and int(x["sessionNumber"]) == s
                }
                require(len(ids) == len(rows))
            else:
                m = re.search(
                    rb"([\d,]+)\s*-\s*([\d,]+)\s+of\s+([\d,]+)\s+Results", data
                )
                start, end, count = [int(x.replace(b",", b"")) for x in m.groups()]
                ids = set(
                    map(int, re.findall(rb'aria-label="Roll number, (\d+)"', data))
                )
                require(
                    ids
                    == set(
                        map(
                            int,
                            re.findall(rf'/Votes/{year}(\d+)(?:[?"])'.encode(), data),
                        )
                    )
                )
                require(start == len(rolls) + 1 and end == len(rolls) + len(ids))
            require(
                expected in (None, count)
                and not rolls & ids
                and len(rolls) + len(ids) <= count
                and (ids or count == 0)
            )
            return ids, count

        result = fetch(url, parse, f"{c}-{s}-page-{page}", api)
        if result is None:
            return None
        ids, expected = result
        rolls.update(ids)
        if len(rolls) == expected:
            return sorted(rolls)


def menu(c, s):
    def parse(data):
        root = ET.fromstring(data)
        require(
            int(root.findtext("congress")) == c and int(root.findtext("session")) == s
        )
        ids = [int(x.text) for x in root.findall("votes/vote/vote_number")]
        require(ids and len(ids) == len(set(ids)) == len(root.findall("votes/vote")))
        return sorted(ids)

    return fetch(f"{SEN}roll_call_lists/vote_menu_{c}_{s}.xml", parse, f"{c}-{s}-menu")


def url(c, s, h, n):
    if h == "H":
        return f"https://clerk.house.gov/evs/{1788+2*(c-1)+s}/roll{n:03}.xml"
    return f"{SEN}roll_call_votes/vote{c}{s}/vote_{c}_{s}_{n:05}.xml"


def discover(c, s):
    clerk = inventory(c, s, False)
    api = inventory(c, s, True)
    return dict(
        clerk=clerk,
        api=api,
        senate=menu(c, s),
        clerk_only=sorted(set(clerk) - set(api)) if None not in (clerk, api) else None,
        api_only=sorted(set(api) - set(clerk)) if None not in (clerk, api) else None,
    )


def capture(root):
    root.mkdir(parents=True, exist_ok=True)
    (root / "observation.json").write_text(
        json.dumps({"at": datetime.now(timezone.utc).isoformat()})
    )

    def xml(b):
        ET.fromstring(b)
        return b

    roster = fetch(CVC, xml, "cvc")
    if roster:
        (root / "cvc.xml").write_bytes(roster)
    corroborate(root)
    for s in (2, 1):
        inv = discover(119, s)
        previous = (
            json.loads((root / f"{s}.json").read_text())
            if (root / f"{s}.json").exists()
            else {}
        )
        if inv["senate"] is None:
            inv["senate"] = previous.get("senate")
            inv["senate_retained"] = True
        (root / f"{s}.json").write_text(json.dumps(inv))
        require(
            inv["api"] is not None
            and inv["clerk"] is not None
            and inv["senate"] is not None,
            "incomplete shadow inventory",
        )

        def download(item):
            h, n = item
            key = f"119-{s}-{h}-{n}"
            dest = root / (key + ".xml")
            if dest.exists() and n not in (
                162,
                163,
                327,
                max(inv["senate"] if h == "S" else inv["clerk"]),
            ):
                return
            body = fetch(url(119, s, h, n), xml, key)
            if body:
                dest.write_bytes(body)
            if h == "S":
                time.sleep(0.8 if body else 90)
                if not body:
                    body = fetch(url(119, s, h, n), xml, key)
                    if body:
                        dest.write_bytes(body)

        for n in sorted(inv["senate"], key=lambda n: (n not in (162, 163), -n)):
            download(("S", n))
        with ThreadPoolExecutor(3) as pool:
            list(
                pool.map(
                    download,
                    [("H", n) for n in sorted(set(inv["clerk"]) | set(inv["api"]))],
                )
            )


def corroborate(root):
    root.mkdir(parents=True, exist_ok=True)
    meta = fetch(
        API + "congress/current?format=json",
        lambda b: json.loads(b)["congress"],
        "sessions",
        True,
    )
    require(meta and meta["number"] == 119, "requires 119th Congress calendar")
    (root / "sessions.json").write_text(json.dumps(meta))
    history = {}
    member_ids = "G000585 H001104 C001078 G000551 G000578 G000590 G000596 L000578 S001207 T000489 W000823 A000383 G000359 S001157 C001127 G000594 S001193 M001190 R000595 V000137".split()
    for bio in member_ids:

        def member(b):
            m = json.loads(b)["member"]
            return {
                k: m.get(k)
                for k in (
                    "bioguideId",
                    "currentMember",
                    "directOrderName",
                    "terms",
                    "partyHistory",
                )
            }

        history[bio] = fetch(API + f"member/{bio}?format=json", member, bio, True)
    (root / "history.json").write_text(json.dumps(history))


if __name__ == "__main__":
    capture(Path("shadow/raw"))
