#!/usr/bin/env python3
"""Read-only qualification. Network results are written only to a research output directory."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

SESSIONS = [(118, 1), (118, 2), (119, 1), (119, 2)]
BIO = re.compile(r'[A-Z]\d{6}')


def congress_at(instant):
    local = instant.astimezone(ZoneInfo('America/New_York'))
    year = local.year
    start = year if year % 2 else year - 1
    if local < datetime(start, 1, 3, 12, tzinfo=local.tzinfo):
        start -= 2
    return 1 + (start - 1789) // 2


def write(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + '\n')


def snapshot(root, output):
    files = [root / name for name in ('latest-votes.json', 'latest-members.json')]
    votes, roster = (json.loads(p.read_text()) for p in files)
    members = roster['members']
    grouped = {}
    unresolved, mismatches = [], []
    for vote in votes['votes']:
        key = f"{vote['congress']}/{vote['session']}/{vote['chamber']}"
        group = grouped.setdefault(key, {'rolls': [], 'empty_ballots': 0, 'unmatched_ballots': 0})
        group['rolls'].append(vote['roll_call_number'])
        ballots = vote['member_votes']
        group['empty_ballots'] += not bool(ballots)
        group['unmatched_ballots'] += sum(b not in members for b in ballots)
        for b, position in ballots.items():
            if b not in members:
                unresolved.append({'vote': vote['id'], 'source_id': b, 'position': position, 'syntactic_bioguide': bool(BIO.fullmatch(b))})
        counts = Counter({'Yea': 0, 'Nay': 0})
        counts.update({'Aye': 'Yea', 'No': 'Nay'}.get(value, value) for value in ballots.values())
        for field, token in [('yeas','Yea'),('nays','Nay'),('present','Present'),('not_voting','Not Voting')]:
            if vote['totals'][field] != counts[token]:
                mismatches.append({'vote': vote['id'], 'field': field, 'reported': vote['totals'][field], 'ballots': counts[token]})
    for group in grouped.values():
        rolls = group.pop('rolls')
        group.update(count=len(rolls), max_roll=max(rolls), missing_numbers=sorted(set(range(1,max(rolls)+1))-set(rolls)), duplicate_rolls=len(rolls)-len(set(rolls)))
    write(output/'snapshot.json', {'files': {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}, 'vote_metadata': votes['metadata'], 'member_count': len(members), 'groups': grouped, 'recorded_error_count': len(votes['errors']), 'unmatched_ids': dict(Counter(x['source_id'] for x in unresolved)), 'total_field_discrepancies': len(mismatches)})
    write(output/'unresolved.json', unresolved)
    write(output/'snapshot-discrepancies.json', mismatches)


class Capture:
    def __init__(self, output, budget):
        self.output = output
        self.budget = budget
        self.events = []
        self.key = os.getenv('CONGRESS_API_KEY')
        (output/'raw').mkdir(exist_ok=True)

    def get(self, url, api=False):
        if len(self.events) >= self.budget:
            raise RuntimeError('request budget exhausted')
        if api and not self.key:
            raise RuntimeError('CONGRESS_API_KEY absent')
        headers = {'User-Agent': 'Ballotics qualification research'}
        if api:
            headers['X-Api-Key'] = self.key
        start = time.monotonic()
        event = {'url': url, 'retrieved_at': datetime.now(timezone.utc).isoformat()}
        try:
            with urlopen(Request(url, headers=headers), timeout=20) as response:
                data = response.read()
                event.update(status=response.status, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
                (self.output/'raw'/f"{len(self.events):06}.bin").write_bytes(data)
                return json.loads(data) if api else ET.fromstring(data)
        except HTTPError as exc:
            event['status'] = exc.code
            return None
        except (URLError, TimeoutError, ValueError, ET.ParseError) as exc:
            event['error_type'] = type(exc).__name__
            return None
        finally:
            event['seconds'] = round(time.monotonic()-start, 4)
            self.events.append(event)
            write(self.output/'requests.json', self.events)

    def pages(self, path, container):
        entries, offset = [], 0
        while True:
            payload = self.get('https://api.congress.gov/v3/'+path+'?'+urlencode({'format':'json','limit':250,'offset':offset}), True)
            if payload is None:
                return entries, False
            page = payload.get(container)
            if not isinstance(page, list):
                return entries, False
            entries.extend(page)
            if not payload.get('pagination', {}).get('next'):
                return entries, True
            if not page:
                return entries, False
            offset += len(page)


def compare_indexes(capture, output):
    results = []
    for congress, session in SESSIONS:
        year = 1789 + 2*(congress-1) + session-1
        # Clerk yearly index is XML; retain every raw response and require explicit index identity.
        clerk = capture.get(f'https://clerk.house.gov/evs/{year}/index.xml')
        rolls = set() if clerk is None else {int(e.text) for e in clerk.iter('rollcall-num') if e.text and e.text.isdigit()}
        if not rolls and clerk is not None:
            rolls = {int(match.group(1)) for e in clerk.iter() for value in e.attrib.values() for match in re.finditer(r'roll(\d+)\.xml',value)}
        api, complete = capture.pages(f'house-vote/{congress}/{session}', 'houseRollCallVotes')
        api_rolls = {int(v['rollCallNumber']) for v in api}
        valid = bool(rolls) and complete
        results.append({'congress':congress,'session':session,'clerk_count':len(rolls) if rolls else None,'api_count':len(api) if complete else None,'api_complete':complete,'comparison_valid':valid,'clerk_only':sorted(rolls-api_rolls) if valid else None,'api_only':sorted(api_rolls-rolls) if valid else None})
        write(output/'coverage.json',results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--live', action='store_true')
    parser.add_argument('--budget', type=int, default=30)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    snapshot(args.root, args.output)
    if args.live:
        compare_indexes(Capture(args.output,args.budget),args.output)
