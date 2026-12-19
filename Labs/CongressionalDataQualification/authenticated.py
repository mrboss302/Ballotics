#!/usr/bin/env python3
"""Credentialed, read-only API and official Clerk qualification.
Raw captures and reports are written to a user-provided research directory.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

API = 'https://api.congress.gov/v3/'
CLERK = 'https://clerk.house.gov/'
SESSIONS = ((118, 1), (118, 2), (119, 1), (119, 2))
PROBES = {
    'house-all':'house-vote', 'house-congress':'house-vote/118',
    'house-session':'house-vote/118/1', 'house-detail':'house-vote/118/1/20',
    'house-members':'house-vote/118/1/20/members', 'senate-vote':'senate-vote',
    'members':'member', 'member-detail':'member/P000197', 'member-congress':'member/congress/118',
    'member-state':'member/CA', 'member-district':'member/CA/11',
    'member-sponsored':'member/P000197/sponsored-legislation', 'member-cosponsored':'member/P000197/cosponsored-legislation',
    'bills':'bill', 'bill-detail':'bill/118/hr/1', 'bill-actions':'bill/118/hr/1/actions',
    'bill-summaries':'bill/118/hr/1/summaries', 'bill-text':'bill/118/hr/1/text',
    'bill-amendments':'bill/118/hr/1/amendments', 'bill-related':'bill/118/hr/1/relatedbills',
    'bill-subjects':'bill/118/hr/1/subjects', 'bill-cosponsors':'bill/118/hr/1/cosponsors',
    'amendments':'amendment', 'amendment-detail':'amendment/118/hamdt/1',
    'committee':'committee', 'committee-detail':'committee/house/hsag00',
    'committee-meeting':'committee-meeting', 'nomination':'nomination', 'treaty':'treaty',
    'record':'congressional-record', 'daily-record':'daily-congressional-record',
    'bound-record':'bound-congressional-record', 'congress':'congress',
    'congress-detail':'congress/118', 'congress-current':'congress/current',
}


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def now():
    return datetime.now(timezone.utc).isoformat()


def shape(value):
    if isinstance(value, dict):
        return {k:shape(v) for k,v in value.items()}
    if isinstance(value,list):
        return {'array_length':len(value),'sample_shape':shape(value[0]) if value else None}
    return type(value).__name__


class Capture:
    def __init__(self, output, delay, budget):
        self.output = output
        self.key = os.environ.get('CONGRESS_API_KEY')
        if not self.key:
            raise SystemExit('Required repository secret CONGRESS_API_KEY was not supplied')
        self.delay = delay
        self.budget = budget
        self.api_requests = 0
        self.events = []
        self.raw = output/'raw'
        self.raw.mkdir(parents=True,exist_ok=True)
        self.last_api = 0
        self.lock = threading.Lock()
        self.request_id = 0

    def get(self, url, api=False):
        for attempt in range(3):
            with self.lock:
                if api:
                    if self.api_requests >= self.budget:
                        raise RuntimeError('API request budget exhausted')
                    time.sleep(max(0,self.delay-(time.monotonic()-self.last_api)))
                    self.last_api = time.monotonic()
                    self.api_requests += 1
                request_id=self.request_id
                self.request_id+=1
            stamp=now(); start=time.monotonic()
            event={'request_id':request_id,'url':url,'retrieved_at':stamp,'attempt':attempt+1,'source':'api' if api else 'clerk'}
            status=None
            try:
                headers={'User-Agent':'Ballotics congressional qualification (read-only)'}
                if api:
                    headers['X-Api-Key']=self.key
                with urlopen(Request(url,headers=headers),timeout=30) as response:
                    status=response.status
                    body=response.read()
                    event.update(status=status,bytes=len(body),sha256=hashlib.sha256(body).hexdigest())
                    # The key is never in URLs or reports. Redact if a response happens to echo it.
                    sanitized=body.replace(self.key.encode(),b'[REDACTED]')
                    (self.raw/f'{request_id:06}.bin').write_bytes(sanitized)
                    result=json.loads(sanitized) if api else sanitized
                    return result
            except HTTPError as exc:
                status=exc.code; event['status']=status
                if status not in (429,500,502,503,504):
                    return None
                if status==429:
                    pause=exc.headers.get('Retry-After','60')
                    time.sleep(min(300,int(pause)) if pause.isdigit() else 60)
            except (URLError, TimeoutError, ValueError) as exc:
                event['error_type']=type(exc).__name__
            finally:
                event['seconds']=round(time.monotonic()-start,4)
                with self.lock:
                    self.events.append(event)
                    with (self.output/'requests.jsonl').open('a') as f:
                        f.write(json.dumps(event)+'\n')
            time.sleep(2**attempt)
        return None

    def api(self,path,limit=250,offset=0):
        return self.get(API+path+'?'+urlencode({'format':'json','limit':limit,'offset':offset}),True)

    def list(self,path,container):
        items=[]; offset=0; count=None
        while True:
            payload=self.api(path,250,offset)
            if payload is None or not isinstance(payload.get(container),list):
                return items,False,count
            page=payload[container]; items.extend(page)
            pagination=payload.get('pagination',{})
            count=pagination.get('count',count)
            if not pagination.get('next'):
                return items,count is None or len(items)==int(count),count
            if not page: return items,False,count
            offset+=len(page)


def clerk_index(capture,congress,session):
    year=1789+2*(congress-1)+session-1
    page=1; rolls=set(); expected=None
    while True:
        url=CLERK+'Votes/MemberVotes?'+urlencode({'Page':page,'CongressNum':congress,'Session':'1st' if session==1 else '2nd'})
        body=capture.get(url)
        if body is None:return rolls,False,expected
        match=re.search(rb'([\d,]+)\s*-\s*([\d,]+)\s+of\s+([\d,]+)\s+Results',body)
        if not match:return rolls,False,expected
        start,end,count=(int(v.replace(b',',b'')) for v in match.groups())
        if expected is None:expected=count
        if expected!=count or start!=len(rolls)+1:return rolls,False,expected
        page_rolls={int(x) for x in re.findall(rb'aria-label="Roll number, (\d+)"',body)}
        links={int(x) for x in re.findall(fr'/Votes/{year}(\d+)(?:[?\"])'.encode(),body)}
        if not page_rolls or links!=page_rolls or len(page_rolls)!=end-start+1 or rolls & page_rolls:return rolls,False,expected
        rolls.update(page_rolls)
        if end==expected:return rolls,len(rolls)==expected,expected
        page+=1


def run_indexes(capture,output):
    results=[]
    for congress,session in SESSIONS:
        clerk,clerk_ok,clerk_total=clerk_index(capture,congress,session)
        items,api_ok,api_total=capture.list(f'house-vote/{congress}/{session}','houseRollCallVotes')
        api={int(item['rollCallNumber']) for item in items if 'rollCallNumber' in item}
        valid=clerk_ok and api_ok and len(api)==len(items)
        result={'congress':congress,'session':session,'clerk_count':len(clerk),'clerk_reported':clerk_total,'clerk_complete':clerk_ok,'api_count':len(api),'api_reported':api_total,'api_complete':api_ok,'valid':valid,'clerk_only':sorted(clerk-api) if valid else None,'api_only':sorted(api-clerk) if valid else None,'common':sorted(clerk&api),'clerk_rolls':sorted(clerk),'api_rolls':sorted(api)}
        results.append(result); dump(output/'coverage.json',results)
        print('COVERAGE',json.dumps({k:v for k,v in result.items() if k not in ('common','clerk_rolls','api_rolls')}),flush=True)
    return results


def run_probes(capture,output):
    results={}
    for label,path in PROBES.items():
        payload=capture.api(path,2)
        event=capture.events[-1]
        results[label]={'route':path,'status':event.get('status'),'shape':shape(payload),'pagination':{k:v for k,v in (payload or {}).get('pagination',{}).items() if k in ('count',)},'elapsed':event['seconds'],'bytes':event.get('bytes')}
    dump(output/'schema-inventory.json',results)
    print('PROBE_STATUS',json.dumps({k:{'status':v['status'],'count':v['pagination'].get('count')} for k,v in results.items()}),flush=True)


def benchmarks(capture,output):
    results={}
    for source in ('api','clerk'):
        rows=[e for e in capture.events if e['source']==source]; ok=[e for e in rows if e.get('status')==200]
        times=sorted(e['seconds'] for e in ok)
        results[source]={'requests':len(rows),'statuses':dict(Counter(str(e.get('status',e.get('error_type'))) for e in rows)),'successful_bytes':sum(e.get('bytes',0) for e in ok),'median_seconds':statistics.median(times) if times else None,'p95_seconds':times[math.ceil(len(times)*.95)-1] if times else None}
    dump(output/'benchmarks.json',results);print('BENCHMARKS',json.dumps(results),flush=True)


def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--output',type=Path,required=True);parser.add_argument('--delay',type=float,default=1.2);parser.add_argument('--budget',type=int,default=3500)
    args=parser.parse_args();args.output.mkdir(parents=True,exist_ok=True)
    capture=Capture(args.output,args.delay,args.budget)
    try:
        run_probes(capture,args.output)
        run_indexes(capture,args.output)
    finally:benchmarks(capture,args.output)

if __name__=='__main__':main()
