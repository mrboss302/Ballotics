#!/usr/bin/env python3
"""Small historical coverage, relationship, and publication-observation study."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import time
from authenticated import Capture, dump, shape, benchmarks, clerk_index, CLERK

ROUTES={
    'house-107':'house-vote/107','house-108':'house-vote/108','house-110':'house-vote/110','house-117':'house-vote/117','house-120':'house-vote/120',
    'member-1':'member/congress/1','member-93':'member/congress/93','historic-district':'member/congress/118/CA/11',
    'mullin':'member/M001190','graham':'member/G000359','cherfilus':'member/C001127','gonzales':'member/G000594','scott':'member/S001157','swalwell':'member/S001193',
    'bill-93':'bill/93','bill-92':'bill/92','bill-1':'bill/1','bill-118-actions':'bill/118/hr/1/actions',
    'bill-118-titles':'bill/118/hr/1/titles','bill-118-committees':'bill/118/hr/1/committees',
    'amendment-93':'amendment/93','amendment-actions':'amendment/118/hamdt/1/actions','amendment-cosponsors':'amendment/118/hamdt/1/cosponsors','amendment-text':'amendment/118/hamdt/1/text','amendment-amendments':'amendment/118/hamdt/1/amendments',
    'committee-members':'committee/house/hsag00/members','committee-bills':'committee/house/hsag00/bills','committee-reports':'committee/house/hsag00/reports','committee-nominations':'committee/senate/ssju00/nominations',
    'meeting-detail':'committee-meeting/119/house/119553','nomination-detail':'nomination/119/858','nomination-actions':'nomination/119/858/actions','nomination-nominees':'nomination/119/858/nominees','treaty-detail':'treaty/119/2','treaty-actions':'treaty/119/2/actions',
    'senate-vote-congress':'senate-vote/119','senate-vote-session':'senate-vote/119/2','senate-vote-detail':'senate-vote/119/2/62',
}


def probe(capture,output):
    results={}
    for label,path in ROUTES.items():
        payload=capture.api(path,250 if label in ('bill-118-actions','nomination-actions','treaty-actions') else 2)
        event=capture.events[-1];pagination=(payload or {}).get('pagination',{})
        result={'route':path,'status':event.get('status'),'count':pagination.get('count'),'shape':shape(payload),'seconds':event['seconds']}
        if isinstance(payload,dict):
            member=payload.get('member')
            if isinstance(member,dict):
                result['verified_identity']={k:member.get(k) for k in ('bioguideId','directOrderName','currentMember','terms','partyHistory','leadership')}
            actions=payload.get('actions')
            if isinstance(actions,list):
                result['recorded_vote_references']=[{'date':x.get('actionDate'),'text':x.get('text'),'recordedVotes':x.get('recordedVotes')} for x in actions if x.get('recordedVotes')]
        results[label]=result
        dump(output/'extended-probes.json',results)
    print('EXTENDED_STATUS',json.dumps({k:{'status':v['status'],'count':v['count']} for k,v in results.items()}),flush=True)


def monitor(capture,output,polls,interval):
    observations=[]; clerk_prev=None;api_prev=None
    for index in range(polls):
        stamp=datetime.now(timezone.utc).isoformat();body=capture.get(CLERK+'Votes/MemberVotes?Page=1&CongressNum=119&Session=2nd');clerk_observed=datetime.now(timezone.utc).isoformat();payload=capture.api('house-vote/119/2',250)
        clerk_rolls={int(x) for x in re.findall(rb'aria-label="Roll number, (\d+)"',body or b'')}
        # API has no validated sort; retrieve count and all pages to identify newest roll independently.
        if payload and payload.get('pagination',{}).get('next'):
            api_items,ok,_=capture.list('house-vote/119/2','houseRollCallVotes')
        else:
            api_items=(payload or {}).get('houseRollCallVotes',[]);ok=payload is not None
        api_rolls={int(x['rollCallNumber']) for x in api_items}
        revisions={str(x['rollCallNumber']):x.get('updateDate') for x in api_items}
        item={'poll':index+1,'observed_at':stamp,'clerk_observed_at':clerk_observed,'api_observed_at':datetime.now(timezone.utc).isoformat(),'clerk_latest_roll':max(clerk_rolls) if clerk_rolls else None,'api_latest_roll':max(api_rolls) if api_rolls else None,'api_complete':ok,'new_clerk_rolls_since_previous':sorted(clerk_rolls-clerk_prev) if clerk_prev is not None and clerk_rolls else [],'new_api_rolls_since_previous':sorted(api_rolls-api_prev) if api_prev is not None and ok else [],'api_update_dates':revisions}
        observations.append(item); dump(output/'monitor.json',observations)
        if clerk_rolls:clerk_prev=clerk_rolls
        if ok:api_prev=api_rolls
        if index<polls-1:time.sleep(interval)
    print('MONITOR',json.dumps([{k:v for k,v in x.items() if k!='api_update_dates'} for x in observations]),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--polls',type=int,default=4);p.add_argument('--interval',type=int,default=60);args=p.parse_args();args.output.mkdir(parents=True,exist_ok=True);capture=Capture(args.output,0.5,100)
    try:probe(capture,args.output);monitor(capture,args.output,args.polls,args.interval)
    finally:benchmarks(capture,args.output)
