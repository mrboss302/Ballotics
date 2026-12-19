#!/usr/bin/env python3
"""Compare independently discovered common House rolls, retaining discrepancies."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo
from authenticated import Capture, benchmarks, dump, clerk_index, CLERK

POSITIONS={'aye':'yea','yes':'yea','no':'nay','nay':'nay','yea':'yea'}
COUNTS={'yea':'yea-total','nay':'nay-total','present':'present-total','not voting':'not-voting-total'}
API_COUNTS={'yea':'yeaTotal','nay':'nayTotal','present':'presentTotal','not voting':'notVotingTotal'}


def norm(value):
    return ' '.join(str(value or '').split()).casefold()


def position(value):
    text=norm(value)
    return POSITIONS.get(text,text)


def number(value):
    try:return int(value)
    except (ValueError,TypeError):return None


def identity(value):
    return str(value or '').strip().upper()


def house_date(root):
    date=root.findtext('.//action-date');time=root.findtext('.//action-time')
    try:
        if time:
            return datetime.strptime(date+' '+time,'%d-%b-%Y %I:%M %p').replace(tzinfo=ZoneInfo('America/New_York')).isoformat()
        return datetime.strptime(date,'%d-%b-%Y').date().isoformat()
    except (TypeError,ValueError):return None


def xml_vote(body):
    root=ET.fromstring(body)
    meta=root.find('vote-metadata')
    values={tag:meta.findtext(tag) for tag in ('congress','session','rollcall-num','vote-question','vote-type','vote-result','legis-num','amendment-num','amendment-author','action-date','action-time','vote-desc')}
    values['date']=house_date(root)
    values['totals']={k:number(meta.findtext('.//totals-by-vote/'+tag)) for k,tag in COUNTS.items()}
    values['candidate_totals']={norm(x.findtext('candidate')):number(x.findtext('candidate-total')) for x in meta.findall('.//totals-by-candidate')}
    values['party_totals']={norm(x.findtext('party')):{k:number(x.findtext(tag)) for k,tag in COUNTS.items()} for x in meta.findall('.//totals-by-party')}
    ballots=[]
    for row in root.findall('.//recorded-vote'):
        member=row.find('legislator')
        if member is None:continue
        ballots.append({'id':identity(member.get('name-id')),'name':member.text,'party':member.get('party'),'state':member.get('state'),'vote':row.findtext('vote')})
    return values,ballots


def api_member_rows(capture,path):
    rows=[]; offset=0; expected=None
    while True:
        payload=capture.api(path,250,offset)
        if payload is None:return rows,False
        item=payload.get('houseRollCallVoteMemberVotes')
        if not isinstance(item,dict):return rows,False
        page=item.get('results')
        if isinstance(page,dict):page=page.get('item')
        if not isinstance(page,list):return rows,False
        rows.extend(page)
        pagination=payload.get('pagination',{})
        expected=pagination.get('count',expected)
        if not pagination.get('next'):
            # Nested result count can differ from outer item count; record actual shape for verification.
            return rows,expected in (None,1,'1',len(rows),str(len(rows)))
        if not page:return rows,False
        offset+=len(page)


def party_totals(detail):
    rows=detail.get('votePartyTotal')
    if isinstance(rows,dict):rows=rows.get('item')
    if not isinstance(rows,list):return {}
    result={}
    for row in rows:
        party=row.get('party',{})
        name=norm((party.get('name') or party.get('type')) if isinstance(party,dict) else party) or norm(row.get('voteParty'))
        name={'r':'republican','d':'democratic','i':'independent'}.get(name,name)
        if not name:continue
        result[name]={k:number(row.get(tag)) for k,tag in API_COUNTS.items()}
    return result


def compare(congress,session,roll,xml,xml_rows,api,api_rows,member_complete,xml_url):
    identity_key=f'{congress}-H-{session}-{roll}'
    diffs=[]
    def check(field,left,right,normalize=lambda x:x):
        if normalize(left)!=normalize(right):diffs.append({'field':field,'clerk':left,'api':right})
    check('congress',number(xml['congress']),number(api.get('congress')))
    check('session',number(re.match(r'\d+',xml['session']).group()) if xml['session'] else None,number(api.get('sessionNumber',api.get('sessioNumber'))))
    check('roll',number(xml['rollcall-num']),number(api.get('rollCallNumber')))
    check('question',xml['vote-question'],api.get('voteQuestion',api.get('question')),norm)
    check('type',xml['vote-type'],api.get('voteType'),norm)
    check('result',xml['vote-result'],api.get('result'),norm)
    check('legislation',xml['legis-num'],f"{api.get('legislationType','')} {api.get('legislationNumber','')}".strip(),lambda x:re.sub(r'[^a-z0-9]','',norm(x)))
    check('amendment_number',xml['amendment-num'],api.get('amendmentNumber'),norm)
    check('amendment_author',xml['amendment-author'],api.get('amendmentAuthor'),norm)
    def date_semantic(value):
        try:return datetime.fromisoformat(value).isoformat()
        except (TypeError,ValueError):return value
    check('start_date_time',xml['date'],api.get('startDate'),date_semantic)
    party=party_totals(api)
    if xml['candidate_totals']:
        candidates={norm(x.get('candidate')):number(x.get('total')) for x in api.get('votePartyTotal',[]) if x.get('candidate')}
        for name in sorted(set(xml['candidate_totals'])|set(candidates)):
            check('candidate_total.'+name,xml['candidate_totals'].get(name),candidates.get(name))
    elif party:
        overall={k:sum(v[k] for v in party.values()) if all(v[k] is not None for v in party.values()) else None for k in COUNTS}
        for k in COUNTS:check('total.'+k,xml['totals'][k],overall[k])
        for p in sorted(set(xml['party_totals'])|set(party)):
            check('party_total.'+p,xml['party_totals'].get(p),party.get(p))
    else:diffs.append({'field':'party_totals_missing','clerk':xml['party_totals'],'api':None})
    raw_api=[{'id':identity(x.get('bioguideId') or x.get('bioguideID')),'name':' '.join([str(x.get('firstName','')),str(x.get('lastName',''))]).strip(),'party':x.get('voteParty'),'state':x.get('voteState'),'vote':x.get('voteCast')} for x in api_rows]
    unresolved=[]
    def keyed(rows,source):
        result={}
        for item in rows:
            key=item['id']
            if not key or key in result:
                unresolved.append({'source':source,'row':item,'reason':'missing_id' if not key else 'duplicate_id'})
            else:result[key]=item
        return result
    xc=keyed(xml_rows,'clerk');ac=keyed(raw_api,'api')
    if member_complete:
        for key in sorted(xc.keys()|ac.keys()):
            if key not in xc or key not in ac:
                diffs.append({'field':'member_presence','member_id':key,'clerk':xc.get(key),'api':ac.get(key)})
                continue
            for field in ('vote','party','state'):
                left=xc[key][field];right=ac[key][field]
                value=position if field=='vote' else norm
                if value(left)!=value(right):diffs.append({'field':'member_'+field,'member_id':key,'clerk':left,'api':right})
    return {'vote':identity_key,'member_complete':member_complete,'clerk_ballots':len(xml_rows),'api_ballots':len(raw_api),'clerk_url':xml_url,'api_url':f'https://api.congress.gov/v3/house-vote/{congress}/{session}/{roll}','api_update_date':api.get('updateDate'),'source_data_url':api.get('sourceDataURL'),'differences':diffs,'unresolved':unresolved}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);parser.add_argument('--congress',type=int,required=True);parser.add_argument('--session',type=int,required=True);parser.add_argument('--delay',type=float,default=1.1);parser.add_argument('--budget',type=int,default=2600);parser.add_argument('--workers',type=int,default=6);args=parser.parse_args()
    c,s=args.congress,args.session; args.output.mkdir(parents=True,exist_ok=True);capture=Capture(args.output,args.delay,args.budget);errors=[];stats=Counter();fields=Counter()
    try:
        clerk,ck_ok,ck_count=clerk_index(capture,c,s)
        listed,api_ok,api_count=capture.list(f'house-vote/{c}/{s}','houseRollCallVotes')
        api_rolls={int(x['rollCallNumber']) for x in listed}; common=sorted(clerk&api_rolls)
        dump(args.output/'coverage.json',{'congress':c,'session':s,'clerk_complete':ck_ok,'api_complete':api_ok,'clerk_reported':ck_count,'api_reported':api_count,'clerk_only':sorted(clerk-api_rolls),'api_only':sorted(api_rolls-clerk),'common':common})
        if not (ck_ok and api_ok):raise RuntimeError('Incomplete source inventory')
        year=1789+2*(c-1)+s-1
        def process(roll):
            xml_url=CLERK+f'evs/{year}/roll{roll:03}.xml';path=f'house-vote/{c}/{s}/{roll}'
            body=capture.get(xml_url) if roll in clerk else None
            if body is None:
                return None,{'roll':roll,'reason':'clerk_fetch_missing'}
            try:xml,xml_rows=xml_vote(body)
            except (ET.ParseError,AttributeError,ValueError):return None,{'roll':roll,'reason':'clerk_xml_invalid'}
            if roll not in api_rolls:
                return None,{'roll':roll,'reason':'clerk_only','question':xml['vote-question'],'measure':xml['legis-num'],'type':xml['vote-type']}
            try:
                payload=capture.api(path)
                detail=(payload or {}).get('houseRollCallVote')
                if not isinstance(detail,dict):return None,{'roll':roll,'reason':'api_detail_missing'}
                members,complete=api_member_rows(capture,path+'/members')
                result=compare(c,s,roll,xml,xml_rows,detail,members,complete,xml_url)
                return result,None
            except RuntimeError:
                return None,{'roll':roll,'reason':'request_budget_exhausted'}
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures={pool.submit(process,roll):roll for roll in sorted(clerk|api_rolls)}
            for future in as_completed(futures):
                try:result,error=future.result()
                except (AttributeError,KeyError,TypeError,ValueError) as exc:
                    errors.append({'roll':futures[future],'reason':'comparison_schema_error','type':type(exc).__name__});continue
                if error:errors.append(error);continue
                stats['compared']+=1;stats['clerk_ballots']+=result['clerk_ballots'];stats['api_ballots']+=result['api_ballots'];stats['member_complete']+=result['member_complete']
                stats['votes_with_differences']+=bool(result['differences']);stats['unresolved']+=len(result['unresolved'])
                fields.update(d['field'] for d in result['differences'])
                with (args.output/'comparisons.jsonl').open('a') as f:f.write(json.dumps(result)+'\n')
                if stats['compared']%50==0:print('PROGRESS',c,s,stats['compared'],len(common),flush=True)
    finally:
        summary={'congress':c,'session':s,'counts':dict(stats),'differences_by_field':dict(fields),'errors':errors}
        dump(args.output/'detail-summary.json',summary);print('DETAIL_SUMMARY',json.dumps(summary),flush=True);benchmarks(capture,args.output)

if __name__=='__main__':main()
