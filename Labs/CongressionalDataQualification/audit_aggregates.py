#!/usr/bin/env python3
"""Check source-reported House party/overall counts against each source's ballots."""
from collections import Counter,defaultdict
import argparse,json
from pathlib import Path
from detail_comparison import xml_vote, party_totals, position, norm, COUNTS

ALIASES={'r':'republican','d':'democratic','i':'independent','democrat':'democratic'}

def party(value):return ALIASES.get(norm(value),norm(value))

def differences(vote,source,metadata,rows):
    result=[];candidate=metadata.get('candidate_totals',{})
    if candidate:
        cast_counts=Counter(norm(r['vote']) for r in rows)
        for k in sorted(set(candidate)|set(cast_counts)):
            reported=candidate.get(k); actual=cast_counts[k]
            if (reported or 0)!=actual:result.append({'vote':vote,'source':source,'scope':'candidate','cast':k,'reported':reported,'ballots':actual})
        return result
    groups=defaultdict(Counter);overall=Counter()
    for row in rows:
        cast=position(row['vote']); groups[party(row['party'])][cast]+=1;overall[cast]+=1
    for p,counts in metadata['party_totals'].items():
        for k,v in counts.items():
            if v is not None and v!=groups[party(p)][k]:result.append({'vote':vote,'source':source,'scope':'party','party':party(p),'cast':k,'reported':v,'ballots':groups[party(p)][k]})
    for k,v in metadata['totals'].items():
        if v is not None and v!=overall[k]:result.append({'vote':vote,'source':source,'scope':'overall','cast':k,'reported':v,'ballots':overall[k]})
    return result


def audit(source):
    requests=[json.loads(line) for line in (source/'requests.jsonl').read_text().splitlines()]
    captures={e['url']:source/'raw'/f"{e['request_id']:06}.bin" for e in requests if e.get('status')==200}
    rows=[json.loads(line) for line in (source/'comparisons.jsonl').read_text().splitlines()]; result=[];complete=Counter()
    for row in rows:
        if not row['member_complete']:continue
        xml,xrows=xml_vote(captures[row['clerk_url']].read_bytes())
        detail=json.loads(captures[row['api_url']+'?format=json&limit=250&offset=0'].read_text())['houseRollCallVote']; api_rows=[]
        for url,path in captures.items():
            if url.startswith(row['api_url']+'/members?'):
                api_rows.extend(json.loads(path.read_text())['houseRollCallVoteMemberVotes']['results'])
        if len(api_rows)!=row['api_ballots']:continue
        members=[{'party':r.get('voteParty'),'vote':r.get('voteCast')} for r in api_rows]
        p=party_totals(detail); cand={norm(r.get('candidate')):r.get('total') for r in detail.get('votePartyTotal',[]) if r.get('candidate')}
        api={'party_totals':p,'totals':{k:sum(v[k] for v in p.values()) if p and all(v[k] is not None for v in p.values()) else None for k in COUNTS},'candidate_totals':cand}
        result.extend(differences(row['vote'],'clerk',xml,xrows));result.extend(differences(row['vote'],'api',api,members));complete['compared']+=1
    return {'compared':complete['compared'],'discrepancy_count':len(result),'affected_votes_by_source':{s:len({r['vote'] for r in result if r['source']==s}) for s in ('clerk','api')},'discrepancies':result}

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('source',type=Path);p.add_argument('output',type=Path);a=p.parse_args();r=audit(a.source);a.output.write_text(json.dumps(r,indent=2)+'\n');print({k:v for k,v in r.items() if k!='discrepancies'})
