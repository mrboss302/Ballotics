#!/usr/bin/env python3
"""Classify raw discrepancies using independently captured evidence without modifying it."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
from detail_comparison import xml_vote, norm


def summarize(source):
    requests=[json.loads(line) for line in (source/'requests.jsonl').read_text().splitlines()]
    captures={e['url']:source/'raw'/f"{e['request_id']:06}.bin" for e in requests if e.get('status')==200}
    rows=[json.loads(line) for line in (source/'comparisons.jsonl').read_text().splitlines()]
    categories=Counter(); by_field=Counter(); votes=Counter(); material=[]; representations=[]; unresolved=[]
    for row in rows:
        diff=row['differences']; raw_by_field={d['field']:d for d in diff if d['field'].startswith('party_total.')}; vote_categories=set()
        for d in diff:
            field=d['field']; left=d['clerk']; right=d['api']; category='unexplained'
            if field in ('party_total.democrat','party_total.democratic'):
                a=raw_by_field.get('party_total.democrat',{}).get('api'); b=raw_by_field.get('party_total.democratic',{}).get('clerk')
                if a==b and a is not None:category='party_label_equivalent'
            elif field.startswith('candidate_total.') and (left,right)==(0,None):category='candidate_zero_omitted'
            elif field=='legislation' and norm(left) in ('quorum','adjourn','call of the house','call by states') and not right:category='nonlegislative_marker'
            elif field=='member_state' and left=='XX' and right in ('AS','DC','GU','MP','PR','VI'):category='clerk_territorial_placeholder_api_enrichment'
            elif field=='amendment_number':
                xml_path=captures.get(row['clerk_url']); api_path=captures.get(row['api_url']+'?format=json&limit=250&offset=0')
                if xml_path and api_path:
                    xml,_=xml_vote(xml_path.read_bytes()); api=json.loads(api_path.read_text())['houseRollCallVote']
                    if api.get('amendmentType')=='HAMDT' and bool(xml.get('amendment-author')) and norm(xml.get('amendment-author'))==norm(api.get('amendmentAuthor')) and '/house-amendment/' in (api.get('legislationUrl') or ''):
                        category='distinct_amendment_number_namespaces'
            categories[category]+=1;vote_categories.add(category)
            result={'vote':row['vote'],'category':category,**d}
            if category=='unexplained':material.append(result);by_field[field]+=1
            else:representations.append(result)
        votes.update(vote_categories)
        unresolved.extend({'vote':row['vote'],**d} for d in row['unresolved'])
    return {'source_summary':json.loads((source/'detail-summary.json').read_text()),'categories':dict(categories),'votes_by_category':dict(votes),'unexplained_fields':dict(by_field),'unexplained':material,'representation_differences':representations,'unresolved':unresolved}

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('source',type=Path);parser.add_argument('output',type=Path);args=parser.parse_args()
    result=summarize(args.source);args.output.write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:result[k] for k in ('categories','votes_by_category','unexplained_fields')},indent=2))
