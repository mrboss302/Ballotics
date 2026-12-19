from pathlib import Path
import hashlib,json,sys,collections
a=Path(sys.argv[1])
read=lambda name:json.loads((a/name).read_bytes())
sha=lambda path:hashlib.sha256(path.read_bytes()).hexdigest()
files=read('edition.json')['files']
assert sha(a/'edition.json')==a.name and len(files)==18 and all(sha(a/k)==v for k,v in files.items())
for k in ['votes','members']:assert sha(Path('latest-'+k+'.json'))==files['prior-'+k+'.json']
v=read('latest-votes.json')['votes']
ids={x['id']:x for x in v}
assert len(ids)==len(v)==1729 and {x['session'] for x in v}=={1,2}
assert all(x['question'] and x['member_votes'] and x['source_url'].startswith('https://') and len(x['source_sha256'])==64 for x in v)
assert len(read('fields.json'))==885 and len(read('votes.json'))==1729 and len(read('recovery.json')['added'])==1097
assert all(ids[x['id']]['bill']['ai_summary']==x['bill']['ai_summary'] for x in read('prior-votes.json')['votes'])
for k,y,n,no,count in [('H-327',401,0,32,433),('S-162',51,48,1,100),('S-163',52,47,1,100)]:
 x=ids['119-2-'+k]
 assert [x['totals'][i] for i in ('yeas','nays','not_voting')]==[y,n,no] and len(x['member_votes'])==count
assert ids['119-2-H-327']['party_totals']['Republican']['yeas']==197
x=ids['119-2-H-96']
assert x['ballot_evidence']['K000401'][1]=='I' and x['member_votes']['K000401']=='Yea'
assert not read('unresolved.json') and not read('congress-retry.json')
print(json.dumps(dict(edition=a.name,files=files,votes=len(v),ballots=sum(len(x['member_votes']) for x in v),workflows={p.name:sha(p) for p in Path('.github/workflows').glob('*.yml')}),indent=2))
