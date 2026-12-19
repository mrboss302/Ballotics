"""Bounded Congress.gov evidence. No credentials in paths or artifacts."""
import os, time, requests, json, hashlib, datetime, pathlib, concurrent.futures
routes=['bill/119/hr/4464','bill/119/hr/1','bill/118/hr/1','amendment/118/hamdt/1','nomination/119/858','nomination/119/1505-3','treaty/119/2','treaty/118/1','congressional-record','daily-congressional-record/119/1','bound-congressional-record/2023','house-vote/118/1/2']
for n in [40,175]:
    routes.extend([f'amendment/119/hamdt/{n}',f'amendment/119/hamdt/{n}/actions'])
for s,n in [(1,187),(2,122)]:
    routes.extend(f'house-vote/119/{s}/{r}' for r in [n,n+1])
for b in ['119/hr/4464','119/hr/1','118/hr/1']:
    routes.extend('bill/'+b+'/'+k for k in ['actions','summaries','titles','cosponsors','relatedbills','text','amendments'])
routes += ['member/'+k for k in 'K000401 M001190 G000578 S001157 G000359 V000137 K000377 S001214 J000299 M001198'.split()]
routes += ['nomination/119/858/actions','treaty/119/2/actions','nomination/118/1','daily-congressional-record','bill/119/hres/566/actions','bill/119/hres/1175/actions']
def collect(route):
    key=os.environ['CONGRESS_API_KEY']
    url='https://api.congress.gov/v3/'+route+('&' if '?' in route else '?')+'format=json&limit=250'
    code=0
    for i in range(3):
        try:
            r=requests.get(url,headers={'X-Api-Key':key},allow_redirects=False,timeout=40)
            code=r.status_code
            if code==200:
                obj=r.json()
                if key.encode() in r.content: raise SystemExit('unsafe payload')
                h=hashlib.sha256(r.content).hexdigest()
                (root/h).write_bytes(r.content)
                return dict(url=url,status=code,sha256=h,at=datetime.datetime.now(datetime.timezone.utc).isoformat(),keys=sorted(obj),attempts=i+1)
            if code not in (429,500,502,503,504): break
        except (ValueError,requests.RequestException): pass
        time.sleep(2**(i+1))
    return dict(url=url,status=code,attempts=i+1)
if __name__=='__main__':
    import sys
    if '--supplement' in sys.argv:
        routes=['daily-congressional-record/172/193','daily-congressional-record/172/193/articles','bound-congressional-record/168','nomination/119/1505-3/actions','bill/119/hr/1/amendments?offset=250','member/F000484','member/J000312','member/T000250','member/M000355','member/H001098','bill/119/hr/4464/committees','amendment/119/samdt/5740','bill/119/hr/1/committees','bill/118/hr/1/committees']
    root=pathlib.Path('capture');root.mkdir()
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        index=dict(zip(routes,pool.map(collect,routes)))
    (root/'index.json').write_text(json.dumps(index,indent=2))
    print('routes',len(index),'captured',sum('sha256' in x for x in index.values()))
