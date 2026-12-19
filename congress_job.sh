#!/bin/bash
# Shared by the reviewed production workflow and disposable origin rehearsal.
set -euo pipefail
case "$1" in
 bootstrap)
   test ! -e congress-retry.json
   test ! -e shadow/candidate
   python scraper.py --replay --captured-members
   python verify_congress.py
   python archive_congress.py
   python - <<'PY'
from pathlib import Path
from congress_release import load,require,digest,M,V
p=Path("shadow/candidate")
pin=load("congress-bootstrap.json")
m=load(p/"manifest.json")
require(m["candidate"]==pin["candidate"] and m["baseline"]==pin["baseline"],"unreviewed inputs")
require(not load(p/"unresolved.json") and not load(p/"congress-retry.json"),"incomplete bootstrap")
require(load(p/"repeat.json")["identical"])
for s in (1,2):
    inv=load(p/f"inventory-{s}.json")
    require(inv["clerk"] and inv["clerk"]==inv["api"] and inv["senate"] and not inv.get("senate_retained"))
    for h in "HS":require(not load(p/"verification.json")[f"119-{s}-{h}"]["missing"])
edition=Path("editions/119")/pin["edition"]/"edition.json"
require(digest(edition)==pin["edition"],"archive mismatch")
PY
   ;;
 nightly)
   test -f congress-retry.json || { echo 'First complete the reviewed bootstrap.'; exit 1; }
   test ! -e shadow/candidate
   python scraper.py
   ;;
 publish)
   python congress_publish.py "$GITHUB_SHA"
   if git diff --cached --quiet; then echo 'No data change'; exit 0; fi
   git config user.email action@github.com
   git config user.name 'GitHub Action'
   git commit -m 'Publish validated congressional revisions'
   test "$(git ls-remote origin refs/heads/master | cut -f1)" = "$GITHUB_SHA"
   git push origin HEAD:refs/heads/master
   ;;
 health)
   python - <<'PY'
from congress_release import load
r=load("shadow/candidate/manifest.json")["results"]
failed=[k for k,v in r.items() if v=="inventory unavailable" or isinstance(v,dict) and (v.get("failed") or v.get("retained_outside_index") or None in v.values())]
if failed or r["votes"]!="validated" or r["members"] not in ("captured","validated") or "derived" in r or load("congress-retry.json") or load("shadow/candidate/unresolved.json"):
    raise SystemExit(f"Degraded release. Review source outcomes and deferred records {failed}")
PY
   ;;
 *) exit 2 ;;
esac
