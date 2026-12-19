# Congress Data 0.1A · 19 December 2026

**CONDITIONAL PASS — specific restrictions remain.** The 119th repair is reviewable. Deployment and automatic 120th roster activation remain on hold. The production job, schedule, endpoints and app are unchanged. Master was rechecked at `7329b3f91a23fb52d05503c89866179360219db7`.

## Reproducible evidence

Branch `research/congress-data-0.1a`. Executable revision [14fa1c0](https://github.com/mrboss302/Ballotics/commit/14fa1c0ca15bb3ef2c06d5bfbbc709d94e670c00) completed [read-only authenticated run 50504360385](https://github.com/mrboss302/Ballotics/actions/runs/50504360385). The final evidence commit changes documentation and receipts only. [Artifact 17316441664](https://github.com/mrboss302/Ballotics/actions/runs/50504360385/artifacts/17316441664) contains shadow/raw, request logs, tests, shadow/candidate, and the edition manifest. Retention is 60 days. The ZIP SHA-256 is `aa3f61ed16f76cb25e5262aa0be3ef48658ffb38dc322b294cb0804c79f2e896`.

Raw files were accumulated in [initial capture](https://github.com/mrboss302/Ballotics/actions/runs/50501811102), [paced resumption](https://github.com/mrboss302/Ballotics/actions/runs/50502360383) and a separate Senate roll 345 re-fetch. After the first capture a CVC fetch failed in run 50502079169. The capture now preserves the previous valid file. The final job refreshed both inventories, current session and member evidence, key XML details and the live roster. It replayed all records twice on frozen input. It used the repository secret through a request header. No push credentials were persisted.

| Gate | Finding |
|---|---|
| House totals and metadata | 742 XML details, 320,774 ballots, all 879 affected fields and 339 blank questions corrected. One secondary party discrepancy retained as a regression. |
| Senate | 987 XML details, 98,688 ordinary ballots, 200 recovered, four more questions and results restored. No incomplete rolls. |
| Joins | 20 former identities checked. Zero unresolved keys. G000578 is excluded from 119th service inference. |
| Coverage | 1,097 added, no missing rolls or changed retained positions. Zero deferred IDs. Source hashes and original URLs in candidate/votes.json. |
| Recovery and isolation | Failed-source, stale-head, interrupted-write, duplicate, retry, rate-limit and transition injections passed. No live competing pushes were attempted. |
| Repeat and rollback | Same snapshot produced identical candidate hashes. Runner commit and revert produced an empty tree diff. An independent local simulation restored the original file hashes. |
| Client contracts | v2 and v3 preserved. Both runs produced equal member maps and all 1,729 vote objects matched. Different collection timestamps change the envelopes. Native memory and live hosting still require smoke tests. |
| Transition | Boundary and lifecycle probes passed. Future service, leadership, chamber calendars and 120th geography need actual evidence. Member publication is held for the incoming term. |
| Archive | Edition d82d78522f4313ca68856758c79d2a4631a2f384f880267a123e4a509afb6d53 covers both observed session inventories. The manifest is content addressed and unsigned. Prior roster and leadership snapshots survive. Complete historical leadership intervals are unavailable. |
| Deployment | No merge or production write. Owner approval, coordinated bootstrap and client checks remain outstanding. |

A preliminary replay detected different inputs as XML files arrived. Freezing the capture before replay fixed the problem. [Runner checksums](evidence/manifest.json), [comparison](evidence/verification.json), [test log](evidence/tests.log), [workflow receipt](evidence/workflow.json) and [edition](evidence/edition.json) pin the result. Large vote and field ledgers remain in the artifact and offline edition. The two prior amendment-context differences and live latency remain open. No final 119th archive can be certified until the term closes. Follow the [deployment plan](DEPLOYMENT_PLAN.md) and [rollback plan](ROLLBACK_PLAN.md).
