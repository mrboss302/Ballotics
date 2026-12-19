# Congressional data qualification — current 119th Congress

**Status: QUALIFIED FOR CURRENT-CONGRESS RESEARCH; SOURCE REPLACEMENT CONDITIONAL.**

Research date: December 19, 2026. Owner narrowed the detailed qualification to the current 119th Congress. Both current sessions are complete through the latest official House vote on December 17 (roll 380). All four requested session inventories were independently verified. Detailed 118th jobs were previously launched and remain optional background research; their completion is not required for the current-Congress decision.

| Criterion | Result |
|---|---|
| Production infrastructure | Verified against GitHub blob hashes and retained snapshot, including 847 House total disparities, two recoverable Senate records, 729 historical references absent from current roster. |
| Authenticated API availability/schema | 34 of 35 initial probe routes returned 200; dedicated Senate 404, corroborated by extended probes. Recursive schemas and actual field spellings recorded. |
| Four-session House inventory and coverage | Exact parity with Clerk: 724 + 517 + 362 + 380 = 1,983. Zero source-only rolls. |
| Current detailed comparison | 742 votes, 320,774 ballot rows per source, all complete. Zero unresolved IDs, vote-position, member-presence, vote questions/types/results, timestamps, source URLs or chamber overall-total differences. |
| Metadata exceptions | Two amendment-context discrepancies and one confirmed incorrect party row (Kiley, roll 96, 119/2); representation differences retained. API member party rows contradict its own aggregate for that vote. |
| Senate integration | Verified XML recovery; no dedicated Senate API endpoint; structured House bill references and Senate nomination vote references in action text measured. |
| Identity | All six historical identities corroborated; LIS S419 official source history resolved; Kiley party-change inconsistency identified. |
| Screen and visualization data | Existing Apple/Android roster and GeoKit contracts reviewed; authenticated profiles, legislation, votes and limitations mapped. |
| 120th transition | Five constitutional boundary assertions and authenticated chamber-session metadata reviewed; production rollover defect documented. |
| Latency and reliability | Detailed run: 1,495 API calls (seven recovered timeouts), 817 Clerk calls, zero unrecovered errors; bounded live observation saw no new votes/updates, so first-publication delay and long-run correction frequency cannot be estimated. |
| Reproducibility | Six automated test methods pass; credential-free outputs, raw archives and artifact hashes preserved. |

## Current Congress decision

| Source role | Qualification |
|---|---|
| House XML | Retain as authoritative vote and affiliation evidence. Fix existing production total parser and recovery. |
| Congress.gov House index | Qualified as a primary discovery candidate for current Congress with independent Clerk reconciliation. Exact roll parity and 742/742 verified official source URLs. |
| Congress.gov House detail/member API | Qualified for secondary validation and enrichment, and a conditional fallback for complete, internally validated ballots/results. Current-session party metadata exception disqualifies unquestioned source substitution. |
| Senate XML | Retain as primary discovery and ballot authority. Authenticated dedicated Senate route probes returned 404. |
| Congress.gov legislation/member APIs | Qualified enrichment candidates; official summaries, titles, related measures, profile terms, historical people, actions and text links. Exact affiliation and district/seat intervals still require official chamber evidence. |
| Live publication latency | Pending future voting activity; no observed events in the bounded monitoring window. |

The research evaluates the current Congress and informs the 120th transition. It does not approve migration or changes to production. The next implementation milestone should repair House total selection using `totals-by-vote`, recover failed Senate votes and replace UTC year-parity rollover with effective session/term records. Then introduce independent publishable datasets and a shadow comparison between authoritative XML and the API, with historical identity and party validation and reviewed discrepancy handling before owner approval.

Research runs: [index/API run](https://github.com/mrboss302/Ballotics/actions/runs/50496214317), [all-session detailed comparison](https://github.com/mrboss302/Ballotics/actions/runs/50497011826), [extended endpoint/observation run](https://github.com/mrboss302/Ballotics/actions/runs/50497308797). Current two detail jobs completed successfully; raw captures are preserved locally under `captures/` and referenced by SHA-256 in `evidence/source-archive-manifest.json`. The current numerical qualification is in `evidence/current-congress-qualification-summary.json`. Production master scraper and workflow blobs remain identical to their audited values. Research jobs have read-only permissions and no publication step.
