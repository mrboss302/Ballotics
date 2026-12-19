# Congress Data 0.1A · implementation summary

**CONDITIONAL PASS.** The 119th Congress repair passed the authenticated shadow run. Production remains at the audited snapshot. Do not merge the code alone. The existing scheduled job expects in-place changes, while the repaired entry point writes only to staging.

| Failure | Cause and correction |
|---|---|
| 879 totals on 339 House votes | First-match XML lookups returned party counts. The new parser validates chamber, party and candidate structures against ballots. |
| 339 House and four Senate blank questions | Index metadata was incomplete. Detail XML supplies questions and results separately from titles. |
| Two empty Senate rolls | Failed parsing produced zero records with persistent IDs. Both are restored, with 200 ballots. Failed refreshes retain valid prior versions. |
| Missing and delayed votes | A high-water mark skipped gaps. Complete inventories, a persisted retry file, bounded rolling rechecks and full bootstrap replay replace that skip. |
| 941 unjoined references | A current roster omitted former members. The candidate retains source keys and dated affiliations, with one service exclusion. |
| Nightly publication stalled | Blank Clerk vacancy rows blocked a shared push. The corrected vacancy rule and independent staging isolate failures. |
| Premature rollover | Both scrapers used UTC year. The shared term resolver uses Eastern noon and separate session metadata. |

Both observed sessions are represented by 1,729 rolls and 419,462 ballots. The candidate passed 32 tests, an independent XML comparison, an identical replay, simulated publication and restoration. All retained IDs, positions and summary strings survived. The expanded vote payload is 26,375,445 bytes. See [qualification](QUALIFICATION.md), [deployment](DEPLOYMENT_PLAN.md) and [rollback](ROLLBACK_PLAN.md).

Priorities for 0.1B are service and party intervals, including interruptions, verified leadership and seat changes, an immutable signed history with permanent source retention, per-session distribution for constrained clients, and explicit provenance for amendments and unresolved joins. Continue latency monitoring during live voting.
