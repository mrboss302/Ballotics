# Congressional data infrastructure audit — 2026-12-19

## Inventory and findings

Baseline `research/ballotics-geokit-0.5f`, commit `0684777`, remote `mrboss302/Ballotics` default branch `master`. GitHub contents were independently retrieved; scraper, member scraper and update workflow blob hashes match the laboratory baseline (`7c6c45bf7cc72023f8a156485be107fe92656230`, `c168623d47055b927285016286f2a7eb76a846ae`, `aad2a6012b75d2ceb78f445668e5c79decf2c51c`). Current remote workflow runs were not inspected.

| Component | Observed implementation | Assessment |
|---|---|---|
| House | `scraper.py:259–359`: Congress.gov list and Clerk XML detail via sourceDataURL | Existing hybrid dependency. Missing API entries cannot be discovered; missing API key yields no votes. |
| Senate | `scraper.py:363–445`: Senate index XML and individual XML; current CVC crosswalk | Independent authoritative source; historical join incomplete. |
| Members | `members_scraper.py`: House MemberData XML, Senate CVC/CFM; optional API historical leadership | Current roster with validation, duplicate and missing-ID checks, chamber thresholds, previous copies and atomic write. No complete dated history. |
| Leadership | Official chamber directory HTML, optional member-detail enrichment | Snapshot had 9 House and 18 Senate roles; API unused in snapshot and workflow supplies no member key. |
| Party/committees | Current roster party codes and House/Senate committee assignments | Vote-time affiliations and district not retained in ballot records. |
| Bills | Vote record contains document type/number and generated Congress.gov link; amendments and tie breaker fields | URL/title and official summary not independently validated; Senate nominations may have empty bill URL. |
| AI | `scraper.py:143`, enrichment pass (25 per run), optional OPENAI_API_KEY | Existing AI summaries include generic fallback text; official summary and provenance needed. |
| Publication | `.github/workflows/update.yml` 08:00 UTC daily/manual; Python 3.11; vote then member then git add/commit/push | Member failure prevents committing both files; vote publication coupled to roster. Historical logs unavailable. |
| Recovery | Requests retried three times; error records appended; high-water roll skip | Failed detail becomes zero totals and empty ballot record; subsequent runs skip it. Late omissions and corrections also skipped. |
| Data | `latest-votes.json`, `latest-members.json`, hashes in evidence | 606 votes exclusively 119/2 (327 House,279 Senate), 539 roster records as of Nov 22. No earlier sessions in snapshot. |

The House parser picks the first `yea-total`/`nay-total` element anywhere in XML, which may be a party subtotal. Snapshot reconciliation flags large discrepancies (see evidence); a public official XML probe confirmed the first-match defect for House roll 327. House list uses `question`, while documentation places `voteQuestion` at detail level. It also consumes `sourceDataURL` which must be independently verified. The Senate adapter falls back to raw LIS IDs with no namespace and both adapters discard party/state attributes.

`Ballotics-Data-0.5F/contracts/v1/congress.schema.json` describes Senate aggregate composition fixtures, not ballot data. `Ballotics-4.0/Alpha-0.3C` already has signed roster publication (`Tools/PublishCongress.py`, `PublishCongressMembers.py`, `Shared/Contracts/congress-roster-v1.schema.json`) and Android/iOS lifecycle tests, dated December 17 official roster XML, geographic compatibility and transition reports. Its existing audit records 538 occupied offices, 3 House voting vacancies and 6 nonvoting offices. The 2.3.1 legacy Swift parsers use inconsistent Senate BioGuide tag spellings and current-member joins. The Alpha 0.3C recovery report does not attribute the earlier outage to one specific failure without logs. Snapshot facts are reproducible with research.py.

Public verification establishes a concrete House parser error: 119/2 roll 327 reports 197 yeas and 21 absent in the snapshot, matching the first party subtotal, while the Clerk overall totals are 401 and 32. All 847 normalized total-field disparities occur in House records. Both zero Senate records independently re-fetched successfully with 100 member rows each. Prioritize correcting these defects in the subsequent implementation milestone.
