# Congress.gov capability matrix

Documentation reviewed December 19, 2026. V3 uses API keys, JSON/XML, shared limit 5,000 requests/hour, default page 20/max 250, offset and pagination metadata. Detail links may require subsequent requests. Unauthenticated House and Senate probe routes returned HTTP 403 after a public network retry. No authorized key was exposed to the runtime. All rows below are documented candidates, with historical coverage and refresh cadence subject to collection documentation and empirical confirmation. No live SLA is established.

| Routes (v3) | Structure and historical coverage | Utility and limitation |
|---|---|---|
| `/house-vote`, `/house-vote/{congress}`, `/house-vote/{congress}/{session}` | Paginated `houseRollCallVotes`; 118–119 beta, legislative votes | Discover/enrich; documented nonlegislative omissions |
| `/house-vote/{congress}/{session}/{voteNumber}` | `houseRollCallVote`; question/type/result, measure/amendment, party totals, update time | Validate totals and metadata; confirm actual field spellings |
| `/house-vote/{congress}/{session}/{voteNumber}/members` | `houseRollCallVoteMemberVotes`, results with BioGuide/cast/party/state | Compare every ballot, positions and missing IDs; pagination shape to verify |
| `/member`, `/member/{bioguideId}` | list/detail, depiction, terms and possible leadership; historical coverage varies | Profile; exact terms and assignment quality require verification |
| `/member/congress/{congress}`, `/member/{stateCode}`, `/member/{stateCode}/{district}` | roster lists and filters | Candidate directory; occupancy/vacancy not established from list |
| `/member/{bioguideId}/sponsored-legislation`, `/cosponsored-legislation` under same member | linked legislation lists | profile activity; page all and dedupe |
| `/bill`, `/bill/{congress}/{billType}/{billNumber}` | legislation lists/detail; modern coverage generally 93rd onward with older collections partial | official titles, dates, sponsor and status |
| bill detail `/actions`, `/summaries`, `/text` | action chronology, versioned summaries, text formats/URLs | action vote refs can identify both chambers; not ballot rows |
| bill detail `/amendments`, `/relatedbills`, `/subjects`, `/cosponsors` | relationships and classifications | explicit edges, partial historical coverage; track withdrawals |
| `/amendment` and congress/type/number detail, `/actions`, `/cosponsors`, `/amendments`, `/text` | amendment records/children | associate via document identifiers; text availability varies |
| `/committee` and chamber/system-code detail, `/bills`, `/reports`, `/nominations` | committee entities and associated material | assignment/leadership coverage not established; chamber XML preferred |
| `/committee-meeting` and congress/chamber/event detail | meeting records and associated documents | activity calendar; not complete assignment roster |
| `/nomination` and congress/number detail, `/actions`, `/nominees` | nomination records | enrich Senate confirmation votes |
| `/treaty` and congress/number detail, `/actions` | treaty records | enrich Senate treaty votes |
| `/congressional-record`, `/daily-congressional-record`, `/bound-congressional-record` | record issues/article or text links, coverage varies | corroborate proceedings and references |
| `/congress` and `/congress/{congress}`, `/congress/current` | Congress and session date metadata | validate term/session dates and rollover |
| `/senate-vote` | no dedicated documented route identified | Senate XML retained; auth/route probing outstanding |

API schema inventory is provisional and describes docs rather than captured response payloads. Coverage estimates and update schedules must be verified per endpoint against [collection coverage](https://www.congress.gov/help/coverage-dates) and actual retrieval. [API repository and limits](https://github.com/LibraryOfCongress/api.congress.gov), [vote endpoint](https://github.com/LibraryOfCongress/api.congress.gov/blob/main/Documentation/HouseRollCallVoteEndpoint.md), [May 2025 launch](https://blogs.loc.gov/law/2025/05/introducing-house-roll-call-votes-in-the-congress-gov-api/).

## Authenticated endpoint verification — December 19, 2026

The GitHub research runner used the existing `CONGRESS_API_KEY` as an HTTP header. The following actual routes returned the indicated HTTP responses and document shapes. Counts are pagination values from the captured probe, not total qualified historical coverage. Details and members have no pagination object in the sampled roll response.

| Endpoint sample | HTTP | Returned collection / count |
|---|---:|---|
| `/house-vote` | 200 | houseRollCallVotes / 15,250 |
| `/house-vote/118` | 200 | houseRollCallVotes / 1,241 |
| `/house-vote/118/1` | 200 | houseRollCallVotes / 724 |
| `/house-vote/118/1/20` | 200 | houseRollCallVote, candidate totals |
| `/house-vote/118/1/20/members` | 200 | houseRollCallVoteMemberVotes / 434 nested rows despite limit=2 |
| `/senate-vote` | 404 | no payload; authenticated negative probe |
| `/member` | 200 | members / 2,697 |
| `/member/P000197` | 200 | member, leadership, partyHistory, terms, depiction |
| `/member/congress/118` | 200 | members / 554 |
| `/member/CA` | 200 | members / 229 |
| `/member/CA/11` | 200 | members / 10 |
| `/member/P000197/sponsored-legislation` | 200 | sponsoredLegislation / 200 |
| `/member/P000197/cosponsored-legislation` | 200 | cosponsoredLegislation / 5,101 |
| `/bill` | 200 | bills / 432,280 |
| `/bill/118/hr/1` | 200 | bill |
| `/bill/118/hr/1/actions` | 200 | actions / 93 |
| `/bill/118/hr/1/summaries` | 200 | summaries / 2 |
| `/bill/118/hr/1/text` | 200 | textVersions / 2 |
| `/bill/118/hr/1/amendments` | 200 | amendments / 37 |
| `/bill/118/hr/1/relatedbills` | 200 | relatedBills / 44 |
| `/bill/118/hr/1/subjects` | 200 | subjects / 53 |
| `/bill/118/hr/1/cosponsors` | 200 | cosponsors / 49 |
| `/amendment` | 200 | amendments / 129,153 |
| `/amendment/118/hamdt/1` | 200 | amendment |
| `/committee` | 200 | committees / 818 |
| `/committee/house/hsag00` | 200 | committee |
| `/committee-meeting` | 200 | committeeMeetings / 18,284 |
| `/nomination` | 200 | nominations / 45,737 |
| `/treaty` | 200 | treaties / 786 |
| `/congressional-record` | 200 | Results, Status (distinct schema) |
| `/daily-congressional-record` | 200 | dailyCongressionalRecord / 5,915 |
| `/bound-congressional-record` | 200 | boundCongressionalRecord / 93,290 |
| `/congress` | 200 | congresses / 119 |
| `/congress/118` | 200 | congress |
| `/congress/current` | 200 | congress, four chamber/session records |

The House source list includes candidate and quorum votes and fully matches all four Clerk session inventories. The sample detail member object has party history at year granularity, term chamber/startYear/endYear and district, and leadership by Congress. Exact service day and committee assignment are therefore still chamber-roster requirements. `sourceDataURL`, `bioguideID`, and `voteQuestion` actual presence/spelling are verified. The full recursive observed sample inventory is in `evidence/authenticated-schema-inventory.json`.

Benchmark from the same runner: 45 API requests (44 HTTP 200, one expected 404), 1,563,229 successful response bytes, median 5.4028 seconds, p95 13.3178 seconds. Clerk: 200/200 successful page requests, 8,546,364 bytes, median 0.155 seconds, p95 0.2191 seconds. This compares mixed API probe/list responses with Clerk list HTML on the same runner, so it describes observed retrieval behavior, not equivalent payload latency or publication delay. Historical updateDate lag is separately recorded and cannot establish first publication time.

## Historical and relationship probes

The extended authenticated run verified 108th Congress House vote coverage (1,221 listed), 110th (1,876), and 117th (998). Congresses 107 and 120 returned HTTP 200 with zero House rows. Thus observed House history extends at least to the 108th (2003); the two boundary probes are consistent with this being the earliest coverage, but intermediate congress inventories beyond the four requested sessions were not compared to Clerk. The global count is 15,250. Member Congress 93 returned 548 entries while Congress 1 returned zero; the historically scoped CA-11 member query returned 2 entries. Bill 93 returned 26,222 records, 92 returned 767, and Congress 1 returned zero. Amendment 93 returned zero. Historical coverage varies by collection and these are observed counts, not a claim of exhaustive historical coverage.

Extended relationship routes returned HTTP 200 for bill titles/committees, amendment actions/text/cosponsors/amendments, committee bill/report/nomination associations, specific committee meeting detail, nomination detail/actions and treaty detail/actions. Committee `/members` returned 404; member committee assignment and full chair histories need chamber sources. Nomination `/nominees` returned 404, but its detail response provides ordinal nominee links (for PN858, `/nomination/119/858/1`). All tested `/senate-vote` subroutes returned 404. Detailed result schemas and counts are in `evidence/authenticated-extended-extended-probes.json`.

The 118 H.R.1 action collection contains three structured recordedVotes references, two distinct House rolls (181/182) because roll 182 is referenced twice. The 119 PN858 nomination actions instead include roll 62 and 63 in action text without structured `recordedVotes` objects. This confirms both relationship duplication and source-dependent structure; direct vote identity is the join target, and Senate ballot records still come from Senate XML.

Four bounded observations one minute apart (14:17:55–14:21:03 UTC) found both sources at roll 380, no new votes and no API revision timestamp changes. There were zero observable live publication events and no correction frequency estimate beyond this short observation interval. The extended 50 API requests produced 45 successful responses and five expected 404s, median 7.5528 seconds and p95 14.6574 seconds. The four Clerk calls all succeeded. The results are from [extended run](https://github.com/mrboss302/Ballotics/actions/runs/50497308797), artifact SHA-256 `fc0a956a9eb292deed4662499766e82be0d2ad612fb0d55f7e5311230917d9ca`.
