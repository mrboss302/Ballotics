# House vote comparison

| Congress/session | Retained House records | Independent Clerk count | Independent API count |
|---|---:|---|---|
| 118/1 | 0 | unknown | unknown |
| 118/2 | 0 | unknown | unknown |
| 119/1 | 0 | unknown | unknown |
| 119/2 | 327 | unknown | unknown |

Snapshot sequence 1–327 has no numeric holes or duplicates, as of November 22, 2026. Its shared upstream discovery path prevents treating this as a source comparison. Cross-source coverage differences remain unquantified. Initial retrieval failed DNS; public network retry succeeded for five individual Clerk records. Proposed Clerk yearly index URLs returned 404. Congress.gov House and Senate route probes both returned 403 without credentials; no authorized API key was available to the runtime. No publication-latency or correction rate claim is warranted.

The [official beta documentation](https://github.com/LibraryOfCongress/api.congress.gov/blob/main/Documentation/HouseRollCallVoteEndpoint.md) describes legislation-associated votes from 118 and 119, with speaker election omissions expected. The Clerk is therefore the preferred discovery authority pending measurement. Investigate 118/1 speaker elections, 118/2 and 119/1 procedural and amendment series, quorum calls, legislation-free votes, nonvoting delegates, vacancies, changes in party or occupancy and corrected votes. Preserve each source's original body and observed revision; compare using (congress, House, session, roll) as key. Multiple votes per bill are expected. Compare start timestamp with Clerk date/time semantics (Eastern), question/type/result, bill and amendment identity, each total, member cast/party/state and source URL. District requires a dated roster join. Speaker candidate votes must retain original strings.

The index harness is preliminary and deliberately does not infer missing records from an unsuccessful index fetch. Full detail/member reconciliation remains pending. The offline snapshot discrepancy output compares reported totals against ballot counts, with Aye/Yea and No/Nay normalized; zero/empty records require separate completeness checks. No source values are changed.

## Public sample verification

Five individual Clerk XML requests succeeded (HTTP 200, 94–97 kB, 0.19–0.30 s). See `evidence/public-house-samples.json`. 118/1 roll 2 is a speaker election with candidate ballot rows and no standard four-way total. The first rolls of 118/2, 119/1 and 119/2 are quorum calls. For 119/2 roll 327, the XML's first party totals (197 yea, 21 not voting) exactly equal the retained reported values; the separate overall block gives 401 yea, 32 not voting, matching the 433 recorded ballots. This validates the parser defect for an actual production record. Procedural and amendment coverage still requires full source comparison. A purported yearly `index.xml` or `index.asp` endpoint returned 404; discovery adapter must use a verified list before claiming completeness.

## Authenticated follow-up — December 19, 2026

The source inventories were independently paginated to their reported counts and joined by (Congress, House, session, roll). The previously documented nonlegislative omission was absent in these four sessions at retrieval time.

| Congress/session | Clerk | Congress.gov | Common | Clerk-only | API-only |
|---|---:|---:|---:|---:|---:|
| 118/1 | 724 | 724 | 724 | 0 | 0 |
| 118/2 | 517 | 517 | 517 | 0 | 0 |
| 119/1 | 362 | 362 | 362 | 0 | 0 |
| 119/2 | 380 | 380 | 380 | 0 | 0 |
| Total | 1,983 | 1,983 | 1,983 | 0 | 0 |

The 119/2 list covers the official current index observed December 19; its most recent roll is 380. Every API index entry links directly to its expected official Clerk XML (`sourceDataURL`). All 1,983 list items lack both `question` and `voteQuestion`; production uses `question` from this list and therefore misses the documented detail-level field. The API lists 39 rolls with no legislation or amendment type and eight quorum votes. Its global count is 15,250, showing the documented beta limits cannot be treated as operational coverage limits without further historical probing.

Special-case live comparison: 118/1 roll 20 (Speaker election) returned HTTP 200 at both detail and members routes; 434 ballots from each source matched by BioGuide ID, position, party and state. The single raw discrepancy is Clerk explicitly reporting zero not-voting candidate ballots while the API omits that zero entry. This is preserved in `evidence/authenticated-speaker-comparison.json`. The detail endpoint has candidate totals for this case; the member endpoint returns 434 rows even when the request uses `limit=2` and has no pagination object. Its actual ID spelling is `bioguideID`, unlike documentation's mixed-case description.

Source: [GitHub authenticated research run 1](https://github.com/mrboss302/Ballotics/actions/runs/50496214317), artifact ID 17313007109, SHA-256 `f214bfaa12e3dfd774b416e3bfcdd9167877432241511b2d68e714323f921d63`. Evidence includes complete source coverage, index metadata, schema inventories and request timings. Full ballot/detail comparison is a separate research-only matrix run, tracked at [run 2](https://github.com/mrboss302/Ballotics/actions/runs/50497011826).

### 119th Congress first session — detailed result

All 362 rolls returned valid detail and complete member responses. Each source had 156,713 member ballot rows; zero cast, member-presence, party-code or overall-total discrepancies were recorded; zero unresolved identifiers. Six territorial delegates appeared as `XX` in Clerk XML for 47 rolls (282 state-field differences), while the API supplied PR, MP, GU, DC, VI and AS. Party totals matched after equating the two Democratic party label spellings (722 raw rows covering 361 votes). Two candidate zero counts were omitted, four nonlegislative marker strings were represented by absent bill fields, and 49 amendment-number differences had matching authors and API `HAMDT` links, consistent with the House floor-code versus congressional amendment number distinction.

The remaining amendment association on roll 187 requires explicit relationship semantics: the Clerk describes ordering the previous question on H.Res.566 with no amendment number. Congress.gov associates H.Amdt.40, whose official description confirms that it is an amendment to that resolution, but its actual amendment agreement is roll 188. Preserve roll 187's procedural question and treat the amendment link as context until verified, rather than inferring a direct amendment passage. [Clerk roll 187](https://clerk.house.gov/Votes/2025187), [H.Amdt.40](https://www.congress.gov/amendment/119th-congress/house-amendment/40).

Artifact 17314525376, SHA-256 `2fb565b358956c812d64b9ae863c5f108013274c97e23233f5927e0481b9e44c`. All raw discrepancies are retained in JSONL, with a separate classified evidence file. Three API timeouts recovered during this job; 726 successful API requests and 399 successful Clerk requests.

### 119th Congress second session — detailed result

All 380 rolls and 164,061 member ballot rows per source were retrieved with no identifier, voting-position, vote result, or overall total discrepancies. There were 760 raw party-label differences (values equal), three legislation marker differences, 41 distinct amendment number namespace differences and 228 territorial placeholder differences. Two cases require metadata review: roll 122 previous-question vote links API H.Amdt.175 with no amendment number in Clerk XML; roll 96 has a definite party discrepancy. Kevin Kiley (K000401) is Independent in the official March 19 Clerk ballot and Republican in the API member ballot. The Clerk's official Terms of Service records his March 9, 2026 party switch. Importantly the API aggregate itself reports 212 Republican yeas and one Independent yea; counting its own member rows gives 213 Republican yeas and no Independent yea. This is a demonstrated internal source inconsistency, not a change in the voting position or chamber total. Retain Clerk vote-time party or qualified dated affiliation as primary for historical breakdowns. [Official party-change record](https://clerk.house.gov/member_info/Terms_of_Service.pdf), [Clerk roll 96](https://clerk.house.gov/Votes/2026096).

Artifact 17314027829, SHA-256 `cc0956be47af4264198142e6786dfd0086f173670c025ec54c02541c79ea5e22`. Four API timeouts recovered, 762 successful API requests and 418 successful Clerk requests. Source-internal ballot-vs-count audits for both 119th sessions found no Clerk differences and this one API vote with two party count differences.

## Current-Congress conclusion

The owner narrowed detail qualification to the 119th Congress. Both sessions completed successfully and provide a complete 742-roll comparison through the latest roll 380 on December 17, 2026. There are 320,774 matching ballot identities/positions on each source; no null or duplicate member IDs; all 742 detail source URLs match Clerk XML. Chamber counts, question, time, result and type matched for the compared fields. Raw representation differences comprise 1,482 party-label rows (741 equal party pairs), two omitted candidate zero counts, seven nonlegislative markers, 90 distinct amendment-number namespaces, and 510 territorial placeholder rows. Three exceptions remain separately documented: two amendment context links, and one incorrect member party. The latter is also an internal API party subtotal inconsistency. The current-Congress qualification is complete for the requested research scope, conditional on preserving these exceptions and on future live latency measurement. The original 118th detail jobs continue in the isolated research run; the 118th index inventories are already verified.

Across the two current-Congress detail jobs, 1,488 of 1,495 API requests succeeded and seven timeouts were recovered. All 817 Clerk requests succeeded. API retrieval median was 8.03 seconds, p95 22.69 seconds (82,570,730 successful payload bytes); Clerk median 0.153 seconds, p95 0.332 seconds (73,159,663 bytes). Measurements capture the specific job workloads and network conditions, not publication lag. Source artifacts and exact query records remain in the local laboratory.
