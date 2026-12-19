# Congress screen data matrix

| Screen field | Existing | API candidate | Calculation / gap |
|---|---|---|---|
| Overview session, composition, parties, vacancies | Alpha 0.3C signed dated roster | congress, member | Dated seat occupancy counts; session dates require official calendar |
| Leadership | official chamber directories | member detail leadership | Dated terms and current status |
| Recent votes | current 119/2 snapshot | house-vote | completeness gate on each chamber |
| Recent introduced/passed/activity | sparse vote bill links | bill, actions, Congressional Record | filter actions by date/status; passage differs by chamber |
| Profile photo and biography | roster identity/contact | member depiction/detail | verified photo URL/rights, official biography links |
| State/district/party and tenure | current roster; dated Alpha 0.3C roster | member terms | historical interval joins |
| Committee/leadership | current roster | committee and member | assignments and chairs from chamber records |
| Recent/historical votes | current 119/2 snapshot | House members route | join complete ballot archives |
| Sponsored/cosponsored legislation | absent | member sponsored/cosponsored | page all results |
| Vote question/date/chamber/result/type | existing | House detail | reconcile details and date |
| Title, official summary, actions, links | partial bill link and AI summary | bill details/summaries/actions | typed relationship, source and revision |
| Overall, party and individual breakdown | totals and ballots | House party and member data | validate totals; date-specific affiliation |
| Geographic visualization | Alpha geography and GeoKit | member terms, House voteState | boundary edition as-of vote; unresolved districts unknown |
| Legislation titles/number/sponsors/status | partial document identity | bill detail/cosponsors/actions | normalize identity then derive timeline |
| Full text/amendments/associated votes | partial amendments | bill text, amendment, House vote and actions | many-to-many links; historical completeness unknown |

Visualization contracts: chamber diagrams consume vote-time seat occupancy and cast; party totals consume ballot affiliation or verified interval; maps use state/district and boundary edition ID; composition uses dated seat snapshots; member histories use person key plus ballot and eligibility; comparisons use comparable vote categories; delegation totals aggregate dated eligible members with unresolved counts. GeoKit 0.5F includes CD119 geometry and Alpha 0.3C has congressional geography compatibility reports. Never use CD119 geometry for another Congress without independently qualified compatibility. Existing Android `BalloticsCongressKit.kt`/`CongressGeography.kt` and Apple `BalloticsPublicationKit` are the integration targets, with signed editions and stable source IDs. No UI change is needed in this milestone.

The authenticated API probe confirms member depiction, terms, leadership by Congress, party history by year, sponsored/cosponsored legislation, and current-member flag. This improves profile and legislation readiness. A dated chamber roster is still needed for exact affiliation, district, occupancy and chair assignment. `/committee/house/hsag00/members` returned 404; committee detail and meeting documents are available, but assignments require the official chamber sources. In addition to all four complete House indexes and the 434-ballot speaker sample, the extended audit verified structured House action vote references and Senate nomination action text references. These are appropriate typed vote-document edges after deduplication by canonical vote identity. All calculations remain conditional on detail and identity completeness.
