# Consumer contracts

| Resource | Preserved interface | Validation |
|---|---|---|
| /latest-votes.json | v2 metadata, votes array and errors array. Each vote retains ID, chamber, integer Congress/session/roll, date, question, required_votes, result, vote_description, vote_type, bill, amendment, tie_breaker, totals, member_votes and source_url. | Required keys and types checked against both retained chambers. The four total fields stay integers and member_votes remains a string map. Historical LIS keys can resolve to BioGuide with originals in ballot_evidence. |
| /latest-members.json | v3 metadata and members keyed by BioGuide. Name, party, state, district, leadership, committees, contact, source and chamber-specific data retain their shapes. | Existing validators, missing-ID and turnover gates. Vacancies remain outside the person map. |
| cb_2024_us_cd119_5m.json, US_HistStateTerr_Gen05.json | Existing geographic references retained unchanged. | Hash and edition checks only. |

The 2.3.1 Swift HouseRollCallVoteProcessor, HouseMemberProcessor, SenateMemberVoteProcessor and SenateRollCallVotesProcessor read chamber XML directly. A repository repair cannot change their independent parsing or district assumptions. No direct latest-* JSON references were found in the inspected legacy Swift tree. Alpha 0.3C uses separate signed roster and compatibility assets, PublishCongress.py, PublishCongressMembers.py and native validation. Data 0.5F's Senate composition fixture is not a ballot contract. No app, signed channel, map or UI assets change.

Additional fields include source SHA, party and candidate counts, official totals and raw-ID evidence tuples [resolved key, vote-time party, state, join status]. The arrays grow with history. Check download size, decoding and memory on target devices before rollout. No native device build or unknown external consumer has been certified here. The candidate preserves compatible retained summary strings and uses existing pending text for new rows. The proposed job does not generate new AI summaries.
