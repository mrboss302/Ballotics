# Senate recovery

The current baseline retained 293 second-session records. June 5 parse failures created empty records with zero totals for rolls 162 and 163. Direct re-fetches match the independent research hashes. All totals below come from XML counts and were checked against the complete cast list.

| Roll | Yeas | Nays | Present | Not voting | Members |
|---|---:|---:|---:|---:|---:|
| [162](https://www.senate.gov/legislative/LIS/roll_call_votes/vote1192/vote_119_2_00162.xml) | 51 | 48 | 0 | 1 | 100 |
| [163](https://www.senate.gov/legislative/LIS/roll_call_votes/vote1192/vote_119_2_00163.xml) | 52 | 47 | 0 | 1 | 100 |

No other retained record had an empty ballot list. Rolls 124, 125, 221 and 225 had empty questions and results. The importer restores both from detail XML, including nominations and cloture. En bloc documents remain separate. Thirty-five more second-session votes were discovered through roll 328.

Across both sessions the Senate menu supplied 987 rolls and the XML contained 98,688 ordinary ballot rows. 976 votes had 100 members, ten had 99 and one had 98. Eight tie-breaker votes remain separate. The parser accepts a present-but-empty Senate count element as zero, rejects missing or malformed counts and compares every cast against the reported totals. Unclassified paired positions are held for review rather than forced into a category. No such record was needed for this edition.

The first shadow run encountered HTTP 403 responses. The paced resumption retained earlier validated XML and recovered all but first-session roll 345. Its [official detail](https://www.senate.gov/legislative/LIS/roll_call_votes/vote1191/vote_119_1_00345.xml) was separately fetched with SHA-256 `789f53054d371bcf57a5ba52adb084c81f6cd869c9a854999508c277c80430e3`. It is included verbatim as a fixture.
