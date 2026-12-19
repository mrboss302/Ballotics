# Production baseline · 19 December 2026

The default HEAD and master both resolved to `7329b3f91a23fb52d05503c89866179360219db7`. The fresh clone was clean on creation of research/congress-data-0.1a. [Checksums](evidence/baseline.json) identify the rollback inputs. The implementation descends from master. Research commit `98448a7b98070889fdf42bfdd9e39a33a205d72e` and the retained lab captures supplied the comparison basis. No GeoKit tree was merged.

The 4 December v2 snapshot contained 632 second-session rolls with 175,455 ballots. House accounted for 339 rolls and 146,358 ballots. Senate accounted for 293 and 29,097. Both rolls 162 and 163 were empty. All 339 House questions were blank. Recounting normalized ballots yielded 879 incorrect House fields. The prior audit's 847 fields covered 327 House votes. The 539-person v3 roster missed 941 ballot references, including 212 for A000383 beyond the earlier 729.

Nightly Data Sync runs at 08:00 UTC or manually. [Run 50495843331](https://github.com/mrboss302/Ballotics/actions/runs/50495843331) completed votes but failed roster validation with unexpected missing BioGuide IDs and skipped the shared commit. Runs 50319364162 and 50082063817 also failed. The current Clerk file has three blank offices with explicit vacancy footnotes. The old parser checked names alone. The election test workflow is manual and unrelated.

The previous vote importer selected the first XML subtotal, read an absent list question, swallowed malformed details, then skipped existing IDs and every lower roll. Both scrapers computed terms using calendar years. See the client report for consumers and the deployment and rollback plans for file boundaries.
