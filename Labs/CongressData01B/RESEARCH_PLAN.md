# 119th pilot • premeasurement plan

Freeze the post-repair vote and roster digests in congress-bootstrap.json. Use both 119 sessions and sample 118 House indexes separately. Never publish from this lab. Test A whole, B per chamber/session, C index + detail and D Alpha-compatible SQLite against the same vote, member and query answers. Compare transfer, native navigation, repeated queries, correction churn and failure recovery. Only a verified manifest can advance a channel.

Provisional screens before measurement, unchanged throughout this study

* Initial overview plus recent feed under 128 KiB gzip and 10% of A. First detail under 128 KiB compressed without fetching history. These budgets allow roughly 105 ms of payload at 10 Mbit/s, before latency.
* Warm member lookup below 100 ms, first usable local feed below 200 ms and maximum sampled UI interval under 50 ms. Compare absolute device results to concurrent A, given prior whole-feed warm costs of 264–423 ms and background-sensitive Android starts.
* Seek 25% lower peak and retained RSS than A, less than 10 MiB retained growth across five repeated navigations, no repeated body transfer for unchanged content, and below 10% of A for one vote update. Bound disposable cache at 64 MiB excluding pinned archives. Record misses even if the design is otherwise viable.
* Zero lost ballots, stale cross-edition joins or acceptance of unverified updates. No inference of 120th membership. A failed secondary source must leave independently verified votes available.
