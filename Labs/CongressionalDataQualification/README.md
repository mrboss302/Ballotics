# Congressional data qualification lab

Run from this directory with Python 3.11+ (standard library only):

```
python3 research.py --output evidence
python3 -m unittest -v
```

Baseline datasets are inherited from the research branch. SHA-256 fingerprints are in evidence/snapshot.json. To attempt credentialed source inventory in a network-enabled environment, set CONGRESS_API_KEY through a secure environment or existing repository secret and run `python3 research.py --output /tmp/ballotics-congress-live --live --budget 100`. The harness uses an API-key header, keeps raw responses outside the repository when invoked as shown, records failures and stops on the bounded budget. It never commits live raw data. Validate the Clerk index format and actual API response before interpreting coverage. Full detail reconciliation and monitoring are pending. Do not commit raw responses containing credentials or unreviewed payloads.

Authenticated runs are isolated on the remote `research/congressional-data-qualification-live` branch. [Run 1](https://github.com/mrboss302/Ballotics/actions/runs/50496214317) captured all source indexes and API probes; [run 2](https://github.com/mrboss302/Ballotics/actions/runs/50497011826) executes individual session jobs. The research workflow has read-only repository permissions, no persisted checkout credentials, and uses the existing repository secret only in the research process. Its artifacts have a fourteen-day retention window. Reproduction in a network-enabled environment with a securely supplied key:

```
python3 authenticated.py --output /tmp/ballotics-indexes --budget 150
python3 detail_comparison.py --output /tmp/ballotics-118-1 --congress 118 --session 1 --budget 1530 --workers 6 --delay 0.35
```

The authenticated index evidence is copied to the local lab. It contains no API credential. Full member and detail artifacts may be large; the canonical comparison uses four individually bounded jobs and source-level hashes.

Current-Congress qualification is complete as narrowed by the owner. Raw source archives for both current sessions and probe runs are stored locally under the ignored `captures/` folder to avoid committing large raw response bundles. The manifest in `evidence/source-archive-manifest.json` identifies archive hashes. Extract an archive to a temporary directory to replay `summarize_comparisons.py` and `audit_aggregates.py` without the API secret. The full four-session index comparison is already complete; older individual detail jobs were launched independently and are outside the current decision scope.
