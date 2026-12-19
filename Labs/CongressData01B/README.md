# Congress Data 0.1B

Isolated experiment on the 119th Congress. Nothing here updates a production channel or activates a new Congress. The baseline is the tree at 1acb4ee26d33d7d9e19b25c30fe2f4e741626cd0. Use the lab directory as your working directory. Build in a fresh checkout. Python 3.11 is recommended. The local study used Python 3.9 and Node 22.

## Portable examples

Install requirements.txt in a virtual environment and run `python smoke.py`. Frozen examples cover candidate votes, a historical affiliation, a confirmation, membership evidence, vote links, a historical index count, map inputs and compressed transfers. They are examples with fixed observation dates. schema-v1.json defines the wire contract. The six ballot slots hold chamber ID, BioGuide, recorded choice, vote-time party, state as supplied, and current-roster match status. Keep the official spelling of the choice. Preserve XX as an unknown location. Omitted assignments have no verified district.

## Owner replay

Full replay requires the qualified sibling workspaces. Keep credentials out of captures, source control and command arguments. Set PYTHONDONTWRITEBYTECODE=1. No live credentials are needed to replay.

1. Mount Congress-0.1A/editions/119 at the bootstrap pin and its shadow/closeout/qualified/retained/shadow/raw directory. Restore the retained authenticated-vote-index.json in Ballotics-Congress-Research/Labs/CongressionalDataQualification/evidence. Mount the Alpha-0.3D tools and signed Shared/Runtime Congress, CongressMembers and CongressGeography bundles in Ballotics-4.0. core.py declares these sibling paths. Use the reviewed files, including the in-progress SQLite compiler. Do not run the app publisher.
2. Create out and private directories. Expand official evidence artifacts 17320566153 and 17321085391 into out/capture and out/supp respectively, each with index.json at its root. Use retained ZIPs after Actions expiry. capture.py in an authorized isolated runner accepts the existing repository secret through its environment. A fresh observation is a new edition. The two command variants are the default capture and --supplement. The branch-scoped workflow runs the supplement only when the capture adapter changes.
3. Run the following in order. Use loopback access for the benchmark and Node on PATH for the existing PublicationKit signing tool. The isolated signing key is ephemeral. Earlier manifests and content-addressed archives are retained. The signed catalogs are research-specific.

```sh
export PYTHONDONTWRITEBYTECODE=1
mkdir -p out private
python build.py
python enrich.py
python contract.py
python bench.py
python publication.py
python evolution.py
python consumers.py
python pilot.py
python -m unittest -v test_lab
python smoke.py
```

4. The optional native suite uses two booted arm64 Apple simulators. Set PHONE and TABLET to their UDIDs, then run bash ios.sh. For Android use an isolated arm64 emulator on port 5580, Android Studio JBR, API 36.1 and build-tools 36.0.0, then bash android.sh. This installs a local test APK only. Run python native.py after all twelve CSVs have six samples. Keep the private folder and all out files off the public branch. The CSV comparison checks recent IDs, ballot count and member history count. See test_lab.py for complete Python and SQLite comparisons.

## Reading results

out/bench.json records three runs with requests, decompressed and gzip bytes, hash-checked disk hits, decode time, query time and result digests. The HTTP fixture excludes signatures. out/channels.json measures signed bootstrap separately. The correction run is explicitly simulated. out/clients.json exercises two consumers and optional database use. No live latency or physical-device performance is implied. Compare the small fixtures against the catalog and retained evidence before considering any further integration.
