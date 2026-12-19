"""Create a local, content-addressed snapshot. No remote write credentials required."""

import json, os, shutil, tempfile
from pathlib import Path
from hashlib import sha256
from congress_release import digest, load, M, V, require, STATE
from congress_xml import FIX


def archive(folder, destination):
    manifest = load(folder / "manifest.json")
    verification = load(folder / "verification.json")
    require(V in manifest["candidate"])
    for name, checksum in manifest["candidate"].items():
        require(digest(folder / name) == checksum)
    assets = {
        name: folder / name
        for name in [
            V,
            M,
            STATE,
            "manifest.json",
            "verification.json",
            "votes.json",
            "fields.json",
            "unresolved.json",
            "recovery.json",
            "outcomes.json",
            "inventory-1.json",
            "inventory-2.json",
        ]
    }
    assets.update(
        {
            "prior-members.json": Path(M),
            "prior-votes.json": Path(V),
            "crosswalk.json": FIX / "identity-crosswalk-research.json",
            "history.json": FIX.parent / "evidence/history.json",
        }
    )
    for name in ["cb_2024_us_cd119_5m.json", "US_HistStateTerr_Gen05.json"]:
        assets[name] = Path(name)
    hashes = {k: digest(p) for k, p in assets.items()}
    complete = (
        not load(folder / STATE)
        and not verification["position_changes"]
        and all(
            not verification[f"119-{s}-{h}"]["missing"] for h in "HS" for s in (1, 2)
        )
    )
    edition = dict(
        congress=119,
        coverage="observed inventories" if complete else "partial",
        status="unsigned candidate",
        files=hashes,
    )
    serialized = json.dumps(edition, sort_keys=True, indent=2) + "\n"
    target = destination / sha256(serialized.encode()).hexdigest()
    destination.mkdir(exist_ok=True, parents=True)
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=destination) as t:
            tmp = Path(t) / "edition"
            tmp.mkdir()
            for k, p in assets.items():
                shutil.copyfile(p, tmp / k)
                require(digest(tmp / k) == hashes[k])
            (tmp / "edition.json").write_text(serialized)
            tmp.rename(target)
    require((target / "edition.json").read_text() == serialized)
    for k, h in hashes.items():
        require(digest(target / k) == h)
    return target


if __name__ == "__main__":
    print(archive(Path("shadow/candidate"), Path("editions/119")))
