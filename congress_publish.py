"""Promote only checksummed staged data in an expendable checkout. Never pushes."""

import json, os, subprocess, sys
from pathlib import Path
from congress_release import (
    V,
    M,
    STATE,
    digest,
    load,
    unique,
    valid,
    require,
    validate_members,
)
from members_scraper import atomic_write


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def prepare(folder, expected):
    require(git("rev-parse", "HEAD") == expected, "stale checkout")
    require(not git("status", "--porcelain", "--", M, V, STATE), "dirty outputs")
    manifest = load(folder / "manifest.json")
    files = manifest["candidate"]
    require(set(files) <= {M, V, STATE})
    prepared = {}
    for name, checksum in files.items():
        if name in (M, V):
            require(digest(name) == manifest["baseline"][name], "baseline changed")
        p = folder / name
        require(digest(p) == checksum, "staged checksum")
        data = load(p)
        if name == V:
            votes = unique(data["votes"])
            require(unique(load(V)["votes"]).keys() <= votes.keys(), "would drop votes")
            require(all(valid(v) for v in votes.values()), "rejected vote")
            require(data["metadata"]["version"] == 2)
        if name == M:
            require(
                data["metadata"]["version"] == 3
                and len(data["members"]) == data["metadata"]["total_members"]
                and not validate_members(data["members"])["error_count"]
            )
        if not Path(name).exists() or digest(name) != checksum:
            prepared[name] = data
    for name, data in prepared.items():
        atomic_write(Path(name), data)
        require(digest(name) == files[name])
    if prepared:
        git("add", "--", *prepared)
    return sorted(prepared)


if __name__ == "__main__":
    print(prepare(Path("shadow/candidate"), sys.argv[1]))
