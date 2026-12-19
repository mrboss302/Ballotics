"""Small public contract smoke test, usable without the private sibling checkouts."""

from pathlib import Path
import json, sys, hashlib
from jsonschema import Draft202012Validator as Check

p = Path(__file__).resolve().parent
schema = json.loads((p / "schema-v1.json").read_bytes())
Check.check_schema(schema)
for f in (p / "fixtures").glob("119-*.json"):
    c = json.loads(f.read_bytes())
    Check(schema).validate(c)
    assert c["vote"]["id"] == f.stem
    assert len(c["ballots"]) == len({x[1] for x in c["ballots"]})
    assert len(c["ballots"]) == sum(
        (c["vote"]["candidate_totals"] or c["vote"]["totals"]).values()
    )
for stage in json.loads((p / "fixtures/transfer.json").read_bytes())[
    "journeys"
].values():
    assert all(
        x["requests"] == 0 for x in stage if x["journey"] in ("repeat", "offline")
    )
print("Frozen examples validated")
