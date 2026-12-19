from core import *
import csv, statistics

expected = "|".join(x["id"] for x in read(OUT / "C/recent.json")["votes"])
results = {}
for label in ("phone", "tablet", "android"):
    results[label] = {}
    for m in "ABCD":
        rows = list(csv.DictReader((P / f"private/{label}-{m}.csv").open()))
        assert len(rows) == 6
        for r in rows:
            assert (
                r["ids"] == expected
                and int(r["detail"]) == 100
                and int(r["history"]) == 742
            ), (m, label, r)
        med = lambda k: round(statistics.median(float(r[k]) for r in rows[1:]), 4)
        d = results[label][m] = dict(
            cold=float(rows[0]["feedMs"]),
            feed=med("feedMs"),
            history=med("historyMs"),
            detail=med("detailMs"),
            peak=max(float(r["peakKiB"]) for r in rows) / 1024,
            held=med("heldKiB") / 1024,
            retained=med("releasedKiB") / 1024,
            growth=(float(rows[-1]["releasedKiB"]) - float(rows[0]["releasedKiB"]))
            / 1024,
            gap=max(float(r["gapMs"]) for r in rows),
        )
        print(label, m, *[round(x, 2) for x in d.values()])
write(P / "private/native.json", results)
