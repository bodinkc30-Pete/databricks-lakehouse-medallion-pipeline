"""Deterministic batch scale; no cloud or broker. SQLite timing is not Spark throughput."""

import argparse, json, time
from pathlib import Path
from demo import event
from pipeline import ingest, snapshot


def main(root, n):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    src = root / "scale.jsonl"
    db = root / "scale.sqlite"
    t = time.monotonic()
    with src.open("w", encoding="utf-8") as f:
        for i in range(1, n + 1):
            f.write(
                json.dumps(
                    {"partition": (i - 1) % 2, "offset": (i - 1) // 2, "payload": event(i, 2)}
                )
                + "\n"
            )
    generated = round(time.monotonic() - t, 3)
    t = time.monotonic()
    r = ingest(db, src)
    elapsed = round(time.monotonic() - t, 3)
    s = snapshot(db)
    assert (
        r["status"] == "PASS"
        and s["events"] == n
        and s["charge_satang"] == 10 * n * (n + 1) // 2
        and s["reconciled"]
    )
    report = {
        "status": "PASS",
        "engine": "SQLite batch local",
        "rows": n,
        "source_bytes": src.stat().st_size,
        "generate_seconds": generated,
        "ingest_seconds": elapsed,
        "rows_per_second": round(n / max(elapsed, 0.001), 2),
        "result": s,
    }
    (root / "result.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("root")
    p.add_argument("--rows", type=int, default=100000)
    a = p.parse_args()
    main(a.root, a.rows)
