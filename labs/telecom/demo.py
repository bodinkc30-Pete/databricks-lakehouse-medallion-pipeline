"""Deterministic fictional records; run in a new directory."""

import argparse
import json
from pathlib import Path
from pipeline import ingest, snapshot


def event(i, version=1):
    v = {
        "schema_version": version,
        "event_id": f"evt-{i:04d}",
        "subscriber_id": f"synthetic-{i % 7:02d}",
        "cell_id": f"cell-{i % 3:02d}",
        "event_ts": f"2026-12-{1 + i % 2:02d}T12:00:00Z",
        "event_type": "DATA",
        "usage_bytes": 1000 * i,
        "duration_sec": i,
        "charge_satang": 10 * i,
    }
    if version == 2:
        v["network_type"] = "5G"
    return v


def write(path, records):
    path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")


def envelope(p, o, payload):
    return dict(partition=p, offset=o, payload=payload)


def run(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    db = root / "telecom.sqlite"
    initial = [envelope(i % 2, i // 2, event(i + 1)) for i in range(20)]
    batch = root / "batch1.jsonl"
    write(batch, initial)
    first = ingest(db, batch)
    baseline = snapshot(db)
    retry = ingest(db, batch)
    assert snapshot(db) == baseline
    late = event(21, 2)
    late["event_ts"] = "2026-11-30T22:00:00Z"
    invalid = event(22, 2)
    invalid["charge_satang"] = -1
    next_batch = [
        envelope(0, 10, late),
        envelope(1, 10, invalid),
        envelope(0, 11, event(1)),
        envelope(1, 11, event(23, 2)),
    ]
    second = root / "batch2.jsonl"
    write(second, next_batch)
    crash = ingest(db, second, fail_after=2)
    assert crash["status"] == "FAIL" and snapshot(db) == baseline
    recovery = ingest(db, second)
    final = snapshot(db)
    missing = ingest(db, root / "absent.jsonl")
    assert missing["status"] == "FAIL" and snapshot(db) == final
    gap = root / "gap.jsonl"
    write(gap, [envelope(0, 13, event(24))])
    gap_result = ingest(db, gap)
    assert gap_result["error"] == "OFFSET_GAP" and snapshot(db) == final
    conflict = root / "conflict.jsonl"
    e = event(1)
    e["charge_satang"] = 999
    write(conflict, [envelope(0, 12, e)])
    conflict_result = ingest(db, conflict)
    assert conflict_result["error"] == "CONFLICTING_EVENT_ID" and snapshot(db) == final
    assert first["inserted"] == 20 and retry["duplicates"] == 20
    assert recovery["inserted"] == 2 and recovery["duplicates"] == 1 and recovery["rejected"] == 1
    assert (
        final["events"] == 22 and final["charge_satang"] == 2540 and final["usage_bytes"] == 254000
    )
    assert final["reconciled"] and final["checkpoints"] == {0: 12, 1: 12}
    report = {
        "synthetic": True,
        "first": first,
        "replay": retry,
        "before": baseline,
        "crash": crash,
        "recovery": recovery,
        "missing_source": missing,
        "gap": gap_result,
        "conflict": conflict_result,
        "after": final,
    }
    (root / "result.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("output")
    a = p.parse_args()
    print(json.dumps(run(a.output), indent=2))
