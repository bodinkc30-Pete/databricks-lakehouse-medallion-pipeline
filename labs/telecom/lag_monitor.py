"""Measure durable sink lag, NOT Kafka consumer-group commits (Spark owns offsets)."""

import json, sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path


def evaluate(high, durable, threshold=1000):
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("INVALID_THRESHOLD")
    if set(durable) - set(high) or any(
        durable.get(p, 0) < 0 or durable.get(p, 0) > h for p, h in high.items()
    ):
        raise ValueError("CHECKPOINT_OUT_OF_RANGE")
    lag = {p: h - durable.get(p, 0) for p, h in high.items()}
    return {
        "lag": lag,
        "total": sum(lag.values()),
        "state": "ALARM" if sum(lag.values()) >= threshold else "OK",
    }


def record(root, high, threshold=1000):
    root = Path(root)
    db = root / "sink.sqlite"
    durable = {}
    if db.exists():
        with closing(sqlite3.connect(db)) as c:
            durable = dict(c.execute("SELECT partition_id,next_offset FROM checkpoints"))
    result = evaluate(high, durable, threshold)
    result.update(
        {"time_utc": datetime.now(timezone.utc).isoformat(), "high": high, "durable": durable}
    )
    log = root / "lag.jsonl"
    previous = json.loads(log.read_text().splitlines()[-1])["state"] if log.exists() else None
    result["transition"] = previous != result["state"]
    with log.open("a", encoding="utf-8") as f:
        f.write(json.dumps(result) + "\n")
    if result["transition"]:
        with (root / "alerts.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(result) + "\n")
    return result
