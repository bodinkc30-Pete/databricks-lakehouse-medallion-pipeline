"""Synthetic telecom batch ingestion with atomic offsets and audit. Standard library only."""

import argparse
import json
import sqlite3
from contextlib import closing
import uuid
from pathlib import Path
from datetime import datetime, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
 event_id TEXT PRIMARY KEY, subscriber_id TEXT NOT NULL, cell_id TEXT NOT NULL,
 event_ts TEXT NOT NULL, event_type TEXT NOT NULL,
 usage_bytes INTEGER NOT NULL CHECK(usage_bytes >= 0),
 duration_sec INTEGER NOT NULL CHECK(duration_sec >= 0),
 charge_satang INTEGER NOT NULL CHECK(charge_satang >= 0),
 network_type TEXT NOT NULL, canonical TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS checkpoints (partition_id INTEGER PRIMARY KEY, next_offset INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS rejected (
 partition_id INTEGER, source_offset INTEGER, reason TEXT NOT NULL,
 PRIMARY KEY(partition_id,source_offset)
);
CREATE TABLE IF NOT EXISTS runs (
 run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
 status TEXT NOT NULL, read_count INTEGER DEFAULT 0, inserted INTEGER DEFAULT 0,
 duplicates INTEGER DEFAULT 0, rejected INTEGER DEFAULT 0, error TEXT
);
CREATE VIEW IF NOT EXISTS daily_usage AS
 SELECT substr(event_ts,1,10) AS usage_date, cell_id, network_type,
 count(*) AS event_count, sum(usage_bytes) AS usage_bytes,
 sum(duration_sec) AS duration_sec, sum(charge_satang) AS charge_satang
 FROM events GROUP BY 1,2,3;
"""


def now():
    return datetime.now(timezone.utc).isoformat()


def normalize(payload):
    if not isinstance(payload, dict):
        raise ValueError("INVALID_PAYLOAD")
    version = payload.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        raise ValueError("UNSUPPORTED_SCHEMA")
    allowed = {
        "schema_version",
        "event_id",
        "subscriber_id",
        "cell_id",
        "event_ts",
        "event_type",
        "usage_bytes",
        "duration_sec",
        "charge_satang",
    }
    if version == 2:
        allowed.add("network_type")
    if set(payload) != allowed:
        raise ValueError("SCHEMA_FIELDS")
    for key in ("event_id", "subscriber_id", "cell_id"):
        if not isinstance(payload[key], str) or not payload[key].strip():
            raise ValueError("INVALID_" + key.upper())
    if payload["event_type"] not in ("DATA", "VOICE", "SMS"):
        raise ValueError("INVALID_EVENT_TYPE")
    for key in ("usage_bytes", "duration_sec", "charge_satang"):
        if type(payload[key]) is not int or not 0 <= payload[key] <= 10**12:
            raise ValueError("INVALID_" + key.upper())
    try:
        t = datetime.fromisoformat(payload["event_ts"].replace("Z", "+00:00"))
        if t.tzinfo is None:
            raise ValueError()
    except (ValueError, TypeError, AttributeError):
        raise ValueError("INVALID_EVENT_TS") from None
    network = payload.get("network_type", "UNKNOWN")
    if network not in ("4G", "5G", "UNKNOWN"):
        raise ValueError("INVALID_NETWORK")
    return {
        **{
            k: payload[k]
            for k in allowed
            if k not in ("schema_version", "network_type", "event_ts")
        },
        "event_ts": t.astimezone(timezone.utc).isoformat(),
        "network_type": network,
    }


def ingest(db, source, fail_after=None):
    conn = sqlite3.connect(db, timeout=10)
    conn.executescript(SCHEMA)
    run_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO runs(run_id,started_at,status) VALUES(?,?,?)", (run_id, now(), "RUNNING")
    )
    conn.commit()
    counts = dict(read_count=0, inserted=0, duplicates=0, rejected=0)
    try:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            with Path(source).open(encoding="utf-8") as f:
                for line in f:
                    envelope = json.loads(line)
                    p, o = envelope["partition"], envelope["offset"]
                    if type(p) is not int or type(o) is not int or min(p, o) < 0:
                        raise ValueError("INVALID_OFFSET")
                    current = conn.execute(
                        "SELECT next_offset FROM checkpoints WHERE partition_id=?", (p,)
                    ).fetchone()
                    expected = current[0] if current else 0
                    counts["read_count"] += 1
                    if o < expected:
                        counts["duplicates"] += 1
                        continue
                    if o != expected:
                        raise ValueError("OFFSET_GAP")
                    try:
                        event = normalize(envelope["payload"])
                    except ValueError as e:
                        conn.execute("INSERT INTO rejected VALUES(?,?,?)", (p, o, str(e)))
                        counts["rejected"] += 1
                    else:
                        canonical = json.dumps(event, sort_keys=True, separators=(",", ":"))
                        old = conn.execute(
                            "SELECT canonical FROM events WHERE event_id=?", (event["event_id"],)
                        ).fetchone()
                        if old:
                            if old[0] != canonical:
                                raise ValueError("CONFLICTING_EVENT_ID")
                            counts["duplicates"] += 1
                        else:
                            cols = (
                                "event_id",
                                "subscriber_id",
                                "cell_id",
                                "event_ts",
                                "event_type",
                                "usage_bytes",
                                "duration_sec",
                                "charge_satang",
                                "network_type",
                            )
                            conn.execute(
                                "INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?)",
                                tuple(event[k] for k in cols) + (canonical,),
                            )
                            counts["inserted"] += 1
                    conn.execute(
                        "INSERT INTO checkpoints VALUES(?,?) ON CONFLICT(partition_id) DO UPDATE SET next_offset=excluded.next_offset",
                        (p, o + 1),
                    )
                    if fail_after is not None and counts["read_count"] == fail_after:
                        raise RuntimeError("INJECTED_CRASH")
            conn.execute(
                "UPDATE runs SET finished_at=?,status='PASS',read_count=?,inserted=?,duplicates=?,rejected=? WHERE run_id=?",
                (now(), *counts.values(), run_id),
            )
        return {"run_id": run_id, "status": "PASS", **counts}
    except Exception as e:
        # The transaction rolls back events, rejected records and offsets together.
        # Failure audit is committed separately; counts are attempted, not published.
        reason = str(e) if isinstance(e, (ValueError, RuntimeError)) else type(e).__name__
        if reason not in {"OFFSET_GAP", "CONFLICTING_EVENT_ID", "INJECTED_CRASH", "INVALID_OFFSET"}:
            reason = type(e).__name__
        with conn:
            conn.execute(
                "UPDATE runs SET finished_at=?,status='FAIL',read_count=?,error=? WHERE run_id=?",
                (now(), counts["read_count"], reason, run_id),
            )
        return {
            "run_id": run_id,
            "status": "FAIL",
            "error": reason,
            "read_count": counts["read_count"],
            "inserted": 0,
            "duplicates": 0,
            "rejected": 0,
        }
    finally:
        conn.close()


def snapshot(db):
    with closing(sqlite3.connect(db)) as c:
        n, usage, seconds, charge = c.execute(
            "SELECT count(*),coalesce(sum(usage_bytes),0),coalesce(sum(duration_sec),0),coalesce(sum(charge_satang),0) FROM events"
        ).fetchone()
        mart = c.execute(
            "SELECT coalesce(sum(event_count),0),coalesce(sum(usage_bytes),0),coalesce(sum(duration_sec),0),coalesce(sum(charge_satang),0) FROM daily_usage"
        ).fetchone()
        return {
            "events": n,
            "usage_bytes": usage,
            "duration_sec": seconds,
            "charge_satang": charge,
            "rejected": c.execute("SELECT count(*) FROM rejected").fetchone()[0],
            "checkpoints": dict(
                c.execute("SELECT partition_id,next_offset FROM checkpoints ORDER BY partition_id")
            ),
            "reconciled": tuple(mart) == (n, usage, seconds, charge),
        }


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("db")
    a.add_argument("source")
    args = a.parse_args()
    result = ingest(args.db, args.source)
    print(json.dumps(result))
    raise SystemExit(result["status"] != "PASS")
