"""Actual Spark Structured Streaming file-source micro-batch lab.
Uses a local checkpoint and a replay-safe SQLite sink. Not Kafka or HDFS.
Run against a fresh output directory.
"""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from pyspark.sql import SparkSession, types as T


def main(db, root):
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=False)
    source = root / "source"
    source.mkdir()
    target = root / "stream.sqlite"
    with closing(sqlite3.connect(db)) as conn:
        accepted = conn.execute(
            "SELECT event_id,usage_bytes,charge_satang FROM events ORDER BY event_id"
        ).fetchall()

    def write(name, rows):
        (source / name).write_text(
            "".join(
                json.dumps(dict(event_id=r[0], usage_bytes=r[1], charge_satang=r[2])) + "\n"
                for r in rows
            ),
            encoding="utf-8",
        )

    with closing(sqlite3.connect(target)) as c:
        c.executescript(
            "CREATE TABLE events(event_id TEXT PRIMARY KEY,usage_bytes INTEGER,charge_satang INTEGER); CREATE TABLE batches(batch_id INTEGER PRIMARY KEY,row_count INTEGER);"
        )
        c.commit()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("telecom-file-stream")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    schema = T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("usage_bytes", T.LongType(), False),
            T.StructField("charge_satang", T.LongType(), False),
        ]
    )

    def sink(df, batch_id):
        # foreachBatch is at-least-once. The sink records batch id atomically with writes.
        with closing(sqlite3.connect(target)) as c, c:
            if c.execute("SELECT 1 FROM batches WHERE batch_id=?", (batch_id,)).fetchone():
                return
            rows = [
                tuple(r) for r in df.select("event_id", "usage_bytes", "charge_satang").collect()
            ]
            for r in rows:
                old = c.execute(
                    "SELECT usage_bytes,charge_satang FROM events WHERE event_id=?", (r[0],)
                ).fetchone()
                if old and old != r[1:]:
                    raise ValueError("CONFLICTING_EVENT_ID")
                c.execute("INSERT OR IGNORE INTO events VALUES(?,?,?)", r)
            c.execute("INSERT INTO batches VALUES(?,?)", (batch_id, len(rows)))

    def trigger():
        query = (
            spark.readStream.schema(schema)
            .json(source.as_uri())
            .writeStream.foreachBatch(sink)
            .option("checkpointLocation", (root / "checkpoint").as_uri())
            .trigger(availableNow=True)
            .start()
        )
        if not query.awaitTermination(90):
            query.stop()
            raise RuntimeError("stream timeout")

    def totals():
        with closing(sqlite3.connect(target)) as c:
            return list(
                c.execute(
                    "SELECT count(*),coalesce(sum(usage_bytes),0),coalesce(sum(charge_satang),0) FROM events"
                ).fetchone()
            )

    try:
        write("part1.json", accepted[:10])
        trigger()
        before = totals()
        assert before[0] == 10
        write("part2.json", accepted[10:] + accepted[:1])
        trigger()
        after = totals()
        trigger()
        replay = totals()
        assert after == [22, 254000, 2540] and replay == after
        report = {
            "mode": "Spark Structured Streaming local file source",
            "spark_version": spark.version,
            "first": before,
            "second": after,
            "no_new_file_replay": replay,
            "checkpoint_restart": "PASS",
            "duplicate_event": "PASS",
            "reconciliation": "PASS",
        }
        (root / "result.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("db")
    p.add_argument("output")
    a = p.parse_args()
    main(a.db, a.output)
