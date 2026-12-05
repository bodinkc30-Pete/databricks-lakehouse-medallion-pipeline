"""Kafka -> Spark Structured Streaming -> atomic SQLite warehouse, synthetic CI only."""

import argparse, json, sqlite3, time, uuid, os
from pathlib import Path
from contextlib import closing
from demo import event
from pipeline import ingest, snapshot
from lag_monitor import record
from monitor_poll import PollMonitor


def prepare(root, n):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=False)
    topic = "telecom-e2e-" + uuid.uuid4().hex
    endpoint = "127.0.0.1:9092"
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(30)
    producer = Producer(
        {"bootstrap.servers": endpoint, "enable.idempotence": True, "linger.ms": 10}
    )
    errors = []
    started = time.monotonic()
    for i in range(1, n + 1):
        p = event(i, 2)
        if i == 1:
            p["event_ts"] = "2026-11-30T22:00:00Z"
        while True:
            try:
                producer.produce(
                    topic,
                    partition=(i - 1) % 2,
                    key=p["event_id"],
                    value=json.dumps(p),
                    on_delivery=lambda err, msg: errors.append(str(err)) if err else None,
                )
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    duplicate = event(2, 2)
    bad = event(n + 1, 2)
    bad["charge_satang"] = -1
    # Drain the large producer queue before injecting the final two records.
    if producer.flush(120) != 0 or errors:
        raise RuntimeError("PRODUCER_DELIVERY_FAILURE")
    for p, partition in [(duplicate, 0), (bad, 1)]:
        producer.produce(
            topic,
            partition=partition,
            key=p["event_id"],
            value=json.dumps(p),
            on_delivery=lambda err, msg: errors.append(str(err)) if err else None,
        )
    if producer.flush(120) != 0 or errors:
        raise RuntimeError("PRODUCER_DELIVERY_FAILURE")
    meta = {
        "topic": topic,
        "n": n,
        "high": {"0": (n + 1) // 2 + 1, "1": n // 2 + 1},
        "produce_seconds": round(time.monotonic() - started, 3),
    }
    (root / "source.json").write_text(json.dumps(meta))
    record(root, {int(p): v for p, v in meta["high"].items()})
    print(json.dumps(meta))


def stream(root):
    from pyspark.sql import SparkSession
    from confluent_kafka import Consumer, TopicPartition

    root = Path(root).resolve()
    meta = json.loads((root / "source.json").read_text())
    n = meta["n"]
    topic = meta["topic"]
    db = root / "sink.sqlite"
    high = {int(p): v for p, v in meta["high"].items()}
    # Independently read actual broker high watermarks, not assumed fixture counts.
    c = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "group.id": topic + "-monitor",
            "enable.auto.commit": False,
        }
    )
    try:
        observed = {
            p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=15)[1] for p in high
        }
    finally:
        c.close()
    assert observed == high
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("telecom-kafka-direct")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    crash_marker = root / "injected-after-sink"
    start = time.monotonic()
    poller = PollMonitor(root, topic)
    poller.start()

    def sink(df, batch_id):
        # Spark connector delivers broker partition + offset. Bounded micro-batches.
        spool = root / "batch.jsonl"
        with spool.open("w", encoding="utf-8") as f:
            for row in (
                df.select("partition", "offset", "value")
                .orderBy("partition", "offset")
                .toLocalIterator()
            ):
                try:
                    payload = json.loads(bytes(row.value))
                except (UnicodeError, ValueError):
                    payload = None
                f.write(
                    json.dumps(
                        {"partition": row.partition, "offset": row.offset, "payload": payload}
                    )
                    + "\n"
                )
        result = ingest(db, spool)
        if result["status"] != "PASS":
            raise RuntimeError("SINK_FAILURE:" + str(result))
        sample = record(root, observed)
        with (root / "batches.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps({"batch_id": batch_id, **result, "lag": sample["total"]}) + "\n")
        if result["inserted"] and not crash_marker.exists():
            crash_marker.write_text(str(batch_id))
            raise RuntimeError("INJECTED_AFTER_DURABLE_SINK")

    def trigger():
        q = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "127.0.0.1:9092")
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", 20000)
            .load()
            .writeStream.foreachBatch(sink)
            .option("checkpointLocation", str(root / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        try:
            if not q.awaitTermination(300):
                raise TimeoutError("SPARK_STREAM_TIMEOUT")
        finally:
            if q.isActive:
                q.stop()

    try:
        if not crash_marker.exists():
            try:
                trigger()
            except Exception as exc:
                if not crash_marker.exists() or "INJECTED_AFTER_DURABLE_SINK" not in str(exc):
                    raise
            else:
                raise AssertionError("Expected intentional failure")
        before = snapshot(db)
        assert 0 < before["events"] <= n
        trigger()
        after = snapshot(db)
        trigger()
        replay = snapshot(db)
        expected_sum = n * (n + 1) // 2
        assert after["events"] == n and after["rejected"] == 1 and after["reconciled"]
        assert (
            after["usage_bytes"] == 1000 * expected_sum
            and after["charge_satang"] == 10 * expected_sum
        )
        assert after["checkpoints"] == observed and replay == after
        samples = [json.loads(l) for l in (root / "lag.jsonl").read_text().splitlines()]
        alerts = [json.loads(l) for l in (root / "alerts.jsonl").read_text().splitlines()]
        batches = [json.loads(l) for l in (root / "batches.jsonl").read_text().splitlines()]
        assert (
            samples[0]["state"] == "ALARM"
            and samples[-1]["total"] == 0
            and alerts[-1]["state"] == "OK"
        )
        assert any(b["duplicates"] >= 1 and b["inserted"] == 0 for b in batches), (
            "Expected replay of durable batch"
        )
        polled = poller.finish()
        assert len(polled) >= 2 and polled[0]["state"] == "ALARM" and polled[-1]["total"] == 0
        report = {
            "poll_samples": len(polled),
            "poll_alert_transitions": [x["state"] for x in polled if x["transition"]],
            "status": "PASS",
            "source": "real Kafka broker",
            "spark_version": spark.version,
            "input_messages": n + 2,
            "after_crash": before,
            "final": after,
            "replay_equal": True,
            "lag_samples": len(samples),
            "alert_transitions": [x["state"] for x in alerts],
            "final_lag": samples[-1]["total"],
            "stream_seconds_including_recovery": round(time.monotonic() - start, 3),
            "batch_attempts": len(batches),
        }
        (root / "stream-result.json").write_text(json.dumps(report, indent=2))
        print("E2E_RESULT=" + json.dumps(report))
    finally:
        poller.stop_event.set()
        poller.thread.join(45)
        spark.stop()


def publish(root):
    root = Path(root)
    meta = json.loads((root / "source.json").read_text())
    r = json.loads((root / "stream-result.json").read_text())
    assert (
        r["status"] == "PASS"
        and r["final_lag"] == 0
        and r["final"] == json.loads(json.dumps(snapshot(root / "sink.sqlite")))
    )
    assert r["final"]["events"] == meta["n"]
    with closing(sqlite3.connect(root / "sink.sqlite")) as c:
        rows = c.execute("SELECT * FROM daily_usage ORDER BY 1,2,3").fetchall()
    (root / "mart.json").write_text(json.dumps(rows, indent=2))
    marker = {
        "status": "PUBLISHED",
        "events": meta["n"],
        "mart_groups": len(rows),
        "scope": "local synthetic mart",
    }
    (root / "publication.json").write_text(json.dumps(marker))
    print("PUBLISH_RESULT=" + json.dumps(marker))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("stage", choices=["prepare", "stream", "publish"])
    p.add_argument("root")
    p.add_argument("--rows", type=int, default=100000)
    a = p.parse_args()
    if a.stage == "prepare":
        prepare(a.root, a.rows)
    elif a.stage == "stream":
        stream(a.root)
    else:
        publish(a.root)
