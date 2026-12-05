"""Disposable real Kafka broker lab, loopback only, synthetic records."""

import argparse, json, time, uuid
from pathlib import Path
from confluent_kafka import Producer, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from demo import event, envelope, write
from pipeline import ingest, snapshot


def main(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    endpoint = "127.0.0.1:9092"
    topic = "telecom-" + uuid.uuid4().hex
    group = topic + "-group"
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(30)
    producer = Producer({"bootstrap.servers": endpoint, "enable.idempotence": True})
    expected = [(i % 2, event(i + 1)) for i in range(20)]
    late = event(21, 2)
    late["event_ts"] = "2026-11-30T22:00:00Z"
    bad = event(22, 2)
    bad["charge_satang"] = -1
    expected += [(0, late), (1, bad), (0, event(1)), (1, event(23, 2))]
    errors = []
    for partition, payload in expected:
        producer.produce(
            topic,
            partition=partition,
            key=payload["event_id"],
            value=json.dumps(payload),
            on_delivery=lambda err, msg: errors.append(str(err)) if err else None,
        )
    assert producer.flush(30) == 0 and not errors
    config = {
        "bootstrap.servers": endpoint,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }
    db = root / "sink.sqlite"
    spool = root / "current.jsonl"

    def consume_one(c, deadline):
        while time.monotonic() < deadline:
            m = c.poll(1)
            if m is None:
                continue
            if m.error():
                raise RuntimeError(str(m.error()))
            return m
        raise TimeoutError("Kafka poll timeout")

    def apply(m):
        write(spool, [envelope(m.partition(), m.offset(), json.loads(m.value()))])
        result = ingest(db, spool)
        assert result["status"] == "PASS", result
        return result

    def consumer():
        c = Consumer(config)
        c.subscribe([topic])
        return c

    c = consumer()
    try:
        first = consume_one(c, time.monotonic() + 60)
        first_result = apply(first)
        assert first_result["inserted"] == 1
        first_key = (first.partition(), first.offset())
        # Simulate interruption after durable SQLite commit, before broker offset commit.
    finally:
        c.close()
    c = consumer()
    replay_seen = False
    try:
        deadline = time.monotonic() + 90
        for _ in range(24):
            m = consume_one(c, deadline)
            result = apply(m)
            if (m.partition(), m.offset()) == first_key:
                assert result["inserted"] == 0 and result["duplicates"] == 1
                replay_seen = True
            offsets = c.commit(message=m, asynchronous=False)
            assert offsets and all(not x.error for x in offsets)
        positions = c.committed([TopicPartition(topic, 0), TopicPartition(topic, 1)], timeout=10)
        committed = {p.partition: p.offset for p in positions}
        high = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in (0, 1)}
    finally:
        c.close()
    state = snapshot(db)
    assert replay_seen and state["events"] == 22 and state["rejected"] == 1
    assert state["charge_satang"] == 2540 and state["usage_bytes"] == 254000 and state["reconciled"]
    assert committed == high == {0: 12, 1: 12} and state["checkpoints"] == committed
    report = {
        "scope": "single disposable real Kafka broker",
        "produced": 24,
        "partitions": 2,
        "first_sink_commit_before_broker_commit": first_result,
        "replay_seen": replay_seen,
        "committed_offsets": committed,
        "high_watermarks": high,
        "consumer_lag": {p: high[p] - committed[p] for p in high},
        "sink": state,
        "status": "PASS",
    }
    (root / "result.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("output")
    a = p.parse_args()
    main(a.output)
