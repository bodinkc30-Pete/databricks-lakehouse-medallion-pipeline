"""Bounded polling observer for the disposable Kafka-Spark lab.

Use actual broker high watermarks and the sink's committed checkpoint.
Spark Kafka does not commit normal consumer group offsets. No external alerts.
"""

import json, sqlite3, threading
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from lag_monitor import evaluate


class PollMonitor:
    def __init__(self, root, topic, interval=5):
        self.root = Path(root)
        self.topic = topic
        self.interval = interval
        self.stop_event = threading.Event()
        self.samples = []
        self.errors = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer(
            {
                "bootstrap.servers": "127.0.0.1:9092",
                "group.id": self.topic + "-poll-monitor",
                "enable.auto.commit": False,
            }
        )
        try:
            while not self.stop_event.is_set():
                self._sample(c, TopicPartition)
                self.stop_event.wait(self.interval)
            self._sample(c, TopicPartition)
        except Exception as exc:
            self.errors.append(type(exc).__name__ + ":" + str(exc))
        finally:
            c.close()

    def _sample(self, c, TopicPartition):
        high = {
            p: c.get_watermark_offsets(TopicPartition(self.topic, p), timeout=10)[1] for p in (0, 1)
        }
        durable = {}
        db = self.root / "sink.sqlite"
        if db.exists():
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=10)) as conn:
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='checkpoints'"
                ).fetchone():
                    durable = dict(conn.execute("SELECT partition_id,next_offset FROM checkpoints"))
        r = evaluate(high, durable)
        r.update(
            {"time_utc": datetime.now(timezone.utc).isoformat(), "high": high, "durable": durable}
        )
        r["transition"] = not self.samples or r["state"] != self.samples[-1]["state"]
        self.samples.append(r)
        with (self.root / "polling.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(r) + "\n")
        if r["transition"]:
            with (self.root / "poll-alerts.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps(r) + "\n")

    def start(self):
        self.thread.start()

    def finish(self):
        self.stop_event.set()
        self.thread.join(45)
        if self.thread.is_alive():
            raise TimeoutError("POLL_MONITOR_STOP_TIMEOUT")
        if self.errors:
            raise RuntimeError("POLL_MONITOR_FAILURE:" + str(self.errors))
        if not self.samples:
            raise RuntimeError("POLL_MONITOR_NO_SAMPLES")
        return self.samples
