import sqlite3
from contextlib import closing
import tempfile
import unittest
from pathlib import Path
from demo import run, event, envelope, write
from pipeline import normalize, ingest, snapshot


class TelecomTests(unittest.TestCase):
    def test_end_to_end_and_atomic_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = run(Path(tmp) / "run")
            self.assertEqual(r["after"]["events"], 22)
            self.assertEqual(r["after"]["rejected"], 1)
            self.assertTrue(r["after"]["reconciled"])
            with closing(sqlite3.connect(Path(tmp) / "run" / "telecom.sqlite")) as c:
                self.assertEqual(
                    c.execute("SELECT count(*) FROM runs WHERE status='FAIL'").fetchone()[0], 4
                )
                self.assertEqual(
                    c.execute(
                        "SELECT count(*) FROM events WHERE substr(event_ts,1,10)='2026-11-30'"
                    ).fetchone()[0],
                    1,
                )

    def test_v1_default(self):
        self.assertEqual(normalize(event(1))["network_type"], "UNKNOWN")

    def test_v2(self):
        self.assertEqual(normalize(event(1, 2))["network_type"], "5G")

    def test_bad_version(self):
        v = event(1)
        v["schema_version"] = 3
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_SCHEMA"):
            normalize(v)

    def test_missing_field(self):
        v = event(1)
        del v["cell_id"]
        with self.assertRaisesRegex(ValueError, "SCHEMA_FIELDS"):
            normalize(v)

    def test_negative(self):
        v = event(1)
        v["usage_bytes"] = -1
        with self.assertRaisesRegex(ValueError, "INVALID_USAGE_BYTES"):
            normalize(v)

    def test_bool_not_integer(self):
        v = event(1)
        v["duration_sec"] = True
        with self.assertRaisesRegex(ValueError, "INVALID_DURATION_SEC"):
            normalize(v)

    def test_naive_timestamp(self):
        v = event(1)
        v["event_ts"] = "2026-12-01T00:00:00"
        with self.assertRaisesRegex(ValueError, "INVALID_EVENT_TS"):
            normalize(v)

    def test_wrong_network(self):
        v = event(1, 2)
        v["network_type"] = "INVALID"
        with self.assertRaisesRegex(ValueError, "INVALID_NETWORK"):
            normalize(v)

    def test_extra_field(self):
        v = event(1)
        v["unknown"] = 1
        with self.assertRaisesRegex(ValueError, "SCHEMA_FIELDS"):
            normalize(v)

    def test_gap_after_valid_rolls_back(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t)
            db = p / "a.db"
            s = p / "a.jsonl"
            write(s, [envelope(0, 0, event(1)), envelope(0, 2, event(2))])
            self.assertEqual(ingest(db, s)["error"], "OFFSET_GAP")
            self.assertEqual(snapshot(db)["events"], 0)
            self.assertEqual(snapshot(db)["checkpoints"], {})

    def test_offset_partitions_independent(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t)
            db = p / "a.db"
            s = p / "a.jsonl"
            write(s, [envelope(0, 0, event(1)), envelope(1, 0, event(2))])
            self.assertEqual(ingest(db, s)["inserted"], 2)
            self.assertEqual(snapshot(db)["checkpoints"], {0: 1, 1: 1})


if __name__ == "__main__":
    unittest.main()
