import tempfile
import unittest
from pathlib import Path

from demo import envelope, event, write
from lag_monitor import evaluate
from pipeline import ingest, snapshot


class EngineeringContracts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "test.sqlite"
        self.source = self.root / "batch.jsonl"
        write(self.source, [envelope(0, 0, event(1))])
        self.assertEqual(ingest(self.db, self.source)["status"], "PASS")
        self.baseline = snapshot(self.db)

    def test_conflicting_event_rolls_back_prior_valid_event(self):
        bad = event(1)
        bad["charge_satang"] += 1
        write(self.source, [envelope(0, 1, event(2)), envelope(0, 2, bad)])
        self.assertEqual(ingest(self.db, self.source)["error"], "CONFLICTING_EVENT_ID")
        self.assertEqual(snapshot(self.db), self.baseline)

    def test_crash_rolls_back_rejected_record_and_offsets(self):
        bad = event(2)
        bad["charge_satang"] = -1
        write(self.source, [envelope(0, 1, bad), envelope(0, 2, event(3))])
        self.assertEqual(ingest(self.db, self.source, fail_after=1)["error"], "INJECTED_CRASH")
        self.assertEqual(snapshot(self.db), self.baseline)
        self.assertEqual(ingest(self.db, self.source)["rejected"], 1)
        recovered = snapshot(self.db)
        self.assertEqual(recovered["checkpoints"], {0: 3})
        self.assertEqual(ingest(self.db, self.source)["inserted"], 0)
        self.assertEqual(snapshot(self.db), recovered)

    def test_malformed_json_rolls_back_valid_prefix(self):
        write(self.source, [envelope(0, 1, event(2))])
        with self.source.open("a", encoding="utf-8") as fh:
            fh.write("{invalid\n")
        self.assertEqual(ingest(self.db, self.source)["status"], "FAIL")
        self.assertEqual(snapshot(self.db), self.baseline)

    def test_schema_version_boolean_rejected(self):
        bad = event(2)
        bad["schema_version"] = True
        write(self.source, [envelope(0, 1, bad)])
        self.assertEqual(ingest(self.db, self.source)["rejected"], 1)
        self.assertEqual(snapshot(self.db)["events"], 1)

    def test_unknown_partition_checkpoint_rejected(self):
        with self.assertRaisesRegex(ValueError, "CHECKPOINT_OUT_OF_RANGE"):
            evaluate({0: 10}, {1: 2})

    def test_negative_high_watermark_rejected(self):
        with self.assertRaisesRegex(ValueError, "CHECKPOINT_OUT_OF_RANGE"):
            evaluate({0: -1}, {})

    def test_lag_threshold_boundary(self):
        self.assertEqual(evaluate({0: 999}, {})["state"], "OK")
        self.assertEqual(evaluate({0: 1000}, {})["state"], "ALARM")

    def test_invalid_threshold_rejected(self):
        for threshold in (0, -1, True, 1.5):
            with self.subTest(threshold=threshold):
                with self.assertRaisesRegex(ValueError, "INVALID_THRESHOLD"):
                    evaluate({0: 10}, {}, threshold)
