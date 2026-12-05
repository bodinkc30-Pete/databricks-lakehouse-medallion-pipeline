import unittest, tempfile, json
from pathlib import Path
from lag_monitor import evaluate, record


class TestLag(unittest.TestCase):
    def test_alarm(self):
        self.assertEqual(evaluate({0: 1000, 1: 1}, {})["state"], "ALARM")

    def test_ok(self):
        self.assertEqual(evaluate({0: 10}, {0: 10})["total"], 0)

    def test_negative(self):
        with self.assertRaises(ValueError):
            evaluate({0: 10}, {0: 11})

    def test_transition(self):
        with tempfile.TemporaryDirectory() as t:
            record(t, {0: 1200})
            record(t, {0: 1300})
            self.assertEqual(len((Path(t) / "alerts.jsonl").read_text().splitlines()), 1)
