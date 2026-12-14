import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from generate_synthetic_orders import make_order
from quality_gate import validate_orders


class RowMetricsTests(unittest.TestCase):
    def test_multiple_violations_count_one_row(self):
        rows = [make_order(i) for i in range(1, 4)]
        rows[1]["Quantity"] = "-1"
        rows[1]["Order Amount"] = "bad"
        rows[1]["Phone #"] = "SYNTHETIC"
        result = validate_orders(rows)
        self.assertFalse(result.passed)
        self.assertEqual(result.metrics["rows_with_violations"], 1)
        self.assertEqual(result.metrics["rows_without_violations"], 2)
        self.assertEqual(result.metrics["invalid_quantity"], 1)
        self.assertEqual(result.metrics["invalid_amount"], 1)
        self.assertEqual(result.metrics["sensitive_field_populated"], 1)

    def test_duplicate_and_missing_column_overlap(self):
        row = make_order(1)
        duplicate = row.copy()
        duplicate.pop("Quantity")
        result = validate_orders([row, duplicate, make_order(2)])
        self.assertEqual(
            result.failed_rules, ("missing_columns", "duplicate_business_key", "invalid_quantity")
        )
        self.assertEqual(result.metrics["missing_columns_rows"], 1)
        self.assertEqual(result.metrics["rows_with_violations"], 1)
        self.assertEqual(result.metrics["rows_without_violations"], 2)

    def test_empty_batch_is_still_failure(self):
        result = validate_orders([])
        self.assertFalse(result.passed)
        self.assertEqual(result.failed_rules, ("empty_batch",))
        self.assertEqual(result.metrics["rows_with_violations"], 0)
        self.assertEqual(result.metrics["rows_without_violations"], 0)

    def test_generator_input_and_clean_rows(self):
        result = validate_orders(make_order(i) for i in range(1, 11))
        self.assertTrue(result.passed)
        self.assertEqual(result.metrics["rows_with_violations"], 0)
        self.assertEqual(result.metrics["rows_without_violations"], 10)

    def test_distinct_invalid_rows_reconcile(self):
        rows = [make_order(i) for i in range(1, 5)]
        rows[0]["Order ID"] = ""
        rows[1]["Quantity"] = "0"
        rows[2]["Order Amount"] = "-1"
        result = validate_orders(rows)
        self.assertEqual(result.metrics["rows_with_violations"], 3)
        self.assertEqual(result.metrics["rows_without_violations"], 1)
        self.assertEqual(
            result.total_rows,
            result.metrics["rows_with_violations"] + result.metrics["rows_without_violations"],
        )
