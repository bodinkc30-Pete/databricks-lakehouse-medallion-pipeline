import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class NotebookSyntaxTests(unittest.TestCase):
    def test_all_exported_notebooks_compile_without_execution(self):
        notebooks = sorted((ROOT / "notebooks").glob("*.py"))
        self.assertTrue(notebooks, "No notebook exports found")
        for notebook in notebooks:
            with self.subTest(notebook=notebook.name):
                compile(notebook.read_bytes(), str(notebook), "exec", dont_inherit=True)

    def test_invalid_syntax_is_detected(self):
        with self.assertRaises(SyntaxError):
            compile("if True print(1)", "synthetic_invalid.py", "exec", dont_inherit=True)
