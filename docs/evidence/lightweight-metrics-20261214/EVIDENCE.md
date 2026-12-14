# P02 lightweight data-quality metrics and notebook syntax validation

Baseline commit: 7af24b9a4fa23c7165c6cb9cd66652070569d555. Local Python 3.12, existing Ruff 0.16.3. Synthetic orders only; no customer records, cloud cluster, Kafka broker, Docker, or Spark runtime was used.

- Before: 90 Lakehouse + 24 Telecom tests passed, zero skipped.
- After: 97 Lakehouse + 24 Telecom tests passed, zero skipped.
- Five new metric tests initially failed with missing metric keys in isolated candidate trial, then passed.
- Two notebook syntax test methods include compiling all 16 tracked exports without execution and detecting deliberately invalid Python.
- Final behavior parity: 200 deterministic synthetic batches; original metrics, failure decisions and rule ordering preserved.
- Three additive metrics: rows_with_violations, rows_without_violations, missing_columns_rows. These are row-level counts; a failing batch is still blocked as before.
- Scoped lint and format check passed. Existing generated 5,249-row synthetic CSV SHA-256 unchanged: 0a84764e2cc526bc9ff6b363a750feb525b00237758e8f6361e57f544f7fb183.
- No new native Databricks run, no hosted CI run, no screenshot or performance claim. Recovery contract tests are not new live Delta recovery executions.

## Reproduce (existing Python 3.12 and Ruff 0.16.3)

    python -B src/generate_synthetic_orders.py --rows 5249 --output data/synthetic_orders.csv
    python -B -m unittest discover -s tests -v
    ruff check src tests labs/telecom
    ruff format --check src labs/telecom tests/test_row_metrics.py tests/test_notebook_syntax.py
    cd labs/telecom
    python -B -m unittest -v

## Evidence hashes (stored file bytes)

- after-format.txt: b004a97f0dd372a0e7a6b47ad48fe21aa9527174013e745021007146a0e2b7d0
- after-lint.txt: a4443afdcfb6d7363adb285762515ccf7cf50473b1a05c20c1a50f6bed4d26b0
- after-root.txt: ef34622bfde3bc0a89664061185455287ca9aeb322add159353d15931bed395e
- after-telecom.txt: 75d5822d5c081b2293c6d74095d99032bab546da1237ffebbb15cd67b8cbd28d
- before-root.txt: 9fd76f146dd0b14d07c237277fae2108ca4bee50a1fd568af5d90d6318ab32e3
- before-telecom.txt: f9dd7f62faf45cec847ac9aecdcf5872d7f5a2738c9bb67e98dddbbb2870a053
- new-contract-after.txt: 048c977b0e90eb4e950ae5d2329de49a17d7981417e537d8da1f359af4a2b817
- new-contract-before.txt: 873b13e9c8e5d3dde00c2198682892c27309bfd41af8a252062c3d829ba8edf2
- parity-final.txt: 0d77fc615a2d1eea72d0bdf2aceb708d4b7b36986983957709c0f8ee23ddc8f8

Public evidence note: local absolute traceback paths were redacted; published file hashes reflect the sanitized copies. Original logs retained in private pilot.
