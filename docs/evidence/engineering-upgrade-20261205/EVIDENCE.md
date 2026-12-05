# P02 engineering upgrade — 5 December 2026

Baseline: 738b4ca. Synthetic data only; no new Databricks cluster or company data.

- Baseline 90 Lakehouse + 16 Telecom tests passed after regenerating the fictional CSV.
- After 90 Lakehouse + 24 Telecom tests passed, zero skips.
- Ruff baseline: 139 findings; scoped lint passes after formatting with eight documented legacy exceptions. Notebook formatting excluded.
- AST parity: 44/44 before the intentional lag-threshold validation fix.
- New contract test found four invalid threshold subcases accepted; positive integer validation now rejects them.
- Synthetic CSV SHA256 unchanged: 0a84764e2cc526bc9ff6b363a750feb525b00237758e8f6361e57f544f7fb183.
- Root and telecom Python 3.12 dependency locks; Airflow retains its separate constrained environment.
- These screenshots are browser captures of actual local test logs, not native terminal screenshots.
- No speedup claim. No fresh cloud Databricks run. Hosted runtime acceptance is separately tracked by GitHub Actions.

![Before](before-log-view.png)
![After](after-log-view.png)

[Baseline](before-root-complete.txt) | [Failure reproduction](new-contract-before.txt) | [Lakehouse regression](after-root.txt) | [Telecom regression](after-telecom.txt) | [AST parity before fix](ast-parity.txt)

## Reproduce
    uv sync --locked --python 3.12
    uv run --locked python src/generate_synthetic_orders.py --rows 5249 --output data/synthetic_orders.csv
    uv run --locked python -m unittest discover -s tests -v
    uv run --locked ruff check src tests labs/telecom
    uv run --locked ruff format --check src labs/telecom
    cd labs/telecom
    python -m unittest -v
    uv sync --locked --python 3.12

Runtime workflows require Linux, Java 17 and disposable broker/HDFS containers. Rollback via revert; no schema migration.

## Hosted runtime acceptance

All six jobs across three workflows passed on tested code commit eadb5e1717ed725932a94f96203d98d9a137c577. Eight downloaded artifact records independently checked. Kafka-Spark-Airflow published 100,000 synthetic events from 100,002 messages, reconciled totals, replay equal, final durable sink lag zero, recovery-inclusive stream time 16.012 seconds (not a comparative benchmark). HiveServer2 on actual HDFS passed.

- [Repository CI](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47545412850)
- [Telecom lab](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47545412887)
- [End-to-end](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47545412825)
- [Selected artifact records and original artifact hashes](runtime-acceptance.txt)

![Actual GitHub Actions public run page](github-actions-e2e.png)
![Browser viewer of actual runtime artifacts](runtime-log-view.png)

No fresh native Spark/Airflow/Databricks UI capture; prior native evidence retained. No new Databricks execution or production-scale claim.

## SHA-256 (LF-normalized committed evidence)
- after-lint.txt: 82b3e6a6c090a57601d22943bd23fca9218d1031dbe5a7b754092f9a156b4f18
- after-log-view.png: 15b4e90e470c4cda0fa24dc078f66b4e32972779f65aa0c14d0375b7a6ed1193
- after-root.txt: d64c3edd1c5e7f8f76324a937da9097a239e8222381f0dec940a2f2df942c898
- after-telecom.txt: a43699c895e3f08d6305816fdd094e20a39e9fc22650e86494479283eec90460
- ast-parity.txt: 38dd6360490ba9d0e6991fc02ee27845f2cdc0cfd5af28cc2aeb5270ec26591a
- before-lint.txt: 51d4a8b99c0fb4276bb627fccabe7871270e77613250240880dce0b071d13754
- before-log-view.png: e1fbf08a323c2881a219a59772e896c8c2dff259b919c2e2fd32f457f475298b
- before-root-complete.txt: 1cbd8ecebfba936adb1596087e8572f40d65f1fb4da084e6d9693d7aaba2b604
- before-root.txt: 14e3e0dd292f80fd480f547f1b05bbd3f5673072990f4f2a3ef49c90fc7fdef6
- before-telecom.txt: 680b710a94229a8f4ff9e9f63d3ca6d750883eea61398f116079b0ba652f578a
- github-actions-e2e.png: cf941e0a2a2fd40a3d5da7caae6f298ed40cf1f3a327dd413672571d6a012829
- new-contract-before.txt: 1244925a64e24cdaf42f2c2cc6024b3506d5ea13ea5b10c255b2dffe61b2d010
- runtime-acceptance.txt: f9ddf54412123b5893ab6a29fcfb2565563aaeffd72074a5af7ead2fc993a3c0
- runtime-log-view.png: f7d9ce30707a52aea11998b7e3185d2f489e9a41c314f35d1ff7de2b30eea699
