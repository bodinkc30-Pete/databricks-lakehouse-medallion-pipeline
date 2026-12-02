# Evidence review and acceptance - 2026-12-02

Portfolio P02 / development Project07. Reviewer: AI-assisted evidence review at the repository owner's request. Prior manual operator and original screenshot capture dates are not independently authenticated. Baseline: 49b54bd6850123d413a5b4834a81dd7564502ffb. This is a historical evidence review and local regression, not a new Databricks execution.

## Screenshot inventory (37 original PNGs)

| Relative path under docs/screenshots | Observed evidence | Disposition |
|---|---|---|
| bronze/bronze_ingestion.png | 5,249 rows written | Historical notebook, capture time not independently linked |
| silver/silver_transformation.png | 5,249 rows written | Historical notebook |
| gold/gold_fact_order_lines.png | 5,249 rows and distinct composite keys | Cropped: row-level data removed |
| data-quality/data_quality_summary.png | Four rules, zero failed rows, 5,249 rows | Historical aggregate evidence |
| incremental/cdf_checkpoint_decision.png | Last/latest versions 8/8, no new changes | Historical SQL output |
| incremental/cdf_incremental_changes.png | Update postimage and insert, versions 6 and 7 | Opaque redaction: identifiers, quantity and amount |
| scd2/scd2_recovery.png | Two versions, one current, one closed | Historical synthetic test output |
| monitoring/pipeline_success.png | 5,249 read/written, zero rejected | Historical audit output |
| troubleshooting/read_source_failure.png | READ_SOURCE failed, TABLE_OR_VIEW_NOT_FOUND | Historical failure; do not claim linked recovery without evidence |
| jobs-workflows/project07_medallion_four_tasks_success.png | Four tasks succeeded | Historical job graph |
| jobs-workflows/project07_qa_fail_gold_skipped.png | QA failed, Gold skipped | Historical job graph |
| jobs-workflows/project07_phase1_gold_star_schema_success.png | Five tasks succeeded, run 550776463220984 | Historical job, Nov 11 |
| jobs-workflows/project07_phase1_gold_tables_catalog.png | Eight sandbox tables including five fact/dim tables | Historical catalog |
| jobs-workflows/project07_phase2_three_verified_runs.png | Bootstrap, delta, replay | ID prefixes agree with Phase2 JSON |
| jobs-workflows/project07_phase3_four_scenarios_results.png | Two expected failures, two successes | Four full IDs agree with Phase3 JSON |
| jobs-workflows/project07_phase3_failure_duplicate.png | QA failed, Gold skipped, two attempts | Phase3 graph; ID not displayed |
| jobs-workflows/project07_phase3_failure_null.png | QA failed, Gold skipped | Phase3 graph; ID not displayed |
| jobs-workflows/project07_phase3_success_recovery.png | Three tasks succeeded | Phase3 graph; ID not displayed |
| jobs-workflows/project07_phase4_monitor_two_runs_success.png | Two successful monitor runs | Full IDs agree with Phase4 JSON |
| jobs-workflows/project07_p5_crash_recovery_replay_results.png | Failed crash, successful recover/replay | ID prefixes agree with P5 JSON |
| jobs-workflows/project07_p6_lab02_crash_watermark_recovery_replay.png | Failed crash, successful recover/replay | ID prefixes agree with P6 JSON |
| performance/performance_benchmark.png | Capture TODO checklist, not benchmark | WITHDRAWN, file removed |
| performance/performance_improvement_summary.png | Recorded timing comparisons | Historical sample; not independently reproduced or generalized |
| performance/01_shuffle_hashpartitioning_16.png | Hash partitioning 16 | Historical plan fragment, not timing proof |
| performance/02_shuffle_single_partition.png | SinglePartition | Historical plan fragment |
| performance/03_executor_broadcast.png | EXECUTOR_BROADCAST | Historical plan fragment |
| performance/04_photon_broadcast_hash_join.png | PhotonBroadcastHashJoin | Historical plan fragment |
| performance/05_photon_fully_supported.png | Photon support and statistics | Historical plan fragment |
| reliability/lab01_schema_drift.png | Four scenarios reconciled, normalization | Historical lab summary |
| reliability/lab02_idempotency_delta_merge.png | 50 to 100 duplicate append; restored 50, zero-change MERGEs | Historical lab summary |
| reliability/lab03_null_spike_dq_threshold.png | PASS/WARN/ERROR, 95 valid/5 rejected | Historical in-memory lab |
| reliability/lab04_late_arriving_data.png | 3 routing + 5 boundary cases, zero duplicate groups | Historical in-memory lab |
| reliability/lab05_bad_watermark.png | 2 skipped of 3, restored 3, zero duplicates | Cropped: row-level table removed |
| reliability/lab06_referential_integrity.png | One orphan detected, zero after correction, 20 recovered | Cropped: row-level table removed |
| reliability/lab07_range_business_rule.png | Invalid quantities detected; 20 recovered, zero invalid | Cropped: row-level table removed |
| reliability/reliability_test_executive_summary.png | 7/7 controlled labs recorded PASS | Historical summary, not fresh run |
| ci/github_actions_success.png | Originally incorrect; replaced with public GitHub Actions summary | Run 43232135164, baseline SHA, recaptured Dec 2 |

## Traceable technical cases

- Gold fact/dimension reconciliation: [SQL result](phase1_gold_schema_reconciliation_result.json). 5,249 rows, zero missing FKs, matching synthetic source totals. Distinct from the older notebook screenshots.
- Incremental load: [Delta history and run IDs](phase2_incremental_merge_validated.json). 20 inserts and 3 updates; replay 0/0, 5,269 target rows and keys.
- QA safe publish: [Four scenario record](phase3_qa_recovery_publish_validated.json). Expected duplicate/NULL failures blocked Gold, v1 remained active, clean recovery promoted v2.
- Monitoring: [Run and SQL record](phase4_monitoring_alert_replay_validated.json). 4 distinct source runs, 3 internal alerts, 2 recovered incidents; no external delivery or scheduled polling.
- Partial commit recovery: [P5](p5_crash_after_merge_recovery_validated.json) and [P6](p6_crash_after_watermark_state_machine_validated.json). Recovery/replay preserve keys and completion integrity; no cross-table ACID or automated repair claim.

## Remediation and validation
1. Replaced incorrect CI image; [repair commit](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/commit/ae14e80a5ff46afd7ead4d08f443b0adb17233eb), [hosted CI success](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/46825135238).
2. Withdrew mislabeled benchmark screenshot; no fabricated replacement. Existing improvement table is not a substitute for full benchmark coverage.
3. Cropped four screenshots and applied opaque redaction to one screenshot. Unverified business identifiers and transaction values are not published in these current versions. No original result metrics altered. Original files backed up privately and hashes recorded locally; not committed.
4. Python 3.12.10: python -B -m unittest discover -s tests -v. After privacy repair, 90 tests, OK, 1.384 seconds, exit 0. git diff --check exit 0. These are local repository tests, not live Spark validation.
5. Git history may still expose previous image versions. No history rewrite, force push or claim of complete deletion. Additional privacy review of historical data and published artifacts is required.

## Interview use
HR: explain business objective and actual personal contribution; distinguish AI assistance.
DE: explain composite grain, guarded MERGE, QA-gated publication and incomplete batch recovery.
DA: explain verified fact/dimension totals and last-good Gold snapshot.
QA: expected failure vs unexpected failure, regression, quarantine and reconciliation.
Ops: identify failing run/task, distinguish deterministic data defects from transient errors, verify recovery.
Technical lead: separate transaction boundaries, explain what remains unproven.

Status: all 37 original images visually reviewed; 36 retained after correction/removal. Visual inspection does not authenticate original capture or constitute a fresh cloud run. Historical records and privacy boundaries remain explicit. Candidate independent hands-on demonstration remains outstanding.