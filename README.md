# Databricks Lakehouse Medallion Pipeline

[![Project 07 CI](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/workflows/ci.yml)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-EF3E3E?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-Compute-E25A1C?logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Python%20API-3776AB?logo=python&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark%20SQL-SQL-4479A1)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20Tables-00ADD8)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governance-6C63FF)

**Production-style Databricks Lakehouse data engineering project built on Apache Spark.**

**E-commerce Orders CSV → Bronze → Silver → Gold → CDC / SCD2 / DQ / Monitoring / Reliability / Performance Tuning**

| Platform identity | Technology used in this repository |
|---|---|
| Lakehouse platform | **Databricks** |
| Distributed compute engine | **Apache Spark** |
| Data engineering APIs | **PySpark + Spark SQL** |
| Table/storage layer | **Delta Lake** |
| Governance/catalog | **Unity Catalog** |
| Data architecture | **Medallion: Bronze → Silver → Gold** |

> **GitHub Languages note:** PySpark source is counted as **Python** and Spark SQL source is counted as **SQL**. Databricks, Apache Spark, Delta Lake, and Unity Catalog are platform/framework technologies, so they are proven here through implementation, architecture, execution output, and screenshots rather than the Languages bar.

## Telecom engineering practice extension - 3 Dec 2026

Phase 2: real Kafka to Spark Structured Streaming to Airflow dag.test and atomic warehouse publication, 100,000 accepted events after checkpoint replay; periodic lag polling ALARM to OK; HiveServer2 external table on HDFS passed separately. Local SQLite scale passed 100k and 1M. [Phase 2 verified results and limitations](docs/evidence/telecom-phase2-20261203/ACCEPTANCE.md).

Synthetic telecom event ingestion, atomic offsets, schema evolution, rejection, failure/recovery, SQL reconciliation and actual local PySpark 3.5.9 batch execution. 12/12 tests; 22 accepted events, 8 Spark aggregate groups. Windows file streaming blocked by Hadoop NativeIO; Linux CI passed Bash, Spark file streaming, embedded Hive catalog and real single-broker Kafka recovery. HDFS initial readiness failed; diagnostic retry passed (20 rows, matching SHA-256). All three telecom CI jobs passed. Cloudera not deployed. [Hosted runtime acceptance](docs/evidence/telecom-20261203/HOSTED_ACCEPTANCE.md). [Lab and reproduction](labs/telecom/README.md) | [Actual evidence](labs/telecom/evidence/EXECUTION_20261203.md).

### Databricks / Spark Execution Evidence

<p align="center">
  <a href="docs/screenshots/bronze/bronze_ingestion.png"><img src="docs/screenshots/bronze/bronze_ingestion.png" width="48%" alt="Databricks Bronze ingestion evidence"></a>
  <a href="docs/screenshots/performance/04_photon_broadcast_hash_join.png"><img src="docs/screenshots/performance/04_photon_broadcast_hash_join.png" width="48%" alt="Apache Spark and Photon physical plan evidence"></a>
</p>

**Left:** Databricks Bronze ingestion and Delta table execution evidence.

**Right:** Apache Spark physical-plan evidence showing a Photon-supported broadcast hash join.

---

## Recruiter Quick Evidence

| Capability | Implementation | Execution evidence |
|---|---|---|
| Apache Spark / PySpark | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [Bronze ingestion](docs/screenshots/bronze/bronze_ingestion.png) |
| Spark SQL / Delta MERGE | [`sql/01_incremental_merge.sql`](sql/01_incremental_merge.sql) | [Incremental changes](docs/screenshots/incremental/cdf_incremental_changes.png) |
| CDC / Watermark / Checkpoint | [`sql/02_cdc_watermark.sql`](sql/02_cdc_watermark.sql) | [Checkpoint decision](docs/screenshots/incremental/cdf_checkpoint_decision.png) |
| SCD Type 2 / Recovery | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [SCD2 recovery](docs/screenshots/scd2/scd2_recovery.png) |
| Data Quality | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [DQ summary](docs/screenshots/data-quality/data_quality_summary.png) |
| Monitoring / Audit | [`sql/03_monitoring_audit.sql`](sql/03_monitoring_audit.sql) | [Pipeline success](docs/screenshots/monitoring/pipeline_success.png) |
| Troubleshooting | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [Failure evidence](docs/screenshots/troubleshooting/read_source_failure.png) |
| Reliability testing | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [7/7 executive summary](docs/screenshots/reliability/reliability_test_executive_summary.png) |
| Performance tuning | [`notebooks/01_spark_foundation.py`](notebooks/01_spark_foundation.py) | [Before/after summary](docs/screenshots/performance/performance_improvement_summary.png) |
| CI / automated repository validation | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) + [`tests/test_repository_contract.py`](tests/test_repository_contract.py) | [GitHub Actions SUCCESS](docs/screenshots/ci/github_actions_success.png) |

**Engineering lifecycle**

`DESIGN -> BUILD -> RUN -> TEST -> BREAK -> DETECT -> DIAGNOSE -> FIX -> RECOVER -> VERIFY -> OPTIMIZE -> CAPTURE EVIDENCE`

**Engineering truths used in this project**

`Pipeline SUCCESS != Data Quality PASS` · `Retry != Idempotency` · `Schema accepted != Data correct` · `Fast job != Efficient job` · `Code exists != Evidence exists`

---

## Technology Stack

- Apache Spark / PySpark
- Spark SQL
- Databricks
- Delta Lake
- Unity Catalog
- Photon
- Medallion Architecture
- Delta MERGE / UPSERT
- Delta Change Data Feed concepts

---

## Source Dataset

Main dataset: E-commerce Orders CSV

Observed source characteristics:

- ~5,249 rows
- ~65 source columns
- Source column names include spaces and special characters
- Initial Delta ingestion hit `DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES`

The pipeline therefore normalizes column names before the Bronze Delta write.

---

## Architecture

Detailed Mermaid architecture:

[`docs/architecture/lakehouse_architecture.md`](docs/architecture/lakehouse_architecture.md)

High-level flow:

```text
E-commerce Orders CSV
        |
        v
Bronze: workspace.bronze.orders_raw
        |
        v
Silver: workspace.silver.orders_clean
        |
        v
Gold:
- fact_order_lines
- dim_product
- dim_sku
- daily_sales
- channel_performance
        |
        +--> Incremental / CDC
        +--> SCD2 / Recovery
        +--> Data Quality
        +--> Reliability / Failure Testing
        +--> Monitoring / Audit
        +--> Troubleshooting
        +--> Performance Tuning
```

---

## Bronze Layer

Primary table:

```text
workspace.bronze.orders_raw
```

Evidence:

![Bronze ingestion](docs/screenshots/bronze/bronze_ingestion.png)

Final evidence shows:

```text
Created table: workspace.bronze.orders_raw
Rows: 5249
```

---

## Silver Layer

Primary table:

```text
workspace.silver.orders_clean
```

Evidence:

![Silver transformation](docs/screenshots/silver/silver_transformation.png)

Final evidence shows:

```text
Created table: workspace.silver.orders_clean
Rows: 5249
```

---

## Gold Layer

Important Gold objects include:

```text
workspace.gold.fact_order_lines
workspace.gold.dim_product
workspace.gold.dim_sku
workspace.gold.daily_sales
workspace.gold.channel_performance
```

Gold fact evidence:

![Gold fact order lines](docs/screenshots/gold/gold_fact_order_lines.png)

Observed validation:

```text
fact_order_lines rows: 5249
Distinct order + sku: 5249
```

This supports the intended `(order_id, sku_id)` grain in the final run.

---

## Incremental Processing / CDC

Checkpoint object:

```text
workspace.gold.cdf_checkpoint
```

CDF evidence:

![CDF incremental changes](docs/screenshots/incremental/cdf_incremental_changes.png)

Observed CDF fields include:

```text
_change_type
_commit_version
_commit_timestamp
```

with change types such as:

```text
update_postimage
insert
```

Checkpoint decision evidence:

![CDF checkpoint decision](docs/screenshots/incremental/cdf_checkpoint_decision.png)

Observed decision:

```text
last_processed_version = 8
latest_version         = 8
new_versions_available = 0
pipeline_action        = NO_NEW_CHANGES
```

This provides evidence of checkpoint-driven incremental processing and a safe no-op when no new Delta version is available.

---

## SCD Type 2 / Recovery

Recovery sandbox:

```text
workspace.gold.dim_sku_scd2_recovery_sandbox
```

Evidence:

![SCD2 recovery](docs/screenshots/scd2/scd2_recovery.png)

Final validation:

```text
Version count: 2
Current version count: 1
Closed historical versions: 1
Portfolio SCD2 status: PASS
```

Additional lifecycle validation:

```text
Duplicate current SKU count : 0
Current rows with valid_to   : 0
Closed rows missing valid_to : 0
SCD2 validation status       : PASS
```

---

## Data Quality

Persisted summary:

```text
workspace.gold.data_quality_summary
```

Evidence:

![Data quality summary](docs/screenshots/data-quality/data_quality_summary.png)

Persisted checks:

| Check | Result |
|---|---|
| NULL_ORDER_ID | PASS |
| NULL_SKU_ID | PASS |
| DUPLICATE_ORDER_SKU | PASS |
| INVALID_QUANTITY | PASS |

Observed summary:

```text
total_rows       = 5249
completeness_pct = 100
```

The persisted summary proves these four checks. Additional Data Quality behavior is demonstrated separately through the controlled reliability tests below, including NULL thresholds, referential integrity, range validation, failed-record routing, and pipeline decisions.

---

## Reliability & Controlled-Failure Testing

The reliability extension tests the pipeline as a production Data Engineer would: establish a known-good baseline, inject a controlled failure, detect it, apply a pipeline decision, recover, run regression checks, and reconcile the final data.

```text
BASELINE
    ↓
CONTROLLED FAILURE
    ↓
DETECT / BLOCK / ROUTE
    ↓
ROOT CAUSE / RECOVERY POLICY
    ↓
RECOVERY
    ↓
REGRESSION
    ↓
RECONCILIATION
```

The tests are read-only/in-memory unless an isolated sandbox is explicitly used, and production tables are not modified by the controlled-failure scenarios.

### Executive Reliability Result

![Reliability test executive summary](docs/screenshots/reliability/reliability_test_executive_summary.png)

Observed executive result:

```text
Production fact rows       : 5249
Reliability labs executed  : 7
Labs passed                : 7
Labs failed                : 0
Overall reliability status : PASS
```

### Reliability Lab Coverage

| Lab | Test Area | Controlled Failure / Risk | Recovery or Prevention | Evidence | Result |
|---|---|---|---|---|---|
| 01 | Schema Drift | Added column, missing `order_id`, `created_time` datatype drift | Drop unapproved column, correct source, restore approved type | `lab01_schema_drift.png` | PASS |
| 02 | Duplicate Batch / Idempotency | Naive replay grows 50 rows to 100 and creates 50 duplicate groups | Insert-only Delta MERGE; replay MERGEs produce zero changes | `lab02_idempotency_delta_merge.png` | PASS |
| 03 | NULL Spike / DQ Threshold | 5% controlled NULL spike | Reject invalid rows, correct source, reprocess | `lab03_null_spike_dq_threshold.png` | PASS |
| 04 | Late-arriving Data | On-time, late-within-tolerance, and too-late events | Accept/reconcile or route to reviewed backfill | `lab04_late_arriving_data.png` | PASS |
| 05 | Bad Watermark | Watermark advanced too far and skips 2 of 3 incoming records | Reset to last good watermark and recover missing keys only | `lab05_bad_watermark.png` | PASS |
| 06 | Referential Integrity | Controlled orphan `product_id` | Block/reject, correct reference, reprocess; no fake parent created | `lab06_referential_integrity.png` | PASS |
| 07 | Range / Business Rule | `quantity = 0` and `quantity = -1` | Reject, correct source, reprocess; no business value invented | `lab07_range_business_rule.png` | PASS |

### Lab 01 — Schema Drift

Evidence: [`lab01_schema_drift.png`](docs/screenshots/reliability/lab01_schema_drift.png)

```text
Dataset rows          : 5249
Controlled scenarios  : 4
Schema drift detected : YES
Normalization         : PASS
Reconciliation        : 4/4 PASS
Final status          : PASS
```

The test covers an unexpected column, a missing required key, and a datatype change. Recovery returns the data to the approved schema contract and verifies row, schema, and data reconciliation.

### Lab 02 — Duplicate Batch / Idempotency

Evidence: [`lab02_idempotency_delta_merge.png`](docs/screenshots/reliability/lab02_idempotency_delta_merge.png)

```text
Controlled failure     : NAIVE_APPEND_REPLAY
Failure evidence       : 50 -> 100 rows
Duplicate groups       : 50 during failure
Recovery               : PASS
Prevention             : INSERT_ONLY_DELTA_MERGE
Final rows             : 50
Final distinct keys    : 50
Final duplicate groups : 0
MERGE history inspected: 2
Zero-change MERGEs     : 2
Final Lab status       : PASS
```

The business key is `(order_id, sku_id)`. An insert-only Delta MERGE prevents duplicate insertion during replay and demonstrates idempotent behavior in the isolated sandbox.

### Lab 03 — NULL Spike / DQ Threshold

Evidence: [`lab03_null_spike_dq_threshold.png`](docs/screenshots/reliability/lab03_null_spike_dq_threshold.png)

```text
0% NULL      -> PASS  / CONTINUE
1% NULL      -> WARN  / REVIEW
5% NULL      -> ERROR / BLOCK_AND_ROUTE_REJECTS
```

Controlled evidence:

```text
NULL spike tested  : 5.00%
Failure routing    : 95 VALID / 5 REJECTED
Recovery policy    : CORRECT_SOURCE_AND_REPROCESS
NULL after recovery: 0
Reconciliation     : PASS
Final Lab status   : PASS
```

### Lab 04 — Late-arriving Data

Evidence: [`lab04_late_arriving_data.png`](docs/screenshots/reliability/lab04_late_arriving_data.png)

```text
ON_TIME               -> CONTINUE
LATE_WITHIN_TOLERANCE -> ACCEPT_AND_RECONCILE
TOO_LATE              -> ROUTE_TO_BACKFILL_REVIEW
```

Observed evidence:

```text
Routing scenarios passed  : 3/3
Boundary scenarios passed : 5/5
Recovery policy           : REVIEW_THEN_BACKFILL
Backfill reconciliation   : PASS
Final accounted records   : 3/3
Duplicate groups          : 0
Final Lab status          : PASS
```

### Lab 05 — Bad Watermark

Evidence: [`lab05_bad_watermark.png`](docs/screenshots/reliability/lab05_bad_watermark.png)

```text
Controlled incoming rows : 3
Correct WM processed     : 3
Bad WM processed         : 1
Records skipped          : 2
Failure completeness     : 33.33%
Data loss detected       : YES
Root cause               : WATERMARK_ADVANCED_TOO_FAR
Pipeline decision        : BLOCK_AND_RESET_WATERMARK
```

Recovery evidence:

```text
Rows visible after reset : 3
Missing rows recovered   : 2
Final recovered rows     : 3
Final distinct keys      : 3
Duplicate groups         : 0
Recovery completeness    : 100.00%
Recovery policy          : RESET_TO_LAST_GOOD_WATERMARK
Replay policy            : RECOVER_MISSING_KEYS_ONLY
Final Lab status         : PASS
```

### Lab 06 — Referential Integrity

Evidence: [`lab06_referential_integrity.png`](docs/screenshots/reliability/lab06_referential_integrity.png)

```text
Detected orphan rows        : 1
Rejected routed rows        : 1
Severity                    : ERROR
Pipeline decision           : BLOCK_AND_ROUTE_REJECTS
Controlled failure detected : PASS
Recovery policy             : CORRECT_REFERENCE_AND_REPROCESS
Fake parent created         : NO
Recovered rows              : 20
Orphans after recovery      : 0
Duplicate groups            : 0
Full data match             : True
Final Lab status            : PASS
```

NULL foreign keys and non-NULL orphan references are treated as separate validation concerns. This lab tests the latter: a populated foreign key whose parent does not exist.

### Lab 07 — Range / Business Rule Validation

Business rule:

```text
quantity >= 1
```

Evidence: [`lab07_range_business_rule.png`](docs/screenshots/reliability/lab07_range_business_rule.png)

Controlled failures:

```text
quantity = -1 -> NEGATIVE_QUANTITY
quantity =  0 -> ZERO_QUANTITY
```

Observed behavior:

```text
Severity                    : ERROR
Pipeline decision           : BLOCK_AND_ROUTE_REJECTS
Controlled failure detected : PASS
Recovery policy             : CORRECT_SOURCE_AND_REPROCESS
Quantity value invented     : NO
Invalid rows after recovery : 0
Range regression            : PASS
Full data match             : True
Final Lab status            : PASS
```

The recovery intentionally avoids converting invalid values to `1` without source evidence. The invalid rows are rejected, the trusted source is corrected, and the batch is reprocessed.

---

## Monitoring / Audit

Audit table:

```text
workspace.gold.pipeline_run_audit
```

Success evidence:

![Pipeline success](docs/screenshots/monitoring/pipeline_success.png)

Observed successful run:

```text
batch_id      = monitoring_batch_001
run_status    = SUCCESS
rows_read     = 5249
rows_written  = 5249
rows_rejected = 0
```

The audit model supports run-level evidence such as status, failed step, error message, rows read/written/rejected, batch ID, timestamps, and duration.

---

## Troubleshooting / Failure Evidence

Failure evidence:

![Read source failure](docs/screenshots/troubleshooting/read_source_failure.png)

Observed failure:

```text
failed run count = 1
batch_id         = monitoring_batch_002
run_status       = FAILED
failed_step      = READ_SOURCE
error_message    = TABLE_OR_VIEW_NOT_FOUND
```

The project also contains controlled failure and recovery scenarios for schema drift, duplicate replay, NULL spikes, late-arriving data, watermark failures, referential integrity, and invalid business-rule values.

---

## Spark Performance Tuning

Benchmark tables:

```text
workspace.gold.spark_performance_benchmark
workspace.gold.spark_performance_improvement_summary
```

### Benchmark Coverage

The separate benchmark screenshot was withdrawn on 2026-12-02 because it displayed a capture checklist, not benchmark results. See the improvement summary below; the historical 17-row coverage count has not been independently revalidated in this audit.

Evidence rows by experiment:

```text
data_skew              = 3
data_skipping          = 2
join_strategy          = 2
materialization        = 2
partitioning_strategy  = 2
shuffle_partitions     = 4
small_files            = 2
```

Total benchmark evidence rows: `17`.

### Improvement Summary

![Performance improvement summary](docs/screenshots/performance/performance_improvement_summary.png)

| Experiment | Before | After | Improvement |
|---|---:|---:|---:|
| Join strategy | 0.510 s | 0.332 s | 34.90% |
| Shuffle partitions | 0.785 s | 0.622 s | 20.76% |
| Materialization | 0.541 s | 0.480 s | 11.28% |
| Data skew mitigation | 0.711 s | 0.642 s | 9.70% |
| Partitioning strategy | 0.784 s | 0.714 s | 8.93% |

These are workload-specific measurements, not universal Spark tuning rules.

---

## Spark Physical Plan Evidence

### Hash Partitioning

![Shuffle hash partitioning](docs/screenshots/performance/01_shuffle_hashpartitioning_16.png)

### Single Partition Exchange

![Single partition shuffle](docs/screenshots/performance/02_shuffle_single_partition.png)

### Executor Broadcast

![Executor broadcast](docs/screenshots/performance/03_executor_broadcast.png)

### Photon Broadcast Hash Join

![Photon broadcast hash join](docs/screenshots/performance/04_photon_broadcast_hash_join.png)

### Photon Support

![Photon fully supported](docs/screenshots/performance/05_photon_fully_supported.png)

Observed plan evidence includes:

```text
PhotonShuffleExchangeSink
hashpartitioning(..., 16)

PhotonShuffleMapStage
Arguments: EXECUTOR_BROADCAST

PhotonBroadcastHashJoin
Join type: LeftOuter

== Photon Explanation ==
The query is fully supported by Photon.
```

---

## Repository Structure

```text
databricks-lakehouse-medallion-pipeline/
├── README.md
├── .gitattributes
├── .gitignore
├── .github/workflows/ci.yml
├── notebooks/
│   └── 01_spark_foundation.py
├── sql/
│   ├── 01_incremental_merge.sql
│   ├── 02_cdc_watermark.sql
│   └── 03_monitoring_audit.sql
├── tests/
│   └── test_repository_contract.py
├── src/
└── docs/
    ├── architecture/lakehouse_architecture.md
    └── screenshots/
        ├── bronze/
        ├── silver/
        ├── gold/
        ├── incremental/
        ├── scd2/
        ├── data-quality/
        ├── monitoring/
        ├── troubleshooting/
        ├── performance/
        └── reliability/
```

---

## Portfolio Evidence Summary

[Evidence acceptance register - 2026-12-02](docs/evidence/evidence_review_20261202.md).

Privacy review (2026-12-02): Gold fact, CDF changes and Labs 05/06/07 screenshots are cropped or have opaque identifier and transaction-value redactions. The original result metrics are not changed. Historical screenshots do not establish a new run or employer production ownership. See the original CI run [43232135164](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/43232135164) for the corrected CI screenshot.

| Capability | Evidence |
|---|---|
| Bronze ingestion | `bronze_ingestion.png` |
| Silver transformation | `silver_transformation.png` |
| Gold fact modeling | `gold_fact_order_lines.png` |
| CDC changes | `cdf_incremental_changes.png` |
| Checkpoint decision | `cdf_checkpoint_decision.png` |
| SCD2 recovery | `scd2_recovery.png` |
| Data quality summary | `data_quality_summary.png` |
| Monitoring success | `pipeline_success.png` |
| Failure troubleshooting | `read_source_failure.png` |
| Reliability executive summary | `reliability_test_executive_summary.png` |
| Schema drift recovery | `lab01_schema_drift.png` |
| Delta MERGE idempotency | `lab02_idempotency_delta_merge.png` |
| NULL threshold / failed routing | `lab03_null_spike_dq_threshold.png` |
| Late-arriving data / backfill | `lab04_late_arriving_data.png` |
| Bad watermark recovery | `lab05_bad_watermark.png` |
| Referential integrity / orphan routing | `lab06_referential_integrity.png` |
| Range / business-rule validation | `lab07_range_business_rule.png` |
| Performance benchmark coverage | Historical notebook record; dedicated screenshot withdrawn pending a verified capture |
| Performance improvements | `performance_improvement_summary.png` |
| GitHub Actions CI success | `github_actions_success.png` |
| Hash partitioning plan | `01_shuffle_hashpartitioning_16.png` |
| Single partition exchange | `02_shuffle_single_partition.png` |
| Executor broadcast | `03_executor_broadcast.png` |
| Broadcast hash join | `04_photon_broadcast_hash_join.png` |
| Photon support | `05_photon_fully_supported.png` |

---

## Engineering Approach

```text
EXPLAIN
→ IMPLEMENT
→ TEST
→ INJECT FAILURE
→ DETECT
→ TROUBLESHOOT
→ RECOVER
→ REGRESSION TEST
→ RECONCILE
→ OPTIMIZE
→ PROVE WITH EVIDENCE
```

The goal is not only to make a notebook run successfully, but to demonstrate how a Data Engineer validates behavior under both normal and failure conditions.

---

## Current Status

**Status: COMPLETE**

The core engineering implementation and reliability extension are complete and documented with portfolio evidence.

Final repository validation covers:

- Bronze, Silver, and Gold implementation and evidence
- Incremental / CDC and checkpoint-driven no-op behavior
- SCD Type 2 lifecycle, replay guard, recovery, and validation
- Persisted Data Quality metrics
- Reliability testing across 7 controlled-failure labs
- Schema drift detection and recovery
- Duplicate replay and Delta MERGE idempotency
- NULL thresholding and failed-record routing
- Late-arriving data classification and backfill reconciliation
- Bad watermark data-loss detection and recovery
- Referential integrity and orphan-record routing
- Range and business-rule validation
- Monitoring success and controlled pipeline failure evidence
- Spark performance benchmarks and before/after measurements
- Spark physical-plan and Photon evidence
- Mermaid Lakehouse architecture rendered on GitHub
- Public GitHub repository using the `main` branch

This repository is portfolio-ready.

## Evidence audit — 4 December 2026

The selected E2E run accepted 100,000 of 100,002 synthetic Kafka messages, recovered after a durable write of 20,000 events, reconciled the sink, reduced durable lag to zero, and published seven mart groups. Airflow dag.test passed; the separate Hive/HDFS job is visible in the run overview.

[Evidence register, execution scope and remaining gaps](docs/evidence/audit-20261204/EVIDENCE.md) | [Original CI run](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130734068) | [Selected execution log](docs/evidence/audit-20261204/selected-execution-log.txt)

![Actual GitHub Actions screenshot](docs/evidence/audit-20261204/ci-direct.png)

The linked register distinguishes native UI screenshots, log-view captures, simulations and unverified production controls.

## Fresh native Spark UI evidence — 4 December 2026

Fresh local PySpark 3.5.9 local[2] batch run on the existing synthetic Telecom demo fixture. Spark SQL exactly matched SQLite: 22 accepted events, eight aggregate groups, 254000 usage bytes and 2540 satang. Native Spark Jobs UI displayed seven completed jobs; SQL/DataFrame UI displayed three completed queries. The UI may show skipped/reused stages, not failed jobs. The Windows runtime warned about missing winutils/native Hadoop library; the batch reconciliation passed using Java fallback. This is not the hosted 100k Kafka streaming run, a distributed-cluster performance benchmark, or a Cloudera deployment.

[Native Spark UI and reproducibility](docs/evidence/native-spark-20261204/EVIDENCE.md).

## Native Kafka monitoring evidence — 4 December 2026

Existing synthetic single-broker Kafka 3.9.1 lab was executed on 4 Dec: 24 messages, 22 accepted events, one rejected event and replay observed after durable SQLite write before offset commit. Sink reconciled. After workstation restart, the same broker was reopened and queried using Kafka CLI and read-only Kafka UI v0.7.2. Both partitions show committed/current offset 12, end offset 12 and lag 0. Group state EMPTY, zero active members: completed consumer, not evidence of a continuously active stream. Screenshot is direct live UI, not the hosted 100k Spark streaming run or multi-broker HA.

[Actual Kafka UI and offsets](docs/evidence/native-kafka-20261204/EVIDENCE.md).

## Engineering upgrade (2026-12-05)

[Local before/after and regression evidence](docs/evidence/engineering-upgrade-20261205/EVIDENCE.md).
114 local tests passed, including eight new Telecom contracts; invalid lag thresholds rejected.
Two Python 3.12 dependency locks; Databricks notebooks unchanged.
Hosted runtime: six jobs passed on tested commit eadb5e1; 100,000 synthetic events published from 100,002 Kafka messages, replay equal, final durable sink lag zero. No new cloud Databricks execution. See evidence for actual CI screenshots and artifact hashes.
