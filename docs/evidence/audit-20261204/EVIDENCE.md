# P02 — Evidence audit, 4 December 2026

## What, why, who, where, when and how

- **What:** Kafka, Spark checkpoint recovery, lag polling, Airflow publication gate.
- **Why:** let technical reviewers verify the data-engineering behavior rather than relying on a skill list.
- **Who:** evidence collected and documented with AI assistance at the repository owner's request. No independent candidate assessment is asserted.
- **Where:** existing GitHub-hosted CI; screenshots captured from a clean browser session on the owner's Windows workstation.
- **When:** source run and timestamps are linked below; evidence collection UTC: 2026-12-03T17:28:25+00:00.
- **How:** opened the original public Actions run page, captured its actual UI, verified run ID and source commit in the page, and selected relevant actual job-log excerpts. No fresh runtime or cloud deployment was triggered by the collection itself.

## Result

The selected E2E run accepted 100,000 of 100,002 synthetic Kafka messages, recovered after a durable write of 20,000 events, reconciled the sink, reduced durable lag to zero, and published seven mart groups. Airflow dag.test passed; the separate Hive/HDFS job is visible in the run overview.

- [Original workflow run 47130734068](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130734068)
- [Original job 144339389201](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130734068/job/144339389201)
- Tested source commit: 87b9e30.
- Repository HEAD at evidence collection: f394b3124d361391c10e05d6124586b668380ee2. A subsequent evidence-only commit is not the source commit of the pictured run.

## Direct screenshot — actual GitHub Actions UI

![Direct GitHub Actions run screenshot](ci-direct.png)

The capture shows the actual public workflow overview, not a reconstructed UI. Workflow success is not proof that every possible production failure was tested.

## Selected execution output — browser log viewer

![Browser capture of selected actual execution output](execution-log-view.png)

[Selected timestamped execution log](selected-execution-log.txt). Only relevant public-safe log excerpts were retained; the complete log remains on the original CI job. P02's long E2E JSON is parsed to selected fields for readability. This is not a direct application or terminal screenshot.

## Scope and remaining evidence gaps

Real Kafka/Spark connector in disposable Linux CI; Airflow dag.test, local SQLite sink; synthetic 100k events. No scheduler or multi-node Cloudera deployment.

**Next evidence:** Direct Spark UI, Airflow scheduler UI, multi-broker HA, integrated Hive warehouse and external alerts.

Existing architecture diagrams and historical evidence remain unchanged. This audit does not certify production readiness or the candidate's independent competence. No private business data, raw customer files, credentials or new cloud resources were used.

## Integrity

| File | SHA-256 |
|---|---|
| ci-direct.png | 0cec3b6cdd3cb467a14b6bad449ac9421691a00064774ad032d4be3eb138e35d |
| execution-log-view.png | 26581d6fd020744f0b8f21001ae124d1ae1db606ea775e032c5ccc9792009aad |
| selected-execution-log.txt | 743d019204e7a0f1e3ea3da2fcfdc9242bee413138c1a4d96bb54808c932367d |
