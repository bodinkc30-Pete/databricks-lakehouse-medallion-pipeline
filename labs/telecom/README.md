# Synthetic telecom data engineering lab

Independent practice for telecom-oriented Data Engineer responsibilities. No AIS customer records, private CDRs, phone numbers, or claim of AIS internal architecture. This is an AI-assisted portfolio extension of the Databricks project, not commercial deployment.

## Quick start
Python 3.12, no external packages for the core:
    python -m unittest -v
    python demo.py run-001

A new output directory is required. Bash equivalent: bash run_lab.sh run-002.
With PySpark 3.5.9 and a compatible JDK:
    python spark_batch.py run-001/telecom.sqlite run-001/spark-result.json
Optional file-source streaming experiment:
    python streaming_lab.py run-001/telecom.sqlite run-001-stream

## Responsibilities
- Ingestion: synthetic JSONL partition/offset envelopes, versioned schema, UTC timestamps.
- Incremental processing: event ID deduplication, per-partition contiguous offset, late event support.
- Data quality: reject negative values or wrong schema; block conflicting event ID and offset gaps.
- Reliability: atomic SQLite transaction for accepted events, rejected offsets and checkpoint. Failed attempt audit is separate. The injected exception tests rollback, not OS power-loss recovery.
- Analytics: daily cell/network usage, integer satang billing control, SQL window ranking, cross-engine Spark/SQLite reconciliation.
- Monitoring: persistent run IDs, timestamps, outcomes and row counts. No external alert delivery.

## Technology boundaries
Local offsets imitate a partitioned immutable event log; no real broker, consumer group, Kafka rebalance or retention tested. Older committed offsets are assumed immutable; this lab does not authenticate replayed payloads at already committed offsets. Rejected events advance offsets and are tracked, but raw bad payload retention and redrive are not yet implemented. SQLite is single-writer local storage, not distributed production sink. Spark batch is local, not a Databricks cluster or telecom scale benchmark. Streaming experiment uses local file source, not Kafka. Hive/HDFS/Cloudera remain planned, not deployed.

## Next runtime acceptance
1. Kafka: isolated broker, two partitions, manual offset commits only after durable sink writes; replay, rebalance, consumer lag, poison event routing.
2. Hive/HDFS: disposable Linux cluster, Parquet partitioned by UTC date, external Hive table, partition pruning, HDFS replication and permission checks. No real cluster yet.
3. Airflow: wrap demo and reconciliation in a DAG with retry/backfill and explicit publish gate; run in a disposable local/hosted environment.
4. Security: restrict raw access, retention, audit, secret injection, controlled DLQ/redrive.
5. Independent candidate test: explain transaction boundary, offsets vs event IDs, late data, Spark shuffle and missing vs zero; write a window function and reproduce one failure.

See the evidence folder for actual test outputs and execution scope.
