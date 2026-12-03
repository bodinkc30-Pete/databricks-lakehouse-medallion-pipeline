# Hosted telecom runtime acceptance — 3 December 2026

Source commit d217621; CI run [47126691037](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47126691037). AI-assisted synthetic lab, not AIS systems or data. Original P02 workloads unchanged.

- Linux Bash/Python: passed. Spark 3.5.9 with Java 17: batch 22 events, eight groups; reconciled.
- Spark Structured Streaming file source: first 10 events, second 22, replay without new files 22; checkpoint restart and duplicate prevention passed. Not a Spark Kafka connector test.
- Embedded Hive catalog, local Parquet: three date partitions; late partition contains one event and 210 satang; PartitionFilters observed. Not standalone HiveServer2 or a Cloudera deployment.
- Actual Kafka single-broker container: 24 produced messages, two partitions, 22 accepted, one rejected, one duplicate event; simulated consumer interruption after sink commit and before Kafka offset commit; replay verified, both committed offsets 12, zero consumer lag, reconciled. Container removed.
- HDFS initial job failed to establish readiness; no checksum result. Both containers and network removed. Diagnostic retry committed as 7f6aa4e; outcome not yet certified at this checkpoint.

[Local execution evidence](../../../labs/telecom/evidence/EXECUTION_20261203.md) | [Actual hosted JSON](.) | [Hosted log-view capture](hosted-evidence.png)

## Troubleshooting
Windows NativeIO prevented file-source streaming. The initial hosted CI also failed under Java 25 with getSubject unsupported. Pinning Java 17 fixed Spark startup and the Linux streaming/Hive tests passed. HDFS readiness root cause not confirmed; bounded checks and failure diagnostics added. No unsupported DLL installed.

## Related project responsibilities
P02: Spark, schema evolution, partitioning, replay. P07: relate the Kafka crash-window exercise to checkpoint safety, retry/backfill, data quality and incident analysis. P08: use this lab as the next Airflow orchestration and dbt reconciliation exercise. This is a cross-project practice map, not an executed Airflow integration or AWS deployment.

## Interview exercise
Explain partition vs consumer group, offsets vs business keys, at-least-once delivery, atomic sink commit, replay, late event handling, integer monetary measures, and partition pruning. Reproduce one fault, inspect run audit and demonstrate safe recovery. Independent candidate assessment pending.

Official runtime references: [Spark 3.5.9 installation](https://spark.apache.org/docs/3.5.9/api/python/getting_started/install.html), [Kafka 3.9 quickstart](https://kafka.apache.org/39/getting-started/quickstart/), [Hadoop single-node setup](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html).

## HDFS diagnostic retry — accepted 3 December 2026

[CI run 47127615083](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47127615083), source commit 7f6aa4e: all three runtime jobs passed. [HDFS job](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47127615083/job/144328236041) confirmed safe mode OFF, 20 synthetic rows, identical SHA-256 after HDFS put/cat, replication factor 1, and both disposable containers/network removed. [Actual JSON](hosted-hdfs.json) | [Log-view capture](hdfs-evidence.png). The original readiness failure remains recorded; the exact original underlying cause was not independently isolated because the initial job suppressed diagnostics. This is a single NameNode/DataNode lab, not multi-node HA, Kerberos or Cloudera. Hive catalog/Parquet and HDFS are separate exercises, not an integrated Hive-on-HDFS deployment.
