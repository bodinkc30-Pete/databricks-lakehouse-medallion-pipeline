# Telecom phase 2 — execution acceptance, 3 December 2026

AI-assisted work at repository owner's request. All data synthetic; no AIS data or paid cloud resources. Existing ecommerce pipelines remain unchanged.

## Verified results
- ROG Python/SQLite scale tests: 100,000 records, 30,134,467 source bytes, ingestion 3.797 s; 1,000,000 records, 306,334,471 bytes, ingestion 41.844 s. All rows reconciled, no rejects. Generation excluded, one run each, not distributed Spark benchmark. [100k JSON](scale-100k.json), [1M JSON](scale-1m.json), [actual log-view capture](scale-evidence.png).
- 16/16 local lab tests passed, including four lag checks; pre-existing P02 CI remained green.
- [E2E CI 47130458822](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130458822), commit fa605f1: real Kafka 3.9.1, Spark 3.5.9 Kafka connector, SQLite sink, Airflow 2.10.5 dag.test; both jobs passed.
- [Polling CI job 144339389201](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130734068/job/144339389201), commit 87b9e30: 100,002 input messages, 100,000 accepted, one duplicate, one rejected; injected exception after durable write of 20,000 events, before Spark checkpoint commit. Restart/replay reconciled; final partition offsets 50,001 each, lag zero. Seven batch attempts, eight batch-lag samples, four periodic samples; both alert streams ALARM -> OK. Streaming interval 14.655 s including recovery, excluding startup and producer. Three Airflow tasks succeeded; seven mart groups published. [Polling JSON](poll-e2e.json), [first passing E2E JSON](e2e.json), [first publication JSON](publication.json).
- [HiveServer2/HDFS job](https://github.com/bodinkc30-Pete/databricks-lakehouse-medallion-pipeline/actions/runs/47130458822/job/144338399578): actual JDBC external partitioned TSV table on HDFS, 22 rows, 254,000 bytes, 2,540 satang, three dates, late partition one row. Separate small fixture, not same 100k sink. [Actual JSON](hive-hdfs.json).
- [Hosted log-view capture](hosted-phase2.png): actual selected CI results rendered in a browser, not direct Airflow or Cloudera UI.

## Incident and recovery
Temporary Kafka AdminClient destroyed before topic future resolved; retained client. Next producer failed at final fixtures with Queue Full; drained queue and checked delivery before adding final fixtures. Failed upstream tasks blocked publication. Corrected runs passed. Injected post-sink/pre-checkpoint exception demonstrates at-least-once source and replay-safe local sink; not OS kill or distributed exactly-once. Monitor polls real broker high-watermarks versus durable sink offsets every 5 seconds during execution and once on stop. Spark owns source offsets; not ordinary consumer-group committed lag. Local alert outbox, no external delivery, not 24/7. Polling run summary is actual CI output; raw poll files not included in original artifact manifest. Airflow dag.test executes real tasks sequentially, not a deployed scheduler.

## Remaining gates
[Cloudera readiness](CLOUDERA_READINESS.md): no installation, RAM and OS constraints. Multi-broker HA, Kerberos/Ranger, deployed Airflow scheduler, 24/7 monitoring, distributed 1M-row streaming and independent candidate test remain unverified. [Candidate assessment](CANDIDATE_ASSESSMENT.md): not scored. No employer production claim.
