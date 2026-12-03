# P02 — Fresh native Spark UI evidence, 4 December 2026

## Scope and result

Fresh local PySpark 3.5.9 local[2] batch run on the existing synthetic Telecom demo fixture. Spark SQL exactly matched SQLite: 22 accepted events, eight aggregate groups, 254000 usage bytes and 2540 satang. Native Spark Jobs UI displayed seven completed jobs; SQL/DataFrame UI displayed three completed queries. The UI may show skipped/reused stages, not failed jobs. The Windows runtime warned about missing winutils/native Hadoop library; the batch reconciliation passed using Java fallback. This is not the hosted 100k Kafka streaming run, a distributed-cluster performance benchmark, or a Cloudera deployment.

Source commit: 8ce85977c8713e883cad20dce16bf66b61765c88. AI-assisted isolated local exercise on Windows. Used a cached PySpark 3.5.9 wheel and bundled py4j zip in an isolated runtime with existing Java 8; no dependency changes to repository or paid cloud provisioning. The Spark driver was bound to localhost and stopped after capture. No private business records used.

## Reproduce

Run labs/telecom/demo.py in a new directory, then use the existing labs/telecom/spark_batch.py with the generated telecom.sqlite and an output JSON path. For the observed UI run the same fixture and aggregation were used with Spark UI enabled, local[2], four requested shuffle partitions and a 512m driver; the original repository runner disables the UI by default. The exact aggregation is in aggregation.sql.

[Machine-readable result](result.json) | [SQL](aggregation.sql)

## Native Spark Jobs UI

![Spark Jobs UI with local account name redacted](spark-jobs-redacted.png)

Only the local OS account name was covered. Original screenshot stays private.

## Native Spark SQL / DataFrame UI

![Spark SQL DataFrame UI](spark-sql.png)

Both images are direct captures of the running Spark application UI, not reconstructed output. The lab is synthetic and not an independent candidate assessment.

## Integrity

| File | SHA-256 |
|---|---|
| spark-jobs-redacted.png | 876a01ebd16b0a9dfcbbfddca2f7a6646a2e506a0718ac70e644340e7c74b743 |
| spark-sql.png | 417a369b22e86ab2f3dbcc12fb4ecf3ae47741fa25bdb4164f1b46706949964b |
| result.json | 955bcfb2c80fedfeca526462ab6b287a0d00e6d6e7769798d3b6078934158177 |
| aggregation.sql | 2d4b015a9f06376dc70753028c0b62bb9ff6ad25c107edf526ebfe5abd377b8f |
