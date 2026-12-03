# Telecom lab practical assessment (candidate has not taken it)

Goal: demonstrate independent execution rather than memorizing tool names. Use only generated data and an isolated directory.

| Task | Points | Evidence |
|---|---:|---|
| Python ingestion + SQL checks | 20 | Execute unit tests, show accepted/rejected counts, write grouped daily usage and cell ranking SQL. |
| Kafka + Spark | 25 | Explain partition offsets vs event identity, at-least-once delivery, checkpoint recovery, actual source connector and bounded micro-batches. |
| Airflow | 20 | Explain dependency graph, upstream failure blocking publication, rerun limitations, retry strategy and run id. |
| Hive / HDFS | 15 | External table location, partition registration, compare HDFS and query totals; explain NameNode/DataNode. |
| Reliability | 20 | Analyze lag alert transitions, reproduce one fault, write RCA and verify before/after state. |

Pass >=80/100 and all critical controls: no double-counting, no false publication, no private data. Candidate must personally type/run and explain. No score assigned.

## Interview prompts
1. What happens when SQLite commits but Spark has not committed its checkpoint?
2. Why does Spark Kafka source lag use durable offsets, not a normal consumer-group offset?
3. How would you protect against conflicting payloads under an already processed offset?
4. When would you partition by event date vs ingestion date? How do you handle late events?
5. Why is 1M-row single-machine ingestion not a distributed throughput benchmark?
6. What changes for multiple brokers, Kafka retention, Kerberos, Ranger and HDFS HA?
7. Explain the difference between HiveServer2 and Spark's embedded Hive catalog.
