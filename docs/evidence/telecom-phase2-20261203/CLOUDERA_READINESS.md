# Cloudera readiness — 3 December 2026

ROG preflight: Windows 11 Home, 15.62 GiB physical memory usable, 3.12 GiB free at inspection, Docker Engine not running. The Apache labs use isolated hosted Linux CI and do not require a CDP license. Cloudera POC Streams Cluster documentation specifies 32 GB RAM; trial installation has OS, host, repository and license prerequisites. Do not install CDP/Cloudera Manager on this active workstation or enroll a paid/trial service without separate environment and owner approval. No installation performed.

Skills map (not validated CDP operation):
- HDFS NameNode/DataNode -> Cloudera Manager HDFS health and disk capacity.
- Kafka producer/consumer -> broker health, partitions, consumer lag and retention.
- HiveServer2 -> SQL endpoint, metastore, external partitioned data.
- Spark -> YARN execution, resource queues and job diagnosis.
- Ranger / Atlas -> authorization/audit and lineage (design only).
- Production gaps: Kerberos, HA, multiple hosts, ACL/Ranger policy, cluster upgrades, TLS, operational monitoring.

Official sources:
https://docs.cloudera.com/cdp-private-cloud-base/7.1.7/quick-start-deployment-streaming-cluster/topics/cdp-quick-start-deployment-streams-system-requirement.html
https://docs.cloudera.com/cdp-private-cloud-base/7.3.2/cdp-private-cloud-base-installation/topics/cdpdc-trial-installation.html
