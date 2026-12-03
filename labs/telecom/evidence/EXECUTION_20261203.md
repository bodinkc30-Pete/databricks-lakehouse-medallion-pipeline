# Execution record — 2026-12-03

AI-assisted implementation and execution on the owner's ROG. All input records are generated synthetic usage events; no AIS data or customer records. No cloud resource created.

## Actual acceptance
- Python unittest: first run 9 passed / 3 errors (Windows SQLite file cleanup); corrected unclosed read connections with contextlib.closing; rerun 12/12, 0.219 s.
- Demo: batch 1 accepted 20 events; repeat inserted 0, 20 duplicate offsets; injected exception after two reads rolled back events, rejected rows and checkpoint; corrected rerun accepted 2, duplicate event 1, rejected 1; missing file, offset gap and conflicting event ID each blocked.
- Final: 22 events; 254,000 bytes; 254 seconds; 2,540 satang (25.40 THB), 1 rejected, next offsets 12/12; CORE-to-mart totals equal. Late event dated 30 Nov UTC retained.
- Local PySpark 3.5.9 Spark SQL: 22 rows, 8 aggregate groups, 2,540 satang; matched every SQLite aggregate group. Local batch only, not a performance benchmark.
- Local file-source Structured Streaming: attempted, failed with Hadoop NativeIO Windows access0 UnsatisfiedLinkError; missing winutils/native Hadoop support. No unofficial binary installed. Linux CI added as separate runtime acceptance; not yet counted as PASS at report writing.
- Kafka broker, Hive external tables, HDFS cluster, Cloudera and Airflow integration not yet executed. Offset simulation is not a broker test.

## Evidence
- [Demo output (actual run IDs)](demo-result.json)
- [PySpark aggregate result](spark-result.json)
- [Unit test output](unit-tests.txt)
- [Browser log-view capture](local-evidence.png) — actual selected output rendered in a browser, not a Databricks or Kafka screenshot.
- [Windows streaming blocker](streaming-blocker.txt)

## Incident / prevention
Initial cleanup errors occurred when a SQLite context manager committed/rolled back but did not close the connection. Explicit closing fixes Windows file locks. File-source streaming depends on OS-specific Hadoop filesystem support; prefer Linux runtime rather than changing unrelated system DLLs. Preserve previous accepted data when failure occurs; use per-partition immutable source offsets, reconcile before publication. Audit records are local, not a centralized observability platform.

## Candidate assessment
Reproduce the lab, explain the original failure and correction, inspect runs and checkpoint SQL, explain why skipped old offsets require immutable source assumption, and write SQL daily cell rank. No candidate score awarded.
