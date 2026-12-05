"""Embedded Spark Hive catalog + local Parquet partition demo, not HDFS or external HiveServer2."""

import argparse, json, sqlite3
from contextlib import closing
from pathlib import Path
from pyspark.sql import SparkSession, functions as F


def main(db, output):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    with closing(sqlite3.connect(db)) as c:
        rows = c.execute(
            "SELECT event_id,substr(event_ts,1,10),cell_id,usage_bytes,charge_satang FROM events"
        ).fetchall()
    # The caller runs in a disposable working directory; Derby metastore stays local.
    import os

    os.chdir(output)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("telecom-hive-catalog")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", (output / "warehouse").as_uri())
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        df = spark.createDataFrame(
            rows, ["event_id", "usage_date", "cell_id", "usage_bytes", "charge_satang"]
        )
        df.write.mode("error").partitionBy("usage_date").format("parquet").saveAsTable(
            "telecom_usage"
        )
        parts = [r[0] for r in spark.sql("SHOW PARTITIONS telecom_usage").collect()]
        result = spark.sql(
            "SELECT count(*) n,sum(charge_satang) charge FROM telecom_usage WHERE usage_date='2026-11-30'"
        )
        selected = result.first()
        assert len(parts) == 3 and selected.n == 1 and selected.charge == 210
        assert spark.table("telecom_usage").count() == 22
        plan = result._jdf.queryExecution().executedPlan().toString()
        assert "PartitionFilters" in plan
        data = {
            "catalog": spark.conf.get("spark.sql.catalogImplementation"),
            "partitions": parts,
            "rows": 22,
            "late_partition_rows": selected.n,
            "late_partition_charge_satang": selected.charge,
            "partition_filter_plan": plan,
            "status": "PASS",
            "scope": "embedded Hive catalog with local Parquet, not HDFS",
        }
        (output / "result.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
        print(json.dumps(data, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("db")
    p.add_argument("output")
    a = p.parse_args()
    main(a.db, a.output)
