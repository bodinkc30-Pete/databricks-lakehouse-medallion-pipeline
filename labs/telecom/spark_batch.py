"""Actual local PySpark SQL comparison of accepted synthetic SQLite data."""

import argparse, json, sqlite3
from contextlib import closing
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T


def main(db, out):
    with closing(sqlite3.connect(db)) as c:
        rows = c.execute(
            "SELECT event_id,cell_id,event_ts,network_type,usage_bytes,duration_sec,charge_satang FROM events ORDER BY event_id"
        ).fetchall()
        expected = c.execute(
            "SELECT usage_date,cell_id,network_type,event_count,usage_bytes,duration_sec,charge_satang FROM daily_usage ORDER BY 1,2,3"
        ).fetchall()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("telecom-synthetic-batch")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        schema = T.StructType(
            [
                T.StructField(x, T.StringType(), False)
                for x in ("event_id", "cell_id", "event_ts", "network_type")
            ]
            + [
                T.StructField(x, T.LongType(), False)
                for x in ("usage_bytes", "duration_sec", "charge_satang")
            ]
        )
        df = spark.createDataFrame(rows, schema).repartition(4, "cell_id")
        df.createOrReplaceTempView("cdr")
        result = spark.sql("""SELECT substring(event_ts,1,10) usage_date,cell_id,network_type,
            count(*) event_count,sum(usage_bytes) usage_bytes,sum(duration_sec) duration_sec,
            sum(charge_satang) charge_satang FROM cdr GROUP BY 1,2,3 ORDER BY 1,2,3""")
        actual = [tuple(r) for r in result.collect()]
        assert actual == expected, "Spark/SQLite aggregate mismatch"
        count = df.count()
        assert count == 22
        payload = {
            "spark_version": spark.version,
            "mode": "local[2] batch Spark SQL",
            "rows": count,
            "requested_shuffle_partitions": 4,
            "mart_rows": len(actual),
            "charge_satang": sum(r[-1] for r in actual),
            "reconciliation": "PASS",
            "groups": [list(r) for r in actual],
        }
        Path(out).write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(json.dumps(payload, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("db")
    p.add_argument("out")
    a = p.parse_args()
    main(a.db, a.out)
