#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out="$(realpath -m "${1:?new output directory}")"
test ! -e "$out"
mkdir -p "$out"
python demo.py "$out/source" > "$out/demo.log"
python - "$out/source/telecom.sqlite" "$out" <<'PY'
import sqlite3,sys,pathlib
from contextlib import closing
with closing(sqlite3.connect(sys.argv[1])) as c:
    rows=c.execute("SELECT event_id,substr(event_ts,1,10),usage_bytes,charge_satang FROM events ORDER BY event_id").fetchall()
for day in sorted({r[1] for r in rows}):
    pathlib.Path(sys.argv[2],day+".tsv").write_text("".join(f"{r[0]}\t{r[2]}\t{r[3]}\n" for r in rows if r[1]==day))
PY
project="telecomhive${GITHUB_RUN_ID:-$$}a${GITHUB_RUN_ATTEMPT:-1}"
compose=(docker compose -p "$project" -f hdfs-compose.yml -f hive_hdfs-compose.yml)
test -z "$("${compose[@]}" ps -aq)"
cleanup() {
 rc=$?
 if [[ "$rc" != 0 ]]; then
   "${compose[@]}" ps -a || true
   "${compose[@]}" logs --tail=100 || true
 fi
 "${compose[@]}" down -v --remove-orphans
}
trap cleanup EXIT
"${compose[@]}" up -d namenode datanode
ready=0
for i in $(seq 1 45); do
 report="$(timeout 15 "${compose[@]}" exec -T namenode hdfs dfsadmin -report 2>&1)" || true
 if grep -Eiq 'live datanodes[[:space:]]*\(1\)' <<< "$report"; then ready=1; break; fi
 sleep 2
done
test "$ready" = 1
timeout 60 "${compose[@]}" exec -T namenode hdfs dfsadmin -safemode wait
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p /telecom/warehouse
for f in "$out"/2026-*.tsv; do
 day="$(basename "$f" .tsv)"
 target="/telecom/warehouse/usage_date=$day"
 "${compose[@]}" exec -T namenode hdfs dfs -mkdir -p "$target"
 "${compose[@]}" exec -T namenode hdfs dfs -put - "$target/events.tsv" < "$f"
done
"${compose[@]}" exec -T namenode hdfs dfs -chmod -R a+rX /telecom
"${compose[@]}" up -d hive
beeline=("${compose[@]}" exec -T hive /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --showHeader=false --outputformat=tsv2)
ready=0
for i in $(seq 1 45); do
 if timeout 15 "${beeline[@]}" -e 'SELECT 1;' > "$out/hive-ready.log" 2>&1; then ready=1; break; fi
 sleep 3
done
test "$ready" = 1
sql="CREATE EXTERNAL TABLE telecom_hdfs_events(event_id STRING,usage_bytes BIGINT,charge_satang BIGINT) PARTITIONED BY (usage_date STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE LOCATION 'hdfs://namenode:8020/telecom/warehouse';"
for f in "$out"/2026-*.tsv; do
 day="$(basename "$f" .tsv)"
 sql+=" ALTER TABLE telecom_hdfs_events ADD PARTITION (usage_date='$day') LOCATION 'hdfs://namenode:8020/telecom/warehouse/usage_date=$day';"
done
"${beeline[@]}" -e "$sql"
"${beeline[@]}" -e "SET hive.fetch.task.conversion=more; SELECT event_id,usage_bytes,charge_satang,usage_date FROM telecom_hdfs_events;" > "$out/query.tsv"
"${beeline[@]}" -e "SET hive.fetch.task.conversion=more; SELECT event_id,usage_bytes,charge_satang,usage_date FROM telecom_hdfs_events WHERE usage_date='2026-11-30';" > "$out/late.tsv"
python - "$out" <<'PY'
import sys,json,pathlib
root=pathlib.Path(sys.argv[1])
def parse(p):
    rows=[]
    for line in p.read_text().splitlines():
        a=line.split("\t")
        if len(a)==4 and a[0].startswith("evt-"):rows.append((a[0],int(a[1]),int(a[2]),a[3]))
    return rows
rows=parse(root/"query.tsv");late=parse(root/"late.tsv")
assert len(rows)==22 and len({r[0] for r in rows})==22
assert sum(r[1] for r in rows)==254000 and sum(r[2] for r in rows)==2540
assert len(late)==1 and late[0][2]==210 and late[0][3]=="2026-11-30"
r={"status":"PASS","scope":"HiveServer2 JDBC external partitioned TSV table on actual HDFS","rows":len(rows),"usage_bytes":sum(x[1] for x in rows),"charge_satang":sum(x[2] for x in rows),"late_rows":len(late),"partition_dates":sorted({r[3] for r in rows})}
(root/"result.json").write_text(json.dumps(r,indent=2))
print("HIVE_HDFS_RESULT="+json.dumps(r))
PY
