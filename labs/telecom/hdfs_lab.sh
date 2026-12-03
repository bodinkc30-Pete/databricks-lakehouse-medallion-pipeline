#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
input="${1:?provide synthetic JSONL}"
out="${2:?provide result path}"
test -f "$input"
# Dedicated disposable namespace only; never target existing containers.
project="telecomhdfs${GITHUB_RUN_ID:-$$}a${GITHUB_RUN_ATTEMPT:-1}"
compose=(docker compose -p "$project" -f hdfs-compose.yml)
if [[ -n "$("${compose[@]}" ps -aq)" ]]; then
  echo "Refusing existing lab namespace" >&2; exit 1
fi
trap '"${compose[@]}" down -v --remove-orphans' EXIT
"${compose[@]}" up -d
ready=0
for i in $(seq 1 60); do
  if "${compose[@]}" exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (1)'; then ready=1; break; fi
  sleep 2
done
test "$ready" = 1
"${compose[@]}" exec -T namenode hdfs dfsadmin -safemode wait
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p /telecom/raw
"${compose[@]}" exec -T namenode hdfs dfs -put - /telecom/raw/batch1.jsonl < "$input"
expected="$(sha256sum "$input" | awk '{print $1}')"
actual="$("${compose[@]}" exec -T namenode hdfs dfs -cat /telecom/raw/batch1.jsonl | sha256sum | awk '{print $1}')"
test "$expected" = "$actual"
rows="$("${compose[@]}" exec -T namenode hdfs dfs -cat /telecom/raw/batch1.jsonl | wc -l | tr -d ' ')"
test "$rows" = 20
printf '{"status":"PASS","scope":"single NameNode and DataNode, replication 1","rows":%s,"sha256_match":true,"sha256":"%s"}\n' "$rows" "$actual" | tee "$out"
