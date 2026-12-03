#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
input="${1:?provide synthetic JSONL}"
out="${2:?provide result path}"
test -f "$input"
project="telecomhdfs${GITHUB_RUN_ID:-$$}a${GITHUB_RUN_ATTEMPT:-1}"
compose=(docker compose -p "$project" -f hdfs-compose.yml)
if [[ -n "$("${compose[@]}" ps -aq)" ]]; then
  echo "Refusing existing lab namespace" >&2; exit 1
fi
cleanup() {
  rc=$?
  if [[ "$rc" != 0 ]]; then
    "${compose[@]}" ps -a || true
    "${compose[@]}" logs --tail=100 || true
  fi
  "${compose[@]}" down -v --remove-orphans
}
trap cleanup EXIT
"${compose[@]}" up -d
ready=0
for i in $(seq 1 45); do
  report="$(timeout 15 "${compose[@]}" exec -T namenode hdfs dfsadmin -report 2>&1)" || true
  if grep -Eiq 'live datanodes[[:space:]]*\(1\)' <<< "$report"; then ready=1; break; fi
  if (( i % 5 == 0 )); then printf '%s\n' "$report"; fi
  sleep 2
done
if [[ "$ready" != 1 ]]; then echo "HDFS readiness not confirmed"; exit 1; fi
timeout 60 "${compose[@]}" exec -T namenode hdfs dfsadmin -safemode wait
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p /telecom/raw
"${compose[@]}" exec -T namenode hdfs dfs -put - /telecom/raw/batch1.jsonl < "$input"
expected="$(sha256sum "$input" | awk '{print $1}')"
actual="$("${compose[@]}" exec -T namenode hdfs dfs -cat /telecom/raw/batch1.jsonl | sha256sum | awk '{print $1}')"
test "$expected" = "$actual"
rows="$("${compose[@]}" exec -T namenode hdfs dfs -cat /telecom/raw/batch1.jsonl | wc -l | tr -d ' ')"
test "$rows" = 20
printf '{"status":"PASS","scope":"single NameNode and DataNode, replication 1","rows":%s,"sha256_match":true,"sha256":"%s"}\n' "$rows" "$actual" | tee "$out"
