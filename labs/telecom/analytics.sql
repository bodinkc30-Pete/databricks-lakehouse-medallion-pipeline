-- SQLite: one row per UTC date / cell / network in daily_usage.
SELECT * FROM daily_usage ORDER BY usage_date, cell_id, network_type;
-- Reconcile counts and integer minor units before publication.
SELECT (SELECT count(*) FROM events) AS core_count,
       (SELECT sum(event_count) FROM daily_usage) AS mart_count,
       (SELECT sum(charge_satang) FROM events) AS core_satang,
       (SELECT sum(charge_satang) FROM daily_usage) AS mart_satang;
-- Window function: rank cells by daily data usage.
WITH cell_day AS (
 SELECT usage_date,cell_id,sum(usage_bytes) AS bytes
 FROM daily_usage GROUP BY 1,2
)
SELECT *,DENSE_RANK() OVER (PARTITION BY usage_date ORDER BY bytes DESC) AS usage_rank
FROM cell_day ORDER BY usage_date,usage_rank,cell_id;
-- Audit counts and failed runs.
SELECT run_id,status,read_count,inserted,duplicates,rejected,error
FROM runs ORDER BY started_at;
