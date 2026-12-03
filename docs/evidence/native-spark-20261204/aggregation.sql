SELECT substring(event_ts,1,10) usage_date,cell_id,network_type,
       count(*) event_count,sum(usage_bytes) usage_bytes,
       sum(duration_sec) duration_sec,sum(charge_satang) charge_satang
FROM cdr GROUP BY 1,2,3 ORDER BY 1,2,3;
