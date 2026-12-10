-- API owner: use a database allowlist (telecom_dev/telecom_standard), reader account.
-- Bind parameters via the ClickHouse client; never concatenate user-supplied SQL.
-- Replace telecom_dev only after validating dataset; these are example queries, not a server.
SELECT 1 AS health;
SELECT cell_id,window_start,region_id,completed_cnt,dropped_cnt,failed_cnt,established_cnt,total_attempts,drop_rate,fail_rate,source
FROM telecom_dev.v_kpi_final
WHERE window_start >= {from:DateTime('UTC')} AND window_start < {to:DateTime('UTC')}
  AND ({cell:String}='' OR cell_id={cell:String}) AND ({region:String}='' OR region_id={region:String})
ORDER BY window_start,cell_id LIMIT {limit:UInt32};
SELECT region_id,sum(total_attempts) AS attempts,sum(established_cnt) AS established,
  100.0*sum(dropped_cnt)/nullIf(sum(established_cnt),0) AS drop_pct,
  100.0*sum(failed_cnt)/nullIf(sum(total_attempts),0) AS fail_pct
FROM telecom_dev.v_kpi_final
WHERE window_start >= {from:DateTime('UTC')} AND window_start < {to:DateTime('UTC')}
GROUP BY region_id ORDER BY region_id;
SELECT cell_id,region_id,run_start,max(window_start) AS last_window_start,max(run_windows) AS minutes
FROM telecom_dev.v_alert_history
GROUP BY cell_id,region_id,run_start ORDER BY run_start,cell_id;
