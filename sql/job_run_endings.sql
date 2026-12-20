-- How did each run of a job end? A long run that ends in DRIVER_ERROR or similar after hours or days
-- is the pattern to look for; the driver's stderr says which kind of death it was.
SELECT run_id,
       min(period_start_time) AS started,
       max(period_end_time) AS ended,
       round((unix_timestamp(max(period_end_time)) - unix_timestamp(min(period_start_time))) / 3600, 1) AS hours,
       max_by(result_state, period_end_time) AS result_state,
       max_by(termination_code, period_end_time) AS termination_code
FROM system.lakeflow.job_run_timeline
WHERE job_id = :job_id
  AND period_start_time >= current_date() - INTERVAL 60 DAYS
GROUP BY run_id
ORDER BY started DESC;
