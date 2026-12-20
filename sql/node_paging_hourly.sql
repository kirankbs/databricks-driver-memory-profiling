-- Is the driver node paging? Hourly maximums for one cluster.
-- Swap that is high but steady is survivable; iowait spikes that line up with full GCs are the signature.
SELECT date_trunc('hour', start_time) AS hour,
       max(mem_used_percent) AS mem_pct,
       max(mem_swap_percent) AS swap_pct,
       max(cpu_wait_percent) AS iowait_pct
FROM system.compute.node_timeline
WHERE cluster_id = :cluster_id
  AND driver
GROUP BY 1
ORDER BY 1;
