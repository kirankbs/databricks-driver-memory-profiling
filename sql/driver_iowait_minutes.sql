-- Minutes where the driver waited on disk. Join these to the full-GC intervals from tools/gc_floor.py:
-- if most of them fall inside full GCs, the GC is reading the heap back from swap.
SELECT start_time,
       end_time,
       cpu_wait_percent AS iowait_pct,
       mem_swap_percent AS swap_pct
FROM system.compute.node_timeline
WHERE cluster_id = :cluster_id
  AND driver
  AND cpu_wait_percent >= 20
ORDER BY start_time;
