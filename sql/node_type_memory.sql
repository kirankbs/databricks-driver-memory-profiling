-- Node memory, to compare against the driver's default heap. The Spark container gets only part of it:
-- on a 16 GB D4s_v3 the container was 10.83 GiB and the default heap 7.67 GiB.
SELECT node_type,
       core_count,
       round(memory_mb / 1024, 1) AS memory_gb
FROM system.compute.node_types
WHERE node_type IN ('Standard_D4s_v3', 'Standard_D8s_v3', 'Standard_E4ds_v4', 'Standard_E8ds_v4')
ORDER BY memory_mb;
