# Trial run on a real cluster

Runs a small stream for 70 minutes on a single-node job cluster with memprobe, log delivery, NMT and a heap dump turned on. A second task then checks the driver's own logs and prints a PASS or FAIL line for each part. Databricks Free Edition can't run this because it has no classic compute. An Azure Databricks workspace on the 14-day Trial pricing tier can, for well under a dollar of VM time.

```bash
databricks auth login --host https://<your-workspace>.azuredatabricks.net --profile trial
databricks catalogs list --profile trial          # new workspaces have a catalog named after the workspace

databricks bundle deploy --profile trial --var catalog=<catalog>
databricks bundle run memprobe_trial --profile trial --var catalog=<catalog>
```

On a 2-vCPU node add `--var node_type=Standard_D2ds_v5` to both commands. The run takes about 80 minutes. The check task's output, in the run page or from `databricks jobs get-run-output`, looks like:

```
PASS  memprobe writes to driver stderr
PASS  proc line for the driver JVM (DriverDaemon)
PASS  proc line for the chauffeur JVM
PASS  native memory summary (nmt Total)
PASS  Netty/NIO direct memory (offheap)
PASS  class histogram
PASS  heap dump written, with .done marker
PASS  GC log lines in driver stdout
PASS  logs delivered to the volume
```

followed by RSS and swap per process and the GC floor. If "logs delivered to the volume" fails, look at `cluster_log_status.last_exception` in `databricks clusters get <cluster-id>`.

Afterwards: `databricks bundle destroy --profile trial --var catalog=<catalog>`. Delete the Azure resource group once you're done with the workspace.
