# Trial run on a real cluster

Runs a small stream for 70 minutes on a single-node job cluster with memprobe, log delivery, NMT and a heap dump turned on. A second task then reads the driver's own logs and prints a PASS or FAIL line for each part. Databricks Free Edition can't run this because it has no classic compute. An Azure Databricks workspace on the 14-day Trial pricing tier can, for well under a euro of VM time.

```bash
databricks auth login --host https://<your-workspace>.azuredatabricks.net --profile trial
examples/trial_run/run.sh trial                      # or: run.sh <profile> <node-type> <minutes>
```

`run.sh` finds the workspace's catalog, checks that the node type is offered, deploys the bundle (which creates the log volume), starts the run and waits until the driver is up. If Azure won't start the VM, it cancels the run and says why. The default node, `Standard_E2ds_v6` (2 vCPU, 16 GB), has the same memory as the production nodes in the write-up, so the default driver heap comes out at about the same 7.5 GB.

About 80 minutes later the check task's output, on the run page, looks like:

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

followed by RSS and swap per process and the GC floor.

## If the cluster won't start

New and trial Azure subscriptions are often barred from VM sizes in busy regions. On ours, North Europe offered no usable size at all, while West Europe and Germany West Central offered dozens. Before creating a workspace, check the region:

```bash
az vm list-skus --location <region> --resource-type virtualMachines -o table   # sizes your subscription may use
az vm list-usage --location <region> -o table                                  # vCPU quota per family
```

A size is usable when it has no `NotAvailableForSubscription` restriction and its family has at least 4 vCPUs of quota.

## Afterwards

```bash
databricks bundle destroy --profile trial --var catalog=<catalog>
```

The workspace's managed resource group includes a NAT gateway that costs about a euro a day while the workspace exists, even when nothing runs. Delete the workspace's resource group when you're done.
