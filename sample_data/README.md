Synthetic logs in the formats the tools read. The numbers are shaped like the runs in the blog post (a 7.68 GB default heap with a ~2 GB live floor and full GCs growing to 327 s, against a 5 GB heap with 3-6 s full GCs), but no line is copied from a real cluster.

- `stdout_default_heap`, `stdout_5g_heap`: JDK 17 unified GC log lines as they appear in Databricks driver stdout.
- `stderr_memprobe`: six hours of `memprobe` lines as `init_scripts/memprobe.sh` writes them to driver stderr.
