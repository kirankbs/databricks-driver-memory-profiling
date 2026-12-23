#!/bin/bash
# Driver memory probe for Databricks job clusters. Writes "memprobe <utc-ts> <kind> ..." lines to the
# driver's stderr, because cluster log delivery copies driver stdout, stderr and log4j but nothing an
# init script writes elsewhere.
#
#   every sample (MEMPROBE_INTERVAL_SECONDS, default 300):  /proc meminfo, swap-in/out counters,
#                                                            RSS and swap of every process over 50 MB
#   every MEMPROBE_NMT_EVERY_HOURS (default 1):             JVM native memory summary, Netty/NIO direct memory
#   every MEMPROBE_HISTOGRAM_EVERY_HOURS (default 6):       top of the class histogram (forces a full GC), plus every
#                                                            class matching MEMPROBE_HISTOGRAM_CLASSES (an ERE) at any rank
#   MEMPROBE_{NMT,HISTOGRAM}_EVERY_MINUTES override the hourly schedules, for short leak runs.
#   MEMPROBE_HEAP_DUMP_AFTER_HOURS, then every
#   MEMPROBE_HEAP_DUMP_EVERY_HOURS (default 24):            live heap dump to MEMPROBE_HEAP_DUMP_DIR (off when unset)
#
# NMT needs -XX:NativeMemoryTracking=summary at JVM start (JDK_JAVA_OPTIONS); without it that line says "not enabled".
set -euo pipefail

[[ "${DB_IS_DRIVER:-}" == "TRUE" ]] || exit 0

cat > /tmp/memprobe_loop.sh <<'EOF'
#!/bin/bash
out=/databricks/driver/logs/stderr
interval=${MEMPROBE_INTERVAL_SECONDS:-300}
per_hour=$((3600 / interval))
nmt_every=$(( ${MEMPROBE_NMT_EVERY_MINUTES:-$(( ${MEMPROBE_NMT_EVERY_HOURS:-1} * 60 ))} * 60 / interval ))
histo_every=$(( ${MEMPROBE_HISTOGRAM_EVERY_MINUTES:-$(( ${MEMPROBE_HISTOGRAM_EVERY_HOURS:-6} * 60 ))} * 60 / interval ))
histo_classes=${MEMPROBE_HISTOGRAM_CLASSES:-}
dump_dir=${MEMPROBE_HEAP_DUMP_DIR:-/local_disk0/tmp}
next_dump=-1
[[ -n "${MEMPROBE_HEAP_DUMP_AFTER_HOURS:-}" ]] && next_dump=$((MEMPROBE_HEAP_DUMP_AFTER_HOURS * per_hour))
jcmd=$(command -v jcmd || find /usr/lib/jvm -path "*/bin/jcmd" 2>/dev/null | head -1)

emit() { sed "s/^/memprobe $ts $1 /" >> "$out"; }

sample() {
  awk '/^(MemTotal|MemAvailable|SwapTotal|SwapFree):/ {print $1, $2}' /proc/meminfo | emit meminfo
  awk '/^(pswpin|pswpout) / {print $1, $2}' /proc/vmstat | emit vmstat
  for p in /proc/[0-9]*; do
    m=$(awk '/^VmRSS:/ {r=$2} /^VmSwap:/ {s=$2} END {if (r + s > 51200) print r + 0, s + 0}' "$p/status" 2>/dev/null)
    [[ -n "$m" ]] || continue
    cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null)
    # The driver's java command line runs to thousands of characters with the main class at the end.
    (( ${#cmd} > 240 )) && cmd="${cmd:0:120} ... ${cmd: -120}"
    # pid rss_kb swap_kb cmdline
    echo "${p#/proc/} $m $cmd"
  done | emit proc
}

n=0
while true; do
  # The driver creates its log folder after init scripts have finished.
  if [[ -d "${out%/*}" ]]; then
    ts=$(date -u +%FT%TZ)
    sample
    pid=$(pgrep -f '^[^ ]*java .*com\.databricks\.backend\.daemon\.driver\.DriverDaemon' | head -1 || true)
    if [[ -n "$pid" && -n "$jcmd" ]]; then
      if (( n % nmt_every == nmt_every - 1 )); then
        "$jcmd" "$pid" VM.native_memory summary 2>&1 | grep -E '^(Total|-)' | head -40 | emit nmt
        # NMT reports Netty and NIO direct buffers together as "Other"; the driver's metrics servlet splits them.
        # The UI binds to localhost on some cluster types and only to the node address on others.
        for host in localhost $(hostname -I 2>/dev/null | awk '{print $1}'); do
          curl -sf --max-time 10 "http://$host:40001/metrics/json/" && break
        done \
          | grep -oE '"[^"]*ExecutorMetrics\.(NettyDirectMemory|JvmDirectMemory|TotalOffHeapMemory)":\{"value":[0-9]+' \
          | sed -E 's/^"[^"]*\.([A-Za-z]+)":\{"value":/\1 /' | emit offheap
      fi
      if (( n % histo_every == histo_every - 1 )); then
        "$jcmd" "$pid" GC.class_histogram 2>&1 \
          | awk -v rx="$histo_classes" 'NR <= 60 || (rx != "" && $4 ~ rx)' | emit histogram
      fi
      if (( next_dump >= 0 && n >= next_dump )); then
        next_dump=$((next_dump + ${MEMPROBE_HEAP_DUMP_EVERY_HOURS:-24} * per_hour))
        f="$dump_dir/heap-${DB_CLUSTER_ID:-driver}-$(date -u +%Y%m%dT%H%M%SZ).hprof.gz"
        # A live dump forces a full GC and stops the driver for longer than the GC log shows.
        { "$jcmd" "$pid" GC.heap_dump -gz=1 "$f" && chmod 644 "$f" && touch "$f.done" && ls -l "$f"; } 2>&1 | emit heapdump
      fi
    fi
    n=$((n + 1))
  fi
  sleep "$interval"
done
EOF

nohup bash /tmp/memprobe_loop.sh > /dev/null 2>&1 &
