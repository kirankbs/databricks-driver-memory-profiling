import datetime

from tools import leak_series

STDERR = """\
memprobe 2026-12-23T10:00:05Z offheap NettyDirectMemory 4194304
memprobe 2026-12-23T10:00:05Z nmt -                     Other (reserved=2048KB, committed=2048KB)
memprobe 2026-12-23T10:00:06Z histogram    1:        100         2000  [B (java.base@17.0.13)
memprobe 2026-12-23T10:00:06Z histogram  412:         10          320  org.apache.spark.rpc.netty.NettyRpcEndpointRef
unrelated stderr line
memprobe 2026-12-23T10:10:05Z offheap NettyDirectMemory 8388608
memprobe 2026-12-23T10:10:06Z histogram  300:        250         8000  org.apache.spark.rpc.netty.NettyRpcEndpointRef
"""

LOG4J = """\
26/12/23 10:00:01 INFO StateStore: Retrieved reference to StateStoreCoordinator: x
26/12/23 10:05:00 INFO StateStore: Retrieved reference to StateStoreCoordinator: x
26/12/23 10:05:00 INFO Other: something
26/12/23 10:10:30 INFO StateStore: Retrieved reference to StateStoreCoordinator: x
"""


def test_rows_line_up_histogram_offheap_and_log_counts():
    mp = leak_series.parse_memprobe(STDERR.splitlines(), ["NettyRpcEndpointRef"])
    logs = {"refs": leak_series.log_times(LOG4J.splitlines(), "Retrieved reference to StateStoreCoordinator")}
    rows = leak_series.series(mp, logs)
    assert [r["minutes"] for r in rows] == [0, 10]
    assert [r["NettyRpcEndpointRef"] for r in rows] == [10, 250]
    assert rows[1]["NettyRpcEndpointRef_mb"] == 8000 / 1024**2
    assert [r["NettyDirectMemory_mb"] for r in rows] == [4.0, 8.0]
    assert rows[0]["nmt_other_mb"] == 2.0
    # the 10:10:30 line comes after the second histogram
    assert [r["refs"] for r in rows] == [1, 2]


def test_log_times_reads_log4j_timestamps():
    assert leak_series.log_times(LOG4J.splitlines(), "Other") == [datetime.datetime(2026, 12, 23, 10, 5)]
