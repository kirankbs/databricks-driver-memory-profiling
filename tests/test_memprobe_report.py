import datetime

import pytest

from tools import memprobe_report

LINES = [
    "memprobe 2026-01-05T10:00:01Z meminfo SwapTotal: 10485760",
    "memprobe 2026-01-05T10:00:01Z meminfo SwapFree: 9437184",
    "memprobe 2026-01-05T10:00:01Z proc 11 7340032 1048576 /usr/bin/java -Xmx7680m com.databricks.backend.daemon.driver.DriverDaemon",
    "memprobe 2026-01-05T10:00:01Z proc 12 1572864 524288 /usr/bin/java -Xmx1g com.databricks.backend.daemon.chauffeur.ChauffeurDaemon",
    "memprobe 2026-01-05T10:00:01Z proc 13 1048576 0 /databricks/python/bin/python -m pyspark.daemon",
    "memprobe 2026-01-05T10:00:01Z proc 14 1048576 0 /databricks/python/bin/python worker",
    "memprobe 2026-01-05T10:00:01Z proc 15 102400 0 /usr/sbin/rsyslogd",
    "memprobe 2026-01-05T10:05:01Z proc 11 6291456 2097152 /usr/bin/java com.databricks.backend.daemon.driver.DriverDaemon",
    "memprobe 2026-01-05T10:05:01Z histogram  num     #instances         #bytes  class name",
    "some other stderr line",
]
T0 = datetime.datetime(2026, 1, 5, 10, 0)


def test_roles_are_summed_per_sample():
    samples = memprobe_report.parse(LINES)
    first = samples[T0]
    assert first["driver_jvm_rss"] == 7.0
    assert first["driver_jvm_swap"] == 1.0
    assert first["chauffeur_jvm_rss"] == 1.5
    assert first["python_rss"] == 2.0
    assert first["other_rss"] == pytest.approx(0.098, abs=1e-3)
    assert first["swap_used"] == 1.0


def test_period_keeps_largest_sample():
    ((start, hour),) = memprobe_report.by_period(memprobe_report.parse(LINES))
    assert start == T0
    assert (hour["driver_jvm_rss"], hour["driver_jvm_swap"]) == (7.0, 2.0)
