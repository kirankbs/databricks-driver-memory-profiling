import gzip

from tools import gc_floor

LINES = [
    "[2026-01-05T10:01:00.001+0000][gc] GC(1) Pause Young (Allocation Failure) 6000M->5200M(7680M) 120.500ms",
    "[2026-01-05T10:17:00.002+0000][gc] GC(2) Pause Full (Ergonomics) 7500M->2100M(7680M) 70000.000ms",
    "[2026-01-05T10:47:00.003+0000][gc] GC(3) Pause Full (System.gc()) 7400M->1950M(7680M) 139000.000ms",
    "[2026-01-05T11:05:00.004+0000][gc] GC(4) Pause Full (Ergonomics) 7600M->2050M(7680M) 327069.000ms",
    "[2026-01-05T11:06:00.005+0000][gc] GC(5) Pause Young (Normal) (G1 Evacuation Pause) 900M->300M(5120M) 8.000ms",
    "[2026-01-05T11:07:00.006+0000][gc] GC(6) Pause Remark 400M->400M(5120M) 2.000ms",
    "26/01/05 11:08:00 INFO SomethingElse: Pause Full is not a GC line",
]


def test_parse_keeps_only_gc_pauses_and_last_cause():
    pauses = list(gc_floor.parse(LINES))
    assert [p.kind for p in pauses] == ["Young", "Full", "Full", "Full", "Young", "Remark"]
    assert pauses[1].cause == "Ergonomics"
    assert pauses[2].cause == "System.gc()"
    assert pauses[4].cause == "G1 Evacuation Pause"
    assert pauses[3].seconds == 327.069


def test_floor_is_min_after_full_gc_per_hour():
    first, second = gc_floor.summarise(gc_floor.parse(LINES))
    assert (first.full_gcs, first.floor_mb, first.longest_full_s, first.full_s) == (2, 1950, 139.0, 209.0)
    assert first.young_s == 0.1205
    assert (second.full_gcs, second.floor_mb) == (1, 2050)


def test_hour_without_full_gc_has_no_floor():
    (period,) = gc_floor.summarise(gc_floor.parse(LINES[:1]))
    assert period.floor_mb is None


def test_by_day_and_gzipped_rolled_files(tmp_path):
    driver = tmp_path / "driver"
    driver.mkdir()
    (driver / "stdout").write_text("\n".join(LINES[:2]) + "\n")
    with gzip.open(driver / "stdout--2026-01-05--11-00.gz", "wt") as f:
        f.write("\n".join(LINES[2:]) + "\n")
    (driver / "stderr").write_text(LINES[3] + "\n")

    (day,) = gc_floor.summarise(gc_floor.parse(gc_floor.read_lines([driver])), by="day")
    assert (day.full_gcs, day.floor_mb, day.longest_full_s) == (3, 1950, 327.069)
