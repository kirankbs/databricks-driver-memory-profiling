import json
import pathlib
import subprocess
import sys


SCRIPT = pathlib.Path(__file__).with_name("socket_kill.py")


def run(mode: str) -> dict:
    # Own JVM per run: after another test's SparkContext in the same process, the 2 s socket timeout had no effect.
    out = subprocess.run([sys.executable, str(SCRIPT), mode], capture_output=True, text=True, timeout=300, check=True)
    line = next(ln for ln in out.stdout.splitlines() if ln.startswith(f"case09 {mode} "))
    return json.loads(line.split(" ", 2)[2])



def test_stall_kills_the_stream_and_the_retry_writes_the_batch_twice():
    r = run("broken")
    assert r["cannot_open_socket"]
    assert r["error"] == "StreamingQueryException"
    assert r["other_query_was_healthy"]
    assert r["duplicate_rows"] > 0



def test_catching_only_cannot_open_socket_keeps_the_stream_alive():
    r = run("fixed")
    assert r["error"] is None
    assert r["probes_skipped"] > 0
    assert r["duplicate_rows"] == 0
