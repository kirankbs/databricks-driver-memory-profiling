"""Runs on the case's cluster after the stream: the leak series from this driver's own logs.

Arguments: <bundle files root> --classes <patterns> --log <patterns>, as for tools/leak_series.py.
"""

import sys

sys.path.insert(0, sys.argv[1])
from tools import leak_series  # noqa: E402

sys.argv = [sys.argv[0], "/databricks/driver/logs", *sys.argv[2:]]
leak_series.main()
