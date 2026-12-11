#!/usr/bin/env python3
"""The link launcher of the `clickhouse` binary (see `ENABLE_STARTUP_SYMBOL_ORDER_TRACING` in
`programs/CMakeLists.txt`): links the binary, traces the functions that it executes at startup and in a few common
queries with `generate.py`, and links it again with the traced order. See README.md.

Usage: link.py <order file> <link command>
The link command reads the order file with `--symbol-ordering-file`, so the second link differs from the first only by
the content of the file. The order file is a byproduct of the link for the build system.
"""

import os
import subprocess
import sys

order_file = sys.argv[1]
command = sys.argv[2:]
output = command[command.index("-o") + 1]
traced = f"{order_file}.new"
generate = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generate.py")

# The first link can use any order, e.g. the one of the previous build: the trace does not depend on it.
if not os.path.exists(order_file):
    open(order_file, "w").close()

result = subprocess.run(command)
if result.returncode != 0:
    sys.exit(result.returncode)

try:
    subprocess.run([sys.executable, generate, output, traced], check=True)
    os.replace(traced, order_file)
    result = subprocess.run(command)
    if result.returncode != 0:
        sys.exit(result.returncode)
except BaseException:
    # The binary of the first link is not ordered: it must not stay as the output of a failed link.
    for path in (output, traced):
        if os.path.exists(path):
            os.remove(path)
    raise
