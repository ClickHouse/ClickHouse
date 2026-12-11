#!/usr/bin/env python3
"""The link launcher of the `clickhouse` binary in the builds with ThinLTO (see `programs/CMakeLists.txt`): links the
binary, traces the functions that it executes at startup and in a few common queries with `generate.py`, and links it
again with the traced order. See README.md.

Usage: link.py <order file> <link command>
The link command reads the order file with `--symbol-ordering-file`, so the second link differs from the first only by
the content of the file. The second link takes the native objects of ThinLTO from its cache.
"""

import os
import subprocess
import sys

order_file = sys.argv[1]
command = sys.argv[2:]
output = command[command.index("-o") + 1]

subprocess.run(command, check=True)

traced = f"{order_file}.new"
generate = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generate.py")
subprocess.run([sys.executable, generate, output, traced], check=True)
os.replace(traced, order_file)

subprocess.run(command, check=True)
