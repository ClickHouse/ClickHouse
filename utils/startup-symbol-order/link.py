#!/usr/bin/env python3
"""The link launcher of the `clickhouse` binary (see `ENABLE_STARTUP_SYMBOL_ORDER_TRACING` in
`programs/CMakeLists.txt`): links the binary, traces the functions that it executes at startup and in a few common
queries with `generate.py`, and links it again with the traced order. See README.md.

Usage: link.py <order file> [--append=<file>] <link command>
The link command reads the order file with `--symbol-ordering-file`, so the second link differs from the first only by
the content of the file, and by the debug sections, which the first link leaves out. The order file is a byproduct of
the link for the build system. The linker takes one symbol ordering file, so the symbols of `--append`, which are
ordered for another reason, are added to the end of the order file.
"""

import os
import shutil
import signal
import subprocess
import sys

order_file = sys.argv[1]
command = sys.argv[2:]
append_file = None
if command and command[0].startswith("--append="):
    append_file = command[0][len("--append=") :]
    command = command[1:]
output_index = command.index("-o") + 1
output = command[output_index]
generate = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generate.py")

# The first link writes another file: the binary that it makes is not ordered, and the build system must never take it
# for the output of the link, also when the launcher is killed.
unordered = f"{output}.unordered"
traced = f"{order_file}.new"

# The second link takes the native objects of ThinLTO from the cache of the first one: a private cache if the build has
# none.
private_cache = None
if any(arg.startswith("-flto") for arg in command) and not any("--thinlto-cache-dir" in arg for arg in command):
    private_cache = f"{order_file}.thinlto-cache"
    command = command + [f"-Wl,--thinlto-cache-dir={private_cache}"]
# The trace needs only the symbol table, which `--strip-debug` keeps.
first_command = list(command) + ["-Wl,--strip-debug"]
first_command[output_index] = unordered

# lld writes the time trace of `--time-trace` next to the output. The first link does the work of ThinLTO, so its trace
# is the one that the build profile has to see.
TIME_TRACE_SUFFIXES = (".time-trace", ".time-trace.json")


def run(args):
    result = subprocess.run(args)
    if result.returncode != 0:
        sys.exit(result.returncode)


def write_order(source):
    """Writes the order file: the symbols of `source`, if any, and the symbols of `--append`."""
    with open(order_file + ".tmp", "w", encoding="utf-8") as out:
        for path in (source, append_file):
            if path:
                with open(path, encoding="utf-8") as part:
                    out.write(part.read())
    os.replace(order_file + ".tmp", order_file)


def terminate(signum, frame):
    sys.exit(128 + signum)


signal.signal(signal.SIGTERM, terminate)

succeeded = False
try:
    # The first link can use any order, e.g. the one of the previous build: the trace does not depend on it.
    if not os.path.exists(order_file):
        write_order(None)
    run(first_command)
    run([sys.executable, generate, unordered, traced])
    write_order(traced)
    run(command)
    for suffix in TIME_TRACE_SUFFIXES:
        if os.path.exists(unordered + suffix):
            os.replace(unordered + suffix, output + suffix)
    succeeded = True
finally:
    # After a failure, the build system relinks only if an output is missing or older than the inputs: the order file,
    # created or replaced above, could make the previous binary look up to date.
    if not succeeded and os.path.exists(order_file):
        os.remove(order_file)
    for path in (unordered, traced, order_file + ".tmp", *(unordered + suffix for suffix in TIME_TRACE_SUFFIXES)):
        if os.path.exists(path):
            os.remove(path)
    if private_cache:
        shutil.rmtree(private_cache, ignore_errors=True)
