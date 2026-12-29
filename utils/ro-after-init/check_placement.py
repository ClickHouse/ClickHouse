#!/usr/bin/env python3
"""Checks that the linker placed only the listed variables between the markers of the variables that are
read-only after startup (see `programs/ro_after_init_variables.txt`). Runs after the link of `clickhouse`.

The linker places sections, not variables. If the section of a listed variable has other variables as well,
they become read-only too, and the server reports the writes to them. It happens if a variable does not get
a section of its own: without `-fdata-sections`, or if the compiler merges global variables.

Usage: check_placement.py <nm> <binary> <list>
"""

import subprocess
import sys

RANGES = (
    ("clickhouse_ro_after_init_data_begin", "clickhouse_ro_after_init_data_end"),
    ("clickhouse_ro_after_init_bss_begin", "clickhouse_ro_after_init_bss_end"),
)
MAX_SHOWN = 20


def main():
    nm, binary, list_path = sys.argv[1:]

    with open(list_path, encoding="utf-8") as file:
        listed = {
            line.strip()
            for line in file
            if line.strip() and not line.startswith("#")
        }

    symbols = []
    addresses = {}
    output = subprocess.check_output(
        [nm, "--defined-only", "--numeric-sort", binary], text=True
    )
    for line in output.splitlines():
        fields = line.split(None, 2)
        # Absolute symbols are not addresses.
        if len(fields) != 3 or fields[1] in "aA":
            continue
        address = int(fields[0], 16)
        symbols.append((address, fields[2]))
        addresses.setdefault(fields[2], address)

    unlisted = []
    for begin_marker, end_marker in RANGES:
        if begin_marker not in addresses or end_marker not in addresses:
            sys.exit(
                f"{binary}: the symbols `{begin_marker}` and `{end_marker}` are not found"
            )
        begin = addresses[begin_marker]
        end = addresses[end_marker]
        unlisted += [
            name
            for address, name in symbols
            if begin < address < end and name not in listed
        ]

    if unlisted:
        shown = "".join(f"  {name}\n" for name in unlisted[:MAX_SHOWN])
        if len(unlisted) > MAX_SHOWN:
            shown += f"  ... and {len(unlisted) - MAX_SHOWN} more\n"
        sys.exit(
            f"{binary}: {len(unlisted)} variables that are not in {list_path} are placed "
            f"among the variables that become read-only after startup:\n{shown}"
            "Each of them shares a section with a listed variable."
        )


if __name__ == "__main__":
    main()
