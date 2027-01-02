#!/usr/bin/env python3
"""Classifies the global variables of a ClickHouse binary by how their bytes change between snapshots of
one process (see `snapshot.py`), and writes the list of variables to make read-only after startup.

  frozen  - the same in all snapshots (the first one is taken when the server is ready)
  settles - changes after the first snapshot, but not between the last two
  mutable - differs between the last two snapshots
  depends - frozen, but initialized differently by a server with another configuration

A variable goes to the list if it is frozen and holds a pointer to a function. The linker chooses variables
by name, so a name that several variables share (statics of different files) is listed only if all of them
are frozen."""

import argparse
import collections
import struct
import subprocess

from image import Image, tool

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("binary")
parser.add_argument("snapshots", nargs="+", help="at least two snapshots of one process, in the order of time")
parser.add_argument("--table", help="write a TSV file with every variable and its class")
parser.add_argument("--list", help="write the names of the variables to make read-only after startup")
parser.add_argument("--all-frozen", action="store_true", help="list frozen variables without pointers to functions too")
parser.add_argument(
    "--other-configuration",
    action="append",
    default=[],
    metavar="SNAPSHOT",
    help="a snapshot of another process of the same binary, taken when a server with another configuration "
    "(for example, the default one) is ready",
)
args = parser.parse_args()

image = Image(args.binary)
snapshots = []
for path in args.snapshots:
    with open(path, "rb") as file:
        snapshots.append(file.read())
    if len(snapshots[-1]) != image.size:
        raise RuntimeError(f"{path} is not a snapshot of {args.binary}")
with open(args.snapshots[-1] + ".base", encoding="utf-8") as file:
    base = int(file.read(), 16)
last = snapshots[-1]

others = []
for path in args.other_configuration:
    with open(path, "rb") as file:
        data = file.read()
    if len(data) != image.size:
        raise RuntimeError(f"{path} is not a snapshot of {args.binary}")
    with open(path + ".base", encoding="utf-8") as file:
        others.append((data, int(file.read(), 16)))
image_start = min(start for start, size in image.sections.values() if start)
image_end = max(start + size for start, size in image.sections.values())

# Variables: sized symbols of the writable sections. Function entries: the addresses of the code symbols.
variables = {}
entries = set()
symbols = subprocess.check_output([tool("llvm-nm"), "--defined-only", "-n", "-S", args.binary], text=True)
for line in symbols.splitlines():
    fields = line.split(" ", 2)
    if len(fields) < 3:
        continue
    if len(fields[1]) == 1:
        if fields[1] in "tTwW":
            entries.add(int(fields[0], 16))
        continue
    kind, name = fields[2].split(" ", 1)
    address, size = int(fields[0], 16), int(fields[1], 16)
    if kind in "tTwW":
        entries.add(address)
    if kind not in "dDbB" or not size:
        continue
    if image.offset(address) is None or image.offset(address + size - 1) is None:
        continue
    if address not in variables or variables[address][0] < size:
        variables[address] = (size, name)

text_start, text_size = image.sections[".text"]


def function_pointers(address, size):
    begin = image.offset(address)
    offset = (begin + 7) & ~7
    count = 0
    while offset + 8 <= begin + size:
        word = struct.unpack_from("<Q", last, offset)[0]
        if base + text_start <= word < base + text_start + text_size and word - base in entries:
            count += 1
        offset += 8
    return count


def depends_on_configuration(address, size):
    """Whether a server with another configuration left the variable uninitialized, or initialized it with
    another address of the binary. A library that one configuration initializes at startup is initialized
    by the other at the first use, which is a write after startup. Other differences are addresses of
    the heap, which differ between two processes anyway."""
    begin = image.offset(address)
    for other, other_base in others:
        if size < 8 or address % 8:
            if snapshots[0][begin : begin + size] != other[begin : begin + size]:
                return True
            continue
        for offset in range(begin, begin + size - size % 8, 8):
            word = struct.unpack_from("<Q", snapshots[0], offset)[0]
            other_word = struct.unpack_from("<Q", other, offset)[0]
            in_image = base + image_start <= word < base + image_end
            other_in_image = other_base + image_start <= other_word < other_base + image_end
            if in_image and other_in_image:
                if word - base != other_word - other_base:
                    return True
            elif word != other_word and (not word or not other_word or in_image or other_in_image):
                return True
    return False


rows = []
totals = collections.defaultdict(collections.Counter)
for address in sorted(variables):
    size, name = variables[address]
    offset = image.offset(address)
    values = [snapshot[offset : offset + size] for snapshot in snapshots]
    if all(value == values[0] for value in values):
        kind = "frozen"
    elif len(values) > 2 and values[-1] == values[-2]:
        kind = "settles"
    else:
        kind = "mutable"
    if kind == "frozen" and depends_on_configuration(address, size):
        kind = "depends"
    pointers = function_pointers(address, size)
    rows.append((kind, address, size, pointers, name))
    totals[kind].update(variables=1, bytes=size, pointers=pointers, with_pointers=bool(pointers))

print(f"{'class':8s} {'variables':>10s} {'bytes':>10s} {'pointers':>10s} {'variables with pointers':>24s}")
for kind in ("frozen", "settles", "mutable", "depends"):
    total = totals[kind]
    print(f"{kind:8s} {total['variables']:10d} {total['bytes']:10d} {total['pointers']:10d} {total['with_pointers']:24d}")

if args.table:
    names = sorted({row[4] for row in rows})
    demangled = subprocess.run(
        [tool("llvm-cxxfilt")], input="\n".join(names), text=True, capture_output=True, check=True
    ).stdout.splitlines()
    readable = dict(zip(names, demangled))
    with open(args.table, "w", encoding="utf-8") as file:
        file.write("class\taddress\tsize\tfunction_pointers\tsymbol\tname\n")
        for kind, address, size, pointers, name in rows:
            file.write(f"{kind}\t{address:#x}\t{size}\t{pointers}\t{name}\t{readable.get(name, name)}\n")

if args.list:
    by_name = collections.defaultdict(list)
    for row in rows:
        by_name[row[4]].append(row)
    chosen = []
    for name, same_name in by_name.items():
        if not any(row[0] == "frozen" and (args.all_frozen or row[3]) for row in same_name):
            continue
        if any(row[0] != "frozen" for row in same_name):
            continue
        # The name becomes a part of a pattern in the linker script.
        if any(character in name for character in "*?[]{}() \t,;\"'"):
            continue
        chosen.append(name)
    with open(args.list, "w", encoding="utf-8") as file:
        file.write("\n".join(sorted(chosen)) + "\n")
    print(f"{len(chosen)} names -> {args.list}")
