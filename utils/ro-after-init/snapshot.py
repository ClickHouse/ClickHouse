#!/usr/bin/env python3
"""Saves the writable part of the image (`.data` and `.bss`) of a running ClickHouse process.

Reading `/proc/<pid>/mem` needs the permission to trace the process: run it as root if it is refused."""

import argparse
import os

from image import Image

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("pid", type=int)
parser.add_argument("binary", help="the binary that the process runs")
parser.add_argument("output", help="the snapshot file; the image base is written next to it, as <output>.base")
args = parser.parse_args()

image = Image(args.binary)
segment_offset, segment_address = image.data_segment()

# The image base, from the mapping of the segment that holds `.data`. The first mapping of the file
# is not reliable: the server also maps the whole file to read the symbols. The start of the segment
# is read-only if the server has already made its variables read-only after startup.
base = None
binary_path = os.path.realpath(args.binary)
with open(f"/proc/{args.pid}/maps", encoding="utf-8") as maps:
    for line in maps:
        fields = line.split()
        if (
            len(fields) >= 6
            and fields[5] == binary_path
            and int(fields[2], 16) == segment_offset & ~0xFFF
        ):
            base = int(fields[0].split("-")[0], 16) - (segment_address & ~0xFFF)
            break
if base is None:
    raise RuntimeError(f"the mapping of `.data` of {binary_path} is not found in process {args.pid}")

with open(f"/proc/{args.pid}/mem", "rb", buffering=0) as memory, open(args.output, "wb") as output:
    for start, size, _ in image.parts:
        memory.seek(base + start)
        data = memory.read(size)
        if len(data) != size:
            raise RuntimeError(f"short read at {base + start:#x}: {len(data)} of {size} bytes")
        output.write(data)
with open(args.output + ".base", "w", encoding="utf-8") as output:
    output.write(hex(base))
print(f"base {base:#x}, {image.size} bytes -> {args.output}")
