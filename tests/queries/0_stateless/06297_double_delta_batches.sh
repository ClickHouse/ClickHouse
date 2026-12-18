#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

python3 - <<'PYTHON'
import os
import shlex
import subprocess

compressor = shlex.split(os.environ["CLICKHOUSE_COMPRESSOR"])

for width in (1, 2, 4, 8):
    mask = (1 << (8 * width)) - 1
    value, delta = mask - 1, 3
    values = [value, (value + delta) & mask]
    codes = []

    def append(change, prefix, bits):
        global delta
        delta = (delta + change) & mask
        values.append((values[-1] + delta) & mask)
        codes.append(prefix + str(int(change < 0)) + format(abs(change) - 1, f"0{bits}b"))

    def repeat(count):
        for _ in range(count):
            values.append((values[-1] + delta) & mask)
        codes.append("0" * count)

    # The endpoints of the first 32 intervals match a regular series despite a change in the middle.
    repeat(15)
    for change in (1, -2, 1):
        append(change, "10", 6)
    repeat(14)

    # Each group advances the starting bit offset by one, including across word boundaries.
    for _ in range(8):
        repeat(33)
        for magnitude, prefix, bits in ((1, "10", 6), (64, "110", 8), (256, "1110", 11),
                                        (2048, "11110", 31), (1 << 40, "11111", 63)):
            if magnitude <= mask // 2:
                for change in (magnitude, -magnitude) * 4:
                    append(change, prefix, bits)

    data = b"".join(v.to_bytes(width, "little") for v in values)
    encoded = subprocess.check_output(compressor + ["--codec", f"DoubleDelta({width})", "--block-size", "65536"], input=data)
    stream = "".join(codes)
    stream += "0" * (-len(stream) % 8)
    assert encoded.endswith(int(stream, 2).to_bytes(len(stream) // 8, "big")), width
    assert subprocess.check_output(compressor + ["--decompress"], input=encoded) == data, width
    print(f"width {width}: OK")
PYTHON
