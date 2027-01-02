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
    data = bytearray()
    value = mask - 3
    # Cross the four-zero threshold and the end of the bit window at different
    # offsets. End each run with a different interval, including wraparound.
    for length in (3, 4, 5, 56, 57, 58, 63, 64, 65, 127, 128, 129):
        for extra in range(8):
            for step in (0, 7, -13, (1 << 32) + 1):
                for _ in range(length + extra + 1):
                    value = (value + step) & mask
                    data.extend(value.to_bytes(width, "little"))
    options = ["--codec", f"DoubleDelta({width})", "--block-size", str(1025 * width)]
    encoded = subprocess.check_output(compressor + options, input=data)
    assert subprocess.check_output(compressor + ["--decompress"], input=encoded) == data, width
    print(f"width {width}: OK")
PYTHON
