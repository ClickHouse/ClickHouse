#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

python3 - <<'PYTHON'
import os
import random
import shlex
import subprocess

compressor = shlex.split(os.environ["CLICKHOUSE_COMPRESSOR"])
rng = random.Random(20260908)

def compress(data, width, block_size):
    return subprocess.check_output(compressor + ["--codec", f"DoubleDelta({width})", "--block-size", str(block_size)], input=data)

for width in (1, 2, 4, 8):
    cases = []
    for length in (0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257, 4096, 65536):
        cases.append((bytes(rng.getrandbits(8) for _ in range(length)), 65536))

    mask = (1 << (8 * width)) - 1
    deltas = [0]
    for boundary in (1, 63, 64, 255, 256, 2047, 2048, (1 << 31) - 1, 1 << 31, (1 << 63) - 1):
        deltas.extend((boundary, -boundary))
    values = []
    value = delta = 0
    for difference in deltas * 5:
        delta = (delta + difference) & mask
        value = (value + delta) & mask
        values.append(value.to_bytes(width, "little"))
    for block_size in (17, 31, 64, 4096, 65536):
        cases.append((b"".join(values), block_size))

    # Compressed streams can be concatenated, so one process decodes the blocks of all cases.
    decoded = subprocess.check_output(compressor + ["--decompress"], input=b"".join(compress(data, width, block_size) for data, block_size in cases))
    offset = 0
    for data, block_size in cases:
        assert decoded[offset:offset + len(data)] == data, (width, block_size, len(data))
        offset += len(data)
    assert offset == len(decoded), (width, offset, len(decoded))
    print(f"width {width}: OK")
PYTHON
