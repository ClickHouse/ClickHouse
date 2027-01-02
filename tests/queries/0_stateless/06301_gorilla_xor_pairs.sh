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
    for padding in range(8):
        # The first value is literal. Each following zero moves the first XOR by one bit.
        # Open a narrow window, reuse it three times, then interrupt the pairs with repeats.
        start = [0] * (1 + padding) + [0x18, 0x10, 0x08, 0x18]
        # Change to a full-width window. End a block both with a pair and with a lone XOR.
        for end in ([0x18 ^ mask, 0x18, 0x19, 0x18], [0x18 ^ mask, 0x18, 0x19]):
            block = start + [0x18] * (32 - len(start) - len(end)) + end
            data.extend(b"".join(x.to_bytes(width, "little") for x in block))

    options = ["--codec", f"Gorilla({width})", "--block-size", str(32 * width)]
    encoded = subprocess.check_output(compressor + options, input=data)
    decoded = subprocess.check_output(compressor + ["--decompress"], input=encoded)
    assert decoded == data, width
    print(f"width {width}: OK")
PYTHON
