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
    # Change the XOR window, repeat a value across word boundaries, then reuse the window.
    values = [0, 2, 6, 4, mask]
    for run in (1, 7, 8, 63, 64, 65, 121, 126, 127, 128, 129, 255, 256):
        values.extend([values[-1]] * run)
        values.append(values[-1] ^ mask)
    data = b"".join(x.to_bytes(width, "little") for x in values)
    for block in (257, 65536):
        encoded = subprocess.check_output(compressor + ["--codec", f"Gorilla({width})", "--block-size", str(block)], input=data)
        decoded = subprocess.check_output(compressor + ["--decompress"], input=encoded)
        assert decoded == data, (width, block)
    print(f"width {width}: OK")
PYTHON
