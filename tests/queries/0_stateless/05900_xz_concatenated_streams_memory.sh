#!/usr/bin/env bash

# The decoder of a multi-block or concatenated `xz` stream must free the dictionary of a block
# before allocating the dictionary of the next one: two dictionaries must not be held at the same time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# The preset 9 has a dictionary of 64 MiB.
python3 - "$DATA_DIR" <<'PY'
import lzma
import os
import sys
stream = lzma.compress(b'a', preset=9)
with open(os.path.join(sys.argv[1], 'two.xz'), 'wb') as f:
    f.write(stream + stream)
with open(os.path.join(sys.argv[1], 'config.xml'), 'w') as f:
    f.write('<clickhouse><min_allocation_size_to_throw_on_memory_limit>1048576</min_allocation_size_to_throw_on_memory_limit></clickhouse>')
PY

$CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --query "
    SELECT data FROM file('$DATA_DIR/two.xz', RawBLOB, 'data String') SETTINGS max_memory_usage = 100000000"

rm -rf "$DATA_DIR"
