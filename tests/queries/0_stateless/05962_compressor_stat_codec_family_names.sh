#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `--stat` names codec families without arguments: `ZSTD(3)` is `CODEC(ZSTD)`, not `CODEC(ZSTD(1))`.
echo "Hello, World!" | $CLICKHOUSE_COMPRESSOR --codec 'ZSTD(3)' | $CLICKHOUSE_COMPRESSOR --stat | cut -f1
echo "Hello, World!" | $CLICKHOUSE_COMPRESSOR --codec 'Delta(4)' --codec 'ZSTD(5)' | $CLICKHOUSE_COMPRESSOR --stat | cut -f1
