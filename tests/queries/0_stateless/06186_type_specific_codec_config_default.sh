#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A codec applicable only to some data types (`FPC`) as the `<merge_tree>` config default `default_compression_codec`:
# CREATE rejects it, but a table that uses it without storing it still loads at startup.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

function local_with_fpc_default()
{
    $CLICKHOUSE_LOCAL --path "$dir" "$@" -- --merge_tree.default_compression_codec=FPC
}

local_with_fpc_default --allow_suspicious_codecs 0 --query "CREATE TABLE t (f Float64) ENGINE = MergeTree ORDER BY tuple()" 2>&1 \
    | grep -o -m1 'BAD_ARGUMENTS'
local_with_fpc_default --allow_suspicious_codecs 1 --query "CREATE TABLE t (f Float64) ENGINE = MergeTree ORDER BY tuple()"
local_with_fpc_default --query "INSERT INTO t SELECT number / 4 FROM numbers(1000)"
local_with_fpc_default --query "SELECT count(), sum(f) FROM t"
local_with_fpc_default --query "SELECT default_compression_codec FROM system.parts WHERE database = 'default' AND table = 't' AND active"

rm -rf "$dir"
