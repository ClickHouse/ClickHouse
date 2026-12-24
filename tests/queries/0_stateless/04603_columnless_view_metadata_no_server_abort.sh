#!/usr/bin/env bash
# Tags: no-fasttest

# Regression test: loading a view whose stored metadata has no column list (corrupted or externally
# modified metadata, as produced by the AST fuzzer) must not raise `LOGICAL_ERROR` "Invalid storage
# definition in metadata file", which aborts the process where logical errors are fatal (debug and
# sanitizer builds, `abort_on_logical_error`). The load must fail with a catchable exception instead.
# Everything runs in a `clickhouse-local --path` scratch directory, so no shared server state is touched.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir}"
mkdir -p "${dir}"

$CLICKHOUSE_LOCAL --path "${dir}" --multiline -q "
CREATE DATABASE db ENGINE = Atomic;
CREATE TABLE db.t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO db.t VALUES (1);
CREATE VIEW db.v (\`x\` UInt8) AS SELECT 1 AS x;
"

echo '--- control: intact metadata loads ---'
$CLICKHOUSE_LOCAL --path "${dir}" -q "SELECT x FROM db.v"

meta=$(find "${dir}/store" -name 'v.sql')
# Strip the column list from the stored view definition.
perl -0777 -pi -e 's/\n\(\n.*?\n\)\n(AS SELECT)/\n$1/s' "${meta}"
grep -c 'UInt8' "${meta}"

echo '--- columnless view metadata ---'
# The broken view must fail to load with `EMPTY_LIST_OF_COLUMNS_PASSED`, not with a logical error.
# grep is the terminal command (no trailing head) so its exit code is not masked.
$CLICKHOUSE_LOCAL --path "${dir}" -q "SELECT x FROM db.v" 2>&1 | grep -v 'LOGICAL_ERROR' | grep -o -m1 'EMPTY_LIST_OF_COLUMNS_PASSED'

rm -rf "${dir}"
