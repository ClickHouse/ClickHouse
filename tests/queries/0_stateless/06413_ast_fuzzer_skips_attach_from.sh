#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the server-side AST fuzzer (`ast_fuzzer_runs` is an experimental setting).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
mkdir -p "$DIR/source"

# A server refuses `ATTACH TABLE ... FROM` with a full definition, so clickhouse-local runs it. Its data path is in the
# same directory, so that the files move within one file system.
$CLICKHOUSE_LOCAL --path "$DIR/local" --ast_fuzzer_runs 0 -m <<EOF
CREATE DATABASE d ENGINE = Memory;
INSERT INTO FUNCTION file('$DIR/source/data.TSV', 'TSV', 'x UInt64') VALUES (42);
SET ast_fuzzer_any_query = 1, ast_fuzzer_runs = 30;
ATTACH TABLE d.seed FROM '$DIR/source' (x UInt64) ENGINE = File(TSV);
SELECT count() FROM system.tables WHERE database = 'd' AND startsWith(name, '__fuzz_') SETTINGS ast_fuzzer_runs = 0;
SELECT sum(x) FROM d.seed SETTINGS ast_fuzzer_runs = 0;
EOF
rm -rf "$DIR"
