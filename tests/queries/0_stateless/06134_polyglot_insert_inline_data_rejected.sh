#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build

# The polyglot dialect parses a transpiled copy of the query, which is freed after parsing. An `INSERT`
# with inline data would keep pointers into that copy, so it is rejected with `NOT_IMPLEMENTED`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

POLYGLOT_OPTS="--enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql"
POLYGLOT_URL="${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=postgresql"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (s String) ENGINE = Memory"

${CLICKHOUSE_CLIENT} ${POLYGLOT_OPTS} -q "INSERT INTO t VALUES ('abc')" 2>&1 | grep -om1 'NOT_IMPLEMENTED'
${CLICKHOUSE_CURL} -sS "${POLYGLOT_URL}" -d "INSERT INTO t VALUES ('abc'), ('def')" | grep -om1 'NOT_IMPLEMENTED'

# `INSERT ... SELECT` has no inline data.
${CLICKHOUSE_CLIENT} ${POLYGLOT_OPTS} -q "INSERT INTO t SELECT 'from select'"
${CLICKHOUSE_CLIENT} -q "SELECT s FROM t"
