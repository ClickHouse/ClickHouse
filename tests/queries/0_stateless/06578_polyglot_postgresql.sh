#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the polyglot dialect requires Rust

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

POLYGLOT_OPTS=(--enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql)

# A second CYCLE must be rejected during parsing. The following queries must still run.
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q \
    "WITH RECURSIVE c(x) AS (SELECT 1) CYCLE x SET a USING p CYCLE x SET b USING q SELECT * FROM c" 2>&1 | grep -om1 'SYNTAX_ERROR'

$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT 7 / 2, 7 / 2.0, NULL::integer IS NULL, 'ClickHouse' ~* '^click'"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q \
    "SELECT COALESCE(7, 0) / 2, ABS(-7) / 2, CASE WHEN true THEN -7 ELSE 0 END / 2, x / 2, COALESCE(7, 0.5) / 2 FROM (SELECT 7 AS x) AS t"

# The type annotations of a derived table must not make unrelated divisions integer.
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT NULLIF(x, 0.5) / 2 FROM (SELECT 7 AS x) AS t"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT SIGN(7) / 2"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT SIGN(7) / 2, t.x FROM (SELECT 1 AS x) AS t"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q \
    "SELECT count(*) / 2, sum(x) / 2, sum(x::bigint) / 2, NULLIF(max(x), 3) / 2 FROM (SELECT 7 AS x) AS t"
