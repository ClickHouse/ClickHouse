#!/usr/bin/env bash

# For `z ALIAS arr`, where `arr` is an `Array(Tuple)`, reading `z` or an element of it needs `SELECT` on both `z` and `arr`:
# `tupleElement` over the alias and `ARRAY JOIN` over the alias are denied with a grant on `z` alone, and read with both.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${USER}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_array_tuple_alias (id UInt64, arr Array(Tuple(a UInt64, b String)), z ALIAS arr) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_array_tuple_alias VALUES (1, [(1, 'b1'), (2, 'b2')]), (2, [(3, 'b3')])"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(z) ON ${CLICKHOUSE_DATABASE}.t_array_tuple_alias TO ${USER}"

run() { ${CLICKHOUSE_CLIENT} --user "${USER}" --optimize_functions_to_subcolumns 1 --query "$1"; }
denied() { ${CLICKHOUSE_CLIENT} --user "${USER}" --optimize_functions_to_subcolumns 1 --query "$1" 2>&1 | grep -o 'ACCESS_DENIED' | head -1; }

echo "-- a grant on the alias alone"
denied "SELECT tupleElement(z, 'b') FROM t_array_tuple_alias"
denied "SELECT z.a FROM t_array_tuple_alias"
denied "SELECT x.b FROM t_array_tuple_alias ARRAY JOIN z AS x"
denied "SELECT tupleElement(x, 1) FROM t_array_tuple_alias ARRAY JOIN z AS x"
denied "SELECT z.b FROM t_array_tuple_alias ARRAY JOIN z"
denied "SELECT count() FROM t_array_tuple_alias ARRAY JOIN z AS x"
echo "-- the column behind the alias, with a grant on the alias alone"
denied "SELECT arr FROM t_array_tuple_alias"
denied "SELECT tupleElement(arr, 'b') FROM t_array_tuple_alias"
denied "SELECT x.b FROM t_array_tuple_alias ARRAY JOIN arr AS x"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(arr) ON ${CLICKHOUSE_DATABASE}.t_array_tuple_alias TO ${USER}"

echo "-- tupleElement over the alias"
run "SELECT tupleElement(z, 'b') FROM t_array_tuple_alias ORDER BY 1"
echo "-- an element of the alias by name"
run "SELECT z.a FROM t_array_tuple_alias ORDER BY 1"
echo "-- ARRAY JOIN over the alias"
run "SELECT x.b FROM t_array_tuple_alias ARRAY JOIN z AS x ORDER BY 1"
echo "-- ARRAY JOIN over the alias, by index"
run "SELECT tupleElement(x, 1) FROM t_array_tuple_alias ARRAY JOIN z AS x ORDER BY 1"
echo "-- ARRAY JOIN over the alias without a name"
run "SELECT z.b FROM t_array_tuple_alias ARRAY JOIN z ORDER BY 1"
echo "-- only the row count"
run "SELECT count() FROM t_array_tuple_alias ARRAY JOIN z AS x"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_array_tuple_alias"
${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
