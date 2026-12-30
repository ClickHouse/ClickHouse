#!/usr/bin/env bash

# A user with a grant on an `ALIAS` column alone can read it. For `z ALIAS arr`, where `arr` is an `Array(Tuple)`,
# reading an element as the subcolumn `arr.a` would need a grant on `arr`. So neither `tupleElement` over the alias
# nor `ARRAY JOIN` over the alias may be rewritten to the subcolumns of `arr`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${USER}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_array_tuple_alias (id UInt64, arr Array(Tuple(a UInt64, b String)), z ALIAS arr) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_array_tuple_alias VALUES (1, [(1, 'b1'), (2, 'b2')]), (2, [(3, 'b3')])"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(z) ON ${CLICKHOUSE_DATABASE}.t_array_tuple_alias TO ${USER}"

# Query-based parallel replicas refuse a user that has a grant on an `ALIAS` column alone even for a plain read
# of the alias, so the queries of this user run without parallel replicas.
run() { ${CLICKHOUSE_CLIENT} --user "${USER}" --optimize_functions_to_subcolumns 1 --enable_parallel_replicas 0 --query "$1"; }
denied() { ${CLICKHOUSE_CLIENT} --user "${USER}" --optimize_functions_to_subcolumns 1 --enable_parallel_replicas 0 --query "$1" 2>&1 | grep -o 'ACCESS_DENIED' | head -1; }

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

echo "-- the column behind the alias is still denied"
denied "SELECT arr FROM t_array_tuple_alias"
denied "SELECT tupleElement(arr, 'b') FROM t_array_tuple_alias"
denied "SELECT x.b FROM t_array_tuple_alias ARRAY JOIN arr AS x"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_array_tuple_alias"
${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
