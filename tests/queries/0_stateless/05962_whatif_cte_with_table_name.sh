#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# a CTE with the name of a table tells a user with no grants nothing about that table

user="u_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE merge_tree_table (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE log_table (a UInt64) ENGINE = Log;
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
"

for analyzer in 0 1
do
    for name in merge_tree_table log_table no_such_table
    do
        out=$($CLICKHOUSE_CLIENT --user "${user}" --enable_analyzer "${analyzer}" -q "EXPLAIN WHATIF WITH ${name} AS (SELECT 1 AS x) SELECT x FROM ${name}" 2>&1)
        echo "enable_analyzer = ${analyzer}, ${name}: $(echo "$out" | grep -o '([A-Z_]*)' | tail -1)"
    done
done

$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
