#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user defined function with the name of an aggregate function without -If keeps the -If with a constant true
# condition: the shards of a distributed query resolve the user defined function first.
# The name is a chain of combinators, unique for the database, because user defined functions are global.
hash=$(echo -n "$CLICKHOUSE_DATABASE" | cksum | cut -d' ' -f1)
name=avg
argument=number
# `ForEach` is followed by `Array`, because two `ForEach` in a row are not supported.
for i in $(seq 16); do
    if (( (hash >> i) & 1 )); then
        name+=ForEachArray
        argument="[[$argument]]"
    else
        name+=Array
        argument="[$argument]"
    fi
done
name+=OrDefault

trap '$CLICKHOUSE_CLIENT -q "DROP FUNCTION IF EXISTS $name"' EXIT
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $name AS x -> 7"
$CLICKHOUSE_CLIENT -q "EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT ${name}If($argument, 1) FROM numbers(3)" | grep -c "^SELECT ${name}If("
