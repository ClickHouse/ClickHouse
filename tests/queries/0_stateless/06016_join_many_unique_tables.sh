#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A chain of `INNER JOIN`s over many distinct tables (no self-joins) must not fail
# with `TOO_DEEP_RECURSION` ("Stack size too large"). The query is parsed fine
# (`EXPLAIN AST` works), the exception is thrown during query analysis.
#
# The first failing number of tables depends on the build:
# 871 for the 26.11 release build, 1922 for the debug build of master.
# Run with another number to find the limit: TABLES=871 ./06016_join_many_unique_tables.sh

TABLES=${TABLES:-2000}

function join_query()
{
    local tables=$1
    echo "SELECT ${tables} AS tables, count(), sum(v$((tables - 1))) FROM t0"
    for ((i = 1; i < tables; i++))
    do
        echo "INNER JOIN t${i} ON t$((i - 1)).id = t${i}.id"
    done
    echo ";"
}

{
    for ((i = 0; i < TABLES; i++))
    do
        echo "CREATE TABLE t${i} ENGINE = Memory AS SELECT 1 AS id, ${i} AS v${i};"
    done

    join_query 2
    join_query 200
    join_query "${TABLES}"
} | ${CLICKHOUSE_LOCAL}
