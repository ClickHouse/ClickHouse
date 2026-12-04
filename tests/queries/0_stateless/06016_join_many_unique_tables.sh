#!/usr/bin/env bash
# Tags: no-tsan, no-asan, no-msan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A chain of `INNER JOIN`s over many distinct tables (no self-joins).
#
# Query analysis used to recurse once per JOIN with a large stack frame, so the release build
# failed with `TOO_DEEP_RECURSION` ("Stack size too large") starting from 871 tables in the official 26.11
# build and from 1003 tables in a local `RelWithDebInfo` build of master.
# The query is parsed fine (`EXPLAIN AST` works), the exception was thrown from
# `QueryAnalyzer::resolveQueryJoinTreeNode` and `QueryAnalyzer::resolveJoin`.
#
# The JOIN order optimization of the query plan still recurses once per JOIN, which limits
# the chain to about 1480 tables in the debug build and about 1610 tables in the release build. Sanitizer builds have larger stack frames,
# and `checkStackSize` allows only 5% of the stack under TSan, so 1300 tables do not fit there.
#
# Run with another number of tables to find the limit: TABLES=1500 ./06016_join_many_unique_tables.sh

TABLES=${TABLES:-1300}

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
