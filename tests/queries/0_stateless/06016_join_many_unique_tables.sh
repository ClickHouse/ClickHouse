#!/usr/bin/env bash
# Tags: no-fasttest, no-tsan, no-asan, no-msan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Joins of many distinct tables (no self-joins) in three shapes of the join graph:
# - chain:  every table is joined with the previous one;
# - star:   every table is joined with the first one;
# - clique: every table is joined with all the previous ones.
#
# Query analysis used to recurse once per JOIN with a large stack frame, so the release build
# failed with `TOO_DEEP_RECURSION` ("Stack size too large") starting from 871 tables in the official
# 26.11 build and from 1003 tables in a local `RelWithDebInfo` build of master.
# The query is parsed fine (`EXPLAIN AST` works), the exception was thrown from
# `QueryAnalyzer::resolveQueryJoinTreeNode` and `QueryAnalyzer::resolveJoin`.
# It depends only on the number of JOINs, not on the shape of the join graph.
#
# The JOIN order optimization of the query plan still recurses once per JOIN, which limits
# a query to about 1480 tables in the debug build and about 1610 tables in the release build.
# Sanitizer builds have larger stack frames, and `checkStackSize` allows only 5% of the stack
# under TSan, so 1300 tables do not fit there.
#
# A clique of N tables has N * (N - 1) / 2 join predicates, so the size of the query, and not
# the depth of the recursion, limits it. With the default settings a clique of about 160 tables
# reaches `max_query_size`, 200 tables reach `max_ast_elements`, and 300 tables reach
# `max_parser_backtracks`, so these limits are raised below. The time grows faster than
# the number of predicates: 6 seconds for 200 tables, 47 seconds for 500 tables and
# 161 seconds for 800 tables in the release build.
#
# Run with other numbers of tables to find the limits:
# TABLES=1500 CLIQUE_TABLES=500 ./06016_join_many_unique_tables.sh

TABLES=${TABLES:-1300}
CLIQUE_TABLES=${CLIQUE_TABLES:-200}

function join_query()
{
    local shape=$1
    local tables=$2

    echo "SELECT '${shape}', ${tables} AS tables, count(), sum(v$((tables - 1))) FROM t0"
    for ((i = 1; i < tables; i++))
    do
        case "${shape}" in
            chain)
                echo "INNER JOIN t${i} ON t$((i - 1)).id = t${i}.id"
                ;;
            star)
                echo "INNER JOIN t${i} ON t0.id = t${i}.id"
                ;;
            clique)
                echo -n "INNER JOIN t${i} ON t0.id = t${i}.id"
                for ((j = 1; j < i; j++))
                do
                    echo -n " AND t${j}.id = t${i}.id"
                done
                echo
                ;;
        esac
    done
    echo ";"
}

{
    for ((i = 0; i < (TABLES > CLIQUE_TABLES ? TABLES : CLIQUE_TABLES); i++))
    do
        echo "CREATE TABLE t${i} ENGINE = Memory AS SELECT 1 AS id, ${i} AS v${i};"
    done

    for shape in chain star clique
    do
        join_query "${shape}" 2
        join_query "${shape}" 20
    done

    join_query chain "${TABLES}"
    join_query star "${TABLES}"
    join_query clique "${CLIQUE_TABLES}"
} | ${CLICKHOUSE_LOCAL} \
    --max_query_size 100000000 \
    --max_ast_elements 100000000 \
    --max_expanded_ast_elements 100000000 \
    --max_parser_backtracks 1000000000
