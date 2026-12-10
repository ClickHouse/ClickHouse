#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A comma join of many distinct tables is a single flat node for query analysis, but the query plan
# is a chain of JOIN steps, and the JOIN order optimization recurses once per JOIN.
# That recursion had no stack size check: the 26.11 release build got a segmentation fault
# starting from about 2820 tables.
#
# The query must either work or fail with `TOO_DEEP_RECURSION`, depending on the build.

TABLES=${TABLES:-3000}

{
    for ((i = 0; i < TABLES; i++))
    do
        echo "CREATE TABLE t${i} ENGINE = Memory AS SELECT 1 AS id;"
    done

    echo -n "SELECT count() FROM t0"
    for ((i = 1; i < TABLES; i++))
    do
        echo -n ", t${i}"
    done
    echo
    echo "WHERE 1"
    for ((i = 1; i < TABLES; i++))
    do
        echo "AND t$((i - 1)).id = t${i}.id"
    done
    echo ";"
} | ${CLICKHOUSE_LOCAL} 2>&1 | grep -o -m1 -x -e '1' -e '.*TOO_DEEP_RECURSION.*' | sed 's/.*TOO_DEEP_RECURSION.*/1/'
