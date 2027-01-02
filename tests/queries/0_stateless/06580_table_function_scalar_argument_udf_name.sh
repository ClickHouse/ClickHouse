#!/usr/bin/env bash
# https://github.com/ClickHouse/ClickHouse/issues/148825
# `clickhouse-local`, because a SQL UDF is global and would change these names for all tests on the server.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

${CLICKHOUSE_LOCAL} --query "
    CREATE FUNCTION clusterAllReplicas AS x -> x;
    CREATE FUNCTION numbers AS x -> x * 10;
    SELECT * FROM values('x UInt64', clusterAllReplicas(1));
    SELECT * FROM values('x UInt64', numbers(1));
    -- The second argument of remote is a table function.
    SELECT count() FROM remote('127.0.0.1', numbers(3));
"
