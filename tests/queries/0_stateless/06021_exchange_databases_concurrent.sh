#!/usr/bin/env bash
# Tags: no-parallel-replicas
# no-parallel-replicas: a read with parallel replicas names its streams after the table,
# and a concurrent rename of the table leads to a logical error in the coordinator.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXCHANGE DATABASES` is atomic for queries: both names resolve to one of the two databases at every moment.

A="${CLICKHOUSE_DATABASE}_a"
B="${CLICKHOUSE_DATABASE}_b"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${A}; DROP DATABASE IF EXISTS ${B}" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${A} ENGINE = Atomic;
    CREATE DATABASE ${B} ENGINE = Atomic;
    CREATE TABLE ${A}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${B}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${A}.t VALUES (1);
    INSERT INTO ${B}.t VALUES (2);
"

TIMEOUT=10

function exchange()
{
    local TIMELIMIT=$((SECONDS+TIMEOUT))
    while [ $SECONDS -lt "$TIMELIMIT" ]
    do
        ${CLICKHOUSE_CLIENT} -q "EXCHANGE DATABASES ${A} AND ${B}"
    done
}

function read_tables()
{
    local TIMELIMIT=$((SECONDS+TIMEOUT))
    while [ $SECONDS -lt "$TIMELIMIT" ]
    do
        ${CLICKHOUSE_CLIENT} -q "
            SELECT throwIf(count() != 1) FROM ${A}.t FORMAT Null;
            SELECT throwIf(count() != 1) FROM ${B}.t FORMAT Null;
            SELECT throwIf(x NOT IN (1, 2)) FROM ${A}.t FORMAT Null;
            SELECT throwIf(x NOT IN (1, 2)) FROM ${B}.t FORMAT Null;
        " 2>&1 | grep -o -m1 "([A-Z_]*)$"
    done
}

exchange 2>&1 &
read_tables &
read_tables &
read_tables &
wait

${CLICKHOUSE_CLIENT} -q "
    SELECT arraySort(groupArray(x)) FROM (SELECT x FROM ${A}.t UNION ALL SELECT x FROM ${B}.t);
    DROP DATABASE ${A};
    DROP DATABASE ${B};
"
