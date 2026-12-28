#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXCHANGE DATABASES` swaps the names of two databases: tables, dictionaries and the database objects follow.

A="${CLICKHOUSE_DATABASE}_a"
B="${CLICKHOUSE_DATABASE}_b"
MEM="${CLICKHOUSE_DATABASE}_mem"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${A}; DROP DATABASE IF EXISTS ${B}; DROP DATABASE IF EXISTS ${MEM}" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_FORMAT} --query "exchange databases a and b on cluster c"
${CLICKHOUSE_FORMAT} --query "EXCHANGE DATABASES IF EXISTS a AND b" 2>&1 | grep -o -m1 "Syntax error"

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${A} ENGINE = Atomic COMMENT 'was a';
    CREATE DATABASE ${B} ENGINE = Atomic COMMENT 'was b';
    CREATE DATABASE ${MEM} ENGINE = Memory;

    CREATE TABLE ${A}.t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${B}.t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${A}.only_a (s String) ENGINE = Memory;
    CREATE TABLE ${B}.only_b (s String) ENGINE = Log;
    CREATE DICTIONARY ${A}.d (x UInt64, s String) PRIMARY KEY x SOURCE(CLICKHOUSE(DB '${A}' TABLE 't')) LAYOUT(FLAT()) LIFETIME(0);

    INSERT INTO ${A}.t VALUES (1, 'a');
    INSERT INTO ${B}.t VALUES (1, 'b');
    INSERT INTO ${A}.only_a VALUES ('a');
    INSERT INTO ${B}.only_b VALUES ('b');
    CREATE TABLE ${B}.detached_in_b (s String) ENGINE = Log;
    INSERT INTO ${B}.detached_in_b VALUES ('detached in b');
    DETACH TABLE ${B}.detached_in_b;
"

function show()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT replaceAll(name, '${CLICKHOUSE_DATABASE}', 'db'), comment FROM system.databases WHERE name IN ('${A}', '${B}') ORDER BY name;
        SELECT replaceAll(database, '${CLICKHOUSE_DATABASE}', 'db'), name FROM system.tables WHERE database IN ('${A}', '${B}') ORDER BY database, name;
        SELECT 't', (SELECT groupArray(s) FROM (SELECT s FROM ${A}.t ORDER BY x)), (SELECT groupArray(s) FROM (SELECT s FROM ${B}.t ORDER BY x));
    "
}

function uuids()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT (SELECT uuid FROM system.databases WHERE name = '$1'),
               (SELECT groupArray((name, uuid)) FROM (SELECT name, uuid FROM system.tables WHERE database = '$1' ORDER BY name))"
}

echo "-- before"
show
uuids_a=$(uuids "${A}")
uuids_b=$(uuids "${B}")

echo "-- errors"
${CLICKHOUSE_CLIENT} -q "
    EXCHANGE DATABASES ${A} AND ${A}; -- { serverError BAD_ARGUMENTS }
    EXCHANGE DATABASES ${A} AND ${CLICKHOUSE_DATABASE}_missing; -- { serverError UNKNOWN_DATABASE }
    EXCHANGE DATABASES ${CLICKHOUSE_DATABASE}_missing AND ${A}; -- { serverError UNKNOWN_DATABASE }
    EXCHANGE DATABASES ${A} AND ${MEM}; -- { serverError NOT_IMPLEMENTED }
    EXCHANGE DATABASES ${MEM} AND ${A}; -- { serverError NOT_IMPLEMENTED }
"
show

echo "-- exchanged"
${CLICKHOUSE_CLIENT} -q "EXCHANGE DATABASES ${A} AND ${B}"
show
${CLICKHOUSE_CLIENT} -q "
    SELECT 'only', (SELECT s FROM ${A}.only_b), (SELECT s FROM ${B}.only_a);
    -- A detached table follows its database.
    ATTACH TABLE ${A}.detached_in_b;
    SELECT s FROM ${A}.detached_in_b;
    DROP TABLE ${A}.detached_in_b;
    -- The dictionary moved to the other name. Its source is still called ${A}.t.
    SELECT 'dictionary', dictGet('${B}.d', 's', 1);
    SYSTEM RELOAD DICTIONARY ${B}.d;
    SELECT 'dictionary', dictGet('${B}.d', 's', 1);
    INSERT INTO ${A}.t VALUES (2, 'b2');
    SELECT 'insert', count() FROM ${A}.t;
"
# Every object kept its UUID and has the other database name.
[ "$(uuids "${A}")" == "${uuids_b}" ] && [ "$(uuids "${B}")" == "${uuids_a}" ] && echo "uuids follow the objects"

echo "-- reattached"
${CLICKHOUSE_CLIENT} -q "
    -- The dictionary is in ${B} and reads from ${A}, so ${B} goes first.
    DETACH DATABASE ${B};
    DETACH DATABASE ${A};
    ATTACH DATABASE ${A};
    ATTACH DATABASE ${B};
"
show

echo "-- exchanged back"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "EXCHANGE DATABASES ${B} AND ${A} ON CLUSTER test_shard_localhost"
show
[ "$(uuids "${A}")" == "${uuids_a}" ] && [ "$(uuids "${B}")" == "${uuids_b}" ] && echo "uuids are the same as before"

${CLICKHOUSE_CLIENT} -q "
    DROP DATABASE ${A};
    DROP DATABASE ${B};
    DROP DATABASE ${MEM};
"
