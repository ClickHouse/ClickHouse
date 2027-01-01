#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXCHANGE DATABASES` for two `Replicated` databases: each database keeps its ZooKeeper path,
# so DDL that follows the exchange is written to the replication log of the database that has the name now.

A="${CLICKHOUSE_DATABASE}_a"
B="${CLICKHOUSE_DATABASE}_b"
ATOMIC="${CLICKHOUSE_DATABASE}_atomic"
MACRO="${CLICKHOUSE_DATABASE}_macro"
LAZY="${CLICKHOUSE_DATABASE}_lazy"
ZK="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_DATABASE}"

client=(${CLICKHOUSE_CLIENT} --send_logs_level=error --distributed_ddl_output_mode=none)

function cleanup()
{
    "${client[@]}" -q "DROP DATABASE IF EXISTS ${ATOMIC}; DROP DATABASE IF EXISTS ${ATOMIC}_2; DROP DATABASE IF EXISTS ${MACRO}; DROP DATABASE IF EXISTS ${LAZY}; DROP DATABASE IF EXISTS ${A}; DROP DATABASE IF EXISTS ${B}" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

function keeper_state()
{
    "${client[@]}" -q "
        SELECT '$1', replaceAll(value, '${CLICKHOUSE_DATABASE}', 'db') FROM system.zookeeper WHERE path = '${ZK}/$1' AND name = 'first_replica_database_name';
        SELECT '$1', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '${ZK}/$1/metadata' ORDER BY name);
    "
}

"${client[@]}" -q "
    CREATE DATABASE ${A} ENGINE = Replicated('${ZK}/a', 's1', 'r1');
    CREATE DATABASE ${B} ENGINE = Replicated('${ZK}/b', 's1', 'r1');

    CREATE TABLE ${A}.t (x UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY x;
    CREATE TABLE ${B}.t (x UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY x;
    CREATE TABLE ${A}.only_a (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${A}.t VALUES (1, 'a');
    INSERT INTO ${B}.t VALUES (1, 'b');
"

echo "-- before"
keeper_state a
keeper_state b

echo "-- exchanged"
"${client[@]}" -q "
    EXCHANGE DATABASES ${A} AND ${B};
    SELECT 't', (SELECT s FROM ${A}.t), (SELECT s FROM ${B}.t);

    CREATE TABLE ${A}.created_in_a (s String) ENGINE = MergeTree ORDER BY s;
    ALTER TABLE ${A}.t ADD COLUMN added_in_a UInt8;
    RENAME TABLE ${B}.only_a TO ${B}.renamed_in_b;
    CREATE TABLE ${B}.dropped_in_b (s String) ENGINE = MergeTree ORDER BY s;
    DROP TABLE ${B}.dropped_in_b;
    EXCHANGE TABLES ${A}.t AND ${A}.created_in_a;
    EXCHANGE TABLES ${A}.t AND ${A}.created_in_a;

    SELECT replaceAll(database, '${CLICKHOUSE_DATABASE}', 'db'), name, has(groupArray(c.name), 'added_in_a')
    FROM system.tables AS t LEFT JOIN system.columns AS c ON c.database = t.database AND c.table = t.name
    WHERE t.database = '${A}' OR t.database = '${B}' GROUP BY ALL ORDER BY ALL;
"
keeper_state a
keeper_state b

echo "-- refused"
"${client[@]}" -q "
    CREATE DATABASE ${ATOMIC} ENGINE = Atomic;
    EXCHANGE DATABASES ${ATOMIC} AND ${A}; -- { serverError NOT_IMPLEMENTED }
    EXCHANGE DATABASES ${A} AND ${ATOMIC}; -- { serverError NOT_IMPLEMENTED }

    -- The path would be expanded with the other name when the database is loaded again.
    CREATE DATABASE ${MACRO} ENGINE = Replicated('${ZK}/{database}', 's1', 'r1');
    EXCHANGE DATABASES ${MACRO} AND ${A}; -- { serverError NOT_IMPLEMENTED }
    EXCHANGE DATABASES ${A} AND ${MACRO}; -- { serverError NOT_IMPLEMENTED }

    -- The same for a table. A full ATTACH query keeps the macro in the definition of the table.
    ATTACH TABLE ${ATOMIC}.t UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' (x UInt64)
        ENGINE = ReplicatedMergeTree('${ZK}/tables/{database}/t', 'r1') ORDER BY x;
    CREATE DATABASE ${ATOMIC}_2 ENGINE = Atomic;
    EXCHANGE DATABASES ${ATOMIC} AND ${ATOMIC}_2; -- { serverError NOT_IMPLEMENTED }
    EXCHANGE DATABASES ${ATOMIC}_2 AND ${ATOMIC}; -- { serverError NOT_IMPLEMENTED }

    -- The same for a table that is not loaded after the database is attached.
    CREATE DATABASE ${LAZY} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    ATTACH TABLE ${LAZY}.t UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' (x UInt64)
        ENGINE = ReplicatedMergeTree('${ZK}/tables/{database}/lazy', 'r1') ORDER BY x;
    DETACH DATABASE ${LAZY};
    ATTACH DATABASE ${LAZY};
    EXCHANGE DATABASES ${LAZY} AND ${ATOMIC}_2; -- { serverError NOT_IMPLEMENTED }
    EXCHANGE DATABASES ${ATOMIC}_2 AND ${LAZY}; -- { serverError NOT_IMPLEMENTED }
"

echo "-- reattached"
"${client[@]}" -q "
    DETACH DATABASE ${A};
    DETACH DATABASE ${B};
    ATTACH DATABASE ${A};
    ATTACH DATABASE ${B};
    SELECT 't', (SELECT s FROM ${A}.t), (SELECT s FROM ${B}.t);
    CREATE TABLE ${A}.created_after_attach (s String) ENGINE = MergeTree ORDER BY s;
"
keeper_state a
keeper_state b

"${client[@]}" -q "DROP DATABASE ${ATOMIC}; DROP DATABASE ${ATOMIC}_2; DROP DATABASE ${MACRO}; DROP DATABASE ${LAZY}; DROP DATABASE ${A}; DROP DATABASE ${B}"
