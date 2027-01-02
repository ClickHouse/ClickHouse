#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: the test creates its own `Replicated` database
# zookeeper: for the `Replicated` database

# The engine of the inner table of a materialized view is kept apart from the engine of the view itself.
# `ENGINE = Kafka` there must be resolved by `default_kafka_implementation` before the definition is
# replicated, so that every replica of a `Replicated` database creates the same implementation.
# No broker is needed: `CREATE TABLE` does not connect.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

args="('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')"
db="${CLICKHOUSE_DATABASE}_kafka_replicated"
zk_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/06502_db"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db} SYNC"
}
trap cleanup EXIT

# Without a `Replicated` database the default implementation is persisted in the inner table.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv ENGINE = Kafka$args AS SELECT x FROM src;
    SELECT 'local', engine, splitByChar('(', engine_full)[1]
    FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.inner');
    DROP TABLE mv SYNC;
    DROP TABLE src;"

# The other replicas of a `Replicated` database execute the query from the replicated log, and a new replica
# restores the table from its metadata in Keeper. Both must contain the implementation chosen by the initiator.
# `Kafka1` differs from the default `Kafka2`, so an unresolved engine name would show up as `Kafka`.
$CLICKHOUSE_CLIENT -q "
    SET distributed_ddl_output_mode = 'none';
    CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1');
    CREATE TABLE ${db}.src (x UInt64) ENGINE = Null;"

$CLICKHOUSE_CLIENT --default_kafka_implementation=1 --distributed_ddl_output_mode=none -q "
    CREATE MATERIALIZED VIEW ${db}.mv ENGINE = Kafka$args AS SELECT x FROM ${db}.src;"

$CLICKHOUSE_CLIENT -q "
    SELECT 'inner table', engine, splitByChar('(', engine_full)[1]
    FROM system.tables WHERE database = '${db}' AND startsWith(name, '.inner');

    SELECT 'replicated log', extractAll(value, 'ENGINE = (\\w+)')
    FROM system.zookeeper WHERE path = '${zk_path}/log' AND value LIKE '%CREATE MATERIALIZED VIEW%';

    SELECT 'metadata in Keeper', extractAll(value, 'ENGINE = (\\w+)')
    FROM system.zookeeper WHERE path = '${zk_path}/metadata' AND name = 'mv';"
