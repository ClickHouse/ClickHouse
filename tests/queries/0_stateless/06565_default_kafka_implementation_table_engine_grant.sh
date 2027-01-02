#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: the test checks the grants of a user in a single database
# zookeeper: `ON CLUSTER` needs the distributed DDL queue

# `ENGINE = Kafka` is stored as `Kafka1` or `Kafka2` by `default_kafka_implementation`.
# The grant `TABLE ENGINE ON Kafka` allows both implementations, whatever name is written, including where the stored
# name is checked: the inner table of a materialized view and `ON CLUSTER`. The grant on the name of an implementation
# allows only that implementation, and not `ENGINE = Kafka`. No broker is needed: `CREATE TABLE` does not connect.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

user="user_${CLICKHOUSE_DATABASE}"
user1="user1_${CLICKHOUSE_DATABASE}"
args="('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}; DROP USER IF EXISTS ${user1}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user};
    DROP USER IF EXISTS ${user1};
    CREATE USER ${user} IDENTIFIED WITH no_password;
    CREATE USER ${user1} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, CREATE VIEW, DROP TABLE, DROP VIEW, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user}, ${user1};
    GRANT CLUSTER ON *.* TO ${user};
    GRANT TABLE ENGINE ON Kafka TO ${user};
    GRANT TABLE ENGINE ON Kafka1 TO ${user1};
    CREATE TABLE src (x UInt64) ENGINE = Null;"

echo '--- TABLE ENGINE ON Kafka'
for implementation in 1 2; do
    $CLICKHOUSE_CLIENT --user "${user}" --default_kafka_implementation "${implementation}" -q "
        CREATE TABLE kafka_${implementation} (x UInt64) ENGINE = Kafka${args};
        CREATE TABLE explicit_${implementation} (x UInt64) ENGINE = Kafka${implementation}${args};
        CREATE MATERIALIZED VIEW mv_${implementation} ENGINE = Kafka${args} AS SELECT x FROM src;
        CREATE TABLE cluster_${implementation} ON CLUSTER test_shard_localhost (x UInt64) ENGINE = Kafka${args}
        SETTINGS distributed_ddl_output_mode = 'none';"
done

$CLICKHOUSE_CLIENT -q "
    SELECT name, engine FROM system.tables
    WHERE database = currentDatabase() AND name NOT IN ('src') AND engine LIKE 'Kafka%' AND name NOT LIKE '.inner%'
    ORDER BY name;
    SELECT engine FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY engine;"

echo '--- TABLE ENGINE ON Kafka1'
$CLICKHOUSE_CLIENT --user "${user1}" -q "
    CREATE TABLE user1_kafka1 (x UInt64) ENGINE = Kafka1${args};
    SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name LIKE 'user1\_%' ORDER BY name;"
for engine in Kafka Kafka2; do
    if out=$($CLICKHOUSE_CLIENT --user "${user1}" --default_kafka_implementation 1 -q "CREATE TABLE user1_fail (x UInt64) ENGINE = ${engine}${args}" 2>&1); then
        exit 1
    fi
    grep -o "it's necessary to have the grant TABLE ENGINE ON ${engine}\." <<< "${out}"
done
