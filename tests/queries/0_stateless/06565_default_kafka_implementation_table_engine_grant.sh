#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: the test checks the grants of a user in a single database

# `ENGINE = Kafka` is stored as `Kafka1` or `Kafka2` by `default_kafka_implementation`.
# The grant `TABLE ENGINE ON Kafka` must be enough to create it, whatever implementation it is resolved to,
# while an explicit implementation needs its own grant. No broker is needed: `CREATE TABLE` does not connect.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

user="user_${CLICKHOUSE_DATABASE}"
args="('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT TABLE ENGINE ON Kafka TO ${user};"

for implementation in 1 2; do
    $CLICKHOUSE_CLIENT --user "${user}" --default_kafka_implementation "${implementation}" -q "
        CREATE TABLE kafka_${implementation} (x UInt64) ENGINE = Kafka${args};"
done

$CLICKHOUSE_CLIENT -q "
    SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name LIKE 'kafka\_%' ORDER BY name;"

for engine in Kafka1 Kafka2; do
    if out=$($CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE explicit (x UInt64) ENGINE = ${engine}${args}" 2>&1); then
        exit 1
    fi
    grep -o "it's necessary to have the grant TABLE ENGINE ON ${engine}" <<< "${out}"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE kafka_1; DROP TABLE kafka_2;"
