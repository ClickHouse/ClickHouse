#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Kafka is unavailable in fasttest. The full ATTACH below supplies a local UUID.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
args="('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')"

# No broker is needed. Check both the implementation and the persisted engine name.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE kafka_default (x UInt64) ENGINE = Kafka$args;
    CREATE TABLE kafka_explicit_one (x UInt64) ENGINE = Kafka1$args;
    ATTACH TABLE kafka_legacy UUID '$uuid' (x UInt64) ENGINE = Kafka$args;

    SET default_kafka_implementation = 1;
    CREATE TABLE kafka_override (x UInt64) ENGINE = Kafka$args;
    CREATE TABLE kafka_explicit_two (x UInt64) ENGINE = Kafka2$args;
    DETACH TABLE kafka_default;
    ATTACH TABLE kafka_default;

    SET default_kafka_implementation = 2;
    DETACH TABLE kafka_override;
    ATTACH TABLE kafka_override;
    DETACH TABLE kafka_legacy;
    ATTACH TABLE kafka_legacy;

    SELECT name, engine, splitByChar('(', engine_full)[1]
    FROM system.tables
    WHERE database = currentDatabase() AND name IN
        ('kafka_default', 'kafka_explicit_one', 'kafka_explicit_two', 'kafka_legacy', 'kafka_override')
    ORDER BY name;

    DROP TABLE kafka_default, kafka_explicit_one, kafka_explicit_two, kafka_legacy, kafka_override;"

if error=$($CLICKHOUSE_CLIENT --default_kafka_implementation=3 -q "CREATE TABLE kafka_bad (x UInt64) ENGINE = Kafka$args" 2>&1); then
    exit 1
fi
grep -o 'default_kafka_implementation must be 1 or 2' <<< "$error"
