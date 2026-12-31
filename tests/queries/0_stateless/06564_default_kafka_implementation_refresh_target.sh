#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: the full ATTACH below supplies a local UUID

# A refreshable materialized view recreates its target table from the stored definition of the target.
# A legacy `ENGINE = Kafka` target must keep its implementation, `Kafka1`, instead of being resolved by
# `default_kafka_implementation` as a new table would be. No broker is needed: the refresh inserts nothing.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
args="('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')"

$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE legacy UUID '$uuid' (x UInt64) ENGINE = Kafka$args;
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR TO legacy EMPTY AS SELECT toUInt64(1) AS x WHERE 0;
    SYSTEM REFRESH VIEW mv;
    SYSTEM WAIT VIEW mv;
    SELECT name, engine, splitByChar('(', engine_full)[1]
    FROM system.tables WHERE database = currentDatabase() AND name = 'legacy';
    DROP TABLE mv;
    DROP TABLE legacy;"
