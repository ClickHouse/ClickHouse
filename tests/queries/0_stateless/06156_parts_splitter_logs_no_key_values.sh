#!/usr/bin/env bash
# The logs of a read split into primary key layers have no stored key value: a user allowed to read only a non-key
# column can receive them with `send_logs_level = 'test'`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
CLICKHOUSE_CLIENT_TEST_LOGS=$(echo ${CLICKHOUSE_CLIENT} | sed 's/'"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"'/--send_logs_level=test/g')

$CLICKHOUSE_CLIENT -m -q "
    SET force_primary_key_reverse_order = 0;
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    DROP TABLE IF EXISTS t_asc;
    DROP TABLE IF EXISTS t_desc;
    CREATE TABLE t_asc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret SETTINGS index_granularity = 64;
    CREATE TABLE t_desc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret DESC SETTINGS index_granularity = 64;
    SYSTEM STOP MERGES t_asc;
    SYSTEM STOP MERGES t_desc;
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);
    GRANT SELECT(public) ON t_asc TO $user;
    GRANT SELECT(public) ON t_desc TO $user;
"

settings="max_threads = 4, max_final_threads = 4, enable_vertical_final = 0,
    split_parts_ranges_into_intersecting_and_non_intersecting_final = 1, split_intersecting_parts_ranges_into_layers_final = 1"

for table in t_asc t_desc; do
    for query in "EXPLAIN PIPELINE SELECT public FROM $table FINAL" "SELECT public FROM $table FINAL"; do
        logs=$($CLICKHOUSE_CLIENT_TEST_LOGS --user "$user" --send_logs_source_regexp '^PartsSplitter$' \
            -q "$query SETTINGS $settings" 2>&1 >/dev/null)
        # The first two numbers check that the ranges were logged and the read is split into layers,
        # the third counts lines with a key value.
        echo "$(grep -c 'Parts ranges before sort' <<< "$logs" | awk '{ print ($1 > 0) }')" \
            "$(grep -c 'Layer 1 ' <<< "$logs" | awk '{ print ($1 > 0) }')" \
            "$(grep -c 'SECRETVALUE' <<< "$logs")"
    done
done

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t_asc;
    DROP TABLE t_desc;
    DROP USER $user;
"
