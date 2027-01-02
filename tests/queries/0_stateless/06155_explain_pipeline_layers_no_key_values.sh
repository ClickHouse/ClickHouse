#!/usr/bin/env bash
# EXPLAIN PIPELINE of a read split into primary key layers prints no stored key value: a user allowed to
# read only a non-key column can run it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    DROP TABLE IF EXISTS t_asc;
    DROP TABLE IF EXISTS t_desc;
    CREATE TABLE t_asc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret SETTINGS index_granularity = 64;
    CREATE TABLE t_desc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret DESC SETTINGS index_granularity = 64, allow_experimental_reverse_key = 1;
    SYSTEM STOP MERGES t_asc;
    SYSTEM STOP MERGES t_desc;
    -- Three overlapping parts in each table.
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
    INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
    INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);
    GRANT SELECT(public) ON t_asc TO $user;
    GRANT SELECT(public) ON t_desc TO $user;
    -- \`SELECT ... FROM (EXPLAIN ...)\` reads the table function \`viewExplain\`, which needs this grant.
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
"

$CLICKHOUSE_CLIENT --user "$user" -q "SELECT secret FROM t_asc LIMIT 1" 2>&1 | grep -q 'ACCESS_DENIED' || echo "SELECT of the key column is not denied"

settings="max_threads = 4, max_final_threads = 4, enable_vertical_final = 0"

# The first column checks that the read is split into layers, the second counts lines with a key value.
for table in t_asc t_desc; do
    for explain in "EXPLAIN PIPELINE" "EXPLAIN PIPELINE header = 1" "EXPLAIN PIPELINE graph = 1"; do
        $CLICKHOUSE_CLIENT --user "$user" -q "
            SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
            FROM ($explain SELECT public FROM $table FINAL SETTINGS $settings)"
    done
done

# FINAL still returns every key once.
for table in t_asc t_desc; do
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT count(), sum(public) FROM $table FINAL SETTINGS $settings"
done

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t_asc;
    DROP TABLE t_desc;
    DROP USER $user;
"
