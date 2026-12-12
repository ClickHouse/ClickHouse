#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach, no-flaky-check
# no-random-detach: test checks query plan
# no-flaky-check: consistently exceeds the 180 s per-run budget of the flaky check under TSan
# (three timeouts in one run); this PR-driven run only added a tag, the test itself is unchanged

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Disable force_primary_key_reverse_order: creates MergeTree with ORDER BY and PROJECTIONs
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS test_opt_proj;"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE test_opt_proj (
    test_id UInt64,
    test_name String,
    test_count Nullable(Float64),
    test_string String,
    PROJECTION projection_test_by_string (
        SELECT test_string,
            sum(test_count)
        GROUP BY test_id,
            test_string,
            test_name
    ),
    PROJECTION projection_test_by_more (
        SELECT test_string,
            test_name,
            sum(test_count)
        GROUP BY test_id,
            test_string,
            test_name
    )
) ENGINE = MergeTree
ORDER BY test_string;"

$CLICKHOUSE_CLIENT -q "
INSERT INTO test_opt_proj
SELECT number,
    'test',
    1.* (number / 2),
    'test'
FROM numbers(100, 500);"

$CLICKHOUSE_CLIENT --query_id 02907_test_$CLICKHOUSE_DATABASE -q "
SELECT test_string
FROM test_opt_proj
WHERE (test_id > 50)
    AND (test_id < 150)
GROUP BY test_string SETTINGS parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1, optimize_aggregation_in_order = 0, optimize_use_projections = 1;"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log;"

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1;" | grep -o "projection_test_by_string" || true

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log 
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1;" | grep -o "projection_test_by_more" || true

echo "Executing query with setting"

$CLICKHOUSE_CLIENT --query_id 02907_test_1_$CLICKHOUSE_DATABASE --preferred_optimize_projection_name 'projection_test_by_more' -q "
SELECT test_string
FROM test_opt_proj
WHERE (test_id > 50)
    AND (test_id < 150)
GROUP BY test_string SETTINGS parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1, optimize_aggregation_in_order = 0, optimize_use_projections = 1;"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log;"

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_1_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1;" | grep -o "projection_test_by_more" || true

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_1_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1" | grep -o "projection_test_by_string" || true

echo "Executing query with wrong projection"

$CLICKHOUSE_CLIENT --query_id 02907_test_2_$CLICKHOUSE_DATABASE --preferred_optimize_projection_name 'non_existing_projection' -q "
SELECT test_string
FROM test_opt_proj
WHERE (test_id > 50)
    AND (test_id < 150)
GROUP BY test_string SETTINGS parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1, optimize_aggregation_in_order = 0, optimize_use_projections = 1;"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log;"

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_2_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1;" | grep -o "projection_test_by_string" || true

$CLICKHOUSE_CLIENT -q "
SELECT projections
FROM system.query_log 
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '02907_test_2_$CLICKHOUSE_DATABASE' AND current_database=currentDatabase()
LIMIT 1;" | grep -o "projection_test_by_more" || true
