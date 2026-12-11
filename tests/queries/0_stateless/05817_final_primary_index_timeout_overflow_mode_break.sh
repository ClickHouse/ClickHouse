#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas, no-replicated-database, no-shared-merge-tree
# no-fasttest, no-parallel: the failpoint is global.
# no-parallel-replicas, no-replicated-database, no-shared-merge-tree: the test counts the loads of indexes by one query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Disable force_primary_key_reverse_order: the exact mode of skip indexes is not applied to a descending key.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT parts_splitter_pause_before_index"' EXIT

# 4 intersecting parts in their own partitions, each of them replaces a half of the previous one.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64, v UInt64, p UInt8, INDEX i v TYPE minmax GRANULARITY 1) ENGINE = ReplacingMergeTree(v) PARTITION BY p ORDER BY k
    SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', use_primary_key_cache = 0, primary_key_lazy_load = 1;
    INSERT INTO t SELECT number % 100 + intDiv(number, 100) * 50, number, intDiv(number, 100) FROM numbers(400)
    SETTINGS max_block_size = 400, min_insert_block_size_rows = 400, max_insert_threads = 1, max_threads = 1;
"

# The time is over while the first index is loaded.
function check()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM UNLOAD PRIMARY KEY t;
        SYSTEM ENABLE FAILPOINT parts_splitter_pause_before_index;
    "

    {
        $CLICKHOUSE_CLIENT --max_execution_time 0.5 --timeout_overflow_mode break --log_comment "$1" -q "$2"

        # Do not wait for a pause if the time is over even before the first index.
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT parts_splitter_pause_before_index"
    } &

    $CLICKHOUSE_CLIENT -q "
        SYSTEM WAIT FAILPOINT parts_splitter_pause_before_index PAUSE;
        SELECT sleep(0.5) FORMAT Null;
        SYSTEM DISABLE FAILPOINT parts_splitter_pause_before_index;
    "
    wait
}

settings="SETTINGS max_threads = 4, do_not_merge_across_partitions_select_final = 0, use_query_condition_cache = 0,
    use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1"

# The other indexes are not loaded, and there is no error.
check "both splitters" "SELECT sum(v) FROM t FINAL $settings"
check "layers" "SELECT sum(v) FROM t FINAL $settings, split_parts_ranges_into_intersecting_and_non_intersecting_final = 0"
check "skip index, all parts" "SELECT sum(v) FROM t FINAL WHERE v < 350 $settings"
check "skip index, one part" "SELECT sum(v) FROM t FINAL WHERE v < 100 $settings"
check "join" "SELECT sum(a.v) FROM t AS a JOIN t AS b USING k $settings,
    query_plan_join_shard_by_pk_ranges = 1, join_algorithm = 'full_sorting_merge', optimize_read_in_order = 1, read_in_order_use_virtual_row = 0"
check "group by" "SELECT sum(v) FROM t GROUP BY k $settings,
    optimize_aggregation_in_order = 1, optimize_read_in_order = 1, read_in_order_use_virtual_row = 0, max_rows_to_group_by = 0 FORMAT Null"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT log_comment, ProfileEvents['LoadedPrimaryIndexFiles'] < 4 FROM system.query_log
    WHERE current_database = currentDatabase() AND query_kind = 'Select' AND query LIKE 'SELECT sum%'
        AND type != 'QueryStart' AND event_date >= yesterday()
    ORDER BY log_comment;
"

# The ranges selected by the primary key are in too many partitions, so they are narrowed down anyway.
check "partitions" "SELECT sum(v) FROM t FINAL WHERE v < 100 $settings, max_partitions_to_read = 2"

# These queries are not stopped before they read, so the ranges must be correct. Only the planning is limited, not the reading.
$CLICKHOUSE_CLIENT -q "CREATE TABLE r (name String, count UInt64, sum UInt64) ENGINE = Memory"
insert="INSERT INTO r SETTINGS max_execution_time = 0.1"
unlimited="$settings, max_execution_time = 0"
check "parallel with" "
    SET max_threads = 4, max_execution_time = 0;
    $insert SELECT 'both splitters', count(), sum(v) FROM t FINAL $unlimited
    PARALLEL WITH $insert SELECT 'layers', count(), sum(v) FROM t FINAL
        $unlimited, split_parts_ranges_into_intersecting_and_non_intersecting_final = 0
    PARALLEL WITH $insert SELECT 'skip index, all parts', count(), sum(v) FROM t FINAL WHERE v < 350 $unlimited
    PARALLEL WITH $insert SELECT 'skip index, one part', count(), sum(v) FROM t FINAL WHERE v < 100 $unlimited"

# The first index is also the last one, and its part keeps it. The ranges are not split into layers.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE one (k UInt64) ENGINE = ReplacingMergeTree ORDER BY k
    SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', use_primary_key_cache = 0;
    INSERT INTO one SELECT number FROM numbers(100) SETTINGS max_block_size = 100, min_insert_block_size_rows = 100, max_insert_threads = 1, max_threads = 1;
"
check "last index" "
    SET max_threads = 4, max_execution_time = 0;
    $insert SELECT 'last index', count() > 0, countIf(explain LIKE '%FilterSortedStreamByRange%') FROM (EXPLAIN PIPELINE SELECT k FROM one FINAL
        $unlimited, enable_automatic_decision_for_merging_across_partitions_for_final = 0, split_parts_ranges_into_intersecting_and_non_intersecting_final = 0)
        $unlimited
    PARALLEL WITH $insert SELECT * FROM r WHERE 0"
$CLICKHOUSE_CLIENT -q "DROP TABLE one"

# The ranges selected by the primary key have enough marks for `max_concurrent_queries`, so they are narrowed down anyway.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t MODIFY SETTING max_concurrent_queries = 1, min_marks_to_honor_max_concurrent_queries = 30"
check "concurrent queries" "
    SET max_threads = 4, max_execution_time = 0;
    $insert SELECT 'concurrent queries', count(), sum(v) FROM t FINAL WHERE v < 100 $unlimited
    PARALLEL WITH $insert SELECT 'concurrent queries', count(), sum(v) FROM t FINAL WHERE v < 100 $unlimited"
$CLICKHOUSE_CLIENT -q "SELECT * FROM r ORDER BY name; DROP TABLE r"

# A dictionary is loaded in the thread group of the query that needs it, but the limit of that query does not apply.
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d (id UInt64, count UInt64, sum UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(QUERY '
        SELECT 0 AS id, count() AS count, sum(v) AS sum FROM $CLICKHOUSE_DATABASE.t FINAL WHERE v < 100 $settings, max_partitions_to_read = 2'))
    LAYOUT(FLAT()) LIFETIME(0);
"
check "dictionary" "SYSTEM RELOAD DICTIONARY d"
$CLICKHOUSE_CLIENT -q "SELECT count, sum FROM d; DROP DICTIONARY d; DROP TABLE t"
