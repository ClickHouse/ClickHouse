#!/usr/bin/env bash

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

function run_local()
{
    local name=$1
    local limit=$2
    local query=$3
    local dir="${WORK_DIR}/${name}"
    local err="${WORK_DIR}/${name}.stderr"
    mkdir -p "$dir"

    ${CLICKHOUSE_LOCAL} --path "$dir" --send_logs_level=debug --multiquery "$query" -- \
        --max_server_memory_usage="$limit" \
        --max_server_memory_usage_to_ram_ratio=1000 \
        --memory_worker_use_cgroup=0 \
        --memory_worker_dynamic_hard_limit=0 \
        2> "$err" || { cat "$err" >&2; return 1; }

    grep -oE '(Created shared TimeSeries tags deduplication cache|Attached table .* to shared tags deduplication cache|Created per-table tags deduplication cache for table .*) with max_size_bytes = [0-9]+' "$err" \
        | sed -E 's/^Created shared TimeSeries tags deduplication cache with max_size_bytes = ([0-9]+)/shared_init=\1/; s/^Attached table .* to shared tags deduplication cache with max_size_bytes = ([0-9]+)/shared_attach=\1/; s/^Created per-table tags deduplication cache for table .* with max_size_bytes = ([0-9]+)/per_table=\1/'
}

echo "--- 1 GiB working memory: shared default lowered, explicit 5 GiB per-table override, reset ---"
run_local mem_1g 1073741824 "
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);
    SELECT 'unset_in_show', position(create_table_query, 'tags_deduplication_cache_size_bytes') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = 'ts';
    ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 5368709120;
    SELECT 'override_in_show', position(create_table_query, 'tags_deduplication_cache_size_bytes = 5368709120') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = 'ts';
    ALTER TABLE ts RESET SETTING tags_deduplication_cache_size_bytes;
    SELECT 'reset_in_show', position(create_table_query, 'tags_deduplication_cache_size_bytes') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = 'ts';
"

echo "--- 8 GiB working memory: shared default lowered to 10% ---"
run_local mem_8g 8589934592 "
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);
"

echo "--- 64 GiB working memory: shared default capped at 5 GiB ---"
run_local mem_64g 68719476736 "
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);
"

echo "--- multiple tables share one server-wide default cache with per-table isolation and invalidation ---"
run_local multi_table 1073741824 "
    SET enable_time_series_table = 1;
    CREATE TABLE t1 ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);
    CREATE TABLE t2 ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

    INSERT INTO t1 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO t1 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    SELECT 'isolated_insert', (SELECT count() FROM timeSeriesTags(t1)), (SELECT count() FROM timeSeriesTags(t2));
    SELECT 'shared_metrics', metric, value FROM system.metrics
        WHERE metric IN ('TimeSeriesTagsDeduplicationCacheEntries', 'TimeSeriesTagsDeduplicationCacheBytes')
        ORDER BY metric;

    SYSTEM CLEAR TIME SERIES CACHES t1;
    INSERT INTO t1 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:02', 3), 3.)]);
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:02', 3), 3.)]);
    SELECT 'after_clear_t1', (SELECT count() FROM timeSeriesTags(t1)), (SELECT count() FROM timeSeriesTags(t2));

    TRUNCATE TABLE t1;
    INSERT INTO t1 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:03', 3), 4.)]);
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:03', 3), 4.)]);
    SELECT 'after_truncate_t1', (SELECT count() FROM timeSeriesTags(t1)), (SELECT count() FROM timeSeriesTags(t2));

    ALTER TABLE t1 MODIFY SETTING tags_deduplication_cache_expiration_seconds = 7200;
    INSERT INTO t1 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:04', 3), 5.)]);
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:04', 3), 5.)]);
    SELECT 'after_alter_t1', (SELECT count() FROM timeSeriesTags(t1)), (SELECT count() FROM timeSeriesTags(t2));

    DROP TABLE t1;
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:05', 3), 6.)]);
    SELECT 'after_drop_t1', count() FROM timeSeriesTags(t2);

    CREATE TABLE unrelated_uuid UUID '11111111-2222-3333-4444-555555555555' (x UInt8) ENGINE = Memory;
    DROP TABLE unrelated_uuid;
    INSERT INTO t2 (metric_name, tags, samples) VALUES ('m_shared', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:06', 3), 7.)]);
    SELECT 'after_unrelated_uuid_ddl', count() FROM timeSeriesTags(t2);
"

echo "--- behavioral deduplication, disable, eviction, explicit 5 GiB, and reset ---"
${CLICKHOUSE_LOCAL} --path "${WORK_DIR}/behavior" --multiquery "
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

    INSERT INTO ts (metric_name, tags, samples) VALUES ('s1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('s1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    SELECT 'default_dedup', count() FROM timeSeriesTags(ts) WHERE metric_name = 's1';

    ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 0;
    INSERT INTO ts (metric_name, tags, samples) VALUES ('s2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('s2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    SELECT 'disabled_dedup', count() FROM timeSeriesTags(ts) WHERE metric_name = 's2';

    ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 432;
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e3', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e4', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('e1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:02', 3), 3.)]);
    SELECT 'eviction', metric_name, count() FROM timeSeriesTags(ts) WHERE metric_name LIKE 'e%' GROUP BY metric_name ORDER BY metric_name;

    ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 5368709120;
    INSERT INTO ts (metric_name, tags, samples) VALUES
        ('f1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]),
        ('f2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]),
        ('f3', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]),
        ('f4', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES
        ('f1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]),
        ('f2', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]),
        ('f3', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]),
        ('f4', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
    SELECT 'explicit_5g', count() FROM timeSeriesTags(ts) WHERE metric_name LIKE 'f%';

    ALTER TABLE ts RESET SETTING tags_deduplication_cache_size_bytes;
    INSERT INTO ts (metric_name, tags, samples) VALUES ('f1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:02', 3), 3.)]);
    INSERT INTO ts (metric_name, tags, samples) VALUES ('f1', {'k': '1'}, [(toDateTime64('2026-01-01 00:00:03', 3), 4.)]);
    SELECT 'after_reset', count() FROM timeSeriesTags(ts) WHERE metric_name LIKE 'f%';
" -- \
    --max_server_memory_usage=1073741824 \
    --max_server_memory_usage_to_ram_ratio=1000 \
    --memory_worker_use_cgroup=0 \
    --memory_worker_dynamic_hard_limit=0
