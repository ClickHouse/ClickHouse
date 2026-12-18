-- Tags: no-parallel-replicas, no-shared-merge-tree
-- Tag no-parallel-replicas: the replicas execute the `timeSeriesMetricFamilies` table function without coordinating
-- with the initiator, so a `count()` answered from the primary key index alone is summed up once per replica,
-- see https://github.com/ClickHouse/ClickHouse/issues/118130.
-- Tag no-shared-merge-tree: the inner tables are SharedMergeTree outside of a `Replicated` database there, which could be truncated by
-- another replica, so the deduplication caches are not used.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts, ts_fail, not_ts, ts_v6, ts_v7, ts_ext_tags, ext_tags_no_bounds, ts_ttl_tags, ts_ext_metric_families, ext_metric_families, ts_ttl_metric_families;

-- The inner tables use MergeTree, so the counts below don't depend on background merges.
CREATE TABLE ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id) METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family;

SELECT '--- the same metric family is written once, a changed description is a new row, rows without a metric family are skipped ---';
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first'), ('m', 'counter', 'bytes', 'second'), ('', '', '', ''), ('m2', 'gauge', '', 'third');
SELECT metric_family, count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) GROUP BY metric_family ORDER BY metric_family;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('', 'gauge', '', ''); -- { serverError INCORRECT_DATA }

SELECT '--- a description written before is written again after a different one, so the table gets the latest ---';
INSERT INTO ts (metric_family, type, unit, help) VALUES ('f1', 'gauge', '', 'A');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('f1', 'gauge', '', 'B');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('f1', 'gauge', '', 'A');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('f2', 'gauge', '', 'A'), ('f2', 'gauge', '', 'B'), ('f2', 'gauge', '', 'A');
SELECT metric_family, count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family LIKE 'f%' GROUP BY metric_family ORDER BY metric_family;

SELECT '--- one insert writes a repeated metric family once, within the cache capacity ---';
INSERT INTO ts (metric_family, type, unit, help) VALUES ('r1', 'gauge', '', ''), ('r1', 'gauge', '', ''), ('r2', 'gauge', '', ''), ('r1', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) SELECT 'r3', 'gauge', '', '' FROM numbers(10) SETTINGS max_block_size = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT metric_family, count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family LIKE 'r%' GROUP BY metric_family ORDER BY metric_family;

SELECT '--- SYSTEM CLEAR TIME SERIES CACHES makes the next insert write its rows again ---';
SYSTEM CLEAR TIME SERIES CACHES ts;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family = 'm';
SYSTEM CLEAR TIME SERIES CACHES unknown_table; -- { serverError UNKNOWN_TABLE }

SELECT '--- TRUNCATE TABLE clears the caches ---';
TRUNCATE TABLE ts;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts);

SELECT '--- changing a setting of a cache replaces it with an empty one ---';
ALTER TABLE ts MODIFY SETTING metric_families_deduplication_cache_expiration_seconds = 7200;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts);

SELECT '--- the least recently used entry is evicted when the cache is full, a used entry survives ---';
SYSTEM CLEAR TIME SERIES CACHES ts;
ALTER TABLE ts MODIFY SETTING metric_families_deduplication_cache_size_bytes = 432; -- three entries of about 144 bytes, see APPROXIMATE_ENTRY_SIZE in TimeSeriesDeduplicationCache.h
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e1', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e2', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e3', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e1', 'gauge', '', ''); -- a hit, e2 is the least recently used entry now
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e4', 'gauge', '', ''); -- evicts e2
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e2', 'gauge', '', ''); -- written again
INSERT INTO ts (metric_family, type, unit, help) VALUES ('e1', 'gauge', '', ''); -- still a hit
SELECT metric_family, count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family LIKE 'e%' GROUP BY metric_family ORDER BY metric_family;

SELECT '--- a description changed when the pending rows are full is written, its key is forgotten by the cache, and the previous description is written again after it ---';
SYSTEM CLEAR TIME SERIES CACHES ts;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('x', 'gauge', '', 'A');
INSERT INTO ts (metric_family, type, unit, help) SELECT ['p1', 'p2', 'p3', 'x'][number + 1], 'gauge', '', ['', '', '', 'B'][number + 1] FROM numbers(4) SETTINGS max_block_size = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0; -- one row per block: p1, p2, p3 fill the pending rows, then x overflows them as the only key of its block
INSERT INTO ts (metric_family, type, unit, help) VALUES ('x', 'gauge', '', 'A');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family = 'x';

SELECT '--- when a block overflows the pending rows, the keys of its last written rows are forgotten, a duplicate at its end does not count ---';
SYSTEM CLEAR TIME SERIES CACHES ts;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('k1', 'gauge', '', ''), ('k2', 'gauge', '', ''), ('k3', 'gauge', '', ''), ('k4', 'gauge', '', ''), ('k1', 'gauge', '', ''); -- k4 overflows the three pending rows, the repeated k1 is a duplicate
INSERT INTO ts (metric_family, type, unit, help) VALUES ('k1', 'gauge', '', ''), ('k2', 'gauge', '', ''), ('k3', 'gauge', '', ''), ('k4', 'gauge', '', ''); -- k1, k2, k3 are remembered, k4 is written again
SELECT metric_family, count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family LIKE 'k%' GROUP BY metric_family ORDER BY metric_family;

SELECT '--- an entry expires after the expiration period ---';
ALTER TABLE ts MODIFY SETTING metric_families_deduplication_cache_size_bytes = 10000, metric_families_deduplication_cache_expiration_seconds = 1;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m4', 'gauge', '', '');
SELECT sleep(1.5) FORMAT Null;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m4', 'gauge', '', '');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family = 'm4';

SELECT '--- the cache is disabled by setting its size to 0 ---';
ALTER TABLE ts MODIFY SETTING metric_families_deduplication_cache_size_bytes = 0;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m5', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m5', 'gauge', '', '');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family = 'm5';

SELECT '--- the cache is enabled again by resetting its size, it starts empty ---';
ALTER TABLE ts RESET SETTING metric_families_deduplication_cache_size_bytes, metric_families_deduplication_cache_expiration_seconds;
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m5', 'gauge', '', '');
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m5', 'gauge', '', '');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE metric_family = 'm5';

SELECT '--- the same time series is written to the tags table once ---';
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:00', 3, 'UTC'), 1.)]);
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:01', 3, 'UTC'), 2.)]), ('http_requests', {'job': 'web'}, [(toDateTime64('2026-01-01 12:00:02', 3, 'UTC'), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);
SELECT sum(length(samples)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
SYSTEM CLEAR TIME SERIES CACHES ts;
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:03', 3, 'UTC'), 4.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);
SELECT extract(description, '\\| `tags_deduplication_cache_expiration_seconds` \\| UInt64 \\| (\\d+) \\|')
FROM system.table_engines WHERE name = 'TimeSeries';
ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_expiration_seconds = 108000;
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:04', 3, 'UTC'), 5.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);
ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_expiration_seconds = 3600;
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:05', 3, 'UTC'), 6.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);
ALTER TABLE ts RESET SETTING tags_deduplication_cache_expiration_seconds;
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:06', 3, 'UTC'), 7.)]);
INSERT INTO ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:07', 3, 'UTC'), 8.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);

SELECT '--- a failed insert does not fill the cache ---';
-- Every metric family goes to its own partition, so `max_partitions_per_insert_block = 1` fails an insert of two metric families.
CREATE TABLE ts_fail ENGINE = TimeSeries METRIC FAMILIES INNER ENGINE = MergeTree PARTITION BY metric_family ORDER BY metric_family;
INSERT INTO ts_fail (metric_family, type, unit, help) SETTINGS max_partitions_per_insert_block = 1 VALUES ('f1', 'gauge', '', ''), ('f2', 'gauge', '', ''); -- { serverError TOO_MANY_PARTS }
INSERT INTO ts_fail (metric_family, type, unit, help) VALUES ('f1', 'gauge', '', ''), ('f2', 'gauge', '', '');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts_fail);
CREATE TABLE not_ts (x UInt8) ENGINE = Memory;
SYSTEM CLEAR TIME SERIES CACHES not_ts; -- { serverError UNEXPECTED_TABLE_ENGINE }

SELECT '--- the tags table of version 7 or earlier is not deduplicated if min_time and max_time are stored ---';
CREATE TABLE ts_v7 ENGINE = TimeSeries SETTINGS version = 7 TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_v7 (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
INSERT INTO ts_v7 (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v7);
ALTER TABLE ts_v7 MODIFY SETTING tags_deduplication_cache_size_bytes = 10; -- { serverError INVALID_SETTING_VALUE }

SELECT '--- tables of earlier versions have no caches and cannot set them ---';
CREATE TABLE ts_v6 ENGINE = TimeSeries SETTINGS version = 6, metric_families_deduplication_cache_size_bytes = 10; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_v6 ENGINE = TimeSeries SETTINGS version = 6 METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family;
INSERT INTO ts_v6 (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
INSERT INTO ts_v6 (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts_v6);
ALTER TABLE ts_v6 MODIFY SETTING metric_families_deduplication_cache_expiration_seconds = 10; -- { serverError INVALID_SETTING_VALUE }

SELECT '--- an external tags table has no cache, because it can lose rows the cache cannot see ---';
CREATE TABLE ext_tags_no_bounds (id UInt64, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))
ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE ts_ext_tags ENGINE = TimeSeries SETTINGS version = 9 TAGS ext_tags_no_bounds;
INSERT INTO ts_ext_tags (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
TRUNCATE TABLE ext_tags_no_bounds;
INSERT INTO ts_ext_tags (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
SELECT count() FROM ext_tags_no_bounds;

SELECT '--- an external metric families table has no cache, because it can lose rows the cache cannot see ---';
CREATE TABLE ext_metric_families (metric_family String, type String, unit String, help String) ENGINE = MergeTree ORDER BY metric_family;
CREATE TABLE ts_ext_metric_families ENGINE = TimeSeries SETTINGS version = 9 METRICS ext_metric_families;
INSERT INTO ts_ext_metric_families (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
TRUNCATE TABLE ext_metric_families;
INSERT INTO ts_ext_metric_families (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM ext_metric_families;

SELECT '--- an inner tags table with a TTL has no cache, because the TTL removes rows the cache cannot see ---';
-- The tags table uses MergeTree, so a time series written twice has two rows.
CREATE TABLE ts_ttl_tags ENGINE = TimeSeries
    TAGS INNER COLUMNS (written DateTime DEFAULT now())
    TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id) TTL written + INTERVAL 10 YEAR;
INSERT INTO ts_ttl_tags (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:00', 3, 'UTC'), 1.)]);
INSERT INTO ts_ttl_tags (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 12:00:01', 3, 'UTC'), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_ttl_tags);

SELECT '--- an inner metric families table with a TTL has no cache, because the TTL removes rows the cache cannot see ---';
CREATE TABLE ts_ttl_metric_families ENGINE = TimeSeries
    METRIC FAMILIES INNER COLUMNS (written DateTime DEFAULT now())
    METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family TTL written + INTERVAL 10 YEAR;
INSERT INTO ts_ttl_metric_families (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
INSERT INTO ts_ttl_metric_families (metric_family, type, unit, help) VALUES ('m', 'gauge', 'seconds', 'first');
SELECT count() FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts_ttl_metric_families);

DROP TABLE ts, ts_fail, not_ts, ts_v6, ts_v7, ts_ext_tags, ext_tags_no_bounds, ts_ttl_tags, ts_ext_metric_families, ext_metric_families, ts_ttl_metric_families;
