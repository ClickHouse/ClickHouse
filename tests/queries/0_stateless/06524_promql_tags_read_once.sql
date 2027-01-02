-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- On one server a PromQL selector reads the tags table once: it keeps the tags in a materialized CTE, which filters the samples by `id` too.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';
SET enable_parallel_replicas = 0;
-- The filter by `id` of the recent samples stays out of PREWHERE if the filters are not merged.
SET query_plan_merge_filters = 1;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_rows;
DROP TABLE IF EXISTS ts_tags_only;
DROP TABLE IF EXISTS ts_rows_tags_only;
DROP TABLE IF EXISTS ts_recent;
DROP TABLE IF EXISTS ts_histogram;

-- A table without samples keeps the read of the tags in the plan: the primary key of the samples isn't analyzed.
CREATE TABLE ts_tags_only ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_rows_tags_only ENGINE = TimeSeries SETTINGS version = 10;
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tags_only) (metric_name, tags, bucket) VALUES
    ('m', {'host': 'h1'}, 86400), ('n', {'host': 'h1'}, 86400);
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_rows_tags_only) (metric_name, tags) VALUES
    ('m', {'host': 'h1'}), ('n', {'host': 'h1'});

SELECT '-- reads of the tags table, materialized CTEs';
SELECT 'one selector', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'm', time = 110));
SELECT 'range selector', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'm[1m]', time = 110));
SELECT 'two selectors', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'sum by (host) (m) / on(host) sum by (host) (n)', start_time = 110, end_time = 130, step = 10));

SELECT '-- the tags are read twice if a materialized CTE cannot be used';
SELECT 'one sample per row', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_rows_tags_only', 'm', time = 110));
SELECT 'enable_materialized_cte = 0', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'm', time = 110))
SETTINGS enable_materialized_cte = 0;
-- The plan of a distributed query doesn't show all its reads.
SELECT 'make_distributed_plan = 1', '-', countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'm', time = 110))
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT 'enable_parallel_replicas = 1', countIf(explain LIKE '%ReadFromMergeTree%.inner_id.tags.%'), countIf(explain LIKE '%MaterializingCTE (%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_tags_only', 'm', time = 110))
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 1;

DROP TABLE ts_tags_only;
DROP TABLE ts_rows_tags_only;

-- A granule stores one row, so the number of the granules tells how many series are read.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0
SAMPLES ENGINE = AggregatingMergeTree ORDER BY (id, bucket) SETTINGS index_granularity = 1;
CREATE TABLE ts_rows ENGINE = TimeSeries SETTINGS version = 10;
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map('host', 'h' || toString(number)), [(toDateTime64(100, 3), number), (toDateTime64(110, 3), number * 2)] FROM numbers(16);
INSERT INTO ts_rows (metric_name, tags, samples)
SELECT 'm', map('host', 'h' || toString(number)), [(toDateTime64(100, 3), number), (toDateTime64(110, 3), number * 2)] FROM numbers(16);

SELECT '-- the primary key of the samples is still used';
SELECT countIf(explain LIKE '%id in 1-element set%'), min(toUInt64OrNull(extract(explain, 'Granules: (\\d+)/16'))) <= 2
FROM (EXPLAIN indexes = 1 SELECT * FROM prometheusQuery('ts', 'm{host="h3"}', time = 110));

SELECT '-- the same result';
SELECT tags, value FROM prometheusQuery('ts', 'm{host=~"h3|h1.|unknown"}', time = 110) ORDER BY value;
SELECT tags, value FROM prometheusQuery('ts', 'm{host=~"h3|h1.|unknown"}', time = 110) ORDER BY value SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT count() FROM prometheusQuery('ts', 'm{host="unknown"}', time = 110);
SELECT count() FROM prometheusQuery('ts', 'm', time = 1000);
SELECT tags, value FROM prometheusQuery('ts', 'sum(m{host="h3"}) + on() sum(m{host="h4"})', time = 110) SETTINGS join_use_nulls = 1;

-- The bucket of the samples 100 and 110 is read for the time between them, but it has no samples there.
SELECT '-- no samples in the time range';
SELECT count() FROM prometheusQuery('ts', 'm[5s]', time = 105);
SELECT count() FROM prometheusQuery('ts', 'last_over_time(m[5s])', time = 105);
SELECT count() FROM prometheusQuery('ts', 'count(last_over_time(m[5s]))', time = 105);
SELECT count() FROM prometheusQuery('ts', 'sum by (host) (count_over_time(m[5s]))', time = 105);
SELECT count() FROM prometheusQuery('ts', 'topk(1, sum_over_time(m[5s]))', time = 105);
SELECT count() FROM prometheusQuery('ts', 'm unless on(host) last_over_time(m[5s])', time = 105);
SELECT tags, value FROM prometheusQuery('ts', 'absent_over_time(m[5s])', time = 105);
SELECT tags, samples FROM prometheusQuery('ts', 'count(last_over_time(m[5s]))', start_time = 100, end_time = 110, step = 5);

SELECT '-- the argument `filter_by_selector` of the table function `timeSeriesSelector`';
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'id_samples');
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'id_samples', filter_by_selector = true);
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'id_samples', filter_by_selector = false);
SELECT count() FROM timeSeriesSelector('ts', [], return_columns = 'id_samples');
SELECT count() FROM timeSeriesSelector('ts', [], return_columns = 'id_samples', filter_by_selector = false);
SELECT count(), min(timestamp) FROM timeSeriesSelector('ts', 'm{host="h3"}', min_time = 105, return_columns = 'id_timestamp_value', filter_by_selector = false);
SELECT count(), min(timestamp) FROM timeSeriesSelector('ts_rows', 'm{host="h3"}', min_time = 105, return_columns = 'id_timestamp_value', filter_by_selector = false);
SELECT count() FROM timeSeriesSelector('ts', 'm', min_time = 101, max_time = 109, return_columns = 'id_samples');
SELECT count(), countIf(empty(samples)) FROM timeSeriesSelector('ts', 'm', min_time = 101, max_time = 109, return_columns = 'id_samples', filter_by_selector = false);
SELECT count() FROM timeSeriesSelector('ts', 'm', min_time = 101, max_time = 109, return_columns = 'id_timestamp_value', filter_by_selector = false);
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', filter_by_selector = false); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'tag_name', filter_by_selector = false); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'id_samples', store_tags_in_context = true, filter_by_selector = false); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM timeSeriesSelector('ts', 'm{host="h3"}', return_columns = 'id_samples', filter_by_selector = 'no'); -- { serverError BAD_ARGUMENTS }

-- The recent samples are filtered in PREWHERE unless `optimize_move_to_prewhere` is set, and the test runner sets it.
-- The TTL of 70 years keeps the samples of 2023 in the recent samples table.
SELECT '-- the recent samples table';
SET optimize_move_to_prewhere = DEFAULT;
CREATE TABLE ts_recent ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 2207520000;
INSERT INTO ts_recent (metric_name, tags, samples)
SELECT 'm', map('host', 'h' || toString(number)), [(toDateTime64(1700000000, 3), number), (toDateTime64(1700000010, 3), number * 2)] FROM numbers(16);
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.recentsamples.%')
FROM (EXPLAIN SELECT * FROM prometheusQuery('ts_recent', 'm{host="h3"}', time = 1700000010));
SELECT tags, value FROM prometheusQuery('ts_recent', 'm{host="h3"}', time = 1700000010);
SELECT count(), sum(length(samples)) FROM timeSeriesSelector('ts_recent', 'm{host="h3"}', min_time = 1700000005, max_time = 1700000010, return_columns = 'id_samples', filter_by_selector = false);
-- The filter by `id` is in PREWHERE too, so the samples of the other series are not read.
SELECT countIf(explain LIKE '%Prewhere filter column:%id IN %')
FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery('ts_recent', 'm{host="h3"}', time = 1700000010));

SELECT '-- the samples of a range query are built once and before sorting, so by many threads';
SELECT countIf(explain LIKE '%Sort description: tags ASC, timeSeriesFromGrid(%'), countIf(explain LIKE '%Filter column:%timeSeriesFromGrid(%')
FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery('ts', 'm', start_time = 100, end_time = 110, step = 10));

-- `histogram_quantile` ignores the series without a number in `le`.
SELECT '-- the condition on `le` is checked after `sum by (le)`';
CREATE TABLE ts_histogram ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_histogram (metric_name, tags, samples) VALUES
    ('b', {'host': 'h1', 'le': '1'}, [(100, 1), (110, 1)]),
    ('b', {'host': 'h1', 'le': '+Inf'}, [(100, 2), (110, 2)]),
    ('b', {'host': 'h1'}, [(100, 5), (120, 5)]),
    ('b', {'host': 'h1', 'le': 'x'}, [(100, 7), (120, 7)]),
    ('b', {'host': 'h2'}, [(100, 7)]),
    ('b', {'host': 'h3', 'le': 'y'}, [(100, 7)]);
SELECT countIf(explain LIKE '%Filter column:%timeSeriesExtractTag(%' AND explain NOT LIKE '%Filter column: countIf(%')
FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery('ts_histogram', 'histogram_quantile(0.5, sum by (le) (b))', time = 110));
SELECT tags, samples FROM prometheusQuery('ts_histogram', 'histogram_quantile(0.5, last_over_time(b[5s]))', start_time = 100, end_time = 120, step = 10);
SELECT tags, samples FROM prometheusQuery('ts_histogram', 'histogram_quantile(2, last_over_time(b[5s]))', start_time = 100, end_time = 120, step = 10);
SELECT count() FROM prometheusQuery('ts_histogram', 'histogram_quantile(0.5, b{host!="h1"})', start_time = 100, end_time = 120, step = 10);
SELECT count() FROM prometheusQuery('ts_histogram', 'histogram_quantile(2, b{host!="h1"})', start_time = 100, end_time = 120, step = 10);

DROP TABLE ts;
DROP TABLE ts_rows;
DROP TABLE ts_recent;
DROP TABLE ts_histogram;
