-- Tags: no-fasttest
-- ^^ ANTLR4 support is disabled in the fast-test build, and the PromQL grammar requires it.

-- The functions converting identifiers or groups of time series to tags keep the tags in the query context, which the tasks of
-- a distributed plan do not share, so `make_distributed_plan` runs such a query locally. Each query sets the distributed plan in its own
-- SETTINGS clause: a session-wide SET would also apply to the setup statements. The stateless test profile sets
-- `max_rows_to_group_by`, which makes every aggregation fall back by itself, so it is reset to 0.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts_tags;
DROP VIEW IF EXISTS v_tags;
DROP VIEW IF EXISTS v_tags_child;

CREATE TABLE ts_tags ENGINE = TimeSeries;
INSERT INTO ts_tags (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]), ('a_total', {'job':'web'}, [(1000, 6.)]), ('a_total', {'job':'x'}, [(1000, 3.)]);

SELECT '-- PromQL over a TimeSeries table reads the tags as a column, so it is distributed';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(ts_tags, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(ts_tags, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0;

SELECT '-- the tags of a selector kept in the query context';
SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(ts_tags, 'a_total{job!~"api|web"}', store_tags_in_context = true)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(ts_tags, 'a_total{job!~"api|web"}', store_tags_in_context = true)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- groups made in scalar subqueries, no table read';
WITH (SELECT timeSeriesTagsToGroup([('region', 'eu')], '__name__', 'dest_metric')) AS dest_group,
     (SELECT timeSeriesTagsToGroup([('code', '404')], '__name__', 'src_metric')) AS src_group
SELECT timeSeriesGroupToTags(timeSeriesCopyTags(dest_group, src_group, ['__name__', 'code'])) FROM numbers(3)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
WITH (SELECT timeSeriesTagsToGroup([('region', 'eu')], '__name__', 'dest_metric')) AS dest_group,
     (SELECT timeSeriesTagsToGroup([('code', '404')], '__name__', 'src_metric')) AS src_group
SELECT timeSeriesGroupToTags(timeSeriesCopyTags(dest_group, src_group, ['__name__', 'code'])) FROM numbers(3)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- a view read by its definer is planned into the outer query';
CREATE VIEW v_tags DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
    SELECT timeSeriesGroupToTags(timeSeriesTagsToGroup([('k', toString(number))], '__name__', 'm')) AS tags FROM numbers(3);
SELECT countIf(explain LIKE '%ReadFromSealedView%') FROM (EXPLAIN SELECT tags FROM v_tags);
SELECT tags FROM v_tags ORDER BY toString(tags)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT tags FROM v_tags ORDER BY toString(tags)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- a child of a Merge read decides on its own record';
CREATE VIEW v_tags_child SQL SECURITY INVOKER AS
    WITH (SELECT timeSeriesTagsToGroup([('k', 'v')])) AS g SELECT timeSeriesGroupToTags(g) AS tags FROM numbers(3);
SELECT tags FROM merge(currentDatabase(), '^v_tags_child$')
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;

SELECT '-- a query without the functions is still distributed';
SELECT count() FROM numbers(3)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0;

DROP VIEW v_tags_child;
DROP VIEW v_tags;
DROP TABLE ts_tags;
