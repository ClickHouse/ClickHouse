-- The table function `timeSeriesFindMetricFamilies` returns the rows of the metric families table of a `TimeSeries` table
-- for all the metric families or for one of them (`metric_family = ...`): as plain strings and without duplicates.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;

-- The inner table uses MergeTree, so its duplicate rows aren't removed by background merges.
-- Its columns `type` and `unit` are `LowCardinality(String)` by default.
CREATE TABLE ts ENGINE = TimeSeries METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family;

-- The rows are written to the metric families table directly, because the `TimeSeries` table writes repeated rows once.
-- The table name is qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
INSERT INTO TABLE FUNCTION timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) (metric_family, type, unit, help) VALUES
    ('cpu_usage', 'gauge', 'percent', 'CPU usage'),
    ('cpu_usage', 'gauge', 'percent', 'CPU usage'),
    ('http_requests', 'counter', '', 'Total requests'),
    ('http_requests', 'counter', '', 'Total requests'),
    ('http_requests', 'counter', '', 'Number of requests');

SELECT '--- all the metric families, without duplicates';
SELECT * FROM timeSeriesFindMetricFamilies(ts) ORDER BY ALL FORMAT TSVWithNamesAndTypes;

SELECT '--- one metric family';
SELECT * FROM timeSeriesFindMetricFamilies(currentDatabase(), 'ts', metric_family = 'http_requests') ORDER BY ALL;
SELECT count() FROM timeSeriesFindMetricFamilies(table = 'ts', metric_family = 'no_such_metric_family');

SELECT '--- wrong arguments';
SELECT * FROM timeSeriesFindMetricFamilies(ts, limit = 10); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesFindMetricFamilies(currentDatabase(), 'ts', 'cpu_usage'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM timeSeriesFindMetricFamilies(metric_family = 'cpu_usage'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

DROP TABLE ts;
