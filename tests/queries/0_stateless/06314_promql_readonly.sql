-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- PromQL works with `readonly = 1` and needs only `SELECT` on the target tables, no `CREATE TEMPORARY TABLE`.

SET enable_time_series_table = 1;

CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('up', map('job', 'a'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2)]);

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS readonly = 1, enable_time_series_table = 1;

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT value FROM prometheusQuery(ts, 'up', time = 110); -- { serverError ACCESS_DENIED }

GRANT SELECT ON * TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT getSetting('readonly');
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT value FROM prometheusQuery(ts, 'up', time = 110);
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts, 'up', start_time = 100, end_time = 110, step = 10);
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count() FROM timeSeriesSelector(ts, 'up', min_time = 0, max_time = 110, return_columns = 'id_timestamp_value');

DROP USER {CLICKHOUSE_DATABASE:Identifier};
DROP TABLE ts;
