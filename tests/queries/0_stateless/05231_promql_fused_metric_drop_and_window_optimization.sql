-- Tags: no-fasttest, no-parallel-replicas
-- Tests fused metric drop optimization and subquery elimination in PromQL range queries.

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;
SET allow_experimental_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS prometheus;

CREATE TABLE prometheus ENGINE = TimeSeries;

INSERT INTO prometheus (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 2.0), (toDateTime64(120, 3), 4.0), (toDateTime64(130, 3), 8.0)]),
    ('m', map('host', 'h2'), [(toDateTime64(100, 3), 10.0), (toDateTime64(110, 3), 20.0), (toDateTime64(120, 3), 40.0), (toDateTime64(130, 3), 80.0)]),
    ('n', map('host', 'h1'), [(toDateTime64(100, 3), 5.0), (toDateTime64(110, 3), 15.0), (toDateTime64(120, 3), 25.0), (toDateTime64(130, 3), 35.0)]);

SELECT '-- exact metric name rate range query';
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'rate(m[20])', 100, 130, 10) ORDER BY ALL;

SELECT '-- exact metric name increase range query';
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'increase(m[20])', 100, 130, 10) ORDER BY ALL;

SELECT '-- exact metric name rate with offset';
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'rate(m[20] offset 10)', 110, 130, 10) ORDER BY ALL;

SELECT '-- rate with downstream arithmetic';
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'rate(m[20]) + 1', 100, 130, 10) ORDER BY ALL;

SELECT '-- instant query';
SELECT tags, timestamp, value FROM prometheusQuery('prometheus', 'rate(m[20])', 130) ORDER BY ALL;

SET prefer_column_name_to_alias = 1;
SELECT '-- under prefer_column_name_to_alias = 1';
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'rate(m[20])', 100, 130, 10) ORDER BY ALL;
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'predict_linear(m[20], 10)', 100, 130, 10) ORDER BY ALL;
SELECT tags, samples FROM prometheusQueryRange('prometheus', 'quantile_over_time(0.5, m[20])', 100, 130, 10) ORDER BY ALL;
SET prefer_column_name_to_alias = 0;

SELECT '-- non-exact metric selector with duplicate series collision throws exception';
SELECT count() FROM prometheusQueryRange('prometheus', 'rate({host="h1"}[20])', 100, 130, 10); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT '-- non-exact metric selector under prefer_column_name_to_alias = 1 throws exception';
SET prefer_column_name_to_alias = 1;
SELECT count() FROM prometheusQueryRange('prometheus', 'rate({host="h1"}[20])', 100, 130, 10); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SET prefer_column_name_to_alias = 0;

SELECT '-- the fused metric drop must not produce a separate dropMetricName subquery (new_group) in the generated SQL';

-- Exact metric name window queries; tagged so their generated SQL can be located in text_log through query_log.
SELECT count() FROM prometheusQueryRange('prometheus', 'rate(m[20])', 100, 130, 10) SETTINGS log_comment = 'promql_fused_drop_range';
SELECT count() FROM prometheusQueryRange('prometheus', 'predict_linear(m[20], 10)', 100, 130, 10) SETTINGS log_comment = 'promql_fused_drop_predict';
SELECT count() FROM prometheusQueryRange('prometheus', 'quantile_over_time(0.5, m[20])', 100, 130, 10) SETTINGS log_comment = 'promql_fused_drop_quantile';

SYSTEM FLUSH LOGS query_log, text_log;
SELECT count() AS generated_sql_with_separate_drop_metric_name
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'promql_fused_drop_')
) AS q USING (query_id)
WHERE t.event_date >= yesterday() AND t.logger_name = 'StoragePrometheusQuery' AND startsWith(t.message, 'Will execute query:') AND t.message LIKE '%new_group%'
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

SELECT '-- a table of version 10 stores one sample per row';
DROP TABLE IF EXISTS prometheus_v10;
CREATE TABLE prometheus_v10 ENGINE = TimeSeries SETTINGS version = 10, recent_samples_ttl_seconds = 0;
INSERT INTO prometheus_v10 (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 2.0), (toDateTime64(120, 3), 4.0), (toDateTime64(130, 3), 8.0)]),
    ('m', map('host', 'h2'), [(toDateTime64(100, 3), 10.0), (toDateTime64(110, 3), 20.0), (toDateTime64(120, 3), 40.0), (toDateTime64(130, 3), 80.0)]);
SELECT tags, samples FROM prometheusQueryRange('prometheus_v10', 'rate(m[20])', 100, 130, 10) ORDER BY ALL;
SELECT tags, samples FROM prometheusQueryRange('prometheus_v10', 'predict_linear(m[20], 10)', 100, 130, 10) ORDER BY ALL;
SELECT tags, samples FROM prometheusQueryRange('prometheus_v10', 'quantile_over_time(0.5, m[20])', 100, 130, 10) ORDER BY ALL;
SELECT countIf(explain LIKE '%Aggregating%') AS aggregating_steps
FROM (EXPLAIN SELECT * FROM prometheusQueryRange('prometheus_v10', 'rate(m[20])', 100, 130, 10));
DROP TABLE prometheus_v10;

DROP TABLE prometheus;
