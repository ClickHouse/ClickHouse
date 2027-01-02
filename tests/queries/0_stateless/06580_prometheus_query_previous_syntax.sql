-- Tags: no-fasttest, no-replicated-database
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- no-replicated-database: the refresh can execute on another replica.

-- The syntax of version 26.12: all the arguments of `prometheusQuery`, `prometheusQueryRange` and `timeSeriesSelector` are positional.
-- Every query here is also valid in 26.12 and returns the same there. Remove this test together with that syntax (planned for 27.2).

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS rule_previous_syntax;
DROP TABLE IF EXISTS recorded_previous_syntax;
DROP TABLE IF EXISTS ts_previous_syntax;

-- The recent samples table is disabled because its TTL would drop the old samples.
CREATE TABLE ts_previous_syntax ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_previous_syntax (metric_name, tags, samples) VALUES
    ('up', map('job', 'a'), [(toDateTime64(100, 3), 1.), (toDateTime64(400, 3), 2.)]),
    ('up', map('job', 'b'), [(toDateTime64(100, 3), 3.), (toDateTime64(400, 3), 4.)]);
INSERT INTO ts_previous_syntax (metric_name, tags, histograms)
SELECT 'hist', map('job', 'a'), CAST([(toDateTime64(110, 3), 5, 2.5, [(0, 5)])], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');

SELECT '-- prometheusQuery(table, query, time)';
SELECT tags, timestamp, value FROM prometheusQuery(ts_previous_syntax, 'up', fromUnixTimestamp64Milli(410000)) ORDER BY tags['job'];
SELECT tags, samples FROM prometheusQuery(ts_previous_syntax, 'up[10m]', fromUnixTimestamp64Milli(410000)) ORDER BY tags['job'];
-- A time given as a string is not taken for the query.
SELECT tags, timestamp, value FROM prometheusQuery('ts_previous_syntax', 'up', '1970-01-01T00:06:50Z') ORDER BY tags['job'];

SELECT '-- prometheusQuery(database, table, query, time)';
SET param_table = 'ts_previous_syntax', param_expr = 'up', param_evalMs = '410000', param_startMs = '100000', param_endMs = '400000', param_stepSec = '150';
SELECT tags, timestamp, value FROM prometheusQuery({CLICKHOUSE_DATABASE:String}, {table:String}, {expr:String}, fromUnixTimestamp64Milli({evalMs:Int64})) ORDER BY tags['job'];

SELECT '-- prometheusQueryRange(table, query, start_time, end_time, step)';
SELECT tags, samples FROM prometheusQueryRange(ts_previous_syntax, 'up', 100, 400, 150) ORDER BY tags['job'];

SELECT '-- prometheusQueryRange(database, table, query, start_time, end_time, step)';
SELECT tags, samples FROM prometheusQueryRange({CLICKHOUSE_DATABASE:String}, {table:String}, {expr:String}, fromUnixTimestamp64Milli({startMs:Int64}), fromUnixTimestamp64Milli({endMs:Int64}), toIntervalSecond({stepSec:UInt32})) ORDER BY tags['job'];

SELECT '-- timeSeriesSelector(table, selector, min_time, max_time, return_columns)';
SELECT samples FROM timeSeriesSelector(ts_previous_syntax, 'up{job="a"}', 0, 1000, 'samples');
SELECT timestamp, value FROM timeSeriesSelector(ts_previous_syntax, 'up', 0, 200, 'timestamp_and_value') ORDER BY value;
SELECT histograms.count_int FROM timeSeriesSelector(ts_previous_syntax, 'hist', 0, 1000, 'histograms');
SELECT samples, histograms.count_int FROM timeSeriesSelector(ts_previous_syntax, 'hist', 0, 1000, 'samples_and_histograms');
-- The tags are registered for `timeSeriesIdToTags`.
SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(ts_previous_syntax, 'up', 0, 1000, 'samples') ORDER BY ALL;

SELECT '-- timeSeriesSelector(database, table, selector, min_time, max_time, return_columns)';
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_previous_syntax) WHERE id IN (
    SELECT id FROM timeSeriesSelector({CLICKHOUSE_DATABASE:String}, {table:String}, {expr:String}, fromUnixTimestamp64Milli(-2208988800000), fromUnixTimestamp64Milli(10413791999999), 'samples'));

SELECT '-- a recording rule';
CREATE TABLE recorded_previous_syntax (tags Map(String, String), timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY timestamp;
CREATE MATERIALIZED VIEW rule_previous_syntax REFRESH EVERY 1 YEAR APPEND TO recorded_previous_syntax EMPTY AS
    SELECT tags, timestamp, value FROM prometheusQuery(ts_previous_syntax, 'sum(up)', 410) SETTINGS allow_experimental_time_series_table = 1;
SYSTEM REFRESH VIEW rule_previous_syntax;
SYSTEM WAIT VIEW rule_previous_syntax;
SELECT * FROM recorded_previous_syntax;

DROP TABLE rule_previous_syntax;
DROP TABLE recorded_previous_syntax;
DROP TABLE ts_previous_syntax;
