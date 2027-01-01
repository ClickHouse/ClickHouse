-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- Over a TimeSeries table storing native histograms (version 12 or later) an instant vector returned by `prometheusQuery` has the
-- column `histogram` with the elements of the table's `histograms` column but `timestamp`, and its `value` is `Nullable`: a row has
-- either a float sample or a histogram sample, the other column is NULL. A range vector has the column `histograms`, of the type of
-- the table's `histograms` column with the timestamps of the result. The functions evaluate the float samples only, so `histogram` is
-- NULL and `histograms` is empty. The columns follow the table version: a table of version 11 has neither.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';
SET print_pretty_type_names = 0;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_v11;

CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_v11 ENGINE = TimeSeries SETTINGS version = 11, recent_samples_ttl_seconds = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('job', 'api'), [(toDateTime64(100, 3), 1.5), (toDateTime64(110, 3), 2.5)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 3, 1.5, [(0, 3)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts_v11 (metric_name, tags, samples) VALUES ('m', map('job', 'api'), [(toDateTime64(100, 3), 1.5), (toDateTime64(110, 3), 2.5)]);

SELECT '-- the columns over a table storing histograms: an instant vector, a range vector';
DESCRIBE prometheusQuery(ts, 'm', time = 110);
DESCRIBE prometheusQuery(ts, 'm', start_time = 100, end_time = 110, step = 10);

SELECT '-- over a table of version 11';
DESCRIBE prometheusQuery(ts_v11, 'm', time = 110);
DESCRIBE prometheusQuery(ts_v11, 'm', start_time = 100, end_time = 110, step = 10);

SELECT '-- a scalar has no histogram column';
DESCRIBE prometheusQuery(ts, 'scalar(m)', time = 110);

SELECT '-- no histograms: a float series, a function over it, an empty result; a histogram-only series yields no row';
SELECT * FROM prometheusQuery(ts, 'm', time = 110);
SELECT * FROM prometheusQuery(ts, 'abs(m)', time = 110);
SELECT * FROM prometheusQuery(ts, 'm', start_time = 100, end_time = 110, step = 10);
SELECT * FROM prometheusQuery(ts, 'absent(m)', time = 110);
SELECT * FROM prometheusQuery(ts, 'h', time = 110);
SELECT * FROM prometheusQuery(ts, 'h', start_time = 100, end_time = 110, step = 10);
SELECT * FROM prometheusQuery(ts_v11, 'm', time = 110);

-- The generated SQL casts to `Nullable(Tuple)`, and `clamp` with min > max gives a result known to be empty, built from a structure
-- with that type.
SELECT '-- the results do not depend on enable_nullable_tuple_type: a float series, an empty result';
SELECT * FROM prometheusQuery(ts, 'm', time = 110) SETTINGS enable_nullable_tuple_type = 0;
SELECT count() FROM prometheusQuery(ts, 'clamp(m, 2, 1)', time = 110) SETTINGS enable_nullable_tuple_type = 0;

DROP TABLE ts;
DROP TABLE ts_v11;
