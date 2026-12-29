-- RESTORE with allow_different_table_def refuses a table whose SimpleAggregateFunction functions differ from the backup's.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS dst_sum;

CREATE TABLE src (k UInt8, s SimpleAggregateFunction(sum, UInt64), a SimpleAggregateFunction(sum, UInt64) ALIAS s) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO src VALUES (1, 10), (1, 20);
OPTIMIZE TABLE src FINAL;
BACKUP TABLE src TO Memory('b_src') FORMAT Null;

CREATE TABLE dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE src AS dst_max FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT count() FROM dst_max;

-- The backup has no values of the `ALIAS` column, so its function is not compared.
CREATE TABLE dst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64), a SimpleAggregateFunction(max, UInt64) DEFAULT 0) ENGINE = AggregatingMergeTree ORDER BY k SETTINGS index_granularity = 4096;
RESTORE TABLE src AS dst_sum FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO dst_sum (k, s) VALUES (1, 25);
OPTIMIZE TABLE dst_sum FINAL;
SELECT * FROM dst_sum;

-- No data is restored into a view with `TO`, so the functions are not compared.
CREATE MATERIALIZED VIEW mv_inner_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, s FROM src;
INSERT INTO mv_inner_sum VALUES (1, 30);
BACKUP TABLE mv_inner_sum TO Memory('b_mv') FORMAT Null;
CREATE MATERIALIZED VIEW mv_to_max TO dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) AS SELECT k, s FROM src;
RESTORE TABLE mv_inner_sum AS mv_to_max FROM Memory('b_mv') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT count() FROM dst_max;

-- The backup has no metric families, so the functions of their inner table are not compared.
SET enable_time_series_table = 1;
CREATE TABLE ts_sum ENGINE = TimeSeries METRIC FAMILIES INNER COLUMNS (extra SimpleAggregateFunction(sum, UInt64) DEFAULT 10);
INSERT INTO ts_sum (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]);
BACKUP TABLE ts_sum TO Memory('b_ts') FORMAT Null;
CREATE TABLE ts_max ENGINE = TimeSeries METRIC FAMILIES INNER COLUMNS (extra SimpleAggregateFunction(max, UInt64) DEFAULT 10);
RESTORE TABLE ts_sum AS ts_max FROM Memory('b_ts') SETTINGS allow_different_table_def = 1 FORMAT Null;

DROP TABLE mv_to_max;
DROP TABLE mv_inner_sum;
DROP TABLE ts_sum;
DROP TABLE ts_max;
DROP TABLE src;
DROP TABLE dst_max;
DROP TABLE dst_sum;
