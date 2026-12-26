-- Aggregation in order splits every chunk into the runs of equal keys. Check runs that continue across
-- chunks (`max_block_size` is smaller than the runs), runs of one row, and keys that are equal without
-- being bitwise equal (`NaN`), with one and with several streams.

SET optimize_aggregation_in_order = 1, max_block_size = 7;

DROP TABLE IF EXISTS t_aio_runs_float;
DROP TABLE IF EXISTS t_aio_runs_nullable;
DROP TABLE IF EXISTS t_aio_runs_lc;
DROP TABLE IF EXISTS t_aio_runs_two;

CREATE TABLE t_aio_runs_float (k Float64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 5;
INSERT INTO t_aio_runs_float SELECT arrayJoin([1, 2, 2, 3, 3, 3, nan, nan, -nan]) AS k, number FROM numbers(4);
INSERT INTO t_aio_runs_float SELECT number % 3 + 0.5, number FROM numbers(20);

CREATE TABLE t_aio_runs_nullable (k Nullable(Int32), v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS allow_nullable_key = 1, index_granularity = 5;
INSERT INTO t_aio_runs_nullable SELECT if(number % 4 = 0, NULL, intDiv(number, 3)), number FROM numbers(40);

CREATE TABLE t_aio_runs_lc (k LowCardinality(String), v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 5;
INSERT INTO t_aio_runs_lc SELECT ['a', 'bb', 'ccc', ''][number % 4 + 1], number FROM numbers(30);

CREATE TABLE t_aio_runs_two (a UInt32, b String, c UInt8, v UInt64) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 5;
INSERT INTO t_aio_runs_two SELECT intDiv(number, 12), toString(intDiv(number, 5) % 3), number % 2, number FROM numbers(50);

SELECT 'float';
SELECT k, count(), sum(v) FROM t_aio_runs_float GROUP BY k ORDER BY k SETTINGS max_threads = 1;
SELECT k, count(), sum(v) FROM t_aio_runs_float GROUP BY k ORDER BY k SETTINGS max_threads = 4;

SELECT 'nullable';
SELECT k, count(), sum(v) FROM t_aio_runs_nullable GROUP BY k ORDER BY k SETTINGS max_threads = 1;
SELECT k, count(), sum(v) FROM t_aio_runs_nullable GROUP BY k ORDER BY k SETTINGS max_threads = 4;

SELECT 'low cardinality';
SELECT k, count(), sum(v) FROM t_aio_runs_lc GROUP BY k ORDER BY k SETTINGS max_threads = 1;
SELECT k, count(), sum(v) FROM t_aio_runs_lc GROUP BY k ORDER BY k SETTINGS max_threads = 4;

SELECT 'two columns';
SELECT a, b, count(), sum(v) FROM t_aio_runs_two GROUP BY a, b ORDER BY a, b SETTINGS max_threads = 1;
SELECT a, b, count(), sum(v) FROM t_aio_runs_two GROUP BY a, b ORDER BY a, b SETTINGS max_threads = 4;

SELECT 'prefix of the sorting key';
SELECT a, count(), sum(v) FROM t_aio_runs_two GROUP BY a ORDER BY a SETTINGS max_threads = 1;

SELECT 'sorting key and another column';
SELECT a, c, count(), sum(v) FROM t_aio_runs_two GROUP BY a, c ORDER BY a, c SETTINGS max_threads = 1;
SELECT a, b, c, count(), sum(v) FROM t_aio_runs_two GROUP BY a, b, c ORDER BY a, b, c SETTINGS max_threads = 4;

SELECT 'without the optimization';
SELECT a, b, c, count(), sum(v) FROM t_aio_runs_two GROUP BY a, b, c ORDER BY a, b, c SETTINGS optimize_aggregation_in_order = 0;

DROP TABLE t_aio_runs_float;
DROP TABLE t_aio_runs_nullable;
DROP TABLE t_aio_runs_lc;
DROP TABLE t_aio_runs_two;
