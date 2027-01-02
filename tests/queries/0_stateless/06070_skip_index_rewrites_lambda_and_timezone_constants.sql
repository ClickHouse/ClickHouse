-- The alternative (analyzer-rewritten) form of a key must not match a filter whose constants have
-- the same spelling but another type: inside a lambda, or a `DateTime` with another timezone.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_lambda_pk;
DROP TABLE IF EXISTS t_lambda_part;
DROP TABLE IF EXISTS t_tz_pk;
DROP TABLE IF EXISTS t_tz_idx;

CREATE TABLE t_lambda_pk (a Array(UInt64))
ENGINE = MergeTree
ORDER BY arraySum(arrayMap(x -> cityHash64(x, toUInt128(1)), a))
SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_lambda_pk SELECT [number] FROM numbers(100);

SELECT count() FROM t_lambda_pk WHERE arraySum(arrayMap(x -> cityHash64(x, '1'), a)) = cityHash64(toUInt64(99), '1');
SELECT count() FROM t_lambda_pk WHERE arraySum(arrayMap(x -> cityHash64(x, '1'), a)) = cityHash64(toUInt64(99), '1') SETTINGS use_primary_key = 0;

CREATE TABLE t_lambda_part (a Array(UInt64))
ENGINE = MergeTree
PARTITION BY arraySum(arrayMap(x -> cityHash64(x, toUInt128(1)), a)) % 10
ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_lambda_part SELECT [number] FROM numbers(10);

SELECT count() FROM t_lambda_part WHERE arraySum(arrayMap(x -> cityHash64(x, '1'), a)) % 10 = cityHash64(toUInt64(9), '1') % 10;
SELECT count() FROM t_lambda_part WHERE arraySum(arrayMap(x -> cityHash64(x, '1'), a)) % 10 = cityHash64(toUInt64(9), '1') % 10 SETTINGS use_partition_pruning = 0;

CREATE TABLE t_tz_pk (x UInt64)
ENGINE = MergeTree
ORDER BY toString(tuple(x, toDateTime(0, 'UTC')))
SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz_pk SELECT number FROM numbers(100);

SELECT count() FROM t_tz_pk WHERE toString(tuple(x, toDateTime(0, 'Europe/Berlin'))) = '(99,\'1970-01-01 01:00:00\')';
SELECT count() FROM t_tz_pk WHERE toString(tuple(x, toDateTime(0, 'Europe/Berlin'))) = '(99,\'1970-01-01 01:00:00\')' SETTINGS use_primary_key = 0;

CREATE TABLE t_tz_idx (x UInt64, INDEX idx toString(tuple(x, toDateTime(0, 'UTC'))) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz_idx SELECT number FROM numbers(100);

SELECT count() FROM t_tz_idx WHERE toString(tuple(x, toDateTime(0, 'Europe/Berlin'))) = '(99,\'1970-01-01 01:00:00\')';
SELECT count() FROM t_tz_idx WHERE toString(tuple(x, toDateTime(0, 'Europe/Berlin'))) = '(99,\'1970-01-01 01:00:00\')' SETTINGS use_skip_indexes = 0;

DROP TABLE t_lambda_pk;
DROP TABLE t_lambda_part;
DROP TABLE t_tz_pk;
DROP TABLE t_tz_idx;
