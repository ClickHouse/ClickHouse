-- The stored key folds `toDateTime(0)` to a `DateTime` constant with the implicit time zone `UTC` (from `session_timezone`),
-- but a query with another `session_timezone` folds it to a `DateTime` constant with the implicit time zone `Europe/Berlin`.
-- Both constants hold the timestamp zero, and the names of both types are `DateTime`, but `toString` distinguishes them,
-- so the rewritten form of the key is another expression and must not be used for the analysis.

SET use_query_condition_cache = 0;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz (x UInt64)
ENGINE = MergeTree
ORDER BY toString(addSeconds(toDateTime(0), x))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime, primary key, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0;
SELECT 'toDateTime, primary key, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1;
SELECT 'toDateTime, primary key, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', use_primary_key = 0;

DROP TABLE t_tz;

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz
(
    x UInt64,
    INDEX i toString(addSeconds(toDateTime(0), x)) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime, minmax, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0;
SELECT 'toDateTime, minmax, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1;
SELECT 'toDateTime, minmax, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', use_skip_indexes = 0;

DROP TABLE t_tz;

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz (x UInt64)
ENGINE = MergeTree
PARTITION BY toString(addSeconds(toDateTime(0), x))
ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime, partition key, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0, optimize_use_implicit_projections = 0;
SELECT 'toDateTime, partition key, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1, optimize_use_implicit_projections = 0;
SELECT 'toDateTime, partition key, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime(0), x)) = '1970-01-01 01:00:09'
SETTINGS session_timezone = 'Europe/Berlin', optimize_use_implicit_projections = 0, use_partition_pruning = 0;

DROP TABLE t_tz;

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz (x UInt64)
ENGINE = MergeTree
ORDER BY toString(addSeconds(toDateTime64(0, 3), x))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime64, primary key, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0;
SELECT 'toDateTime64, primary key, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1;
SELECT 'toDateTime64, primary key, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', use_primary_key = 0;

DROP TABLE t_tz;

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz
(
    x UInt64,
    INDEX i toString(addSeconds(toDateTime64(0, 3), x)) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime64, minmax, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0;
SELECT 'toDateTime64, minmax, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1;
SELECT 'toDateTime64, minmax, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', use_skip_indexes = 0;

DROP TABLE t_tz;

DROP TABLE IF EXISTS t_tz;
CREATE TABLE t_tz (x UInt64)
ENGINE = MergeTree
PARTITION BY toString(addSeconds(toDateTime64(0, 3), x))
ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_tz SELECT number FROM numbers(10);

SELECT 'toDateTime64, partition key, by name', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 0, optimize_use_implicit_projections = 0;
SELECT 'toDateTime64, partition key, by structure', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', analyze_index_match_key_by_structure = 1, optimize_use_implicit_projections = 0;
SELECT 'toDateTime64, partition key, without index', count() FROM t_tz
WHERE toString(addSeconds(toDateTime64(0, 3), x)) = '1970-01-01 01:00:09.000'
SETTINGS session_timezone = 'Europe/Berlin', optimize_use_implicit_projections = 0, use_partition_pruning = 0;

DROP TABLE t_tz;
