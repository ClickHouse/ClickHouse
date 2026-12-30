-- The stored key folds `toTimeZone(toDateTime(0, 'UTC'), if(isNull(greatest(NULL, 1)), 'Europe/Berlin', 'UTC'))` to a `DateTime('UTC')`
-- constant, but with `least_greatest_legacy_null_behavior = 1` the query folds it to a `DateTime('Europe/Berlin')` constant.
-- Both constants hold the timestamp zero, and `IDataType::equals` ignores the time zone, but `toString` distinguishes them,
-- so the rewritten form of the key is another expression and must not be used for the analysis.

SET use_query_condition_cache = 0;
SET least_greatest_legacy_null_behavior = 0;

DROP TABLE IF EXISTS t_key_tz;
CREATE TABLE t_key_tz (x UInt64)
ENGINE = MergeTree
ORDER BY toString(addSeconds(toTimeZone(toDateTime(0, 'UTC'), if(isNull(greatest(NULL, 1)), 'Europe/Berlin', 'UTC')), x))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_key_tz SELECT number FROM numbers(10);

SELECT 'primary key, by name', count() FROM t_key_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 0;
SELECT 'primary key, by structure', count() FROM t_key_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 1;
SELECT 'primary key, without index', count() FROM t_key_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, use_primary_key = 0;

DROP TABLE t_key_tz;

DROP TABLE IF EXISTS t_idx_tz;
CREATE TABLE t_idx_tz
(
    x UInt64,
    INDEX i toString(addSeconds(toTimeZone(toDateTime(0, 'UTC'), if(isNull(greatest(NULL, 1)), 'Europe/Berlin', 'UTC')), x)) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_idx_tz SELECT number FROM numbers(10);

SELECT 'minmax, by name', count() FROM t_idx_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 0;
SELECT 'minmax, by structure', count() FROM t_idx_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 1;
SELECT 'minmax, without index', count() FROM t_idx_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, use_skip_indexes = 0;

DROP TABLE t_idx_tz;

DROP TABLE IF EXISTS t_part_tz;
CREATE TABLE t_part_tz (x UInt64)
ENGINE = MergeTree
PARTITION BY toString(addSeconds(toTimeZone(toDateTime(0, 'UTC'), if(isNull(greatest(NULL, 1)), 'Europe/Berlin', 'UTC')), x))
ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_part_tz SELECT number FROM numbers(10);

SELECT 'partition key, by name', count() FROM t_part_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 0, optimize_use_implicit_projections = 0;
SELECT 'partition key, by structure', count() FROM t_part_tz
WHERE toString(addSeconds(toDateTime(0, 'Europe/Berlin'), x)) = '1970-01-01 01:00:09'
SETTINGS least_greatest_legacy_null_behavior = 1, analyze_index_match_key_by_structure = 1, optimize_use_implicit_projections = 0;
DROP TABLE t_part_tz;
