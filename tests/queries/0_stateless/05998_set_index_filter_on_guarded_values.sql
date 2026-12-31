-- https://github.com/ClickHouse/ClickHouse/issues/124654
-- A `set` index must not fail the query on values that the filter's own guard excludes.

DROP TABLE IF EXISTS t_u;
DROP TABLE IF EXISTS t_n;
DROP TABLE IF EXISTS t_s;

-- Every index granule mixes the excluded value with the others.
CREATE TABLE t_u (k UInt64, a UInt32, b UInt32, INDEX ia a TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, index_granularity_bytes = 0;
INSERT INTO t_u SELECT number, number % 4, number % 4 FROM numbers(800);

CREATE TABLE t_n (k UInt64, a Nullable(UInt32), INDEX ia a TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, index_granularity_bytes = 0;
INSERT INTO t_n SELECT number, if(number % 8 = 7, NULL, number % 4) FROM numbers(800);

CREATE TABLE t_s (k UInt64, s String, ls LowCardinality(String), INDEX is s TYPE set(0) GRANULARITY 1, INDEX ils ls TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, index_granularity_bytes = 0;
INSERT INTO t_s SELECT number, if(number % 4 = 0, '', toString(number % 4)), if(number % 4 = 0, '', toString(number % 4)) FROM numbers(800);

SELECT count() FROM t_u WHERE a != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_u WHERE a != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

-- The guard is on a column the index does not cover.
SELECT count() FROM t_u WHERE b != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_u WHERE b != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_u WHERE a = 0 OR intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_u WHERE a = 0 OR intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_u WHERE if(a = 0, 0, intDiv(1, a)) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_u WHERE if(a = 0, 0, intDiv(1, a)) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_n WHERE a != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_n WHERE a != 0 AND intDiv(1, a) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_s WHERE match(s, '^[0-9]+$') AND toUInt32(s) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_s WHERE match(s, '^[0-9]+$') AND toUInt32(s) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_s WHERE ls != '' AND toUInt32(ls) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_s WHERE ls != '' AND toUInt32(ls) = 1 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1;

-- An error that the query must not ignore still fails it.
SELECT count() FROM t_u WHERE a != 0 AND throwIf(a = 0, 'evaluated by the index only', toInt32(159)) = 0
SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, allow_custom_error_code_in_throwif = 1; -- { serverError TIMEOUT_EXCEEDED }
SELECT count() FROM t_u WHERE a != 0 AND throwIf(a = 0, 'evaluated by the index only', toInt32(159)) = 0
SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, allow_custom_error_code_in_throwif = 1; -- { serverError TIMEOUT_EXCEEDED }

DROP TABLE t_u;
DROP TABLE t_n;
DROP TABLE t_s;
