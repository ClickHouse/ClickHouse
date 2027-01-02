-- The batched evaluation of a `minmax` index (`use_minmax_index_bulk_filtering`) reads the stored bytes of a `Bool`
-- column as they are. A byte other than 0 and 1 is seen as `true` by `b IN (true)`, so such a column must stay
-- on the per-granule path, which widens its bounds, or the granule is skipped.

SET use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;
SET use_minmax_index_bulk_filtering = 1, minmax_index_bulk_filtering_min_granules = 0;

DROP TABLE IF EXISTS t_bool_bulk;

CREATE TABLE t_bool_bulk (k UInt8, b Bool, t Tuple(Bool, UInt8), INDEX i_b b TYPE minmax GRANULARITY 1, INDEX i_t t TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1, auto_statistics_types = '';
INSERT INTO t_bool_bulk SELECT 1, toUInt8(2), (toUInt8(2), 0);
INSERT INTO t_bool_bulk VALUES (2, false, (false, 0)), (3, true, (true, 0));

SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE b IN (true) ORDER BY k);
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE b IN (true) ORDER BY k) SETTINGS use_skip_indexes = 0;
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE b ORDER BY k);
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE b ORDER BY k) SETTINGS use_skip_indexes = 0;
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE toUInt8(b) = 2 ORDER BY k);
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE toUInt8(b) = 2 ORDER BY k) SETTINGS use_skip_indexes = 0;
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE t = (true, 0) ORDER BY k);
SELECT groupArray(k) FROM (SELECT k FROM t_bool_bulk WHERE t = (true, 0) ORDER BY k) SETTINGS use_skip_indexes = 0;

DROP TABLE t_bool_bulk;
