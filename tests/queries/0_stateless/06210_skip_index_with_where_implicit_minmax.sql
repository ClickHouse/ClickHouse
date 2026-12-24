-- A partial `minmax` index does not replace the implicit `minmax` index of its column,
-- also after the table definition is loaded again.

SET allow_experimental_partial_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS t_partial_implicit_minmax;

CREATE TABLE t_partial_implicit_minmax (x UInt64, p UInt8)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, index_granularity = 1;

INSERT INTO t_partial_implicit_minmax SELECT number, number % 2 FROM numbers(10);
ALTER TABLE t_partial_implicit_minmax ADD INDEX i x TYPE minmax WHERE p = 1;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_partial_implicit_minmax' ORDER BY name;
SELECT x FROM t_partial_implicit_minmax WHERE x = 5 SETTINGS max_rows_to_read = 1;

DETACH TABLE t_partial_implicit_minmax;
ATTACH TABLE t_partial_implicit_minmax;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_partial_implicit_minmax' ORDER BY name;
SELECT x FROM t_partial_implicit_minmax WHERE x = 5 SETTINGS max_rows_to_read = 1;

DROP TABLE t_partial_implicit_minmax;
