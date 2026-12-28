-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- A partial index whose `WHERE` reads only a persistent virtual column (`_block_number` / `_block_offset`)
-- must be added and materialized on parts that already exist: the analysis of the indexed expression
-- and of the condition has to see those virtual columns, not only the physical ones.

SET allow_experimental_partial_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0;

SELECT 'WHERE _block_number = 0';
DROP TABLE IF EXISTS t_block_number;
CREATE TABLE t_block_number (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_block_number VALUES (1, 1), (2, 2);
ALTER TABLE t_block_number ADD INDEX i x TYPE minmax WHERE _block_number = 0;
ALTER TABLE t_block_number MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM t_block_number WHERE x = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_block_number WHERE x = 1 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;
SELECT name, type FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_block_number' ORDER BY name;

SELECT 'WHERE _block_offset = 0';
DROP TABLE IF EXISTS t_block_offset;
CREATE TABLE t_block_offset (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_offset_column = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_block_offset VALUES (1, 1), (2, 2);
ALTER TABLE t_block_offset ADD INDEX i x TYPE minmax WHERE _block_offset = 0;
ALTER TABLE t_block_offset MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM t_block_offset WHERE _block_offset = 0 AND x = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_block_offset WHERE _block_offset = 0 AND x = 1 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, force_data_skipping_indices = 'i';
SELECT count() FROM t_block_offset WHERE _block_offset = 0 AND x = 999 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, force_data_skipping_indices = 'i';

SELECT 'Inline CREATE TABLE';
DROP TABLE IF EXISTS t_inline;
CREATE TABLE t_inline (id UInt64, x UInt64, INDEX i x TYPE minmax WHERE _block_number = 0)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, min_bytes_for_wide_part = 0;
SELECT name, type FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_inline' ORDER BY name;

DROP TABLE t_block_number;
DROP TABLE t_block_offset;
DROP TABLE t_inline;
