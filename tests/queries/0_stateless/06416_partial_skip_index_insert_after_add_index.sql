-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- An INSERT after ADD INDEX whose WHERE reads a block column must succeed: the index cannot be
-- built at insert time (the block columns are not yet assigned), so it is skipped at insert and
-- built later by merges. Covers both _block_number and _block_offset predicates, and inserts
-- both before and after the index is added.

SET allow_experimental_partial_skip_indexes = 1;

SELECT 'WHERE _block_number';
DROP TABLE IF EXISTS t_insert_block_number;
CREATE TABLE t_insert_block_number (id UInt64, x UInt64) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1;
INSERT INTO t_insert_block_number VALUES (1, 1);
ALTER TABLE t_insert_block_number ADD INDEX i x TYPE minmax WHERE _block_number = 0;
INSERT INTO t_insert_block_number VALUES (2, 2);
INSERT INTO t_insert_block_number VALUES (3, 3), (4, 4);
SELECT count() FROM t_insert_block_number;
SELECT count() FROM t_insert_block_number WHERE x = 2 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_insert_block_number WHERE x = 2 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;

SELECT 'WHERE _block_offset';
DROP TABLE IF EXISTS t_insert_block_offset;
CREATE TABLE t_insert_block_offset (id UInt64, x UInt64) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_offset_column = 1;
INSERT INTO t_insert_block_offset VALUES (1, 1);
ALTER TABLE t_insert_block_offset ADD INDEX i x TYPE minmax WHERE _block_offset = 0;
INSERT INTO t_insert_block_offset VALUES (2, 2);
INSERT INTO t_insert_block_offset VALUES (3, 3), (4, 4);
SELECT count() FROM t_insert_block_offset;
SELECT count() FROM t_insert_block_offset WHERE x = 2 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_insert_block_offset WHERE x = 2 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;

DROP TABLE t_insert_block_number;
DROP TABLE t_insert_block_offset;