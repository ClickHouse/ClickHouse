-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- MATERIALIZE INDEX must analyze persistent virtual source columns from both the indexed
-- expression and its WHERE condition. Result names such as plus(_block_number, 1) are not
-- source columns; _block_number itself must be added to the analysis set.

SET allow_experimental_partial_skip_indexes = 1;

SELECT 'virtual expression materialization';
DROP TABLE IF EXISTS t_virtual_expression;
CREATE TABLE t_virtual_expression (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1;
INSERT INTO t_virtual_expression VALUES (1, 1);
ALTER TABLE t_virtual_expression ADD INDEX i _block_number + 1 TYPE minmax WHERE x > 0;
ALTER TABLE t_virtual_expression MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM system.mutations
WHERE database = currentDatabase() AND table = 't_virtual_expression' AND NOT is_done;
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_virtual_expression' AND name = 'i';
SELECT count() FROM t_virtual_expression;

SELECT 'offset expression materialization';
DROP TABLE IF EXISTS t_virtual_offset_expression;
CREATE TABLE t_virtual_offset_expression (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS enable_block_offset_column = 1;
INSERT INTO t_virtual_offset_expression VALUES (1, 1);
ALTER TABLE t_virtual_offset_expression ADD INDEX i _block_offset + 1 TYPE minmax WHERE x > 0;
ALTER TABLE t_virtual_offset_expression MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM system.mutations
WHERE database = currentDatabase() AND table = 't_virtual_offset_expression' AND NOT is_done;
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_virtual_offset_expression' AND name = 'i';
SELECT count() FROM t_virtual_offset_expression;

DROP TABLE t_virtual_expression;
DROP TABLE t_virtual_offset_expression;
