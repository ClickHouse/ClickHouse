-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- CLEAR COLUMN of a block column read by a partial index WHERE must invalidate that index,
-- so a later mutation cannot reuse stale granule information: the index-disabled and the
-- index-enabled read of the same query must return the same count.

SET allow_experimental_partial_skip_indexes = 1;
SET mutations_sync = 2;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_clear_block_offset;
CREATE TABLE t_clear_block_offset (id UInt64, x UInt64) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0, index_granularity = 1;
INSERT INTO t_clear_block_offset VALUES (2, 2), (4, 4);
INSERT INTO t_clear_block_offset VALUES (1, 1), (3, 3);
OPTIMIZE TABLE t_clear_block_offset FINAL;
ALTER TABLE t_clear_block_offset ADD INDEX i id TYPE minmax GRANULARITY 1 WHERE _block_offset = 1;
ALTER TABLE t_clear_block_offset MATERIALIZE INDEX i;
ALTER TABLE t_clear_block_offset CLEAR COLUMN _block_offset;
ALTER TABLE t_clear_block_offset UPDATE x = x + 1 WHERE 1;
SELECT count() FROM t_clear_block_offset WHERE _block_offset = 1 AND id = 2 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_clear_block_offset WHERE _block_offset = 1 AND id = 2 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
DROP TABLE t_clear_block_offset;