-- Merges and mutations read consecutive granules of a part in blocks of up to `merge_max_block_size` rows
-- and `merge_max_block_size_bytes`, not one granule at a time. `blockSize()` in a column default, which the merge
-- computes for the parts that miss the column, and in an `UPDATE` shows the size of the blocks they read.

-- The expected block sizes depend on the order of the rows in the part
SET force_primary_key_reverse_order = 0;
SET mutations_sync = 2;
SET allow_nondeterministic_mutations = 1;

DROP TABLE IF EXISTS t_read_block_horizontal;
DROP TABLE IF EXISTS t_read_block_bytes;
DROP TABLE IF EXISTS t_read_block_wide_rows;
DROP TABLE IF EXISTS t_read_block_vertical;
DROP TABLE IF EXISTS t_read_block_projection;

CREATE TABLE t_read_block_horizontal (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    merge_max_block_size = 1000, merge_max_block_size_bytes = '10Mi', vertical_merge_algorithm_min_rows_to_activate = 1000000000,
    enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_read_block_horizontal SELECT number, toString(number) FROM numbers(10050) SETTINGS max_block_size = 100000;

ALTER TABLE t_read_block_horizontal ADD COLUMN merge_block UInt64 DEFAULT blockSize();
OPTIMIZE TABLE t_read_block_horizontal FINAL;
SELECT 'merge', merge_block, count() FROM t_read_block_horizontal GROUP BY merge_block ORDER BY merge_block;

ALTER TABLE t_read_block_horizontal ADD COLUMN mutation_block UInt64 DEFAULT 0;
ALTER TABLE t_read_block_horizontal UPDATE mutation_block = blockSize() WHERE 1;
SELECT 'mutation', mutation_block, count() FROM t_read_block_horizontal GROUP BY mutation_block ORDER BY mutation_block;

DELETE FROM t_read_block_horizontal WHERE id % 7 = 0;
ALTER TABLE t_read_block_horizontal UPDATE mutation_block = blockSize() WHERE 1;
SELECT 'mutation after delete', mutation_block, count() FROM t_read_block_horizontal GROUP BY mutation_block ORDER BY mutation_block;

UPDATE t_read_block_horizontal SET s = 'updated' WHERE id BETWEEN 1050 AND 1550 OR id BETWEEN 5025 AND 5275;
OPTIMIZE TABLE t_read_block_horizontal FINAL;
SELECT 'merge after delete and update', (SELECT count(), sum(cityHash64(id, s)) FROM t_read_block_horizontal)
    = (SELECT count(), sum(cityHash64(number, if(number BETWEEN 1050 AND 1550 OR number BETWEEN 5025 AND 5275, 'updated', toString(number))))
       FROM numbers(10050) WHERE number % 7 != 0);

-- A block stays within `merge_max_block_size_bytes`, estimated from the sizes of the columns.
CREATE TABLE t_read_block_bytes (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    merge_max_block_size = 8192, merge_max_block_size_bytes = 100000, vertical_merge_algorithm_min_rows_to_activate = 1000000000;

INSERT INTO t_read_block_bytes SELECT number, repeat('a', 1000) FROM numbers(2000);
ALTER TABLE t_read_block_bytes ADD COLUMN merge_block UInt64 DEFAULT blockSize();
OPTIMIZE TABLE t_read_block_bytes FINAL;
SELECT 'merge with bytes limit', min(merge_block) > 10, max(merge_block) <= 100, count() FROM t_read_block_bytes;

-- A granule limited by `index_granularity_bytes` is not read together with others. Otherwise a block with narrow and wide rows
-- would give granules of wide rows that exceed `index_granularity_bytes`.
CREATE TABLE t_read_block_wide_rows (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = 10000, min_bytes_for_wide_part = 0,
    merge_max_block_size = 8192, merge_max_block_size_bytes = '10Mi', vertical_merge_algorithm_min_rows_to_activate = 1000000000;

INSERT INTO t_read_block_wide_rows SELECT number, repeat('a', 1000) FROM numbers(2000);
ALTER TABLE t_read_block_wide_rows ADD COLUMN merge_block UInt64 DEFAULT blockSize();
OPTIMIZE TABLE t_read_block_wide_rows FINAL;
SELECT 'merge with wide rows', max(merge_block) <= 10, count() FROM t_read_block_wide_rows;

-- In a vertical merge with adaptive granularity every block of the merged key columns becomes a granule,
-- so the key columns are still read one granule at a time and the merged part keeps the granularity.
CREATE TABLE t_read_block_vertical (id UInt64, s String, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0,
    merge_max_block_size = 1000, merge_max_block_size_bytes = '10Mi', enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0;

INSERT INTO t_read_block_vertical SELECT number * 2, toString(number * 2), number * 2 FROM numbers(5000);
INSERT INTO t_read_block_vertical SELECT number * 2 + 1, toString(number * 2 + 1), number * 2 + 1 FROM numbers(5000);
DELETE FROM t_read_block_vertical WHERE id % 7 = 0;

ALTER TABLE t_read_block_vertical ADD COLUMN merge_block UInt64 DEFAULT blockSize();
OPTIMIZE TABLE t_read_block_vertical FINAL;
SELECT 'vertical merge', max(merge_block) > 100, max(merge_block) <= 1000, count() FROM t_read_block_vertical;
SELECT 'vertical merge data', (SELECT count(), sum(cityHash64(id, s, v)) FROM t_read_block_vertical)
    = (SELECT count(), sum(cityHash64(number, toString(number), number)) FROM numbers(10000) WHERE number % 7 != 0);
SELECT 'vertical merge granules', max(rows_in_granule) <= 100 FROM mergeTreeIndex(currentDatabase(), t_read_block_vertical);

-- `_parent_part_offset` of the merged projection parts points to the rows of the merged part.
CREATE TABLE t_read_block_projection (id UInt64, s String, PROJECTION p (SELECT id, s, _part_offset ORDER BY s))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    merge_max_block_size = 1000, merge_max_block_size_bytes = '10Mi', lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_read_block_projection SELECT number * 2, toString(number % 100) FROM numbers(5000);
INSERT INTO t_read_block_projection SELECT number * 2 + 1, toString(number % 100) FROM numbers(5000);
DELETE FROM t_read_block_projection WHERE id % 7 = 0;
OPTIMIZE TABLE t_read_block_projection FINAL;
SELECT 'projection', sum(l._part_offset = r._parent_part_offset), count()
FROM t_read_block_projection AS l JOIN mergeTreeProjection(currentDatabase(), t_read_block_projection, p) AS r USING (id);

DROP TABLE t_read_block_horizontal;
DROP TABLE t_read_block_bytes;
DROP TABLE t_read_block_wide_rows;
DROP TABLE t_read_block_vertical;
DROP TABLE t_read_block_projection;
