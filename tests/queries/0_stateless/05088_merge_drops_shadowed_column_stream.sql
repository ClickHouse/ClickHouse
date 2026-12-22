-- A column that no source part holds and that has no default expression is dropped from the merged
-- part. Its files were looked up through the part's serialization of that name, which - once the
-- column itself is gone from the part - is the serialization of a same-named subcolumn of another
-- column (`a.size0` of an `Array` column `a`). The removal then deleted that other column's stream:
-- the array lost its offsets file and every read of the table failed with a logical error. (What that
-- dropped column itself reads is a separate matter, see issue #114588.)

DROP TABLE IF EXISTS t_merge_drops_offsets;
CREATE TABLE t_merge_drops_offsets (a Array(UInt64), `a.size0` UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, skip_empty_columns_on_insert = 1;
INSERT INTO t_merge_drops_offsets (a) VALUES ([10, 20, 30]), ([40]);
OPTIMIZE TABLE t_merge_drops_offsets FINAL;

SELECT 'the array survives the merge';
SELECT a FROM t_merge_drops_offsets ORDER BY a;
SELECT sum(length(a)) FROM t_merge_drops_offsets;

-- The same for a `Nested` column, whose offsets are shared by its elements.
DROP TABLE IF EXISTS t_merge_drops_nested_offsets;
CREATE TABLE t_merge_drops_nested_offsets (n Nested(x UInt64, y UInt64), `n.size0` UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, skip_empty_columns_on_insert = 1;
INSERT INTO t_merge_drops_nested_offsets (n.x, n.y) VALUES ([1, 2], [3, 4]);
OPTIMIZE TABLE t_merge_drops_nested_offsets FINAL;

SELECT 'the nested column survives the merge';
SELECT n.x, n.y FROM t_merge_drops_nested_offsets;
-- `length` is rewritten into the sizes subcolumn `n.x.size0`, which is read from the shared sizes of the `Nested` column.
-- They are named `n.size0`, like the column, whose values must not be read in their place.
SELECT length(n.x), length(n.y), empty(n.x), notEmpty(n.y) FROM t_merge_drops_nested_offsets SETTINGS optimize_functions_to_subcolumns = 1;
SELECT length(n.x), length(n.y), empty(n.x), notEmpty(n.y) FROM t_merge_drops_nested_offsets SETTINGS optimize_functions_to_subcolumns = 0;
SELECT n.x.size0, n.y.size0, `n.size0` FROM t_merge_drops_nested_offsets;
SELECT n.x, n.x.size0, `n.size0` FROM t_merge_drops_nested_offsets WHERE n.y.size0 = 2;

-- The same before a merge, and with a part that holds values of the column.
DROP TABLE IF EXISTS t_nested_sizes_and_column;
CREATE TABLE t_nested_sizes_and_column (n Nested(x UInt64, y UInt64), `n.size0` UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, skip_empty_columns_on_insert = 1;
INSERT INTO t_nested_sizes_and_column (n.x, n.y) VALUES ([1, 2], [3, 4]);
INSERT INTO t_nested_sizes_and_column (n.x, n.y, `n.size0`) VALUES ([5, 6, 7], [8, 9, 10], 42), ([], [], 43);

SELECT 'the sizes of the nested column and the column of their name';
SELECT length(n.x), length(n.y), empty(n.x), `n.size0` FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS optimize_functions_to_subcolumns = 1;
SELECT length(n.x), length(n.y), empty(n.x), `n.size0` FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS optimize_functions_to_subcolumns = 0;
SELECT n.x.size0, `n.size0` FROM t_nested_sizes_and_column PREWHERE n.y.size0 > 0 ORDER BY ALL;
SELECT count() FROM t_nested_sizes_and_column WHERE notEmpty(n.x);
OPTIMIZE TABLE t_nested_sizes_and_column FINAL;
SELECT length(n.x), length(n.y), empty(n.x), `n.size0` FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS optimize_functions_to_subcolumns = 1;
SELECT n.x.size0, `n.size0` FROM t_nested_sizes_and_column PREWHERE n.y.size0 > 0 ORDER BY ALL;


-- The sizes are shared by the arrays of the `Nested` column, so they are read from their stream once for all
-- the columns of a query: a second read would continue from where the first one stopped. A read with a prefetch does
-- not seek to the mark, and neither does a read that continues over the granules.
SELECT 'the sizes are read once';
SELECT n.x.size0, n.y.size0, `n.size0` FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS local_filesystem_read_prefetch = 1;
SELECT n.y, n.x.size0, `n.size0` FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS local_filesystem_read_prefetch = 1;
SELECT n.x.size0, n.y, n.x, n.y.size0 FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS local_filesystem_read_prefetch = 1;
SELECT n.x.size0, n.y, n.x, n.y.size0 FROM t_nested_sizes_and_column ORDER BY ALL SETTINGS local_filesystem_read_prefetch = 0;

DROP TABLE IF EXISTS t_nested_sizes_many_granules;
CREATE TABLE t_nested_sizes_many_granules (n Nested(x UInt64, y UInt64), `n.size0` UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, skip_empty_columns_on_insert = 1, index_granularity = 3;
INSERT INTO t_nested_sizes_many_granules (n.x, n.y) SELECT range(number % 5), range(number % 5) FROM numbers(100);

SELECT sum(n.x.size0), sum(n.y.size0), sum(length(n.y)), sum(arraySum(n.y)), sum(`n.size0`) FROM t_nested_sizes_many_granules
SETTINGS max_block_size = 7, local_filesystem_read_prefetch = 0;
SELECT sum(n.x.size0), sum(n.y.size0), sum(length(n.y)), sum(arraySum(n.y)), sum(`n.size0`) FROM t_nested_sizes_many_granules
SETTINGS max_block_size = 7, local_filesystem_read_prefetch = 1;

DROP TABLE t_nested_sizes_many_granules;
DROP TABLE t_nested_sizes_and_column;

DROP TABLE t_merge_drops_nested_offsets;
DROP TABLE t_merge_drops_offsets;
