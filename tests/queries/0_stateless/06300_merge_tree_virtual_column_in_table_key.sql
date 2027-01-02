-- A virtual column is not in an inserted block, so a key of the table that uses one is rejected at CREATE.

DROP TABLE IF EXISTS t_virtual_key;

CREATE TABLE t_virtual_key (x UInt64) ENGINE = MergeTree ORDER BY _part_offset; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_virtual_key (x UInt64) ENGINE = MergeTree ORDER BY (x, _part_offset + 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_virtual_key (x UInt64) ENGINE = MergeTree PRIMARY KEY _part_offset; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_virtual_key (x UInt64) ENGINE = MergeTree ORDER BY x PARTITION BY _part; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_virtual_key (x UInt64) ENGINE = MergeTree ORDER BY (x, _block_number) SETTINGS enable_block_number_column = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_virtual_key (x UInt64) ENGINE = ReplacingMergeTree ORDER BY _partition_id; -- { serverError BAD_ARGUMENTS }

SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE t_virtual_key (d Date, x UInt64) ENGINE = MergeTree(d, (x, _part_offset), 8192); -- { serverError BAD_ARGUMENTS }

-- A stored column with the name of a virtual column is still allowed.
SET allow_reserved_column_names = 1;
CREATE TABLE t_virtual_key (x UInt64, _part_offset UInt64) ENGINE = MergeTree ORDER BY _part_offset;
INSERT INTO t_virtual_key VALUES (1, 2);
SELECT count() FROM t_virtual_key;

DROP TABLE t_virtual_key;
