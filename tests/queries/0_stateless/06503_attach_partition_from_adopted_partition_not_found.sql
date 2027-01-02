-- Tags: no-shared-merge-tree
-- Tag no-shared-merge-tree: attaching a partition of a table with a different partition key is implemented
-- for `MergeTree` and `ReplicatedMergeTree` only.

-- `ATTACH PARTITION ... FROM` accepts a source table whose partition key is more granular: the partition of the
-- destination table is found from the minimum and maximum values of the columns of the partition key that every
-- data part stores, without reading the data. See `docs/reference/statements/alter/partition.mdx`, the section
-- "Tables with Different Partition Keys": the query is executed when every expression of the partition key of the
-- destination table is an expression of columns that have a single value in the partition of the source table, or a
-- column inside functions that are monotonic in the range of its values; "otherwise the query throws an exception,
-- even if all rows of the partition belong to one partition" of the destination table.

SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_const_key;
DROP TABLE IF EXISTS t_two_ranges;
DROP TABLE IF EXISTS t_null_key;

CREATE TABLE t_src (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY (intDiv(a, 1000), intDiv(b, 1000)) ORDER BY a;

-- Two parts of one partition, and the second one has the smaller minimum of both columns: the range of a column over
-- the partition is wider than the range of either part. The parts must not be merged into one before they are read.
SYSTEM STOP MERGES t_src;
INSERT INTO t_src VALUES (5, 5), (10, 10);
INSERT INTO t_src VALUES (1, 1), (3, 3);
SELECT _partition_id, count(), min(a), max(a), min(b), max(b) FROM t_src GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'A partition key that uses no columns';

-- A constant is refused as a partition key, but `materialize` hides it: the table has a single partition and no
-- columns in its partition key, so the ranges of the columns of the source table prove nothing about it.
CREATE TABLE t_const_key (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY materialize(1) ORDER BY a;
ALTER TABLE t_const_key ATTACH PARTITION (0, 0) FROM t_src; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_const_key;

SELECT 'Two expressions of columns with several values are proven together';

-- Both columns have several values in the partition of the source table, so both expressions of the partition key
-- have to be proven, and `intDiv` is monotonic in the range of each of them.
CREATE TABLE t_two_ranges (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY (intDiv(a, 100), intDiv(b, 100)) ORDER BY a;
ALTER TABLE t_two_ranges ATTACH PARTITION (0, 0) FROM t_src;
SELECT _partition_id, count(), min(a), max(a), min(b), max(b) FROM t_two_ranges GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM t_two_ranges WHERE intDiv(a, 100) = 0;
CHECK TABLE t_two_ranges;

SELECT 'A partition key that is NULL for the minimum of the columns';

-- The partition is looked for by the row with the minimum of every column, and `nullIf(1, 1)` is NULL there. NULL is
-- not equal to anything, so the condition `the partition key = its value` cannot prove anything about the other rows.
CREATE TABLE t_null_key (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY (nullIf(a, 1), intDiv(b, 100)) ORDER BY a
SETTINGS allow_nullable_key = 1;
ALTER TABLE t_null_key ATTACH PARTITION (0, 0) FROM t_src; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_null_key;

DROP TABLE t_src;
DROP TABLE t_const_key;
DROP TABLE t_two_ranges;
DROP TABLE t_null_key;
