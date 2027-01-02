-- a single tuple column must get the same date checks as a multi-column partition key.
CREATE TABLE t_tuple (p Tuple(d Date, k UInt8), x UInt8)
ENGINE = MergeTree PARTITION BY p ORDER BY x;
INSERT INTO t_tuple VALUES (('2024-02-29', 1), 1), (('2024-03-01', 1), 2);

ALTER TABLE t_tuple DROP PARTITION tuple(('2024-02-30', 1)); -- { serverError INVALID_PARTITION_VALUE }
SELECT x FROM t_tuple ORDER BY x;
ALTER TABLE t_tuple DROP PARTITION tuple(('2024-02-29', 1));
SELECT x FROM t_tuple ORDER BY x;

-- an explicit conversion still uses its evaluated result.
ALTER TABLE t_tuple DROP PARTITION tuple((toDate('2024-02-30'), 1));
SELECT count() FROM t_tuple;
DROP TABLE t_tuple;

CREATE TABLE t_nested (p Tuple(days Array(Date32), times Map(Date, DateTime64(3, 'UTC'))), x UInt8)
ENGINE = MergeTree PARTITION BY p ORDER BY x;
INSERT INTO t_nested VALUES ((['2024-03-01'], map('2024-03-01', '2024-03-01 00:00:00.500')), 1);

ALTER TABLE t_nested DROP PARTITION tuple((['2024-02-30'], map('2024-03-01', '2024-03-01 00:00:00.500'))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_nested DROP PARTITION tuple((['2024-03-01'], map('2024-02-30', '2024-03-01 00:00:00.500'))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_nested DROP PARTITION tuple((['2024-03-01'], map('2024-03-01', '2024-03-01 00:00:00.5009'))); -- { serverError INVALID_PARTITION_VALUE }
SELECT count() FROM t_nested;
ALTER TABLE t_nested DROP PARTITION tuple((['2024-03-01'], map('2024-03-01', '2024-03-01 00:00:00.500')));
SELECT count() FROM t_nested;
DROP TABLE t_nested;
