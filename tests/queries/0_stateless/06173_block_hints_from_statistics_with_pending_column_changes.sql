-- The bounds of the column values from the statistics of a data part (see `use_statistics_for_block_hints`) describe
-- the columns as they are stored in the part. While a change of the table is pending for the part, a name can read
-- something else than the part stores under it, and the bounds must not be used: the aggregation trusts them.
-- The reference is made without the setting.

SET max_threads = 1;
SET use_statistics_for_block_hints = 1;

-- A column is dropped and added again with the same name and type. The name reads the default of the new column,
-- and the part still has the old column with its statistics.
DROP TABLE IF EXISTS t_hints_readded;
CREATE TABLE t_hints_readded (a UInt64, b UInt64 STATISTICS(basic))
ENGINE = MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_hints_readded;
INSERT INTO t_hints_readded SELECT number, 1000 + number % 256 FROM numbers(10000);

SELECT 1, count(), sum(b), sum(s) FROM (SELECT b, sum(a) AS s FROM t_hints_readded GROUP BY b);

ALTER TABLE t_hints_readded DROP COLUMN b SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_hints_readded ADD COLUMN b UInt64 DEFAULT 7 STATISTICS(basic);

SELECT 2, b, sum(a) FROM t_hints_readded GROUP BY b ORDER BY b;
SELECT 3, b, a % 2 AS p, count() FROM t_hints_readded GROUP BY b, p ORDER BY b, p;

DROP TABLE t_hints_readded;

-- A column is cleared. The name reads the default of its type, and the part still has the values with their statistics.
DROP TABLE IF EXISTS t_hints_cleared;
CREATE TABLE t_hints_cleared (a UInt64, b UInt64 STATISTICS(basic))
ENGINE = MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_hints_cleared;
INSERT INTO t_hints_cleared SELECT number, 1000 + number % 256 FROM numbers(10000);

ALTER TABLE t_hints_cleared CLEAR COLUMN b SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 4, b, sum(a) FROM t_hints_cleared GROUP BY b ORDER BY b;
SELECT 5, b, a % 2 AS p, count() FROM t_hints_cleared GROUP BY b, p ORDER BY b, p;

DROP TABLE t_hints_cleared;

-- The type of a column is changed, and the values are converted when the part is read.
DROP TABLE IF EXISTS t_hints_modified;
CREATE TABLE t_hints_modified (a UInt64, b Int16 STATISTICS(basic))
ENGINE = MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_hints_modified;
INSERT INTO t_hints_modified SELECT number, toInt16(number % 300) - 150 FROM numbers(10000);

ALTER TABLE t_hints_modified MODIFY COLUMN b UInt16 SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 6, count(), sum(b), sum(s) FROM (SELECT b, sum(a) AS s FROM t_hints_modified GROUP BY b);

DROP TABLE t_hints_modified;
