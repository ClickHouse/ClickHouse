-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- The columns of a previous sorting key cannot be altered or updated while the table has data parts that are
-- sorted by that key, and can be after merges have rewritten these parts.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_columns;

CREATE TABLE t_modify_key_columns (a UInt64, b UInt64, c UInt64, d String)
ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_columns;

INSERT INTO t_modify_key_columns SELECT number % 10, number, number % 7, toString(number) FROM numbers(1000);

ALTER TABLE t_modify_key_columns MODIFY ORDER BY c;

INSERT INTO t_modify_key_columns SELECT number % 10, number + 1000, number % 7, toString(number) FROM numbers(1000);

SELECT '-- the columns of the previous sorting key that the first part has';
ALTER TABLE t_modify_key_columns DROP COLUMN a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_columns RENAME COLUMN b TO b2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_columns MODIFY COLUMN a UInt32; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_columns UPDATE a = 1 WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE t_modify_key_columns UPDATE c = 1 WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }

SELECT '-- the other columns';
SYSTEM START MERGES t_modify_key_columns;
ALTER TABLE t_modify_key_columns ADD COLUMN e UInt8 DEFAULT 3;
ALTER TABLE t_modify_key_columns MODIFY COLUMN d LowCardinality(String) SETTINGS mutations_sync = 2;
ALTER TABLE t_modify_key_columns UPDATE d = 'y' WHERE c = 3 SETTINGS mutations_sync = 2;
SELECT count(), sum(e), countIf(d = 'y'), sum(a), sum(b) FROM t_modify_key_columns;
SELECT count() FROM t_modify_key_columns WHERE a = 3 AND b < 1000;

SELECT '-- after the merge the previous sorting key is not needed';
OPTIMIZE TABLE t_modify_key_columns FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_columns' AND active ORDER BY name;
ALTER TABLE t_modify_key_columns UPDATE a = 100 WHERE b = 5 SETTINGS mutations_sync = 2;
SELECT a, b, c FROM t_modify_key_columns WHERE b = 5;
ALTER TABLE t_modify_key_columns DROP COLUMN a SETTINGS mutations_sync = 2;
SHOW CREATE TABLE t_modify_key_columns;
SELECT count(), sum(e), countIf(d = 'y'), sum(b) FROM t_modify_key_columns;
SELECT count(), sum(b) FROM t_modify_key_columns WHERE c = 3;

SELECT '-- the columns of the current sorting key';
ALTER TABLE t_modify_key_columns DROP COLUMN c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_columns UPDATE c = 1 WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }

SELECT '-- the table is loaded with an empty previous key';
DETACH TABLE t_modify_key_columns SYNC;
ATTACH TABLE t_modify_key_columns;
SELECT count(), sum(b) FROM t_modify_key_columns WHERE c = 3;

DROP TABLE t_modify_key_columns;

SELECT '-- a table can be created with previous keys, and partitions are moved only between tables with the same ones';
DROP TABLE IF EXISTS t_modify_key_src;
DROP TABLE IF EXISTS t_modify_key_dst;
DROP TABLE IF EXISTS t_modify_key_other;

CREATE TABLE t_modify_key_src (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
SYSTEM STOP MERGES t_modify_key_src;
INSERT INTO t_modify_key_src SELECT number, 1000 - number FROM numbers(1000);
ALTER TABLE t_modify_key_src MODIFY ORDER BY b;
INSERT INTO t_modify_key_src SELECT number + 1000, 2000 - number FROM numbers(1000);

CREATE TABLE t_modify_key_dst AS t_modify_key_src;
SYSTEM STOP MERGES t_modify_key_dst;
SHOW CREATE TABLE t_modify_key_dst;
CREATE TABLE t_modify_key_other (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY b SETTINGS merge_parts_with_previous_sorting_key = 0;

ALTER TABLE t_modify_key_other ATTACH PARTITION tuple() FROM t_modify_key_src; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_dst ATTACH PARTITION tuple() FROM t_modify_key_src;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_dst' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key_dst WHERE a = 5;
SELECT count(), sum(a) FROM t_modify_key_dst WHERE b = 1500;
SELECT b, a FROM t_modify_key_dst ORDER BY b LIMIT 3;

SELECT '-- a detached part keeps its version';
ALTER TABLE t_modify_key_dst DETACH PARTITION tuple();
ALTER TABLE t_modify_key_dst ATTACH PARTITION tuple();
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_dst' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key_dst WHERE a = 5;
SELECT b, a FROM t_modify_key_dst ORDER BY b LIMIT 3;

DROP TABLE t_modify_key_src;
DROP TABLE t_modify_key_dst;
DROP TABLE t_modify_key_other;
