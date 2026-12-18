-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A partition can be attached from another table if every version of the sorting key means the same keys in both tables.
-- The keys are compared, not the way they were written: a previous primary key that was not written explicitly
-- is the same as one that repeats the previous sorting key.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_from_implicit;
DROP TABLE IF EXISTS t_modify_key_from_explicit;
DROP TABLE IF EXISTS t_modify_key_from_other;

CREATE TABLE t_modify_key_from_implicit (p UInt8, a UInt64, b UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY (a, b)
SETTINGS index_granularity = 10, index_granularity_bytes = 0, merge_parts_with_previous_sorting_key = 0;

CREATE TABLE t_modify_key_from_explicit (p UInt8, a UInt64, b UInt64)
ENGINE = MergeTree PARTITION BY p PRIMARY KEY (a, b) ORDER BY (a, b)
SETTINGS index_granularity = 10, index_granularity_bytes = 0, merge_parts_with_previous_sorting_key = 0;

-- The same previous sorting key, but another previous primary key.
CREATE TABLE t_modify_key_from_other (p UInt8, a UInt64, b UInt64)
ENGINE = MergeTree PARTITION BY p PRIMARY KEY a ORDER BY (a, b)
SETTINGS index_granularity = 10, index_granularity_bytes = 0, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_from_implicit SELECT 1, number, 1000 - number FROM numbers(1000);
INSERT INTO t_modify_key_from_explicit SELECT 2, number, 1000 - number FROM numbers(1000);
INSERT INTO t_modify_key_from_other SELECT 3, number, 1000 - number FROM numbers(1000);

ALTER TABLE t_modify_key_from_implicit MODIFY PRIMARY KEY b, MODIFY ORDER BY (b, a);
ALTER TABLE t_modify_key_from_explicit MODIFY PRIMARY KEY b, MODIFY ORDER BY (b, a);
ALTER TABLE t_modify_key_from_other MODIFY PRIMARY KEY b, MODIFY ORDER BY (b, a);

SELECT '-- the previous keys are written differently';
SELECT name, extract(create_table_query, 'PREVIOUS (.*) SETTINGS') FROM system.tables
WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_from\\_%' ORDER BY name;

SELECT '-- the tables with the same previous keys exchange partitions in both directions';
ALTER TABLE t_modify_key_from_explicit ATTACH PARTITION 1 FROM t_modify_key_from_implicit;
ALTER TABLE t_modify_key_from_implicit ATTACH PARTITION 2 FROM t_modify_key_from_explicit;
ALTER TABLE t_modify_key_from_implicit REPLACE PARTITION 1 FROM t_modify_key_from_explicit;

SELECT table, partition, rows, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_from\\_%' AND active ORDER BY table, partition;

SELECT count(), sum(a), sum(b) FROM t_modify_key_from_implicit;
SELECT count(), sum(a), sum(b) FROM t_modify_key_from_explicit;

SELECT '-- the primary index of an attached part is used with the previous primary key';
SELECT p, a, b FROM t_modify_key_from_explicit WHERE a = 500 ORDER BY p SETTINGS max_rows_to_read = 100;
SELECT p, a, b FROM t_modify_key_from_implicit WHERE a = 500 ORDER BY p SETTINGS max_rows_to_read = 100;

SELECT '-- a table with another previous primary key is refused';
ALTER TABLE t_modify_key_from_other ATTACH PARTITION 1 FROM t_modify_key_from_implicit; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_from_implicit ATTACH PARTITION 3 FROM t_modify_key_from_other; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_from_implicit REPLACE PARTITION 1 FROM t_modify_key_from_other; -- { serverError BAD_ARGUMENTS }

SELECT '-- the attached parts are rewritten with the current keys by a merge';
OPTIMIZE TABLE t_modify_key_from_explicit FINAL;
SELECT partition, rows, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_from_explicit' AND active ORDER BY partition;
SELECT count(), sum(a), sum(b) FROM t_modify_key_from_explicit;
SELECT p, a, b FROM t_modify_key_from_explicit WHERE b = 500 ORDER BY p SETTINGS max_rows_to_read = 100;

DROP TABLE t_modify_key_from_implicit;
DROP TABLE t_modify_key_from_explicit;
DROP TABLE t_modify_key_from_other;
