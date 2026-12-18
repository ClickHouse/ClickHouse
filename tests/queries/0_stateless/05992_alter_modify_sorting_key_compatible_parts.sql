-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- The data parts written before a change of the keys keep the version of the keys they were written with.
-- What can be done with such a part depends on its keys, not on the mere fact that its version is not the current one:
-- after a change of the primary key alone, its rows are still sorted by the sorting key of the table.

SET allow_experimental_modify_sorting_key = 1;
SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_modify_key_ttl_pk;
DROP TABLE IF EXISTS t_modify_key_ttl_direct;
DROP TABLE IF EXISTS t_modify_key_lwu;
DROP TABLE IF EXISTS t_modify_key_noop_1;
DROP TABLE IF EXISTS t_modify_key_noop_2;
DROP TABLE IF EXISTS t_modify_key_noop_3;

SELECT '-- a TTL with GROUP BY is applied by a mutation to a part whose sorting key starts with the key of the GROUP BY';
CREATE TABLE t_modify_key_ttl_pk (a UInt64, v UInt64, d DateTime)
ENGINE = MergeTree ORDER BY (a, v) SETTINGS merge_parts_with_previous_sorting_key = 0;
-- The same table created with the final keys.
CREATE TABLE t_modify_key_ttl_direct (a UInt64, v UInt64, d DateTime)
ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, v);

INSERT INTO t_modify_key_ttl_pk VALUES (1, 10, '2000-01-01 00:00:00'), (1, 20, '2000-01-01 00:00:00'), (2, 30, '2000-01-01 00:00:00');
INSERT INTO t_modify_key_ttl_direct VALUES (1, 10, '2000-01-01 00:00:00'), (1, 20, '2000-01-01 00:00:00'), (2, 30, '2000-01-01 00:00:00');

ALTER TABLE t_modify_key_ttl_pk MODIFY PRIMARY KEY a;
SYSTEM STOP TTL MERGES t_modify_key_ttl_pk;
SYSTEM STOP TTL MERGES t_modify_key_ttl_direct;
ALTER TABLE t_modify_key_ttl_pk MODIFY TTL d GROUP BY a SET v = sum(v) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_modify_key_ttl_direct MODIFY TTL d GROUP BY a SET v = sum(v) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_modify_key_ttl_pk MATERIALIZE TTL SETTINGS mutations_sync = 2;
ALTER TABLE t_modify_key_ttl_direct MATERIALIZE TTL SETTINGS mutations_sync = 2;

SELECT a, v FROM t_modify_key_ttl_pk ORDER BY a, v;
SELECT a, v FROM t_modify_key_ttl_direct ORDER BY a, v;
-- The mutation has kept the keys of the part, and its primary index is for the previous primary key.
SELECT table, rows, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_modify_key_ttl_pk', 't_modify_key_ttl_direct') AND active ORDER BY table;
SELECT a, v FROM t_modify_key_ttl_pk WHERE v = 30 ORDER BY a;

SELECT '-- lightweight updates work while the parts with a previous sorting key are sorted by the current one';
CREATE TABLE t_modify_key_lwu (a UInt64, b UInt64, c UInt64, d UInt64)
ENGINE = MergeTree ORDER BY (a, b, c)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_lwu VALUES (1, 1, 1, 10), (2, 2, 2, 20), (3, 3, 3, 30);
ALTER TABLE t_modify_key_lwu MODIFY PRIMARY KEY a;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_lwu' AND active AND NOT startsWith(name, 'patch');

UPDATE t_modify_key_lwu SET d = d + 100 WHERE a = 2;
SELECT a, b, c, d FROM t_modify_key_lwu ORDER BY a;
-- A column of the keys of the part is a column of the sorting key of the table, it cannot be updated.
UPDATE t_modify_key_lwu SET b = 5 WHERE a = 2; -- { serverError CANNOT_UPDATE_COLUMN }

SELECT '-- and they do not work while some parts are not sorted by the current sorting key';
ALTER TABLE t_modify_key_lwu APPLY PATCHES SETTINGS mutations_sync = 2;
ALTER TABLE t_modify_key_lwu MODIFY PRIMARY KEY c, MODIFY ORDER BY (c, a);
UPDATE t_modify_key_lwu SET d = d + 1000 WHERE a = 3; -- { serverError NOT_IMPLEMENTED }
OPTIMIZE TABLE t_modify_key_lwu FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_lwu' AND active AND NOT startsWith(name, 'patch');
UPDATE t_modify_key_lwu SET d = d + 1000 WHERE a = 3;
SELECT a, b, c, d FROM t_modify_key_lwu ORDER BY a;

SELECT '-- MODIFY PRIMARY KEY that repeats the primary key of the table does not start a new version of the keys';
CREATE TABLE t_modify_key_noop_1 (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_key_noop_2 (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_key_noop_3 (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_noop_1 VALUES (1, 10, 100);
INSERT INTO t_modify_key_noop_2 VALUES (2, 20, 200);
INSERT INTO t_modify_key_noop_3 VALUES (3, 30, 300);

ALTER TABLE t_modify_key_noop_1 ADD COLUMN c UInt64, MODIFY ORDER BY (a, b, c);
ALTER TABLE t_modify_key_noop_2 ADD COLUMN c UInt64, MODIFY PRIMARY KEY (a, b), MODIFY ORDER BY (a, b, c);
-- The primary key is really changed here, so the existing part keeps the previous keys.
ALTER TABLE t_modify_key_noop_3 ADD COLUMN c UInt64, MODIFY PRIMARY KEY a, MODIFY ORDER BY (a, b, c);

SELECT name, extract(create_table_query, 'PARTITION BY p (.*) SETTINGS') FROM system.tables
WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_noop\\_%' ORDER BY name;
SELECT table, partition, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_noop\\_%' AND active ORDER BY table;

ALTER TABLE t_modify_key_noop_1 ATTACH PARTITION 2 FROM t_modify_key_noop_2;
ALTER TABLE t_modify_key_noop_1 ATTACH PARTITION 3 FROM t_modify_key_noop_3; -- { serverError BAD_ARGUMENTS }
SELECT p, a, b, c FROM t_modify_key_noop_1 ORDER BY p;

DROP TABLE t_modify_key_ttl_pk;
DROP TABLE t_modify_key_ttl_direct;
DROP TABLE t_modify_key_lwu;
DROP TABLE t_modify_key_noop_1;
DROP TABLE t_modify_key_noop_2;
DROP TABLE t_modify_key_noop_3;
