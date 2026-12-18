-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- After ALTER TABLE ... MODIFY ORDER BY, the data parts written before it keep the primary index for the previous primary key,
-- and it is used for them. So `force_primary_key` is satisfied if some data part that the query reads can use its primary index:
-- a part with the previous primary key needs a condition on that key, a part with the current one needs a condition
-- on the primary key of the table.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key = 1;
-- The test is about the primary index of the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_force_pk;

CREATE TABLE t_modify_key_force_pk (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;
-- A merge of the parts would give them all the current primary key.
SYSTEM STOP MERGES t_modify_key_force_pk;

INSERT INTO t_modify_key_force_pk VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);

SELECT '-- before the change of the sorting key';
SELECT a, b FROM t_modify_key_force_pk WHERE a = 2;
SELECT a, b FROM t_modify_key_force_pk WHERE b = 20; -- { serverError INDEX_NOT_USED }

ALTER TABLE t_modify_key_force_pk MODIFY ORDER BY b;

SELECT '-- all the parts have the previous primary key';
SELECT a, b FROM t_modify_key_force_pk WHERE a = 2;
SELECT a, b FROM t_modify_key_force_pk WHERE b = 20; -- { serverError INDEX_NOT_USED }
SELECT a, b FROM t_modify_key_force_pk WHERE b = 20 SETTINGS force_primary_key = 0;
SELECT a, b FROM t_modify_key_force_pk WHERE c = 200; -- { serverError INDEX_NOT_USED }

INSERT INTO t_modify_key_force_pk VALUES (4, 40, 400);

SELECT '-- some parts have the previous primary key, some have the current one';
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_force_pk' AND active GROUP BY ALL ORDER BY ALL
SETTINGS force_primary_key = 0;
SELECT a, b FROM t_modify_key_force_pk WHERE a = 2;
SELECT a, b FROM t_modify_key_force_pk WHERE a = 4;
SELECT a, b FROM t_modify_key_force_pk WHERE b = 20;
SELECT a, b FROM t_modify_key_force_pk WHERE b = 40;
SELECT a, b FROM t_modify_key_force_pk WHERE c = 200; -- { serverError INDEX_NOT_USED }

SYSTEM START MERGES t_modify_key_force_pk;
OPTIMIZE TABLE t_modify_key_force_pk FINAL;

SELECT '-- all the parts have the current primary key';
SELECT a, b FROM t_modify_key_force_pk WHERE b = 20;
SELECT a, b FROM t_modify_key_force_pk WHERE a = 2; -- { serverError INDEX_NOT_USED }

DROP TABLE t_modify_key_force_pk;

SELECT '-- a part with the previous primary key in a partition that the query does not read does not count';
DROP TABLE IF EXISTS t_modify_key_force_pk_partitions;

CREATE TABLE t_modify_key_force_pk_partitions (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_force_pk_partitions VALUES (1, 10, 1);
ALTER TABLE t_modify_key_force_pk_partitions MODIFY ORDER BY b;
INSERT INTO t_modify_key_force_pk_partitions VALUES (2, 20, 2);

SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 1 AND a = 10;
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE a = 10;
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 2 AND b = 2;
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 2 AND a = 20; -- { serverError INDEX_NOT_USED }
-- Neither does a part with the current primary key: the only part that is left to read has the previous one.
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 1 AND b = 1; -- { serverError INDEX_NOT_USED }
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 1 AND b = 1 SETTINGS force_primary_key = 0;
-- With no part to read, the primary key of the table decides.
SELECT count() FROM t_modify_key_force_pk_partitions WHERE p = 3 AND b = 2;
SELECT p, a, b FROM t_modify_key_force_pk_partitions WHERE p = 3 AND a = 20; -- { serverError INDEX_NOT_USED }

DROP TABLE t_modify_key_force_pk_partitions;
