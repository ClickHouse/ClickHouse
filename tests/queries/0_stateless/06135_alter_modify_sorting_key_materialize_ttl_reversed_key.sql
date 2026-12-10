-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- A mutation applies a TTL with `GROUP BY` to a part with a previous sorting key only if the part has the same
-- sorting key as the table, including the directions of its columns. A part sorted by `(b, a)` is not sorted
-- by `(b, a DESC)`: the TTL would keep the order of the part and change a row that has not expired.

SET allow_experimental_modify_sorting_key = 1;
-- The setting changes what `MODIFY ORDER BY` does to the key, and the old part has to keep the previous key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_ttl_desc;

CREATE TABLE t_modify_key_ttl_desc (b UInt64, a UInt64, d DateTime)
ENGINE = MergeTree PRIMARY KEY b ORDER BY (b, a)
SETTINGS merge_parts_with_previous_sorting_key = 0, allow_experimental_reverse_key = 1;

SYSTEM STOP TTL MERGES t_modify_key_ttl_desc;

INSERT INTO t_modify_key_ttl_desc VALUES (1, 10, '2000-01-01'), (1, 20, '2000-01-01'), (1, 25, '2100-01-01');

ALTER TABLE t_modify_key_ttl_desc MODIFY ORDER BY (b, a DESC);
ALTER TABLE t_modify_key_ttl_desc MODIFY TTL d GROUP BY b SET a = sum(a) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_modify_key_ttl_desc MATERIALIZE TTL SETTINGS mutations_sync = 2;

SELECT 'after MATERIALIZE TTL';
SELECT a FROM t_modify_key_ttl_desc WHERE d = '2100-01-01';
SELECT a FROM t_modify_key_ttl_desc ORDER BY a;

SYSTEM START TTL MERGES t_modify_key_ttl_desc;
OPTIMIZE TABLE t_modify_key_ttl_desc FINAL;

-- The merge sorts the rows by the key of the table and applies the TTL as for a table created with that key.
SELECT 'after merge';
SELECT a FROM t_modify_key_ttl_desc WHERE d = '2100-01-01';
SELECT count() FROM t_modify_key_ttl_desc;

DROP TABLE t_modify_key_ttl_desc;
