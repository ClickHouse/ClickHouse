-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- What ALTER TABLE ... MODIFY ORDER BY / MODIFY PRIMARY KEY to arbitrary keys checks before it changes the keys.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_summing;
DROP TABLE IF EXISTS t_modify_key_aggregating;
DROP TABLE IF EXISTS t_modify_key_mutation;
DROP TABLE IF EXISTS t_modify_key_ttl;
DROP TABLE IF EXISTS t_modify_key_ttl_group;
DROP TABLE IF EXISTS t_modify_key_ttl_group_prefix;
DROP TABLE IF EXISTS t_modify_key_asc;
DROP TABLE IF EXISTS t_modify_key_offset;
DROP TABLE IF EXISTS t_modify_key_offset_added;
DROP TABLE IF EXISTS t_modify_key_offset_created;
DROP TABLE IF EXISTS t_modify_key_versioned;

SELECT '-- the parameters of the engine are checked against the new keys';
CREATE TABLE t_modify_key_summing (k UInt64, s UInt64, x UInt64) ENGINE = SummingMergeTree(s) ORDER BY k;
ALTER TABLE t_modify_key_summing MODIFY ORDER BY (k, s); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_summing MODIFY ORDER BY (x, k);
SHOW CREATE TABLE t_modify_key_summing;
DETACH TABLE t_modify_key_summing SYNC;
ATTACH TABLE t_modify_key_summing;
SHOW CREATE TABLE t_modify_key_summing;

CREATE TABLE t_modify_key_aggregating (k UInt64, d UInt64, m SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (k, d);
ALTER TABLE t_modify_key_aggregating MODIFY ORDER BY k; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_aggregating MODIFY ORDER BY (d, k);
SHOW CREATE TABLE t_modify_key_aggregating;

SELECT '-- an unfinished mutation of a column cannot be left behind by a sorting key that uses the column';
CREATE TABLE t_modify_key_mutation
(
    a UInt64, c UInt64, d UInt64, e UInt64,
    m UInt64 MATERIALIZED c + 1, m2 UInt64 MATERIALIZED m + 1,
    ac UInt64 ALIAS c + 1, m3 UInt64 MATERIALIZED ac + 1
)
ENGINE = MergeTree ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_mutation (a, c, d) SELECT number, number, number FROM numbers(1000);
SYSTEM STOP MERGES t_modify_key_mutation;
ALTER TABLE t_modify_key_mutation UPDATE c = c + 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY c; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY (a, c); -- { serverError BAD_ARGUMENTS }
-- A materialized column of the key that depends on the column, directly or through another materialized column.
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY m; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY m2; -- { serverError BAD_ARGUMENTS }
-- Or through an alias.
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY m3; -- { serverError BAD_ARGUMENTS }
-- CLEAR COLUMN is a mutation as well.
ALTER TABLE t_modify_key_mutation CLEAR COLUMN e SETTINGS alter_sync = 0;
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY (e, a); -- { serverError BAD_ARGUMENTS }
-- Another column is fine.
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY d;
SYSTEM START MERGES t_modify_key_mutation;
-- The mutation was made for the parts with the previous key, where `c` is not a key column, and it is finished there.
ALTER TABLE t_modify_key_mutation UPDATE d = d + 1 WHERE 1 SETTINGS mutations_sync = 2; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE t_modify_key_mutation UPDATE c = c + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT count(), sum(c), sum(d) FROM t_modify_key_mutation;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_mutation' AND NOT is_done;
ALTER TABLE t_modify_key_mutation MODIFY ORDER BY (d, c);
SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_mutation' AND active ORDER BY name;

SELECT '-- a column of a previous sorting key cannot get a TTL while the table has parts with that key';
CREATE TABLE t_modify_key_ttl (a UInt64, b UInt64, d DateTime)
ENGINE = MergeTree ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_ttl SELECT number, number, '2100-01-01 00:00:00' FROM numbers(1000);
ALTER TABLE t_modify_key_ttl MODIFY ORDER BY b;
ALTER TABLE t_modify_key_ttl MODIFY COLUMN a UInt64 TTL d + INTERVAL 1 DAY; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_modify_key_ttl MODIFY COLUMN b UInt64 TTL d + INTERVAL 1 DAY; -- { serverError ILLEGAL_COLUMN }
OPTIMIZE TABLE t_modify_key_ttl FINAL;
ALTER TABLE t_modify_key_ttl MODIFY COLUMN a UInt64 TTL d + INTERVAL 1 DAY SETTINGS mutations_sync = 2;
SELECT count(), sum(a), sum(b) FROM t_modify_key_ttl;

SELECT '-- a TTL with GROUP BY is by the new primary key: a mutation only recalculates it for a part with the previous sorting key, a merge applies it';
CREATE TABLE t_modify_key_ttl_group (a UInt64, b UInt64, d DateTime)
ENGINE = MergeTree ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_ttl_group VALUES (10, 1, '2000-01-01 00:00:00'), (11, 1, '2000-01-01 00:00:00'), (12, 2, '2000-01-01 00:00:00');
ALTER TABLE t_modify_key_ttl_group MODIFY ORDER BY b;
SYSTEM STOP TTL MERGES t_modify_key_ttl_group;
ALTER TABLE t_modify_key_ttl_group MODIFY TTL d GROUP BY b SET a = sum(a) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_modify_key_ttl_group MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT a, b FROM t_modify_key_ttl_group ORDER BY a;
SYSTEM START TTL MERGES t_modify_key_ttl_group;
OPTIMIZE TABLE t_modify_key_ttl_group FINAL;
SELECT a, b FROM t_modify_key_ttl_group ORDER BY b;

SELECT '-- a TTL with GROUP BY by a prefix of the previous sorting key does not change the rows that have not expired';
CREATE TABLE t_modify_key_ttl_group_prefix (b UInt64, a UInt64, d DateTime)
ENGINE = MergeTree ORDER BY (b, a) SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_ttl_group_prefix VALUES (1, 10, '2000-01-01 00:00:00'), (1, 20, '2000-01-01 00:00:00'), (1, 25, '2100-01-01 00:00:00');
ALTER TABLE t_modify_key_ttl_group_prefix MODIFY ORDER BY b;
SYSTEM STOP TTL MERGES t_modify_key_ttl_group_prefix;
ALTER TABLE t_modify_key_ttl_group_prefix MODIFY TTL d GROUP BY b SET a = sum(a) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_modify_key_ttl_group_prefix MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT b, a, d FROM t_modify_key_ttl_group_prefix ORDER BY a;
SYSTEM START TTL MERGES t_modify_key_ttl_group_prefix;
OPTIMIZE TABLE t_modify_key_ttl_group_prefix FINAL;
SELECT b, a, d FROM t_modify_key_ttl_group_prefix ORDER BY a;

SELECT '-- a column of the table cannot hide the virtual column with the offset of a row, which the parts with a previous sorting key are sorted with';
SET allow_reserved_column_names = 1;
CREATE TABLE t_modify_key_offset (a UInt64, b UInt64, `_part_offset` UInt64) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_modify_key_offset MODIFY ORDER BY b; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_modify_key_offset_added (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_modify_key_offset_added MODIFY ORDER BY b;
ALTER TABLE t_modify_key_offset_added ADD COLUMN `_part_offset` UInt64; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_modify_key_offset_added ADD COLUMN c UInt64;
SHOW CREATE TABLE t_modify_key_offset_added;
CREATE TABLE t_modify_key_offset_created (a UInt64, b UInt64, `_part_offset` UInt64) ENGINE = MergeTree ORDER BY a PREVIOUS ORDER BY tuple(); -- { serverError NOT_IMPLEMENTED }
SET allow_reserved_column_names = 0;

SELECT '-- a previous sorting key of VersionedCollapsingMergeTree is retired when no part needs it';
CREATE TABLE t_modify_key_versioned (a UInt64, b UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_versioned VALUES (1, 2, 1, 1), (3, 4, 1, 2);
ALTER TABLE t_modify_key_versioned MODIFY ORDER BY b;
ALTER TABLE t_modify_key_versioned DROP COLUMN a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
OPTIMIZE TABLE t_modify_key_versioned FINAL;
SELECT sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_versioned' AND active;
ALTER TABLE t_modify_key_versioned DROP COLUMN a;
SHOW CREATE TABLE t_modify_key_versioned;
DETACH TABLE t_modify_key_versioned SYNC;
ATTACH TABLE t_modify_key_versioned;
SELECT * FROM t_modify_key_versioned FINAL ORDER BY b;

SELECT '-- an explicit ASC is accepted, as in CREATE TABLE';
CREATE TABLE t_modify_key_asc (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a SETTINGS allow_experimental_reverse_key = 1;
ALTER TABLE t_modify_key_asc MODIFY ORDER BY b ASC;
SHOW CREATE TABLE t_modify_key_asc;
ALTER TABLE t_modify_key_asc MODIFY ORDER BY (c ASC, b);
SHOW CREATE TABLE t_modify_key_asc;
ALTER TABLE t_modify_key_asc MODIFY ORDER BY (a ASC, b DESC);
SHOW CREATE TABLE t_modify_key_asc;
ALTER TABLE t_modify_key_asc MODIFY ORDER BY (b, a ASC), ADD COLUMN d UInt64;
SHOW CREATE TABLE t_modify_key_asc;

DROP TABLE t_modify_key_summing;
DROP TABLE t_modify_key_aggregating;
DROP TABLE t_modify_key_mutation;
DROP TABLE t_modify_key_ttl;
DROP TABLE t_modify_key_ttl_group;
DROP TABLE t_modify_key_ttl_group_prefix;
DROP TABLE t_modify_key_asc;
DROP TABLE t_modify_key_offset;
DROP TABLE t_modify_key_offset_added;
DROP TABLE t_modify_key_versioned;
