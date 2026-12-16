-- A column `a.key_1` next to a `Map(Float64, ...)` column `a`: the name `a.key_1.5` is the element `5` of `a.key_1` if
-- it has one, and the key `1.5` of `a` otherwise. An `ALTER` that would move the name from one column to the other
-- is refused, as the sorting key, the skip indices and the projections keep the values computed from the old column.

DROP TABLE IF EXISTS t_shadow_float_map;

-- Changing the subcolumns of `a.key_1`.
CREATE TABLE t_shadow_float_map (id UInt64, a Map(Float64, UInt64), `a.key_1` String)
ENGINE = MergeTree ORDER BY `a.key_1.5`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_float_map VALUES (1, map(1.5, 11), '(55)'), (2, map(1.5, 22), '(44)');
ALTER TABLE t_shadow_float_map MODIFY COLUMN `a.key_1` Tuple(`5` UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT id, `a.key_1.5` FROM t_shadow_float_map ORDER BY `a.key_1.5` SETTINGS optimize_read_in_order = 1;
SELECT id, `a.key_1.5` FROM t_shadow_float_map ORDER BY `a.key_1.5` SETTINGS optimize_read_in_order = 0;
SELECT count() FROM t_shadow_float_map WHERE `a.key_1.5` = 11;
SELECT countIf(`a.key_1.5` = 11) FROM t_shadow_float_map;
DROP TABLE t_shadow_float_map;

-- Dropping `a.key_1` while `a` stays.
CREATE TABLE t_shadow_float_map (id UInt64, a Map(Float64, UInt64), `a.key_1` Tuple(`5` UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_float_map VALUES (1, map(1.5, 11), tuple(55)), (2, map(1.5, 22), tuple(44));
ALTER TABLE t_shadow_float_map ADD PROJECTION p (SELECT sum(`a.key_1.5`));
ALTER TABLE t_shadow_float_map MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_shadow_float_map DROP COLUMN `a.key_1` SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_shadow_float_map RENAME COLUMN `a.key_1` TO b SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
OPTIMIZE TABLE t_shadow_float_map FINAL;
SELECT sum(`a.key_1.5`) FROM t_shadow_float_map SETTINGS optimize_use_projections = 0;
SELECT sum(`a.key_1.5`) FROM t_shadow_float_map SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- Dropping both columns in one `ALTER` is allowed.
ALTER TABLE t_shadow_float_map DROP PROJECTION p, DROP COLUMN `a.key_1`, DROP COLUMN a SETTINGS mutations_sync = 2;
SELECT * FROM t_shadow_float_map ORDER BY id;
DROP TABLE t_shadow_float_map;

-- A column `a.key_127` next to a `Map(IPv4, ...)` column `a`: `127` is no key of `a`, but `127.0.0.1` is, so the name
-- `a.key_127.0.0.1` is the key `127.0.0.1` of `a` unless `a.key_127` has an element `0.0.1`.
CREATE TABLE t_shadow_ipv4_map (id UInt64, a Map(IPv4, UInt64), `a.key_127` String)
ENGINE = MergeTree ORDER BY `a.key_127.0.0.1`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_ipv4_map VALUES (1, map(toIPv4('127.0.0.1'), 11), '(55)'), (2, map(toIPv4('127.0.0.1'), 22), '(44)');
ALTER TABLE t_shadow_ipv4_map MODIFY COLUMN `a.key_127` Tuple(`0.0.1` UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT count() FROM t_shadow_ipv4_map WHERE `a.key_127.0.0.1` = 11;
SELECT countIf(`a.key_127.0.0.1` = 11) FROM t_shadow_ipv4_map;
SELECT id, `a.key_127.0.0.1` FROM t_shadow_ipv4_map ORDER BY `a.key_127.0.0.1` SETTINGS optimize_read_in_order = 1;
DROP TABLE t_shadow_ipv4_map;

CREATE TABLE t_shadow_ipv4_map (id UInt64, a Map(IPv4, UInt64), `a.key_127` Tuple(`0.0.1` UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_ipv4_map VALUES (1, map(toIPv4('127.0.0.1'), 11), tuple(55)), (2, map(toIPv4('127.0.0.1'), 22), tuple(44));
ALTER TABLE t_shadow_ipv4_map DROP COLUMN `a.key_127` SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- A name that cannot start a key of a `Map` is not shadowed by it.
ALTER TABLE t_shadow_ipv4_map ADD COLUMN `a.other` UInt64;
ALTER TABLE t_shadow_ipv4_map DROP COLUMN `a.other`;
SELECT id, `a.key_127.0.0.1` FROM t_shadow_ipv4_map ORDER BY id;
DROP TABLE t_shadow_ipv4_map;
