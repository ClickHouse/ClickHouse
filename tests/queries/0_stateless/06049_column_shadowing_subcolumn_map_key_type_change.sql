-- A column `a.key_1` next to a `Map` column `a`: the name `a.key_1.key_foo` is the key `1.key_foo` of a `Map(String, ...)`
-- column `a`, but no key of a `Map(Float64, ...)` one, so it is the subcolumn `key_foo` of `a.key_1` then. Changing the key
-- type of `a` would move the name from one column to the other, while the sorting key and the projections keep the values
-- computed from the old column, so it is refused.

DROP TABLE IF EXISTS t_shadow_map_key_type;

CREATE TABLE t_shadow_map_key_type (id UInt64, a Map(String, UInt64), `a.key_1` Map(String, UInt64))
ENGINE = MergeTree ORDER BY `a.key_1.key_foo`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_map_key_type VALUES (1, map('1', 11), map('foo', 55)), (2, map('1', 22), map('foo', 44));
ALTER TABLE t_shadow_map_key_type MODIFY COLUMN a Map(Float64, UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT count() FROM t_shadow_map_key_type WHERE `a.key_1.key_foo` = 44;
SELECT countIf(`a.key_1.key_foo` = 44) FROM t_shadow_map_key_type;
SELECT id, `a.key_1.key_foo` FROM t_shadow_map_key_type ORDER BY `a.key_1.key_foo`, id SETTINGS optimize_read_in_order = 1;
SELECT id, `a.key_1.key_foo` FROM t_shadow_map_key_type ORDER BY `a.key_1.key_foo`, id SETTINGS optimize_read_in_order = 0;
DROP TABLE t_shadow_map_key_type;

-- The same with a projection.
CREATE TABLE t_shadow_map_key_type (id UInt64, a Map(String, UInt64), `a.key_1` Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_key_type VALUES (1, map('1', 11), map('foo', 55)), (2, map('1', 22), map('foo', 44));
ALTER TABLE t_shadow_map_key_type ADD PROJECTION p (SELECT sum(`a.key_1.key_foo`));
ALTER TABLE t_shadow_map_key_type MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_shadow_map_key_type MODIFY COLUMN a Map(Float64, UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
OPTIMIZE TABLE t_shadow_map_key_type FINAL;
SELECT sum(`a.key_1.key_foo`) FROM t_shadow_map_key_type SETTINGS optimize_use_projections = 0;
SELECT sum(`a.key_1.key_foo`) FROM t_shadow_map_key_type SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_shadow_map_key_type;

-- The same with an `Enum` key type: `1` is the value of `v1`, so `key_1` is a key of both types, but `1.key_foo` is no
-- key of a `Map(Enum8(...), ...)`.
CREATE TABLE t_shadow_map_key_type (id UInt64, a Map(String, UInt64), `a.key_1` Map(String, UInt64))
ENGINE = MergeTree ORDER BY `a.key_1.key_foo`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_map_key_type VALUES (1, map('1', 11), map('foo', 55)), (2, map('1', 22), map('foo', 44));
ALTER TABLE t_shadow_map_key_type MODIFY COLUMN a Map(Enum8('v0' = 0, 'v1' = 1, 'v2' = 2), UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT count() FROM t_shadow_map_key_type WHERE `a.key_1.key_foo` = 44;
SELECT countIf(`a.key_1.key_foo` = 44) FROM t_shadow_map_key_type;
SELECT id, `a.key_1.key_foo` FROM t_shadow_map_key_type ORDER BY `a.key_1.key_foo`, id SETTINGS optimize_read_in_order = 1;
DROP TABLE t_shadow_map_key_type;

-- Changing the elements of an `Enum` key type is allowed: neither type has a key `1.key_foo`.
CREATE TABLE t_shadow_map_key_type (id UInt64, a Map(Enum8('v0' = 0, 'v1' = 1), UInt64), `a.key_1` Map(String, UInt64))
ENGINE = MergeTree ORDER BY `a.key_1.key_foo`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_map_key_type VALUES (1, map('v1', 11), map('foo', 55)), (2, map('v1', 22), map('foo', 44));
ALTER TABLE t_shadow_map_key_type MODIFY COLUMN a Map(Enum8('v0' = 0, 'v1' = 1, 'v2' = 2), UInt64) SETTINGS mutations_sync = 2;
SELECT count() FROM t_shadow_map_key_type WHERE `a.key_1.key_foo` = 44;
SELECT countIf(`a.key_1.key_foo` = 44) FROM t_shadow_map_key_type;
SELECT id, `a.key_1.key_foo` FROM t_shadow_map_key_type ORDER BY `a.key_1.key_foo`, id SETTINGS optimize_read_in_order = 1;
DROP TABLE t_shadow_map_key_type;
