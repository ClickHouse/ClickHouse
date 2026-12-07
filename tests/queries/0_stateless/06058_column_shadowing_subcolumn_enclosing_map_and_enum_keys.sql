-- A dotted column next to a column with a `Map` is refused only if the keys of the `Map` may take its name or the names
-- under it: the keys of an enclosing `Map` are all named `key_...`, and the keys of an `Enum` are its names.

DROP TABLE IF EXISTS t_shadow_map_keys;

-- Changing the key type of the enclosing `Map` does not affect the names under `a.values.key_x`.
CREATE TABLE t_shadow_map_keys (id UInt64, a Map(String, Map(String, UInt64)), `a.values.key_x` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_keys VALUES (1, map('1', map('x', 22)), 7);
ALTER TABLE t_shadow_map_keys MODIFY COLUMN a Map(UInt64, Map(String, UInt64)) SETTINGS mutations_sync = 2;
SELECT * FROM t_shadow_map_keys;
-- Changing the key type of the inner `Map` does.
ALTER TABLE t_shadow_map_keys MODIFY COLUMN a Map(UInt64, Map(UInt64, UInt64)) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_shadow_map_keys;

-- The same with the dotted column named `a.values`.
CREATE TABLE t_shadow_map_keys (id UInt64, a Map(String, Map(String, UInt64)), `a.values` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_keys VALUES (1, map('1', map('x', 22)), 7);
ALTER TABLE t_shadow_map_keys MODIFY COLUMN a Map(UInt64, Map(String, UInt64)) SETTINGS mutations_sync = 2;
SELECT * FROM t_shadow_map_keys;
DROP TABLE t_shadow_map_keys;

-- `label` is no key of a `Map(Enum8('x' = 1), ...)`, and neither is anything under it, but `x` is.
CREATE TABLE t_shadow_map_keys (id UInt64, a Map(Enum8('x' = 1, 'y.z' = 2), UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_keys VALUES (1, map('x', 22));
ALTER TABLE t_shadow_map_keys ADD COLUMN `a.key_label` UInt64 DEFAULT 7;
SELECT * FROM t_shadow_map_keys;
ALTER TABLE t_shadow_map_keys DROP COLUMN `a.key_label`;
ALTER TABLE t_shadow_map_keys ADD COLUMN `a.key_x` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- `key_y.z` is a key, so `key_y` is a prefix of one.
ALTER TABLE t_shadow_map_keys ADD COLUMN `a.key_y` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_shadow_map_keys;

-- Dropping such a column declared together with the `Map`.
CREATE TABLE t_shadow_map_keys (id UInt64, a Map(Enum8('x' = 1), UInt64), `a.key_label` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_keys VALUES (1, map('x', 22), 8);
ALTER TABLE t_shadow_map_keys DROP COLUMN `a.key_label`;
SELECT * FROM t_shadow_map_keys;
DROP TABLE t_shadow_map_keys;

-- The key type of a `LowCardinality` key is its dictionary type.
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_shadow_map_keys (id UInt64, a Map(LowCardinality(UInt64), UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_map_keys VALUES (1, map(1, 22));
ALTER TABLE t_shadow_map_keys ADD COLUMN `a.key_label` UInt64 DEFAULT 7;
SELECT * FROM t_shadow_map_keys;
ALTER TABLE t_shadow_map_keys ADD COLUMN `a.key_5` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_shadow_map_keys;
