-- A dotted column next to a column with a `Map` is refused only if the keys of the `Map` may take its name or the names
-- under it. Changing an unrelated `Map`, or adding a column `a.key_label` next to a `Map(UInt64, ...)` column `a`, is allowed.

DROP TABLE IF EXISTS t_shadow_unrelated_map;

-- Changing the key type of the element `n` does not affect the names under `a.m.key_x`.
CREATE TABLE t_shadow_unrelated_map
(
    id UInt64,
    a Tuple(m Map(String, UInt64), n Map(String, UInt64)),
    `a.m.key_x` UInt64
) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_unrelated_map VALUES (1, tuple(map('x', 2), map('1', 3)), 7);
ALTER TABLE t_shadow_unrelated_map MODIFY COLUMN a Tuple(m Map(String, UInt64), n Map(Float64, UInt64)) SETTINGS mutations_sync = 2;
SELECT * FROM t_shadow_unrelated_map;
-- Changing the key type of the element `m` does.
ALTER TABLE t_shadow_unrelated_map MODIFY COLUMN a Tuple(m Map(UInt64, UInt64), n Map(Float64, UInt64)) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_shadow_unrelated_map;

-- `label` is no key of a `Map(UInt64, ...)`, and neither is anything under it.
CREATE TABLE t_shadow_unrelated_map (id UInt64, a Map(UInt64, UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_unrelated_map VALUES (1, map(1, 22));
ALTER TABLE t_shadow_unrelated_map ADD COLUMN `a.key_label` UInt64 DEFAULT 7;
SELECT id, a, `a.key_label` FROM t_shadow_unrelated_map;
ALTER TABLE t_shadow_unrelated_map DROP COLUMN `a.key_label`;
-- But `5` is.
ALTER TABLE t_shadow_unrelated_map ADD COLUMN `a.key_5` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_shadow_unrelated_map;

-- Dropping such a column declared together with the `Map`.
CREATE TABLE t_shadow_unrelated_map (id UInt64, a Map(UInt64, UInt64), `a.key_label` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_unrelated_map VALUES (1, map(1, 22), 8);
SELECT id, a, `a.key_label` FROM t_shadow_unrelated_map;
ALTER TABLE t_shadow_unrelated_map DROP COLUMN `a.key_label`;
SELECT * FROM t_shadow_unrelated_map;
DROP TABLE t_shadow_unrelated_map;
