-- The key subcolumn `key_5` of a `Map` with an integer key is terminal: `a.key_5.x` is no subcolumn `x` of the value
-- of the key `5`, also when that value is `JSON` or a `Map`. So dropping an independent column `a.key_5` moves no
-- name under it to the `Map`, and the drop is allowed. The `Map` resolves `a.key_5` afterwards.
DROP TABLE IF EXISTS t_map_json_value;
CREATE TABLE t_map_json_value (id UInt64, a Map(UInt64, JSON), `a.key_5` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_map_json_value VALUES (1, map(5, '{"x":22}'::JSON), 7);
ALTER TABLE t_map_json_value DROP COLUMN `a.key_5`;
SELECT id, a FROM t_map_json_value;
DROP TABLE t_map_json_value;

DROP TABLE IF EXISTS t_map_map_value;
CREATE TABLE t_map_map_value (id UInt64, a Map(UInt64, Map(UInt64, UInt64)), `a.key_5` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_map_map_value VALUES (1, map(5, map(1, 2)), 7);
ALTER TABLE t_map_map_value DROP COLUMN `a.key_5`;
SELECT id, a, `a.key_5` FROM t_map_map_value;
DROP TABLE t_map_map_value;

-- A regular element `k` of type `JSON` of a `Tuple` resolves the names under it, so the drop is still refused.
DROP TABLE IF EXISTS t_tuple_json_element;
CREATE TABLE t_tuple_json_element (id UInt64, a Tuple(k JSON), `a.k` UInt64) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_tuple_json_element DROP COLUMN `a.k`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_tuple_json_element;
