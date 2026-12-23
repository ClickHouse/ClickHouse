-- A typed `JSON` path `y.z` of the flattened `Nested` leaf `n.x` is read from `n.x` even when the longer leaf `n.x.y`,
-- missing from the part after `CLEAR COLUMN`, is requested in the same query.

DROP TABLE IF EXISTS t_nested_leaf_json_path;

CREATE TABLE t_nested_leaf_json_path
(
    `n.x` Array(JSON(y.z UInt64)),
    `n.x.y` Array(Tuple(old UInt64, z UInt64))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0;

INSERT INTO t_nested_leaf_json_path VALUES (['{"y":{"z":7}}'], [(1, 5)]);
ALTER TABLE t_nested_leaf_json_path CLEAR COLUMN `n.x.y` SETTINGS mutations_sync = 2;

SELECT `n.x.y.z` FROM t_nested_leaf_json_path;
SELECT `n.x.y`, `n.x.y.z` FROM t_nested_leaf_json_path;
SELECT `n.x.y.z`, `n.x.y` FROM t_nested_leaf_json_path;

DROP TABLE t_nested_leaf_json_path;
