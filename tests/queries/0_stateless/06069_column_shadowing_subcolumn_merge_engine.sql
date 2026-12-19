-- A `Merge` table with a column `a.x` that an underlying table lacks: the subcolumn `a.x.y` is the element of the
-- filled `a.x`, not the path `x.y` of the `JSON` column `a`.

DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS m_json_only;
DROP TABLE IF EXISTS base_memory;
DROP TABLE IF EXISTS base_merge_tree;
DROP TABLE IF EXISTS base_with_tuple;

CREATE TABLE base_memory (id UInt8, a JSON) ENGINE = Memory;
INSERT INTO base_memory VALUES (1, '{"x":{"y":5}}');

CREATE TABLE base_merge_tree (id UInt8, a JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO base_merge_tree VALUES (2, '{"x":{"y":6}}');

CREATE TABLE base_with_tuple (id UInt8, a JSON, `a.x` Tuple(y UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO base_with_tuple VALUES (3, '{"x":{"y":7}}', tuple(8));

CREATE TABLE m
(
    id UInt8,
    a JSON,
    `a.x` Tuple(y UInt64)
) ENGINE = Merge(currentDatabase(), '^base_');

SELECT id, `a.x`, `a.x.y` FROM m ORDER BY id;
SELECT id, `a.x.y` FROM m ORDER BY id;
SELECT id, a.x.y FROM m ORDER BY id;
SELECT id, a, `a.x.y` FROM m ORDER BY id;
SELECT id FROM m WHERE `a.x.y` = 0 ORDER BY id;

-- Without the column `a.x` in the `Merge` table, `a.x.y` is the path of `a`.
CREATE TABLE m_json_only (id UInt8, a JSON) ENGINE = Merge(currentDatabase(), '^base_(memory|merge_tree)$');
SELECT id, a.x.y FROM m_json_only ORDER BY id;

DROP TABLE m;
DROP TABLE m_json_only;
DROP TABLE base_memory;
DROP TABLE base_merge_tree;
DROP TABLE base_with_tuple;
