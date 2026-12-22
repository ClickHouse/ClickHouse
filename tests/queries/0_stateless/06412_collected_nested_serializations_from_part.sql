-- A reader of a wide part reads the flattened columns of a `Nested` column as subcolumns of the column collected from
-- them, and takes their serializations from the part. They must be the same as the ones built for each reader.

DROP TABLE IF EXISTS t_collected_nested;

CREATE TABLE t_collected_nested
(
    id UInt32,
    `n.a` Array(UInt32),
    `n.s` Array(Nullable(String)),
    `n.lc` Array(LowCardinality(String)),
    `n.aa` Array(Array(UInt8)),
    `n.t` Array(Tuple(x UInt8, y String)),
    `j.v` Array(JSON(k UInt32)),
    `j.w` Array(UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_collected_nested;

INSERT INTO t_collected_nested SELECT
    number,
    range(number),
    arrayMap(i -> if(i = 0, NULL, toString(i)), range(number)),
    arrayMap(i -> toString(i % 2), range(number)),
    arrayMap(i -> range(i), range(number)),
    arrayMap(i -> (i, toString(i)), range(number)),
    arrayMap(i -> toJSONString(map('k', i, 'd', i + 10))::JSON(k UInt32), range(number)),
    range(number)
FROM numbers(4);

SELECT 'columns';
SELECT id, n.a, n.s, n.lc, n.aa, n.t FROM t_collected_nested ORDER BY id;
SELECT 'subcolumns';
SELECT id, n.a.size0, n.s.null, n.aa.size1, n.t.x, n.t.y FROM t_collected_nested ORDER BY id;
SELECT 'columns and subcolumns';
SELECT id, n.t, n.t.x, n.a, length(n.s) FROM t_collected_nested ORDER BY id;
SELECT 'an element that cannot be shared between readers';
SELECT id, j.v.k, j.v.d, j.w FROM t_collected_nested ORDER BY id;

-- The old part lacks `n.z`, and has `n.a` under its old name.
ALTER TABLE t_collected_nested ADD COLUMN `n.z` Array(UInt8);
SET alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_collected_nested RENAME COLUMN `n.a` TO `n.b`;
INSERT INTO t_collected_nested (id, n.b, n.z) VALUES (10, [1, 2], [3, 4]);

SELECT 'missing and renamed';
SELECT id, n.b, n.z, n.b.size0, n.lc FROM t_collected_nested ORDER BY id;

SELECT 'rows filtered before the main columns';
SELECT n.s, n.t.y FROM t_collected_nested PREWHERE id = 3;

DROP TABLE t_collected_nested;
