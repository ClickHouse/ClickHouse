-- SHARED typed paths of JSON stored separately in Compact parts (max_shared_typed_paths_to_store_separately_in_compact_parts):
-- the layout of each part, reads of the whole column, of paths, of their subcolumns and of sub-objects, parts of both
-- layouts together, merges into Compact and Wide parts, and JSON nested in a SHARED path.

DROP TABLE IF EXISTS t_ref;
DROP TABLE IF EXISTS t_separate;
DROP TABLE IF EXISTS t_separate_below;
DROP TABLE IF EXISTS t_separate_no_marks;
DROP TABLE IF EXISTS t_plain_above;
DROP TABLE IF EXISTS t_plain_zero;

-- The same data in a table without SHARED paths and in Compact parts: at, below and above the threshold, without
-- substream marks, and with the layout disabled.
CREATE TABLE t_ref (id UInt64, json JSON(a UInt32, b.c Array(String), b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3;

CREATE TABLE t_separate (id UInt64, json JSON(SHARED a UInt32, SHARED b.c Array(String), SHARED b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, write_marks_for_substreams_in_compact_parts = 1, max_shared_typed_paths_to_store_separately_in_compact_parts = 3;

CREATE TABLE t_separate_below (id UInt64, json JSON(SHARED a UInt32, SHARED b.c Array(String), SHARED b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, write_marks_for_substreams_in_compact_parts = 1, max_shared_typed_paths_to_store_separately_in_compact_parts = 100;

CREATE TABLE t_separate_no_marks (id UInt64, json JSON(SHARED a UInt32, SHARED b.c Array(String), SHARED b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, write_marks_for_substreams_in_compact_parts = 0, max_shared_typed_paths_to_store_separately_in_compact_parts = 3;

CREATE TABLE t_plain_above (id UInt64, json JSON(SHARED a UInt32, SHARED b.c Array(String), SHARED b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, write_marks_for_substreams_in_compact_parts = 1, max_shared_typed_paths_to_store_separately_in_compact_parts = 2;

CREATE TABLE t_plain_zero (id UInt64, json JSON(SHARED a UInt32, SHARED b.c Array(String), SHARED b.d Nullable(String), e String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, write_marks_for_substreams_in_compact_parts = 1, max_shared_typed_paths_to_store_separately_in_compact_parts = 0;

INSERT INTO t_ref SELECT number, format('{{"a":{},"b":{{"c":{},"d":{}}},"e":"e{}","f":{}}}',
    toString(number * 10),
    toJSONString(arrayMap(i -> concat('s', toString(i)), range(number % 4))),
    if(number % 3 = 0, 'null', concat('"d', toString(number), '"')),
    toString(number),
    toString(number % 5)) FROM numbers(10);

SELECT 'the data';
SELECT id, json FROM t_ref ORDER BY id;

INSERT INTO t_separate SELECT * FROM t_ref;
INSERT INTO t_separate_below SELECT * FROM t_ref;
INSERT INTO t_separate_no_marks SELECT * FROM t_ref;
INSERT INTO t_plain_above SELECT * FROM t_ref;
INSERT INTO t_plain_zero SELECT * FROM t_ref;

SELECT 'the layout of each part';
-- The streams of the typed shared data, and the paths that have streams of their own; the streams inside a path
-- depend on the serialization versions of its type.
SELECT table, part_type,
    arraySort(arrayDistinct(arrayMap(s -> splitByChar('.', s)[3], arrayFilter(s -> s LIKE 'json.object_typed_shared_data.%', substreams)))),
    arraySort(arrayDistinct(arrayMap(s -> splitByChar('.', s)[4], arrayFilter(s -> s LIKE 'json.object_typed_shared_data.paths.%', substreams))))
FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_separate', 't_separate_below', 't_plain_above', 't_plain_zero') AND column = 'json' AND active
ORDER BY table;

SELECT 'the layout disabled or above the threshold writes the same part';
SELECT uniqExact(hash_of_all_files) FROM system.parts WHERE database = currentDatabase() AND table IN ('t_plain_above', 't_plain_zero') AND active;

SELECT 'paths and their subcolumns';
SELECT id, json.a, json.b.c, json.b.c.size0, json.b.d, json.b.d.null, json.e, json.f FROM t_separate ORDER BY id;
SELECT 'one path';
SELECT json.b.d FROM t_separate ORDER BY id;
SELECT 'a sub-object';
SELECT id, json.^b FROM t_separate ORDER BY id;
SELECT 'paths, a sub-object and the whole column in one query';
SELECT id, json.a, json.^b, json.b.c.size0, json FROM t_separate ORDER BY id;
SELECT 'granules cut by the blocks of the read';
SELECT id, json.a, json.b.c, json.^b FROM t_separate ORDER BY id SETTINGS max_block_size = 2, max_threads = 1;
SELECT 'a filter on a path';
SELECT id, json.b.d FROM t_separate WHERE json.a > 40 ORDER BY id;

SELECT 'the same reads of every table, compared with the table without SHARED paths';
SELECT 't_separate', (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_separate ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_ref ORDER BY id));
SELECT 't_separate_below', (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_separate_below ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_ref ORDER BY id));
SELECT 't_separate_no_marks', (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_separate_no_marks ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_ref ORDER BY id));
SELECT 't_plain_above', (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_plain_above ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_ref ORDER BY id));
SELECT 't_plain_zero', (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_plain_zero ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.a, json.b.c, json.b.c.size0, json.b.d, json.e, toString(json.^b))) FROM (SELECT * FROM t_ref ORDER BY id));

SELECT 'CHECK TABLE';
CHECK TABLE t_separate SETTINGS check_query_single_value_result = 1;
CHECK TABLE t_separate_no_marks SETTINGS check_query_single_value_result = 1;

SELECT 'parts of both layouts in one table, merged into a Compact part';
ALTER TABLE t_separate MODIFY SETTING max_shared_typed_paths_to_store_separately_in_compact_parts = 0;
INSERT INTO t_separate SELECT id + 100, json FROM t_ref;
SELECT name, arrayExists(s -> s LIKE 'json.object_typed_shared_data.paths.%', substreams) AS separate
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_separate' AND column = 'json' AND active ORDER BY name;
SELECT count(), sum(json.a), sum(json.b.c.size0), countIf(json.b.d IS NULL), arraySort(groupArray(json.e))[1] FROM t_separate;
OPTIMIZE TABLE t_separate FINAL;
SELECT part_type, arrayExists(s -> s LIKE 'json.object_typed_shared_data.paths.%', substreams) AS separate
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_separate' AND column = 'json' AND active;
SELECT count(), sum(json.a), sum(json.b.c.size0), countIf(json.b.d IS NULL), arraySort(groupArray(json.e))[1] FROM t_separate;

SELECT 'a Compact part with the layout merged into a Wide part';
ALTER TABLE t_separate_below MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
OPTIMIZE TABLE t_separate_below FINAL;
SELECT part_type, arrayFilter(s -> s LIKE 'json.object_typed_shared_data%', substreams)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_separate_below' AND column = 'json' AND active;
SELECT (SELECT groupArray(toString(json)) FROM (SELECT json FROM t_separate_below ORDER BY id)) = (SELECT groupArray(toString(json)) FROM (SELECT json FROM t_ref ORDER BY id));
SELECT (SELECT groupArray((json.a, json.b.c, json.b.d)) FROM (SELECT json FROM t_separate_below ORDER BY id)) = (SELECT groupArray((json.a, json.b.c, json.b.d)) FROM (SELECT json FROM t_ref ORDER BY id));

DROP TABLE t_separate;
DROP TABLE t_separate_below;
DROP TABLE t_separate_no_marks;
DROP TABLE t_plain_above;
DROP TABLE t_plain_zero;
DROP TABLE t_ref;

SELECT 'JSON with SHARED paths nested in a SHARED path, in Compact and Wide parts';
DROP TABLE IF EXISTS t_nested_compact;
DROP TABLE IF EXISTS t_nested_wide;
DROP TABLE IF EXISTS t_nested_wide_disabled;

CREATE TABLE t_nested_compact (id UInt64, json JSON(SHARED n JSON(SHARED x UInt32, SHARED y String), SHARED m UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 3, max_shared_typed_paths_to_store_separately_in_compact_parts = 2;
CREATE TABLE t_nested_wide (id UInt64, json JSON(SHARED n JSON(SHARED x UInt32, SHARED y String), SHARED m UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 3, max_shared_typed_paths_to_store_separately_in_compact_parts = 2;
CREATE TABLE t_nested_wide_disabled (id UInt64, json JSON(SHARED n JSON(SHARED x UInt32, SHARED y String), SHARED m UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 3, max_shared_typed_paths_to_store_separately_in_compact_parts = 0;

INSERT INTO t_nested_compact SELECT number, format('{{"n":{{"x":{},"y":"y{}","z":{}}},"m":{}}}',
    toString(number), toString(number), toString(number % 2), toString(number % 3)) FROM numbers(7);
INSERT INTO t_nested_wide SELECT * FROM t_nested_compact;
INSERT INTO t_nested_wide_disabled SELECT * FROM t_nested_compact;

SELECT id, json, json.n.x, json.n.y, json.m FROM t_nested_compact ORDER BY id;
SELECT (SELECT groupArray((id, toString(json), json.n.x, json.n.y, json.m)) FROM (SELECT * FROM t_nested_wide ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.n.x, json.n.y, json.m)) FROM (SELECT * FROM t_nested_compact ORDER BY id));
SELECT (SELECT groupArray((id, toString(json), json.n.x, json.n.y, json.m)) FROM (SELECT * FROM t_nested_wide_disabled ORDER BY id))
    = (SELECT groupArray((id, toString(json), json.n.x, json.n.y, json.m)) FROM (SELECT * FROM t_nested_compact ORDER BY id));

DROP TABLE t_nested_compact;
DROP TABLE t_nested_wide;
DROP TABLE t_nested_wide_disabled;
