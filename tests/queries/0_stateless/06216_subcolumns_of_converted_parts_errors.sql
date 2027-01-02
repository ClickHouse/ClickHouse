-- A subcolumn of a part whose type cannot be converted to the table's fails as the whole column does (it was read from the
-- streams of another type), an `ALTER` that changes the values of a key subcolumn is rejected, and a `Memory` table reads a
-- subcolumn of a block of the old type as the whole column converted. A typed `JSON` path named as a combined subcolumn or a
-- sub-object of another path is read as that typed path, a typed path of a `JSON` inside arrays has the size subcolumns
-- named after the arrays around it, and a NULL of a typed path whose new type has no NULL is read as the default. A `Tuple` element
-- renamed by position in a `Nested` member is read from the element of the part. A subcolumn inside a `Nullable` keeps its NULLs in
-- a `Memory` table (06210 has it for `MergeTree` parts).

SET enable_analyzer = 1, optimize_functions_to_subcolumns = 1, mutations_sync = 0, alter_sync = 0, enable_lightweight_update = 1;
SET allow_experimental_nullable_tuple_type = 1;

DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_omitted;
DROP TABLE IF EXISTS t_sorting_key;
DROP TABLE IF EXISTS t_partition_key;
DROP TABLE IF EXISTS t_not_key;
DROP TABLE IF EXISTS t_json_key;
DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_tuple_memory;
DROP TABLE IF EXISTS t_json_memory;
DROP TABLE IF EXISTS t_json_wide;
DROP TABLE IF EXISTS t_json_compact;
DROP TABLE IF EXISTS t_json_array_memory;
DROP TABLE IF EXISTS t_json_array_wide;
DROP TABLE IF EXISTS t_json_array_compact;
DROP TABLE IF EXISTS t_json_null_memory;
DROP TABLE IF EXISTS t_json_null_wide;
DROP TABLE IF EXISTS t_json_null_compact;
DROP TABLE IF EXISTS t_nested_wide;
DROP TABLE IF EXISTS t_nested_compact;
DROP TABLE IF EXISTS t_null_memory;

CREATE TABLE t_wide (id UInt8, k UInt8 DEFAULT 0, v Variant(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_compact (id UInt8, k UInt8 DEFAULT 0, v Variant(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000, enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_omitted (id UInt8, k UInt8 DEFAULT 0, v Variant(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, serialization_info_version = 'with_missing_columns', skip_empty_columns_on_insert = 1;

SYSTEM STOP MERGES t_wide;
SYSTEM STOP MERGES t_compact;
SYSTEM STOP MERGES t_omitted;

INSERT INTO t_wide (id, v) VALUES (1, 5);
INSERT INTO t_compact (id, v) VALUES (1, 5);
INSERT INTO t_omitted (id) VALUES (1);

ALTER TABLE t_wide MODIFY COLUMN v Array(Variant(String, UInt64));
ALTER TABLE t_compact MODIFY COLUMN v Array(Variant(String, UInt64));
ALTER TABLE t_omitted MODIFY COLUMN v Array(Variant(String, UInt64));

SELECT v.String FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT v.String FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT v.String FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT v FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT id FROM t_wide PREWHERE length(v.String) = 1; -- { serverError TYPE_MISMATCH }
SELECT v.String FROM t_compact; -- { serverError TYPE_MISMATCH }
SELECT v FROM t_compact; -- { serverError TYPE_MISMATCH }
-- The default of the omitted column converts.
SELECT 'omitted', v.String, v FROM t_omitted;
SELECT 'omitted', v.String FROM t_omitted;

UPDATE t_wide SET k = 1 WHERE id = 1;
UPDATE t_compact SET k = 1 WHERE id = 1;
SELECT v.String FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT v.String FROM t_compact; -- { serverError TYPE_MISMATCH }

-- Replacing the NULLs of a column or of a typed path of `JSON` changes its key subcolumn.
CREATE TABLE t_sorting_key (id UInt64, x Nullable(Tuple(a Nullable(UInt64), b UInt64)))
ENGINE = MergeTree ORDER BY x.a SETTINGS allow_nullable_key = 1;
CREATE TABLE t_partition_key (id UInt64, x Nullable(Tuple(a Nullable(UInt64), b UInt64)))
ENGINE = MergeTree PARTITION BY x.a ORDER BY id SETTINGS allow_nullable_key = 1;
CREATE TABLE t_not_key (id UInt64, x Nullable(Tuple(a Nullable(UInt64), b UInt64))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sorting_key VALUES (1, NULL), (2, (10, 20));
INSERT INTO t_partition_key VALUES (1, NULL), (2, (10, 20));
INSERT INTO t_not_key VALUES (1, NULL), (2, (10, 20));

ALTER TABLE t_sorting_key MODIFY COLUMN x Tuple(a Nullable(UInt64), b UInt64) DEFAULT tuple(7, 8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_partition_key MODIFY COLUMN x Tuple(a Nullable(UInt64), b UInt64) DEFAULT tuple(7, 8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_not_key MODIFY COLUMN x Tuple(a Nullable(UInt64), b UInt64) DEFAULT tuple(7, 8) SETTINGS mutations_sync = 2;
SELECT 'not key', id, x, x.a FROM t_not_key ORDER BY id;
SELECT 'sorting key', id, x, x.a FROM t_sorting_key ORDER BY id;

CREATE TABLE t_json_key (id UInt64, x Nullable(JSON(a Nullable(UInt32), b UInt32)), y JSON(a Nullable(Tuple(b Nullable(UInt32)))))
ENGINE = MergeTree ORDER BY (x.a, y.a.b) SETTINGS allow_nullable_key = 1;
INSERT INTO t_json_key VALUES (1, NULL, '{}'), (2, '{"a": null}', '{"a": {"b": null}}'), (3, '{"a": 5}', '{"a": {"b": 6}}');
ALTER TABLE t_json_key MODIFY COLUMN x Nullable(JSON(a UInt32, b UInt32)) SETTINGS enable_json_lazy_type_hints = 0; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_json_key MODIFY COLUMN x Nullable(JSON(a UInt32, b UInt32)) SETTINGS enable_json_lazy_type_hints = 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_json_key MODIFY COLUMN y JSON(a Nullable(Tuple(b UInt32))); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_json_key MODIFY COLUMN x Nullable(JSON(a Nullable(UInt32), b String)) SETTINGS mutations_sync = 2;
SELECT 'json key', id, x.a, x.b, y.a.b FROM t_json_key ORDER BY id;

-- A block of `Memory` keeps the type it was inserted with.
CREATE TABLE t_memory (id UInt8, m Map(String, UInt8), m16 Map(String, UInt8), v Variant(UInt64, String), t Tuple(x UInt32), a Array(Tuple(x UInt32)))
ENGINE = Memory;
INSERT INTO t_memory VALUES (1, {}, {}, 5::UInt64, tuple(7), [tuple(7)]), (2, {'k': 5}, {'k': 5}, 'bb', tuple(77), [tuple(77), tuple(78)]);
ALTER TABLE t_memory MODIFY COLUMN m Map(String, String), MODIFY COLUMN m16 Map(String, UInt16),
    MODIFY COLUMN v Variant(UInt64, String, Array(UInt8)), MODIFY COLUMN t Tuple(y UInt32), MODIFY COLUMN a Array(Tuple(size0 UInt32));
SELECT 'memory', id, m.key_k, m['k'], m16.key_k, v.String, v.UInt64, t.y, a.size0 FROM t_memory ORDER BY id;
SELECT 'memory key', id, m.key_k FROM t_memory ORDER BY id;

-- `Tuple` elements whose names are under one another: `v.a.b` of the table is the element `b` of `a`.
CREATE TABLE t_tuple_memory (
    v1 Tuple(x Tuple(y UInt32), z UInt32),
    v2 Tuple(a Tuple(b UInt32), `a.b` UInt32),
    v3 Tuple(`a.b` UInt32, a Tuple(b UInt32)),
    v4 Array(Tuple(x Tuple(y UInt32), z UInt32)))
ENGINE = Memory;
INSERT INTO t_tuple_memory VALUES (((7), 99), ((7), 99), (99, (7)), [((7), 99)]);
ALTER TABLE t_tuple_memory MODIFY COLUMN v1 Tuple(a Tuple(b UInt32), `a.b` UInt32), MODIFY COLUMN v2 Tuple(p Tuple(b UInt32), q UInt32),
    MODIFY COLUMN v3 Tuple(q UInt32, p Tuple(d UInt32)), MODIFY COLUMN v4 Array(Tuple(a Tuple(b UInt32), `a.b` UInt32));
SELECT 'tuple memory', v1.a.b, v2.p.b, v2.q, v3.p.d, v3.q, v4.a.b FROM t_tuple_memory;
SELECT 'tuple memory', v1, v2, v3, v4 FROM t_tuple_memory;

CREATE TABLE t_json_memory (id UInt8, j JSON) ENGINE = Memory;
CREATE TABLE t_json_wide (id UInt8, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
CREATE TABLE t_json_compact (id UInt8, j JSON) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000;
SYSTEM STOP MERGES t_json_wide;
SYSTEM STOP MERGES t_json_compact;
INSERT INTO t_json_memory VALUES (1, '{"a": 1, "@`a`": 2, "^`a`": 3}'), (2, '{"a": {"b": 1}, "@`a`": 4, "^`a`": 5}');
INSERT INTO t_json_wide VALUES (1, '{"a": 1, "@`a`": 2, "^`a`": 3}'), (2, '{"a": {"b": 1}, "@`a`": 4, "^`a`": 5}');
INSERT INTO t_json_compact VALUES (1, '{"a": 1, "@`a`": 2, "^`a`": 3}'), (2, '{"a": {"b": 1}, "@`a`": 4, "^`a`": 5}');
ALTER TABLE t_json_memory MODIFY COLUMN j JSON(`@\`a\`` UInt64, `^\`a\`` UInt64);
ALTER TABLE t_json_wide MODIFY COLUMN j JSON(`@\`a\`` UInt64, `^\`a\`` UInt64);
ALTER TABLE t_json_compact MODIFY COLUMN j JSON(`@\`a\`` UInt64, `^\`a\`` UInt64);
SELECT 'json parts', table, type FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_json_wide', 't_json_compact') AND active AND column = 'j' ORDER BY table;
SELECT 'json memory', id, j.`@\`a\``, j.`^\`a\`` FROM t_json_memory ORDER BY id;
SELECT 'json memory', id, j.`^\`a\`` FROM t_json_memory ORDER BY id;
SELECT 'json wide', id, j.`@\`a\``, j.`^\`a\`` FROM t_json_wide ORDER BY id;
SELECT 'json compact', id, j.`@\`a\``, j.`^\`a\`` FROM t_json_compact ORDER BY id;
SELECT 'json wide prewhere', id, j.`^\`a\`` FROM t_json_wide PREWHERE j.`@\`a\`` = 4;
SELECT 'json compact prewhere', id, j.`^\`a\`` FROM t_json_compact PREWHERE j.`@\`a\`` = 4;

-- Under one array the sizes of the typed path `a` are `a.size1`, and `a.size0` is a dynamic path.
CREATE TABLE t_json_array_memory (
    id UInt8,
    v Array(JSON(a Array(UInt32))),
    w Array(Tuple(j JSON(a Array(UInt32)))),
    m Map(String, JSON(a Array(UInt32))),
    d Array(Array(JSON(a Array(UInt32)))))
ENGINE = Memory;
CREATE TABLE t_json_array_wide AS t_json_array_memory ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
CREATE TABLE t_json_array_compact AS t_json_array_memory ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000;
SYSTEM STOP MERGES t_json_array_wide;
SYSTEM STOP MERGES t_json_array_compact;
INSERT INTO t_json_array_memory SELECT
    1,
    [CAST('{"a": [7, 8]}', 'JSON(a Array(UInt32))'), CAST('{"a": [1]}', 'JSON(a Array(UInt32))')],
    [tuple(CAST('{"a": [7, 8]}', 'JSON(a Array(UInt32))'))],
    map('k', CAST('{"a": [7, 8]}', 'JSON(a Array(UInt32))')),
    [[CAST('{"a": [7, 8]}', 'JSON(a Array(UInt32))')], [CAST('{"a": [1]}', 'JSON(a Array(UInt32))')]];
INSERT INTO t_json_array_wide SELECT * FROM t_json_array_memory;
INSERT INTO t_json_array_compact SELECT * FROM t_json_array_memory;
ALTER TABLE t_json_array_memory MODIFY COLUMN v Array(JSON(a Array(UInt64))), MODIFY COLUMN w Array(Tuple(j JSON(a Array(UInt64)))),
    MODIFY COLUMN m Map(String, JSON(a Array(UInt64))), MODIFY COLUMN d Array(Array(JSON(a Array(UInt64))));
ALTER TABLE t_json_array_wide MODIFY COLUMN v Array(JSON(a Array(UInt64))), MODIFY COLUMN w Array(Tuple(j JSON(a Array(UInt64)))),
    MODIFY COLUMN m Map(String, JSON(a Array(UInt64))), MODIFY COLUMN d Array(Array(JSON(a Array(UInt64))));
ALTER TABLE t_json_array_compact MODIFY COLUMN v Array(JSON(a Array(UInt64))), MODIFY COLUMN w Array(Tuple(j JSON(a Array(UInt64)))),
    MODIFY COLUMN m Map(String, JSON(a Array(UInt64))), MODIFY COLUMN d Array(Array(JSON(a Array(UInt64))));
SELECT 'json array parts', table, column, type FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_json_array_wide', 't_json_array_compact') AND active AND column = 'v' ORDER BY table;
SELECT 'json array memory', v.a.size0, v.a.size1, w.j.a.size0, w.j.a.size1, m.values.a.size0, m.values.a.size1, d.a.size1, d.a.size2
FROM t_json_array_memory;
SELECT 'json array wide', v.a.size0, v.a.size1, w.j.a.size0, w.j.a.size1, m.values.a.size0, m.values.a.size1, d.a.size1, d.a.size2
FROM t_json_array_wide;
SELECT 'json array compact', v.a.size0, v.a.size1, w.j.a.size0, w.j.a.size1, m.values.a.size0, m.values.a.size1, d.a.size1, d.a.size2
FROM t_json_array_compact;
SELECT 'json array wide prewhere', v.a.size0, w.j.a.size0 FROM t_json_array_wide PREWHERE v.a.size1[1] = 2;
SELECT 'json array compact prewhere', v.a.size0, w.j.a.size0 FROM t_json_array_compact PREWHERE v.a.size1[1] = 2;

CREATE TABLE t_json_null_memory (id UInt8, j JSON(a Nullable(UInt32), b Array(Nullable(UInt32)))) ENGINE = Memory;
CREATE TABLE t_json_null_wide AS t_json_null_memory ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
CREATE TABLE t_json_null_compact AS t_json_null_memory ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000;
SYSTEM STOP MERGES t_json_null_wide;
SYSTEM STOP MERGES t_json_null_compact;
INSERT INTO t_json_null_memory VALUES (1, '{"a": null, "b": [1, null]}'), (2, '{"a": 5, "b": [5]}');
INSERT INTO t_json_null_wide SELECT * FROM t_json_null_memory;
INSERT INTO t_json_null_compact SELECT * FROM t_json_null_memory;
ALTER TABLE t_json_null_memory MODIFY COLUMN j JSON(a UInt32, b Array(UInt32));
ALTER TABLE t_json_null_wide MODIFY COLUMN j JSON(a UInt32, b Array(UInt32));
ALTER TABLE t_json_null_compact MODIFY COLUMN j JSON(a UInt32, b Array(UInt32));
SELECT 'json null parts', table, type FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_json_null_wide', 't_json_null_compact') AND active AND column = 'j' ORDER BY table;
SELECT 'json null memory', id, j.a, j.b FROM t_json_null_memory ORDER BY id;
SELECT 'json null wide', id, j.a, j.b FROM t_json_null_wide ORDER BY id;
SELECT 'json null compact', id, j.a, j.b FROM t_json_null_compact ORDER BY id;
SELECT 'json null wide prewhere', id, j.b FROM t_json_null_wide PREWHERE j.a = 0;
SELECT 'json null compact prewhere', id, j.b FROM t_json_null_compact PREWHERE j.a = 0;

CREATE TABLE t_nested_wide (id UInt8, n Nested(x Tuple(a UInt32), w Tuple(a Tuple(c UInt32)), y String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, share_nested_offsets = 1;
CREATE TABLE t_nested_compact AS t_nested_wide ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '100G', min_rows_for_wide_part = 1000000000, share_nested_offsets = 1;
SYSTEM STOP MERGES t_nested_wide;
SYSTEM STOP MERGES t_nested_compact;
INSERT INTO t_nested_wide VALUES (1, [(7), (11)], [((8)), ((12))], ['p', 'q']), (2, [(5)], [((6))], ['r']);
INSERT INTO t_nested_compact SELECT * FROM t_nested_wide;
ALTER TABLE t_nested_wide MODIFY COLUMN `n.x` Array(Tuple(b UInt32)), MODIFY COLUMN `n.w` Array(Tuple(b Tuple(d String)));
ALTER TABLE t_nested_compact MODIFY COLUMN `n.x` Array(Tuple(b UInt32)), MODIFY COLUMN `n.w` Array(Tuple(b Tuple(d String)));
SELECT 'nested parts', table, column, type FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_nested_wide', 't_nested_compact') AND active AND column IN ('n.x', 'n.w') ORDER BY table, column;
SELECT 'nested wide', id, n.x.b FROM t_nested_wide ORDER BY id;
SELECT 'nested wide', id, n.x.b, n.w.b.d, n.w.b, n.y FROM t_nested_wide ORDER BY id;
SELECT 'nested compact', id, n.x.b, n.w.b.d, n.w.b, n.y FROM t_nested_compact ORDER BY id;
SELECT 'nested wide whole', id, n.x, n.w FROM t_nested_wide ORDER BY id;
SELECT 'nested wide prewhere', id, n.w.b.d FROM t_nested_wide PREWHERE has(n.x.b, 7);
SELECT 'nested compact prewhere', id, n.w.b.d FROM t_nested_compact PREWHERE has(n.x.b, 7);

CREATE TABLE t_null_memory (
    id UInt8,
    t Nullable(Tuple(a Map(String, UInt32), b UInt32)),
    r Array(Nullable(Tuple(a Array(UInt32)))),
    j Nullable(JSON(a Array(UInt32))),
    n Nullable(Tuple(a Nullable(UInt32))))
ENGINE = Memory;
INSERT INTO t_null_memory VALUES (1, NULL, [NULL, tuple([1, 2])], NULL, NULL), (2, tuple(map('k', 5), 7), [], '{"a": [1, 2]}', tuple(NULL));
ALTER TABLE t_null_memory MODIFY COLUMN t Nullable(Tuple(a Map(String, String), b Nullable(UInt32))),
    MODIFY COLUMN r Array(Nullable(Tuple(a Array(UInt64)))), MODIFY COLUMN j Nullable(JSON(a Array(String))),
    MODIFY COLUMN n Nullable(Tuple(a UInt32));
SELECT 'null memory', id, t.a.key_k, t.b.null, r.a.size1, j.a.size0, j.a FROM t_null_memory ORDER BY id;
SELECT n.a FROM t_null_memory; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT n FROM t_null_memory; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

DROP TABLE t_wide;
DROP TABLE t_compact;
DROP TABLE t_omitted;
DROP TABLE t_sorting_key;
DROP TABLE t_partition_key;
DROP TABLE t_not_key;
DROP TABLE t_json_key;
DROP TABLE t_memory;
DROP TABLE t_tuple_memory;
DROP TABLE t_json_memory;
DROP TABLE t_json_wide;
DROP TABLE t_json_compact;
DROP TABLE t_json_array_memory;
DROP TABLE t_json_array_wide;
DROP TABLE t_json_array_compact;
DROP TABLE t_json_null_memory;
DROP TABLE t_json_null_wide;
DROP TABLE t_json_null_compact;
DROP TABLE t_nested_wide;
DROP TABLE t_nested_compact;
DROP TABLE t_null_memory;
