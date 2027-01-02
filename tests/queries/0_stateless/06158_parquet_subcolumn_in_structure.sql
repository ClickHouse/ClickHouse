-- Tags: no-fasttest
-- no-fasttest: the Parquet format is not available in fasttest builds

-- A subcolumn that is not a struct field (sizes, a null map, the keys, values or sizes of a map, the size of a string),
-- named in the structure, is read from the file.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_a.parquet', Parquet)
SELECT number AS id,
    [toNullable(5), NULL][number + 1] AS x,
    [CAST(tuple(7), 'Nullable(Tuple(a UInt8))'), NULL][number + 1] AS d,
    [[1, 2, 3]::Array(Int32), []][number + 1] AS l,
    [[toNullable(1), NULL], [toNullable(2)]][number + 1] AS ln,
    ['ab', 'cde'][number + 1] AS p,
    map('k', number) AS m,
    [tuple(1, [1, 2], map('q', 1)), tuple(2, [3], map('r', 2))]::Array(Tuple(a Int32, b Array(Int32), mm Map(String, UInt8))) AS a,
    tuple(map('k', number), [toNullable(1), NULL], 'xyz')::Tuple(m Map(String, UInt64), n Array(Nullable(Int32)), p String) AS s
FROM numbers(2);

SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `x.null` UInt8, `d.null` UInt8, `l.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `ln.null` Array(UInt8), `ln.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, x Nullable(UInt8), `x.null` UInt8, ln Array(Nullable(UInt8)), `ln.null` Array(UInt8)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `p.size` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `m.keys` Array(String), `m.values` Array(UInt64), `m.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `a.size0` UInt64, `a.b.size1` Array(UInt64), `a.mm.keys` Array(Array(String))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `s.m.keys` Array(String), `s.m.values` Array(UInt64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `s.m.size0` UInt64, `s.n` Array(Nullable(Int32))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `s.n.null` Array(UInt8), `s.p.size` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `S.N.NULL` Array(UInt8)') ORDER BY id SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `a.b.size1` Array(UInt64), `a.zz` Array(UInt8)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `l.size0` UInt64') WHERE `l.size0` > 1 ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `l.size0` UInt64') ORDER BY id SETTINGS input_format_parquet_allow_missing_columns = 0;
-- Not a subcolumn of the column: nothing is read for it.
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `l.q` UInt8, `s.q` UInt8, `s.m.q` UInt8') ORDER BY id;

-- The null maps of a block without NULLs.
INSERT INTO FUNCTION file(currentDatabase() || '_n.parquet', Parquet)
SELECT number AS id, toNullable(number) AS x, [toNullable(1), toNullable(2)] AS ln, tuple([toNullable(3)])::Tuple(n Array(Nullable(Int32))) AS s
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_n.parquet', Parquet, 'id UInt64, `x.null` UInt8, `ln.null` Array(UInt8), `s.n.null` Array(UInt8)') ORDER BY id;

-- A map inside a struct, read into a Nested column.
INSERT INTO FUNCTION file(currentDatabase() || '_s.parquet', Parquet)
SELECT number AS id, tuple(map('a', number, 'b', number * 10))::Tuple(m Map(String, UInt64)) AS s FROM numbers(2);
DROP TABLE IF EXISTS t_parquet_nested;
CREATE TABLE t_parquet_nested (id UInt64, `s.m` Nested(keys String, values UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_parquet_nested SELECT * FROM file(currentDatabase() || '_s.parquet', Parquet);
SELECT * FROM t_parquet_nested ORDER BY id;
DROP TABLE t_parquet_nested;

-- A file column named like a subcolumn of another one is read as itself.
INSERT INTO FUNCTION file(currentDatabase() || '_d.parquet', Parquet)
SELECT number AS id, [[1, 2, 3], [4]][number + 1] AS l, number + 10 AS `l.size0` FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_d.parquet', Parquet, 'id UInt64, `l.size0` UInt64') ORDER BY id;

-- A field of the struct that cannot be read does not stop reading another one.
-- Its physical type in the footer is DOUBLE instead of INT32 (compact protocol: `type` 1 -> 5), as in 05830.
INSERT INTO FUNCTION file(currentDatabase() || '_u_plain.parquet', Parquet)
SELECT number AS id, tuple((number + 10)::UInt8, [toNullable(1), NULL])::Tuple(u8 UInt8, n Array(Nullable(Int32))) AS s FROM numbers(2);
INSERT INTO FUNCTION file(currentDatabase() || '_u_double.parquet', RawBLOB)
SELECT replaceOne(raw, unhex('150225001802') || 'u8', unhex('150A25001802') || 'u8')
FROM file(currentDatabase() || '_u_plain.parquet', RawBLOB, 'raw String');
SELECT countSubstrings(raw, unhex('150A25001802') || 'u8') FROM file(currentDatabase() || '_u_double.parquet', RawBLOB, 'raw String');
SELECT * FROM file(currentDatabase() || '_u_double.parquet', Parquet, 'id UInt64, `s.n.null` Array(UInt8)') ORDER BY id;

-- Two fields with the same flattened name.
INSERT INTO FUNCTION file(currentDatabase() || '_dup.parquet', Parquet)
SELECT number AS id, tuple([1, 2], tuple([3]))::Tuple(`a.b` Array(Int32), a Tuple(b Array(Int32))) AS s FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_dup.parquet', Parquet, 'id UInt64, `s.a.b.size0` UInt64') ORDER BY id; -- { serverError DUPLICATE_COLUMN }

-- A substring filter on the subcolumn does not filter the values of the string it is read from.
SELECT * FROM file(currentDatabase() || '_a.parquet', Parquet, 'id UInt64, `p.size` String') WHERE `p.size` LIKE '%3%' ORDER BY id
SETTINGS apply_string_filters_during_scan = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

-- The keys and the values of a map are read with their requested types: wide integers are stored as FIXED_LEN_BYTE_ARRAY.
SET output_format_parquet_wide_integer_as_decimal = 0;
INSERT INTO FUNCTION file(currentDatabase() || '_w.parquet', Parquet)
SELECT number AS id, tuple(map('a', toInt128(1), 'b', toInt128(12850)))::Tuple(m Map(String, Int128)) AS s, map(toUInt256(7), 'x') AS k
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_w.parquet', Parquet, 'id UInt64, `s.m.keys` Array(String), `s.m.values` Array(Int128), `k.keys` Array(UInt256), `k.values` Array(String)') ORDER BY id;

-- Only the requested side of a map is decoded: its NULL values do not reach a non-Nullable read of the keys.
INSERT INTO FUNCTION file(currentDatabase() || '_v.parquet', Parquet)
SELECT number AS id, map('a', NULL::Nullable(UInt64)) AS m FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_v.parquet', Parquet, 'id UInt64, `m.keys` Array(String)') ORDER BY id
SETTINGS schema_inference_make_columns_nullable = 0, input_format_null_as_default = 0;

-- A wrapper that a map key cannot have does not change how the key is decoded.
SELECT * FROM file(currentDatabase() || '_w.parquet', Parquet, 'id UInt64, `k.keys` Array(Nullable(UInt256)), `s.m.keys` Array(LowCardinality(Nullable(String))), `s.m.values` Array(Nullable(Int128))') ORDER BY id;

-- A subcolumn inside the keys or the values of a map is read with its requested type too.
INSERT INTO FUNCTION file(currentDatabase() || '_wn.parquet', Parquet)
SELECT number AS id, map('a', map(toUInt256(7), toInt128(-3))) AS m,
    map('b', tuple(toInt128(12850), 'y'))::Map(String, Tuple(t Int128, u String)) AS mt
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_wn.parquet', Parquet, 'id UInt64, `m.values.keys` Array(Array(UInt256)), `m.values.values` Array(Array(Int128)), `mt.values.t` Array(Int128)') ORDER BY id;

-- The same through a `Nullable(Tuple)` in the values of a map.
INSERT INTO FUNCTION file(currentDatabase() || '_wnt.parquet', Parquet)
SELECT number AS id, map('a', CAST(tuple(toInt128(12850), 'y'), 'Nullable(Tuple(t Int128, u String))'), 'b', CAST(NULL, 'Nullable(Tuple(t Int128, u String))')) AS mn
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_wnt.parquet', Parquet, 'id UInt64, `mn.values.t` Array(Nullable(Int128)), `mn.values.null` Array(UInt8)') ORDER BY id;

-- A subcolumn inside one side of a map does not read the other side either.
SELECT * FROM file(currentDatabase() || '_v.parquet', Parquet, 'id UInt64, `m.keys.size` Array(UInt64)') ORDER BY id
SETTINGS schema_inference_make_columns_nullable = 0, input_format_null_as_default = 0;

-- A NULL in a subcolumn requested as non-Nullable is the default of the requested type.
INSERT INTO FUNCTION file(currentDatabase() || '_ns.parquet', Parquet)
SELECT number AS id, [toNullable('ab'), NULL][number + 1] AS p, map('a', [toNullable('xyz'), NULL][number + 1]) AS mv FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64, `mv.values.size` Array(UInt64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_wnt.parquet', Parquet, 'id UInt64, `mn.values.t` Array(Int128)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64') ORDER BY id SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

-- The DEFAULT of a subcolumn requested as non-Nullable fills its NULL rows, also with the columns cache.
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64 DEFAULT 42') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64 DEFAULT 42') ORDER BY id
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64 DEFAULT 42') ORDER BY id
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;

-- A tuple element with a dot in its name is the one the subcolumn name resolves to, as in the read of the whole column.
INSERT INTO FUNCTION file(currentDatabase() || '_dot.parquet', Parquet)
SELECT number AS id,
    map('k', tuple(1, toInt128(12850), tuple(1), toInt128(12849), [1, 2], toInt128(13107), tuple(1), toInt128(12850)))
        ::Map(String, Tuple(a UInt8, `a.b` Int128, e Tuple(c UInt8), `e.b` Int128, g Array(UInt8), `g.size0` Int128, h Tuple(b UInt8), `h.b` Int128)) AS m
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_dot.parquet', Parquet, 'id UInt64, `m.values.a.b` Array(Int128), `m.values.e.b` Array(Int128), `m.values.g.size0` Array(Int128), `m.values.h.b` Array(Int128)') ORDER BY id;

-- The NULLs of the file reach the subcolumn when schema inference would not make the column Nullable.
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` Nullable(UInt64), `p.null` UInt8') ORDER BY id
SETTINGS schema_inference_make_columns_nullable = 0, input_format_null_as_default = 0;
SELECT * FROM file(currentDatabase() || '_ns.parquet', Parquet, 'id UInt64, `p.size` UInt64 DEFAULT 42') ORDER BY id
SETTINGS schema_inference_make_columns_nullable = 0;

-- Several names below one column, one of them missing. Names that differ only by case: the exact spelling is read, another one is ambiguous.
INSERT INTO FUNCTION file(currentDatabase() || '_case.parquet', Parquet)
SELECT number AS id, tuple([1, 2], [3])::Tuple(n Array(Int32), N Array(Int32)) AS s FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_case.parquet', Parquet, 'id UInt64, `s.n.size0` UInt64, `s.zz` UInt8 DEFAULT 7, `s.N.size0` UInt64') ORDER BY id
SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_case.parquet', Parquet, 'id UInt64, `s.n.SIZE0` UInt64') ORDER BY id
SETTINGS input_format_parquet_case_insensitive_column_matching = 1; -- { serverError DUPLICATE_COLUMN }
