-- Tags: no-fasttest
-- no-fasttest: the ORC format is not available in fasttest builds

-- A subcolumn that is not a struct field (sizes, a null map, the keys or values of a map, the size of a string, an element
-- of a variant), requested without its column, is read from the file.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_a.orc', ORC)
SELECT number AS id,
    [toNullable(5), NULL][number + 1] AS x,
    [CAST(tuple(7), 'Nullable(Tuple(a UInt8))'), NULL][number + 1] AS d,
    [[1, 2, 3]::Array(Int32), []][number + 1] AS l,
    [[toNullable(1), NULL], [toNullable(2)]][number + 1] AS ln,
    ['ab', 'cde'][number + 1] AS p,
    map('k', number) AS m,
    [CAST('a', 'Variant(String, UInt64)'), CAST(toUInt64(7), 'Variant(String, UInt64)')][number + 1] AS u,
    [tuple(1, [1, 2], map('q', 1)), tuple(2, [3], map('r', 2))]::Array(Tuple(a Int32, b Array(Int32), mm Map(String, UInt8))) AS a,
    tuple(map('k', number), [toNullable(1), NULL], 'xyz')::Tuple(m Map(String, UInt64), n Array(Nullable(Int32)), p String) AS s
FROM numbers(2);

SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `x.null` UInt8, `d.null` UInt8, `l.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `ln.null` Array(UInt8), `ln.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, ln Array(Nullable(Int32)), `ln.null` Array(UInt8)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `p.size` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `u.String` Nullable(String), `u.Int64` Nullable(Int64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `a.size0` UInt64, `a.null` Array(UInt8)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `a.b.size1` Array(UInt64), `a.mm.keys` Array(Array(String))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `s.m.keys` Array(String), `s.m.values` Array(UInt64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `s.m.size0` UInt64, `s.n` Array(Nullable(Int32))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `s.n.null` Array(UInt8), `s.p.size` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `S.N.NULL` Array(UInt8)') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
-- Not a subcolumn of the column: nothing is read for it.
SELECT * FROM file(currentDatabase() || '_a.orc', ORC, 'id UInt64, `l.q` UInt8, `s.q` UInt8, `s.m.q` UInt8') ORDER BY id;

-- The null maps of a block without NULLs.
INSERT INTO FUNCTION file(currentDatabase() || '_n.orc', ORC)
SELECT number AS id, toNullable(number) AS x, [toNullable(1), toNullable(2)] AS ln, tuple([toNullable(3)])::Tuple(n Array(Nullable(Int32))) AS s
FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_n.orc', ORC, 'id UInt64, `x.null` UInt8, `ln.null` Array(UInt8), `s.n.null` Array(UInt8)') ORDER BY id SETTINGS input_format_orc_allow_missing_columns = 0;

-- The null maps of nested structs (issue #137505).
SET allow_experimental_nullable_tuple_type = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_i.orc', ORC)
SELECT number::Int32 AS id, [tuple(7, tuple(8)), NULL, tuple(NULL, NULL)][number + 1]::Nullable(Tuple(x Nullable(Int32), t Nullable(Tuple(y Nullable(Int32))))) AS s
FROM numbers(3);
SELECT * FROM file(currentDatabase() || '_i.orc', ORC, 'id Int32, `s.null` UInt8, `s.t.null` Nullable(UInt8)') ORDER BY id;

-- A map below a struct, read into a Nested column.
INSERT INTO FUNCTION file(currentDatabase() || '_s.orc', ORC)
SELECT number AS id, tuple(map('a', number, 'b', number * 10))::Tuple(m Map(String, UInt64)) AS s FROM numbers(2);
DROP TABLE IF EXISTS t_orc_nested;
CREATE TABLE t_orc_nested (id UInt64, `s.m` Nested(keys String, values UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_orc_nested SELECT * FROM file(currentDatabase() || '_s.orc', ORC);
SELECT * FROM t_orc_nested ORDER BY id;
DROP TABLE t_orc_nested;

-- A timestamp beyond the range of DateTime64(9), the type it is decoded as without a requested type.
INSERT INTO FUNCTION file(currentDatabase() || '_t.orc', ORC)
SELECT number AS id, toNullable(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')) AS t,
    [CAST(tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')), 'Nullable(Tuple(t DateTime64(3, \'UTC\')))'), NULL][number + 1] AS dt
FROM numbers(2);
-- Not a subcolumn: the column is not read.
SELECT * FROM file(currentDatabase() || '_t.orc', ORC, 'id UInt64, `t.q` UInt8') ORDER BY id;
-- The null map of a struct: its fields are not decoded.
SELECT * FROM file(currentDatabase() || '_t.orc', ORC, 'id UInt64, `dt.null` UInt8') ORDER BY id;

-- A top-level column named like a subcolumn of another one is read as itself.
INSERT INTO FUNCTION file(currentDatabase() || '_d.orc', ORC)
SELECT number AS id, [[toNullable(1), NULL], [toNullable(2)]][number + 1] AS ln, [number] AS `ln.q` FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_d.orc', ORC, 'id UInt64, `ln.null` Array(UInt8), `ln.q` Array(UInt64)') ORDER BY id;

-- The keys and values of a top-level map next to the map keep their requested types.
INSERT INTO FUNCTION file(currentDatabase() || '_m.orc', ORC) SELECT map('k', toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')) AS m;
SELECT * FROM file(currentDatabase() || '_m.orc', ORC, 'm Map(String, DateTime64(3, \'UTC\')), `m.keys` Array(String), `m.values` Array(DateTime64(3, \'UTC\'))');

-- Dictionary-encoded strings, which are decoded as LowCardinality.
INSERT INTO FUNCTION file(currentDatabase() || '_dict.orc', ORC)
SELECT number AS id, ['ab', NULL, 'ab', 'cde'][number + 1]::Nullable(String) AS p,
    [['x', NULL], ['x'], [], ['x', 'x']][number + 1]::Array(Nullable(String)) AS ls,
    tuple(['xyz', 'xyz', 'q', 'xyz'][number + 1])::Tuple(p String) AS s
FROM numbers(4) SETTINGS output_format_orc_dictionary_key_size_threshold = 1;
DESCRIBE file(currentDatabase() || '_dict.orc') SETTINGS input_format_orc_dictionary_as_low_cardinality = 1;
SELECT * FROM file(currentDatabase() || '_dict.orc', ORC, 'id UInt64, `p.size` UInt64, `p.null` UInt8, `ls.null` Array(UInt8), `s.p.size` UInt64')
ORDER BY id SETTINGS input_format_orc_dictionary_as_low_cardinality = 1;

-- Next to a field of the same column, which keeps its requested type.
INSERT INTO FUNCTION file(currentDatabase() || '_f.orc', ORC)
SELECT [tuple(toIPv6('2001:db8::1')), NULL]::Array(Nullable(Tuple(i IPv6))) AS a,
    [tuple(toIPv6('2001:db8::2'))]::Array(Nullable(Tuple(i IPv6))) AS b,
    tuple(7, [toNullable(1), toNullable(2)], ['xyz', 'q', 'xyz'][number + 1], map('k', toNullable(1)))
        ::Tuple(n Int32, l Array(Nullable(Int32)), p String, m Map(String, Nullable(Int32))) AS s
FROM numbers(3) SETTINGS output_format_orc_dictionary_key_size_threshold = 1;
SELECT * FROM file(currentDatabase() || '_f.orc', ORC, '`a.i` Array(Nullable(IPv6)), `a.null` Array(UInt8), `a.size0` UInt64');
-- Without NULLs.
SELECT * FROM file(currentDatabase() || '_f.orc', ORC, '`b.i` Array(IPv6), `b.null` Array(UInt8), `s.n` Int32, `s.null` UInt8, `s.l.null` Array(UInt8), `s.p.size` UInt64, `s.m.values.null` Array(UInt8)')
SETTINGS input_format_orc_allow_missing_columns = 0, input_format_orc_dictionary_as_low_cardinality = 1;
