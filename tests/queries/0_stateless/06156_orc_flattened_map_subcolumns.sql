-- Tags: no-fasttest
-- no-fasttest: the ORC format is not available in fasttest builds

-- The keys, values and sizes of an ORC map requested without the map, as a Nested(keys, values) column does.

SET engine_file_truncate_on_insert = 1;
SET flatten_nested = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_N.orc', ORC)
SELECT number AS id, map('a', number, 'b', number * 10) AS m, map('k', toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')) AS t,
    map('k', tuple(number, 'x'))::Map(String, Tuple(a UInt64, b String)) AS m2
FROM numbers(2);

SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, m Nested(keys String, values UInt64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m.values` Array(UInt64)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m.values` Array(UInt64), `m.keys` Array(String)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m.keys` Array(String), `m.size0` UInt64, `m.key_a` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, m Map(String, UInt64), `m.values` Array(UInt64), `m.keys` Array(String)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `M.values` Array(UInt64), `m.KEYS` Array(String)') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m2.values.a` Array(UInt64), `m2.values.b` Array(String)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `m.key_a` UInt64') ORDER BY id;
-- Both sides requested whole: the map is decoded with their types, which a natural decode of `t` cannot hold.
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, t Nested(keys String, values DateTime64(3, \'UTC\'))') ORDER BY id;
-- Not a subcolumn of the map: the map is not read (its timestamps are beyond the range of a natural decode).
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.q` UInt8') ORDER BY id;

INSERT INTO FUNCTION file(currentDatabase() || '_C.orc', ORC) SELECT map('a', 1)::Map(String, UInt64) AS m, [7]::Array(UInt64) AS `m.keys`;
-- A file column named like a side of the map is read as itself and is not a side of the map's hint.
SELECT * FROM file(currentDatabase() || '_C.orc', ORC, '`m.keys` Array(UInt64), `m.values` Array(UInt64)');
