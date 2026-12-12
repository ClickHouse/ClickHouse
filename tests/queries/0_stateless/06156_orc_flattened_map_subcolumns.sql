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

-- A side requested without the other, or the sizes alone: only the requested sides are decoded, with their requested types.
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.values` Array(DateTime64(3, \'UTC\'))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.keys` Array(String), `t.size0` UInt64') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, t Map(String, DateTime64(3, \'UTC\')), `t.keys` Array(String)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.size0` UInt64') ORDER BY id;

INSERT INTO FUNCTION file(currentDatabase() || '_I.orc', ORC) SELECT map('k', toIPv6('::1')) AS ip, map(toIPv6('::2'), 1)::Map(IPv6, UInt8) AS ipk;
SELECT * FROM file(currentDatabase() || '_I.orc', ORC, '`ip.values` Array(IPv6), `ipk.keys` Array(IPv6)');
SELECT ip.values FROM file(currentDatabase() || '_I.orc', ORC, 'ip Nested(keys String, values IPv6)');
-- A request that is not a subcolumn of the map, and two fields whose names differ only by case, keep the side reads.
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.values` Array(DateTime64(3, \'UTC\')), `t.q` UInt8') ORDER BY id;
INSERT INTO FUNCTION file(currentDatabase() || '_D.orc', ORC) SELECT map('k', toIPv6('::1')) AS m, map('K', toIPv6('::2')) AS M;
SELECT * FROM file(currentDatabase() || '_D.orc', ORC, '`m.values` Array(IPv6), `M.keys` Array(String)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;
-- Both sides requested whole next to a request that needs the whole map: the map is decoded with the sides' types.
SELECT * FROM file(currentDatabase() || '_N.orc', ORC, 'id UInt64, `t.keys` Array(String), `t.values` Array(DateTime64(3, \'UTC\')), `t.key_k` DateTime64(3, \'UTC\')') ORDER BY id;
-- Requests under two spellings of one map root share its side read; two fields that differ only by case do not.
SELECT * FROM file(currentDatabase() || '_I.orc', ORC, '`ipk.values` Array(UInt8), `IPK.keys` Array(IPv6)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT m.values, length(M.values[1]) FROM file(currentDatabase() || '_D.orc', ORC, '`m.values` Array(IPv6), `M.values` Array(String)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_P.orc', ORC) SELECT map('k', toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')) AS t, [toIPv6('::1')] AS `t.values`;
-- A file column named like a side of the map is read as itself and is not decoded from the map.
SELECT * FROM file(currentDatabase() || '_P.orc', ORC, '`t.values` Array(IPv6), `t.keys` Array(String)');
INSERT INTO FUNCTION file(currentDatabase() || '_S.orc', ORC) SELECT map('k', tuple(42, toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')))::Map(String, Tuple(x UInt64, t DateTime64(3, 'UTC'))) AS m;
-- Next to a request of the map that prunes a field of its values, the subcolumns are read from the part of the map it selects.
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, 'm Map(String, Tuple(x UInt64)), `m.keys` Array(String), `m.values` Array(Tuple(x UInt64)), `m.size0` UInt64');
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, 'm Map(String, Tuple(x UInt64)), `m.key_k` Tuple(x UInt64)');
-- A side decoded with its requested type is also selected with it, so a field that the type prunes is not read.
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, '`m.keys` Array(String), `m.values` Array(Tuple(x UInt64))');
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, '`m.values` Array(Tuple(x UInt64, y UInt64)), `m.size0` UInt64');
