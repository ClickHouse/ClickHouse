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
INSERT INTO FUNCTION file(currentDatabase() || '_Y.orc', ORC) SELECT map(tuple(1), tuple(toDateTime64('2300-01-01', 3, 'UTC')))::Map(Tuple(k UInt64), Tuple(t DateTime64(3, 'UTC'))) AS m;
SELECT * FROM file(currentDatabase() || '_Y.orc', ORC, 'm Map(Tuple(y UInt64), Tuple(y UInt64)), `m.keys` Array(Tuple(y UInt64)), `m.size0` UInt64');
-- A side decoded with its requested type is also selected with it, so a field that the type prunes is not read.
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, '`m.keys` Array(String), `m.values` Array(Tuple(x UInt64))');
SELECT * FROM file(currentDatabase() || '_S.orc', ORC, '`m.values` Array(Tuple(x UInt64, y UInt64)), `m.size0` UInt64');
-- The keys and sizes of a map do not depend on the type of its values, here a union read as `String` by both branches.
INSERT INTO FUNCTION file(currentDatabase() || '_U.orc', RawBLOB) SELECT unhex('4f52431100000a061204080150002300000a0f0a0300000012080801500062021800300000e312e762650001213e0e46250e2ec66c21c66c09a60006001b00000a0b0a03000000120408015000240000e312e462650001210e0e4627260e85000600240000e312e462650001210e0e06252609860006000700004000800700004000800300006b050000ff000700004e00100c0000636040018c009a00005dca510a80300c03d0ae6bc79c3f4314821ec72be8fdaf6217fc107ff268d2566ae982b90d1356aa386846a7868d3ad5f82b54690a8d66387b7b7bc3c4db21dcc3c5aaf491fac95fb3e7fb3a1f5e0000e3b2e262e1600c60e0e20091494c120c5c7c1c8c4a1c5c8cd9428cd9124c4019b8bc1313870258258312505d000300ea0000e3601678c128c5c5c12c5022a1a210a0c1a8c4c7c123c4c828c598abc0a0c160c0a0c4c3c12dc4c4c40ce57170b0c3c57985985858e1e21ce82a0c18ad5838180318ac38406412930483151f07a312071763b61063b6041350062eefc4c4a10056c9a0045417c0e030c1cf833189d548cf50cf040008781001188080042202000c2832300682f403034f524317');
SELECT * FROM file(currentDatabase() || '_U.orc', ORC, '`m.keys` Array(String), `m.size0` UInt64');
SELECT * FROM file(currentDatabase() || '_U.orc', ORC, 'm Map(String, Variant(IPv6, String)), `m.values` Array(Variant(IPv6, String)), `m.keys` Array(String)');
