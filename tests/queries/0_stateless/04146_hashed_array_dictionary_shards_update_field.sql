DROP TABLE IF EXISTS test_table_array_inc;
CREATE TABLE test_table_array_inc
(
    key UInt64,
    value UInt16,
    last_access DateTime
) ENGINE=Memory();

DROP DICTIONARY IF EXISTS test_dict_array_shards_inc;
CREATE DICTIONARY test_dict_array_shards_inc
(
    key UInt64,
    value UInt16
) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE test_table_array_inc UPDATE_FIELD last_access))
LAYOUT(HASHED_ARRAY(SHARDS 2))
LIFETIME(0);

-- The SHARDS/UPDATE_FIELD combination is rejected when the dictionary loads, not when it is created.
SYSTEM RELOAD DICTIONARY test_dict_array_shards_inc; -- { serverError BAD_ARGUMENTS }

DROP DICTIONARY test_dict_array_shards_inc;

DROP DICTIONARY IF EXISTS test_dict_array_no_shards_inc;
CREATE DICTIONARY test_dict_array_no_shards_inc
(
    key UInt64,
    value UInt16
) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE test_table_array_inc UPDATE_FIELD last_access))
LAYOUT(HASHED_ARRAY())
LIFETIME(0);

SYSTEM RELOAD DICTIONARY test_dict_array_no_shards_inc;
SELECT status, element_count FROM system.dictionaries WHERE database = currentDatabase() AND name = 'test_dict_array_no_shards_inc';

DROP DICTIONARY test_dict_array_no_shards_inc;
DROP TABLE test_table_array_inc;

-- The values of every attribute kind after a load. The rows with is_dup repeat the ids 0..49999 with other values of
-- i32, s, n and ns, and the view puts each one right after the first row of its id, so the first row of an id must
-- win and the inserted rows of a batch are not contiguous: each dictionary has 150000 elements. With UPDATE_FIELD
-- all 200000 rows are inserted as one block.
DROP TABLE IF EXISTS t_04146_load;
CREATE TABLE t_04146_load
(
    id UInt64, k String, u8 UInt8, i32 Int32, f64 Float64, d64 Decimal64(4), uu UUID, s String,
    n Nullable(UInt64), ns Nullable(String), arr Array(UInt64), upd DateTime, ord UInt64, is_dup UInt8
) ENGINE = Memory;

INSERT INTO t_04146_load
SELECT
    number % 150000 AS id,
    toString(id % 1000),
    toUInt8(id % 256),
    if(number >= 150000, -1000000, toInt32(id) - 70000),
    id / 3,
    toDecimal64(id, 4) / 8,
    toUUID(concat('00000000-0000-0000-0000-', leftPad(hex(id), 12, '0'))),
    if(number >= 150000, 'dup', if(id % 11 = 0, '', concat('s', toString(id)))),
    if(number >= 150000, 1, if(id % 7 = 0, NULL, id * 3)),
    if(number >= 150000, 'dup', if(id % 5 = 0, NULL, concat('ns', toString(id % 97)))),
    range(id % 4),
    toDateTime('2026-01-01 00:00:00', 'UTC'),
    if(number < 50000, number * 2, if(number < 150000, number + 50000, (number - 150000) * 2 + 1)),
    number >= 150000
FROM numbers(200000);

DROP VIEW IF EXISTS v_04146_load;
CREATE VIEW v_04146_load AS SELECT * FROM t_04146_load ORDER BY ord;

DROP DICTIONARY IF EXISTS d_04146_load_upd;
CREATE DICTIONARY d_04146_load_upd
(
    id UInt64, k String, u8 UInt8, i32 Int32, f64 Float64, d64 Decimal64(4), uu UUID, s String,
    n Nullable(UInt64), ns Nullable(String), arr Array(UInt64)
) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE v_04146_load UPDATE_FIELD upd))
LAYOUT(HASHED_ARRAY())
LIFETIME(0);

DROP DICTIONARY IF EXISTS d_04146_load_shards;
CREATE DICTIONARY d_04146_load_shards
(
    id UInt64, k String, u8 UInt8, i32 Int32, f64 Float64, d64 Decimal64(4), uu UUID, s String,
    n Nullable(UInt64), ns Nullable(String), arr Array(UInt64)
) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE v_04146_load))
LAYOUT(HASHED_ARRAY(SHARDS 4))
LIFETIME(0);

DROP DICTIONARY IF EXISTS d_04146_load_complex_upd;
CREATE DICTIONARY d_04146_load_complex_upd
(
    id UInt64, k String, u8 UInt8, i32 Int32, f64 Float64, d64 Decimal64(4), uu UUID, s String,
    n Nullable(UInt64), ns Nullable(String), arr Array(UInt64)
) PRIMARY KEY id, k
SOURCE(CLICKHOUSE(TABLE v_04146_load UPDATE_FIELD upd))
LAYOUT(COMPLEX_KEY_HASHED_ARRAY())
LIFETIME(0);

DROP DICTIONARY IF EXISTS d_04146_load_complex_shards;
CREATE DICTIONARY d_04146_load_complex_shards
(
    id UInt64, k String, u8 UInt8, i32 Int32, f64 Float64, d64 Decimal64(4), uu UUID, s String,
    n Nullable(UInt64), ns Nullable(String), arr Array(UInt64)
) PRIMARY KEY id, k
SOURCE(CLICKHOUSE(TABLE v_04146_load))
LAYOUT(COMPLEX_KEY_HASHED_ARRAY(SHARDS 4))
LIFETIME(0);

SYSTEM RELOAD DICTIONARY d_04146_load_upd;
SYSTEM RELOAD DICTIONARY d_04146_load_shards;
SYSTEM RELOAD DICTIONARY d_04146_load_complex_upd;
SYSTEM RELOAD DICTIONARY d_04146_load_complex_shards;

SELECT name, status, element_count FROM system.dictionaries WHERE database = currentDatabase() AND name LIKE 'd_04146_load%' ORDER BY name;

SELECT 'upd', count() FROM t_04146_load
WHERE NOT is_dup AND dictGet('d_04146_load_upd', ('k', 'u8', 'i32', 'f64', 'd64', 'uu', 's', 'arr'), id) = (k, u8, i32, f64, d64, uu, s, arr)
    AND isNotDistinctFrom(dictGet('d_04146_load_upd', 'n', id), n)
    AND isNotDistinctFrom(dictGet('d_04146_load_upd', 'ns', id), ns);

SELECT 'shards', count() FROM t_04146_load
WHERE NOT is_dup AND dictGet('d_04146_load_shards', ('k', 'u8', 'i32', 'f64', 'd64', 'uu', 's', 'arr'), id) = (k, u8, i32, f64, d64, uu, s, arr)
    AND isNotDistinctFrom(dictGet('d_04146_load_shards', 'n', id), n)
    AND isNotDistinctFrom(dictGet('d_04146_load_shards', 'ns', id), ns);

SELECT 'complex_upd', count() FROM t_04146_load
WHERE NOT is_dup AND dictGet('d_04146_load_complex_upd', ('u8', 'i32', 'f64', 'd64', 'uu', 's', 'arr'), (id, k)) = (u8, i32, f64, d64, uu, s, arr)
    AND isNotDistinctFrom(dictGet('d_04146_load_complex_upd', 'n', (id, k)), n)
    AND isNotDistinctFrom(dictGet('d_04146_load_complex_upd', 'ns', (id, k)), ns);

SELECT 'complex_shards', count() FROM t_04146_load
WHERE NOT is_dup AND dictGet('d_04146_load_complex_shards', ('u8', 'i32', 'f64', 'd64', 'uu', 's', 'arr'), (id, k)) = (u8, i32, f64, d64, uu, s, arr)
    AND isNotDistinctFrom(dictGet('d_04146_load_complex_shards', 'n', (id, k)), n)
    AND isNotDistinctFrom(dictGet('d_04146_load_complex_shards', 'ns', (id, k)), ns);

-- A full scan of each dictionary returns the first row of each id of the source.
SELECT 'scan',
    (SELECT sum(cityHash64(formatRow('TSV', *))) FROM d_04146_load_upd) = expected,
    (SELECT sum(cityHash64(formatRow('TSV', *))) FROM d_04146_load_shards) = expected,
    (SELECT sum(cityHash64(formatRow('TSV', *))) FROM d_04146_load_complex_upd) = expected,
    (SELECT sum(cityHash64(formatRow('TSV', *))) FROM d_04146_load_complex_shards) = expected
FROM
(
    SELECT sum(cityHash64(formatRow('TSV', id, k, u8, i32, f64, d64, uu, s, n, ns, arr))) AS expected
    FROM t_04146_load WHERE NOT is_dup
);

DROP DICTIONARY d_04146_load_upd;
DROP DICTIONARY d_04146_load_shards;
DROP DICTIONARY d_04146_load_complex_upd;
DROP DICTIONARY d_04146_load_complex_shards;
DROP VIEW v_04146_load;
DROP TABLE t_04146_load;
