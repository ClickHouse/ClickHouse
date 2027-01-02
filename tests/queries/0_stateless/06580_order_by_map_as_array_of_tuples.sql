-- `ColumnMap` compares its rows itself. The order must be the same as for an array of tuples.
DROP TABLE IF EXISTS maps;
DROP TABLE IF EXISTS map_key;
DROP TABLE IF EXISTS map_key_desc;

CREATE TABLE maps (n UInt64, k UInt8, m Map(String, String), f Map(LowCardinality(String), Nullable(Float64))) ENGINE = MergeTree ORDER BY n;

-- The strings are empty, are prefixes of each other, differ after 16 bytes, or have zero bytes and bytes over 127.
INSERT INTO maps
WITH
    ['', 'a', 'ab', 'a\0', 'a\0b', '\xFF', '0123456789abcdef', '0123456789abcdef0', '0123456789abcdef1', '0123456789abcdeg'] AS strings,
    [NULL, nan, -inf, inf, -1, 0, 1]::Array(Nullable(Float64)) AS floats,
    range(sipHash64(number) % 5) AS pairs
SELECT
    number,
    sipHash64(number, 'k') % 3,
    mapFromArrays(
        arrayMap(i -> toString(i) || strings[sipHash64(number, i, 'key') % if(i < 2, 2, 10) + 1], pairs),
        arrayMap(i -> strings[sipHash64(number, i, 'value') % if(i < 2, 2, 10) + 1], pairs)),
    mapFromArrays(arrayMap(i -> toString(i), pairs), arrayMap(i -> floats[sipHash64(number, i, 'float') % 7 + 1], pairs))
FROM numbers(20000);

-- Compare rows of different blocks too.
SET max_block_size = 1000;

SELECT 'different maps', uniqExact(m), uniqExact(toString(f)), countIf(empty(m)) FROM maps;

SELECT 'ascending',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m, n))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m::Array(Tuple(String, String)), n));
SELECT 'descending',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m DESC, n))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m::Array(Tuple(String, String)) DESC, n));
SELECT 'second key',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY k, m DESC, n))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY k, m::Array(Tuple(String, String)) DESC, n));
SELECT 'limit',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m, n LIMIT 777))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m::Array(Tuple(String, String)), n LIMIT 777));
SELECT 'nulls last',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY f, n))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY f::Array(Tuple(LowCardinality(String), Nullable(Float64))), n));
SELECT 'nulls first',
    (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY f NULLS FIRST, n))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY f::Array(Tuple(LowCardinality(String), Nullable(Float64))) NULLS FIRST, n));

-- Inserts and merges sort the rows by the key of the table, and rows with equal keys keep their order.
-- Disable force_primary_key_reverse_order: the order of the rows in the part is compared with the ascending order.
SET force_primary_key_reverse_order = 0;
CREATE TABLE map_key (n UInt64, m Map(String, String)) ENGINE = MergeTree ORDER BY m;
CREATE TABLE map_key_desc (n UInt64, m Map(String, String)) ENGINE = MergeTree ORDER BY (m DESC) SETTINGS allow_experimental_reverse_key = 1;
SET max_insert_threads = 1;
INSERT INTO map_key SELECT n, m FROM maps WHERE n < 10000 ORDER BY n;
INSERT INTO map_key SELECT n, m FROM maps WHERE n >= 10000 ORDER BY n;
INSERT INTO map_key_desc SELECT n, m FROM maps WHERE n < 10000 ORDER BY n;
INSERT INTO map_key_desc SELECT n, m FROM maps WHERE n >= 10000 ORDER BY n;
OPTIMIZE TABLE map_key FINAL;
OPTIMIZE TABLE map_key_desc FINAL;
SELECT 'stable ascending',
    (SELECT groupArray(n) FROM (SELECT n FROM map_key ORDER BY _part, _part_offset))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m::Array(Tuple(String, String)), n));
SELECT 'stable descending',
    (SELECT groupArray(n) FROM (SELECT n FROM map_key_desc ORDER BY _part, _part_offset))
    = (SELECT groupArray(n) FROM (SELECT n FROM maps ORDER BY m::Array(Tuple(String, String)) DESC, n));

DROP TABLE maps;
DROP TABLE map_key;
DROP TABLE map_key_desc;
