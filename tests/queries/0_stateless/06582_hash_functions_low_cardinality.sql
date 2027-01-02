-- The hash of a `LowCardinality` value must be the hash of the value itself, alone and inside of arrays, tuples and maps.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS hash_low_cardinality;
CREATE TABLE hash_low_cardinality
(
    n UInt64,
    s LowCardinality(String),
    i LowCardinality(UInt32),
    a Array(LowCardinality(Nullable(String))),
    m Map(LowCardinality(String), LowCardinality(String)),
    fs String MATERIALIZED s,
    fi UInt32 MATERIALIZED i,
    fa Array(Nullable(String)) MATERIALIZED a,
    fm Map(String, String) MATERIALIZED m
)
ENGINE = MergeTree ORDER BY n;

INSERT INTO hash_low_cardinality SELECT
    number,
    'value ' || toString(number % 700),
    number % 300,
    arrayMap(x -> if(x % 3 = 1, NULL, toString(number % 50 + x)), range(number % 6)),
    mapFromArrays(arrayMap(x -> 'key ' || toString(x), range(number % 4)), arrayMap(x -> toString(number % 20 + x), range(number % 4)))
FROM numbers(3000);

-- The number of rows where the hashes differ.
SELECT 'cityHash64', countIf(cityHash64(s, i, a, m) != cityHash64(fs, fi, fa, fm)), countIf(cityHash64(m, tuple(a, s), n) != cityHash64(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;
SELECT 'sipHash64', countIf(sipHash64(s, i, a, m) != sipHash64(fs, fi, fa, fm)), countIf(sipHash64(m, tuple(a, s), n) != sipHash64(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;
SELECT 'sipHash128', countIf(sipHash128(s, i, a, m) != sipHash128(fs, fi, fa, fm)), countIf(sipHash128(m, tuple(a, s), n) != sipHash128(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;
SELECT 'xxHash32', countIf(xxHash32(s, i, a, m) != xxHash32(fs, fi, fa, fm)), countIf(xxHash32(m, tuple(a, s), n) != xxHash32(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;
SELECT 'murmurHash3_128', countIf(murmurHash3_128(s, i, a, m) != murmurHash3_128(fs, fi, fa, fm)), countIf(murmurHash3_128(m, tuple(a, s), n) != murmurHash3_128(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;
SELECT 'wyHash64', countIf(wyHash64(s, i, a, m) != wyHash64(fs, fi, fa, fm)), countIf(wyHash64(m, tuple(a, s), n) != wyHash64(fm, tuple(fa, fs), n)) FROM hash_low_cardinality;

-- The dictionaries have values that no row uses.
SELECT 'filter', count(), countIf(cityHash64(s, i, a, m) != cityHash64(fs, fi, fa, fm)) FROM hash_low_cardinality WHERE n % 2 = 0;

-- A dictionary with a large value. After the filter no row uses it.
DROP TABLE IF EXISTS hash_large_value;
CREATE TABLE hash_large_value (n UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY n;
INSERT INTO hash_large_value SELECT number, if(number = 5, repeat('x', 100000), toString(number % 10)) FROM numbers(10000);
SELECT 'large value', count(), countIf(cityHash64(s, n) != cityHash64(CAST(s AS String), n)) FROM hash_large_value;
SELECT 'unused large value', count(), countIf(cityHash64(s, n) != cityHash64(CAST(s AS String), n)) FROM hash_large_value WHERE n % 100 != 5;
DROP TABLE hash_large_value;

-- The value is not copied for every row: the copies need 1 GB.
SELECT 'memory', count(), countIf(cityHash64(s, n) != cityHash64(repeat('x', 100000), n))
FROM (SELECT number AS n, materialize(toLowCardinality(repeat('x', 100000))) AS s FROM numbers(10000)) SETTINGS max_memory_usage = '200M';
SELECT 'memory, map', count(), uniqExact(cityHash64(map(s, n)))
FROM (SELECT number AS n, materialize(toLowCardinality(repeat('x', 100000))) AS s FROM numbers(10000)) SETTINGS max_memory_usage = '200M';

-- The types of the results do not change.
SELECT toTypeName(cityHash64(s)), toTypeName(cityHash64(s, n)), toTypeName(cityHash64(m)), toTypeName(cityHash64(toLowCardinality(toNullable('a')), n)) FROM hash_low_cardinality LIMIT 1;

-- The result is NULL if any argument is NULL, also if one of them is `Nullable` and another one is `LowCardinality`.
SELECT number, cityHash64(x, y) IS NULL, cityHash64(y, x, m) IS NULL, cityHash64(x, z) IS NULL, cityHash64(CAST(NULL, 'Nullable(UInt8)'), z) IS NULL
FROM
(
    SELECT number, if(number % 2 = 0, NULL, number) AS x, CAST(if(number % 3 = 0, NULL, 'a'), 'LowCardinality(Nullable(String))') AS y,
        materialize(toLowCardinality('b')) AS z, materialize(CAST(map('a', 'b'), 'Map(LowCardinality(String), String)')) AS m
    FROM numbers(6)
)
ORDER BY number;

-- The values are fixed: they are stored in tables, for example in sorting keys.
SELECT cityHash64(materialize(toLowCardinality('a')), number), cityHash64(materialize(CAST(map('a', 'b'), 'Map(LowCardinality(String), String)'))), sipHash64(materialize(CAST(map('a', 'b'), 'Map(LowCardinality(String), String)')), number), hex(sipHash128(materialize(toLowCardinality('a')), number)) FROM numbers(1);

-- The key can be different in every row.
SELECT 'sipHash64Keyed', countIf(sipHash64Keyed((n, toUInt64(1)), s, m, i) != sipHash64Keyed((n, toUInt64(1)), fs, fm, fi)) FROM hash_low_cardinality;

DROP TABLE hash_low_cardinality;

-- A dictionary can have a value that the function rejects and that no row uses.
DROP TABLE IF EXISTS hash_rejected_value;
CREATE TABLE hash_rejected_value (n UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY n;
INSERT INTO hash_rejected_value SELECT number, if(number = 77, 'odd', toString(10 + number % 10)) FROM numbers(1000);
SELECT count(), sum(javaHashUTF16LE(tuple(s))) = sum(javaHashUTF16LE(tuple(CAST(s AS String)))) FROM hash_rejected_value WHERE n != 77;
SELECT sum(javaHashUTF16LE(tuple(s))) FROM hash_rejected_value; -- { serverError BAD_ARGUMENTS }
DROP TABLE hash_rejected_value;
