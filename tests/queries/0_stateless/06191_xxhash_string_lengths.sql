-- `xxHash64`, `xxHash64Spark` and `xxh3` of `String` columns and `xxHash64` and `xxh3` of `FixedString` columns: every
-- length from 0 to 256 bytes, with one argument and with several, `Nullable`, `LowCardinality` and constant arguments.

SET max_block_size = 1000;

-- 600 bytes of all the values from 0 to 255.
CREATE TEMPORARY TABLE bytes AS SELECT arrayStringConcat(arrayMap(x -> char((x * 131 + 7) % 256), range(600))) AS base;

-- 20 strings of each length, those of one length one after another.
CREATE TEMPORARY TABLE strings AS
SELECT intDiv(number, 20) AS l, substring(base, 1 + number % 13, l) AS s FROM numbers(257 * 20), bytes;

SELECT 'String';
SELECT l, sum(xxHash64(s)), sum(xxHash64Spark(s)), sum(xxh3(s)) FROM strings GROUP BY l ORDER BY l;

SELECT 'String, the lengths mixed';
SELECT sum(xxHash64(s)), sum(xxHash64Spark(s)), sum(xxh3(s))
FROM (SELECT number % 257 AS l, substring(base, 1 + number % 11, l) AS s FROM numbers(5000), bytes);

SELECT 'FixedString';
-- Each `FixedString(n)` is hashed in its own subquery: `UNION ALL` of different `n` would make it a `String`.
SELECT n, sum(h1), sum(h2)
FROM
(
    SELECT 1 AS n, xxHash64(f) AS h1, xxh3(f) AS h2 FROM (SELECT toFixedString(substring(base, 1 + number % 13, 1), 1) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 3, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 3), 3) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 8, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 8), 8) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 13, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 13), 13) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 16, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 16), 16) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 31, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 31), 31) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 33, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 33), 33) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 64, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 64), 64) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 100, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 100), 100) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 129, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 129), 129) AS f FROM numbers(50), bytes)
    UNION ALL SELECT 256, xxHash64(f), xxh3(f) FROM (SELECT toFixedString(substring(base, 1 + number % 13, 256), 256) AS f FROM numbers(50), bytes)
)
GROUP BY n ORDER BY n;
SELECT toTypeName(toFixedString(substring(base, 1, 13), 13)), xxHash64(toFixedString(substring(base, 1, 13), 13)) FROM bytes;

SELECT 'Nullable';
SELECT sum(xxHash64(x)), sum(xxHash64Spark(x)), sum(xxh3(x)), countIf(xxHash64Spark(x) = 42)
FROM (SELECT if(l % 3 = 0, NULL, s) AS x FROM strings);

SELECT 'LowCardinality';
SELECT sum(xxHash64(toLowCardinality(s))), sum(xxHash64Spark(toLowCardinality(s))), sum(xxh3(toLowCardinality(s))) FROM strings;

SELECT 'Several arguments';
SELECT sum(xxHash64(s, l)), sum(xxHash64(l, s)), sum(xxHash64(s, reverse(s))), sum(xxHash64(s, 'abc')), sum(xxHash64('abc', s)) FROM strings;
SELECT sum(xxh3(s, l)), sum(xxh3(l, s)), sum(xxh3(s, reverse(s))), sum(xxh3(s, 'abc')), sum(xxh3('abc', s)) FROM strings;

SELECT 'Constants';
SELECT arrayMap(n -> xxHash64(substring(base, 1, n)), [0, 1, 7, 8, 31, 32, 33, 256]) FROM bytes;
SELECT xxHash64(''), xxHash64('a'), xxHash64('ClickHouse'), xxHash64Spark(''), xxHash64Spark('ClickHouse'), xxh3(''), xxh3('ClickHouse');
