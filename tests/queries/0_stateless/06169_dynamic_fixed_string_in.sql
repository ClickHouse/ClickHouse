WITH CAST(toFixedString('ab', 2) AS Dynamic) AS x
SELECT 'ab' = x, 'ab' IN (x), 'ab' IN (SELECT x);

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT 'ab' = x, 'ab' IN (x), 'ab' IN (SELECT x);

WITH CAST('ab' AS Dynamic) AS x
SELECT 'ab' = x, 'ab' IN (x), 'ab' IN (SELECT x);

-- A shared variant holds the FixedString when max_types is zero. Embedded zeros are significant.
WITH CAST(toFixedString('a\0b', 4) AS Dynamic(max_types = 0)) AS x
SELECT hex(s), s = x, s IN [x], s IN (SELECT x), s NOT IN (SELECT x)
FROM (SELECT arrayJoin(['a', 'a\0b', 'a\0b\0\0', 'a\0b\0c']) AS s)
ORDER BY s;

-- Only a FixedString alternative permits padding. The String alternative still compares exact bytes.
WITH CAST(toFixedString('a', 2) AS Dynamic) AS padded, CAST('b\0' AS Dynamic) AS exact
SELECT hex(s), s IN (padded, exact), s IN (SELECT arrayJoin([padded, exact]))
FROM (SELECT arrayJoin(['a', 'a\0\0', 'b', 'b\0', 'b\0\0']) AS s)
ORDER BY s;

-- A second occupied width and an unrelated Dynamic alternative.
WITH CAST(toFixedString('a', 2) AS Dynamic) AS a, CAST(toFixedString('bc', 5) AS Dynamic) AS bc
SELECT hex(s), s IN (a, bc), s IN (SELECT arrayJoin([a, bc, CAST(toUInt8(1) AS Dynamic)]))
FROM (SELECT arrayJoin(['a', 'bc', '1', 'c']) AS s)
ORDER BY s;

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT ifNull(s, 'NULL'), s IN (x, NULL), s IN (SELECT arrayJoin([x, CAST(NULL AS Dynamic)]))
FROM (SELECT arrayJoin([CAST(NULL AS Nullable(String)), 'ab', 'ac']) AS s)
ORDER BY s NULLS FIRST
SETTINGS transform_null_in = 1;

WITH CAST(toFixedString('', 2) AS Dynamic) AS x
SELECT empty(ifNull(s, '')), isNull(s), s IN (x), s IN (SELECT x)
FROM (SELECT arrayJoin([CAST(NULL AS Nullable(String)), '']) AS s)
ORDER BY s NULLS FIRST
SETTINGS transform_null_in = 1;

-- A bloom filter and a primary key cannot prune with a single String spelling of a FixedString.
DROP TABLE IF EXISTS dynamic_fixed_string_in;
CREATE TABLE dynamic_fixed_string_in (s String, INDEX bf s TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO dynamic_fixed_string_in VALUES ('ab'), ('ab\0\0'), ('ac');
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT hex(s) FROM dynamic_fixed_string_in WHERE s IN (x) ORDER BY s;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT hex(s) FROM dynamic_fixed_string_in WHERE s IN (SELECT x) ORDER BY s;
DROP TABLE dynamic_fixed_string_in;
