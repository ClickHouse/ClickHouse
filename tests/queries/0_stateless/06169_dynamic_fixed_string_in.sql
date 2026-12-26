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

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT ('ab', 1) = (x, 1), ('ab', 1) IN ((x, 1)), ('ab', 1) IN (SELECT x, 1),
       ('ab', 2) NOT IN (SELECT x, 1), tuple('ab') IN (SELECT tuple(x));

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x, CAST(toFixedString('c', 4) AS Dynamic) AS y
SELECT ('ab', 'c') IN ((x, y)), ('ab', 'c') IN (SELECT x, y), ('ab', 'd') IN (SELECT x, y);

WITH CAST(toFixedString('ab', 2) AS Dynamic) AS x
SELECT s IN (x, NULL), n IN (x, NULL)
FROM (SELECT materialize('ab') AS s, materialize(CAST(NULL AS Nullable(String))) AS n)
SETTINGS transform_null_in = 1;

-- Packed tuples, mixed alternatives, shared variants and nullable probes.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT tuple('ab') IN (tuple(x)), tuple('ab') NOT IN (tuple(x)), tuple('ab') IN (SELECT tuple(x));
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT ('ab', 1) IN ((x, 1),('xy', 2)), ('xy', 2) IN ((x, 1),('xy', 2)), ('xy\0',2) IN ((x, 1),('xy', 2));
WITH CAST(toFixedString('ab', 3) AS Dynamic(max_types=0)) AS x
SELECT ('ab', 1) IN ((x, 1)), ('ab', 1) IN (SELECT x, 1);
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (toNullable('ab'), 1) IN ((x, 1)), (toLowCardinality('ab'), 1) IN (SELECT x, 1);
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (toNullable('ab'), 1) IN ((x, 1)), (CAST(NULL AS Nullable(String)), 1) IN ((x, 1),(NULL,1)) SETTINGS transform_null_in=1;

-- Probe across a batch boundary. Compare the fields separately so trailing zeros
-- are handled by the String / FixedString comparison for each Dynamic value.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x,
     arrayElement(['ab', 'ab\0', 'ab\0\0', 'ab\0z', 'ac', ''], number % 6 + 1) AS s,
     number % 5 AS u
SELECT countIf((s = x AND u = 1) != ((s, u) IN ((x, 1)))),
       countIf((s = x AND u = 1) = ((s, u) NOT IN (SELECT x, 1)))
FROM numbers(10000);

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT tuple(toNullable('ab')) = tuple(x),
       tuple(toNullable('ab')) IN (tuple(x)),
       tuple(toNullable('ab')) IN (SELECT tuple(x));
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (tuple('ab'), 1) = (tuple(x), 1),
       (tuple('ab'), 1) IN ((tuple(x), 1)),
       (tuple('ab'), 1) IN (SELECT tuple(x), 1);

DROP TABLE IF EXISTS review_bloom;
CREATE TABLE review_bloom (s String, n UInt8,
    INDEX bf s TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO review_bloom VALUES ('ab\0\0', 1);
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_bloom WHERE (s, n) IN ((x, 1))
SETTINGS use_skip_indexes = 0;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_bloom WHERE (s, n) IN ((x, 1))
SETTINGS use_skip_indexes = 1;
DROP TABLE review_bloom;

-- Traverse all leaves, but retain range checks for the other tuple fields.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT tuple(toLowCardinality('ab')) IN (tuple(x)), tuple(toLowCardinality('ab')) IN (SELECT tuple(x));
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT tuple(tuple('ab')) IN (tuple(tuple(x))), tuple(tuple('ab')) IN (SELECT tuple(tuple(x)));
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (('ab', 1), 2) IN (((x,1),2)), (('ab', 1), 2) IN (SELECT (x,1), 2);
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (tuple('ab'), 1) IN ((tuple(x), 1), (tuple('zz'), 2)), (tuple('zz'), 2) IN ((tuple(x),1), (tuple('zz'), 2));

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (('ab', toUInt8(1)), 2) IN (((x, 257), 2)), (('ab', toUInt8(1)), 2) IN (((x, 1), 2));

-- A packed tuple key must keep both spellings accepted by IN.
DROP TABLE IF EXISTS review_dynamic_tuple_pk;
CREATE TABLE review_dynamic_tuple_pk (k Tuple(s String, n UInt8))
ENGINE = MergeTree ORDER BY tuple(k) SETTINGS index_granularity = 1;
INSERT INTO review_dynamic_tuple_pk VALUES (('ab', 1)), (('ab\0\0', 1)), (('ac', 1));
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_dynamic_tuple_pk WHERE k IN ((x, 1))
SETTINGS use_primary_key = 0;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_dynamic_tuple_pk WHERE k IN ((x, 1))
SETTINGS use_primary_key = 1;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_dynamic_tuple_pk WHERE k IN (SELECT x, 1)
SETTINGS use_primary_key = 0;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM review_dynamic_tuple_pk WHERE k IN (SELECT x, 1)
SETTINGS use_primary_key = 1;
DROP TABLE review_dynamic_tuple_pk;

-- Keep FixedString widths through nullable tuples, including when NULL participates in the set.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT toNullable(tuple('ab')) = toNullable(tuple(x)),
       toNullable(tuple('ab')) IN (toNullable(tuple(x))),
       toNullable(tuple('ab')) IN (SELECT toNullable(tuple(x))) SETTINGS transform_null_in = 0;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT toNullable(tuple('ab')) IN (toNullable(tuple(x))),
       toNullable(tuple('ab')) IN (SELECT toNullable(tuple(x)))
SETTINGS transform_null_in = 1;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT toNullable(tuple('ab', 1)) IN (toNullable(tuple(x, 1))),
       toNullable(tuple('ab', 1)) IN (SELECT toNullable(tuple(x, 1))),
       toNullable(tuple('ab', 2)) IN (SELECT toNullable(tuple(x, 1)))
SETTINGS transform_null_in = 1;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (toNullable(tuple('ab')), 1) IN ((toNullable(tuple(x)), 1)),
       (toNullable(tuple('ab')), 1) IN (SELECT toNullable(tuple(x)), 1);
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x,
     if(number = 0, NULL, tuple(if(number = 1, 'ab', 'ac'))) AS k
SELECT number, k IN (toNullable(tuple(x))), k IN (SELECT toNullable(tuple(x))),
       k IN (toNullable(tuple(x)), NULL), k NOT IN (toNullable(tuple(x)), NULL)
FROM numbers(3) ORDER BY number SETTINGS transform_null_in = 1;

-- Rejecting the out-of-range second field must not change NULL membership.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x,
     CAST(NULL AS Nullable(String)) AS s,
     toUInt8(number + 1) AS n
SELECT (s, n) IN ((x, 257), (NULL, 1)),
       (s, n) IN ((NULL, 1)),
       (s, toUInt8(1)) IN ((x, 257), (NULL, 1))
FROM numbers(2) ORDER BY number SETTINGS transform_null_in = 1;
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT (toNullable('ab'), toUInt8(1)) IN ((x, 257), ('ab', 1)), (toNullable('ab'), toUInt8(1)) IN ((x, 257), ('ab\0', 1))
SETTINGS transform_null_in = 1;

-- A promoted tuple leaf must retain matches for ordinary dictionary strings.
WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT tuple(toLowCardinality('c')) IN (tuple(x), tuple('c')),
       tuple(toLowCardinality('c')) NOT IN (tuple(x), tuple('c'));

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x,
     toLowCardinality(if(number = 0, 'c', if(number = 1, 'ab', 'd'))) AS s
SELECT tuple(s) IN [tuple(x), tuple('c')], tuple(s) NOT IN (tuple(x), tuple('c')),
       tuple(tuple(s), 1) IN ((tuple(x), 1), (tuple('c'), 1)),
       tuple(toLowCardinality(toNullable(s))) IN (tuple(x), tuple('c'))
FROM numbers(3) ORDER BY number;

-- A Variant key keeps NULL as a value in both conversion passes.
WITH CAST(NULL AS Variant(UInt64, String)) AS d
SELECT (materialize('ab'), materialize(d)) IN (('ab', d), ('ab', CAST(1::UInt64 AS Variant(UInt64, String))))
SETTINGS transform_null_in = 0;

WITH CAST(NULL AS Variant(UInt64, String)) AS d
SELECT (materialize('ab'), materialize(d)) IN (('ab', d), ('ab', CAST(1::UInt64 AS Variant(UInt64, String))))
SETTINGS transform_null_in = 1;
