-- Tags: shard

-- `IN` must find the rows of a `Variant` alternative that contains `LowCardinality`.
DROP TABLE IF EXISTS t_variant_in;
DROP TABLE IF EXISTS t_variant_in_set;

CREATE TABLE t_variant_in (id UInt8, v Variant(LowCardinality(String), UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_variant_in SELECT 1, 'x'::LowCardinality(String);
INSERT INTO t_variant_in SELECT 2, 42::UInt64;
INSERT INTO t_variant_in SELECT 3, NULL;
INSERT INTO t_variant_in SELECT 4, 'y'::LowCardinality(String);
OPTIMIZE TABLE t_variant_in FINAL;

SELECT 'literal';
SELECT id, v IN ('x', 'z'), v NOT IN ('x', 'z'), toTypeName(v IN ('x', 'z')) FROM t_variant_in ORDER BY id;
SELECT id FROM t_variant_in WHERE v IN ('x') ORDER BY id;
SELECT id FROM t_variant_in WHERE v NOT IN ('x') ORDER BY id;

SELECT 'subquery';
SELECT id, v IN (SELECT v FROM t_variant_in WHERE id != 4), v NOT IN (SELECT v FROM t_variant_in WHERE id != 4) FROM t_variant_in ORDER BY id;
SELECT id, v GLOBAL IN (SELECT v FROM t_variant_in WHERE id != 4) FROM t_variant_in ORDER BY id;

SELECT 'set table';
CREATE TABLE t_variant_in_set (v Variant(LowCardinality(String), UInt64)) ENGINE = Set;
INSERT INTO t_variant_in_set SELECT v FROM t_variant_in WHERE id != 4;
SELECT id, v IN t_variant_in_set FROM t_variant_in ORDER BY id;

SELECT 'key with more alternatives';
SELECT id, v IN (SELECT v::Variant(LowCardinality(String), UInt64, Date) FROM t_variant_in WHERE id != 4) FROM t_variant_in ORDER BY id;

SELECT 'key without one of the alternatives';
SELECT id, v IN (SELECT 42::UInt64::Variant(Date, UInt64)) FROM t_variant_in WHERE id IN (2, 3) ORDER BY id;

SELECT 'constant operand';
SELECT 'x'::LowCardinality(String)::Variant(LowCardinality(String), UInt64) IN ('x'), NULL::Variant(LowCardinality(String), UInt64) IN ('x');

SELECT 'empty set';
SELECT id, v IN (SELECT v FROM t_variant_in WHERE id > 100), v NOT IN (SELECT v FROM t_variant_in WHERE id > 100) FROM t_variant_in ORDER BY id;
SELECT count() FROM t_variant_in WHERE v NOT IN (SELECT v FROM t_variant_in WHERE id > 100);

SELECT 'nested LowCardinality';
SELECT number, v IN (SELECT if(number = 0, ['q'::LowCardinality(String)]::Variant(Array(LowCardinality(String)), UInt32), 5::UInt32::Variant(Array(LowCardinality(String)), UInt32)) FROM numbers(2))
FROM (SELECT number, if(number = 2, ['r'::LowCardinality(String)]::Variant(Array(LowCardinality(String)), UInt32), if(number = 0, ['q'::LowCardinality(String)]::Variant(Array(LowCardinality(String)), UInt32), 5::UInt32::Variant(Array(LowCardinality(String)), UInt32))) AS v FROM numbers(3)) ORDER BY number;
SELECT materialize(map('k'::LowCardinality(String), 1::UInt8)::Variant(Map(LowCardinality(String), UInt8), UInt32)) AS v, v IN (SELECT map('k'::LowCardinality(String), 1::UInt8)::Variant(Map(LowCardinality(String), UInt8), UInt32));

SELECT 'serialized plan';
SELECT id FROM remote('127.0.0.2', currentDatabase(), t_variant_in) WHERE v IN ('x') ORDER BY id SETTINGS serialize_query_plan = 1;
SELECT id FROM remote('127.0.0.2', currentDatabase(), t_variant_in) WHERE v IN (SELECT v FROM t_variant_in WHERE id != 4) ORDER BY id SETTINGS serialize_query_plan = 1;

-- `IN` rejects a dynamic structure, so such an operand is looked up one alternative at a time.
SELECT 'alternative with a dynamic structure';
SELECT number, if(number = 2, NULL, number)::Variant(JSON, UInt64) IN (1) FROM numbers(3) ORDER BY number;

-- The alternatives are compared by type, so `x` in one of them is not equal to `x` in the other.
SELECT 'both String and LowCardinality(String)';
SET allow_suspicious_variant_types = 1;
WITH
    'x'::LowCardinality(String)::Variant(LowCardinality(String), UInt64)::Variant(LowCardinality(String), String, UInt64) AS lc,
    'x'::String::Variant(String, UInt64)::Variant(LowCardinality(String), String, UInt64) AS s
SELECT variantType(lc), variantType(s), materialize(lc) IN (SELECT lc), materialize(s) IN (SELECT s), materialize(lc) IN (SELECT s), materialize(s) IN (SELECT lc);

SELECT 'issue 147428';
SET allow_suspicious_low_cardinality_types = 1;
SELECT materialize(1::UInt8::LowCardinality(UInt8)::Variant(LowCardinality(UInt8), UInt16)) IN (SELECT 1::UInt8::LowCardinality(UInt8)::Variant(LowCardinality(UInt8), UInt16)) SETTINGS transform_null_in = 0;

DROP TABLE t_variant_in_set;
DROP TABLE t_variant_in;
