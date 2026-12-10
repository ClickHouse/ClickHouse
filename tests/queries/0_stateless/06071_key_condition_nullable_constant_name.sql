-- A `Nullable` constant that is not NULL, or a `LowCardinality` constant, matches the plain constant of a key expression only
-- if all functions between the constant and the matched expression have the default implementation for `Nullable` and
-- `LowCardinality`. Other functions, such as `byteSize`, return another value. Each query must return the same result
-- as without the index. The tables with `byteSize` do not use sparse columns, because `byteSize` of a sparse column with
-- a `Nullable` argument returns wrong values (also without an index).

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_pk;

-- `Nullable` in the key, plain constant in the query.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(byteSize(x, toNullable(1))) SETTINGS index_granularity = 1, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'key Nullable, byteSize', count() FROM t_pk WHERE byteSize(x, 1) = 9;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, toNullable(1)) SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'key Nullable, cityHash64', count() FROM t_pk WHERE cityHash64(x, 1) = (SELECT cityHash64(x, 1) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

-- `Nullable` in the query, plain constant in the key.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(byteSize(x, 1)) SETTINGS index_granularity = 1, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query Nullable, byteSize', count() FROM t_pk WHERE byteSize(x, toNullable(1)) = 10;
SELECT 'query Nullable, byteSize, enable_analyzer = 0', count() FROM t_pk WHERE byteSize(x, toNullable(1)) = 10 SETTINGS enable_analyzer = 0;
DROP TABLE t_pk;

-- The functions with the default implementation for `Nullable` still use the key.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY x % 19 SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query Nullable, modulo uses key', count() FROM t_pk WHERE x % toNullable(19) = 16 SETTINGS force_primary_key = 1;
SELECT 'query nullIf, modulo uses key', count() FROM t_pk WHERE x % nullIf(19, 0) = 16 SETTINGS force_primary_key = 1;
SELECT 'query scalar subquery, modulo uses key', count() FROM t_pk WHERE x % (SELECT 19) = 16 SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x % 19) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query Nullable, cityHash64 of modulo uses key', count() FROM t_pk WHERE cityHash64(x % toNullable(19)) = cityHash64(toUInt8(16)) SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

-- `Nullable` below a function without the default implementation, and a matched expression above it.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(byteSize(x % 19)) SETTINGS index_granularity = 1, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query Nullable, byteSize of modulo', count() FROM t_pk WHERE byteSize(x % toNullable(19)) = 2;
DROP TABLE t_pk;

-- `LowCardinality`.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(byteSize(x, 'a')) SETTINGS index_granularity = 1, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query LowCardinality, byteSize', count() FROM t_pk
WHERE byteSize(x, toLowCardinality('a')) = (SELECT byteSize(x, toLowCardinality('a')) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY concat(toString(x), 'a') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query LowCardinality, concat uses key', count() FROM t_pk WHERE concat(toString(x), toLowCardinality('a')) = '1a' SETTINGS force_primary_key = 1;
DROP TABLE t_pk;
