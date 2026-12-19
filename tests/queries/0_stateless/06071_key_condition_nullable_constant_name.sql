-- A `Nullable` constant that is not NULL, or a `LowCardinality` constant, matches the plain constant of a key expression only
-- if all functions between the constant and the matched expression give the same values for both. Each query must return
-- the same result as without the index.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, toNullable(1)) SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'key Nullable, cityHash64', count() FROM t_pk WHERE cityHash64(x, 1) = (SELECT cityHash64(x, 1) FROM t_pk WHERE x = 1);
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

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY concat(toString(x), 'a') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'query LowCardinality, concat uses key', count() FROM t_pk WHERE concat(toString(x), toLowCardinality('a')) = '1a' SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

-- `byteSize` depends on the representation of the column, so a key or an index cannot use it.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(byteSize(x, 1)); -- { serverError BAD_ARGUMENTS }
