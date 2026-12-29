-- A number is compared with a `Bool` key of an `IN` set by its value, as `number IN (true)` and `number = true` do.

SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT true);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number NOT IN (SELECT true);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT CAST(true, 'Nullable(Bool)'));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT toLowCardinality(true));
SELECT arraySort(groupArray(x)) FROM (SELECT toNullable(number) AS x FROM numbers(4)) WHERE x IN (SELECT true);
SELECT arraySort(groupArray(x)) FROM (SELECT toLowCardinality(number) AS x FROM numbers(4)) WHERE x IN (SELECT true);
SELECT arraySort(groupArray(x)) FROM (SELECT toInt8(number) - 2 AS x FROM numbers(4)) WHERE x IN (SELECT true);
SELECT arraySort(groupArray(x)) FROM (SELECT 254 + number AS x FROM numbers(4)) WHERE x IN (SELECT true);
SELECT arraySort(groupArray(x)) FROM (SELECT number / 2 AS x FROM numbers(5)) WHERE x IN (SELECT true);
SELECT nan IN (SELECT true), toInt128(-1) IN (SELECT true), toUInt8(2) IN (SELECT true);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT true, 1);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE nullIn(number, (SELECT true));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT true) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(ifNull(toString(x), 'NULL'))) FROM (SELECT if(number = 3, NULL, number) AS x FROM numbers(4))
    WHERE x IN (SELECT CAST(NULL, 'Nullable(Bool)') UNION ALL SELECT true) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT true) SETTINGS max_bytes_before_external_set = 1;
SELECT arraySort(groupArray(number)) FROM remote('127.0.0.2', numbers(4)) WHERE number GLOBAL IN (SELECT true);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT anySimpleState(true));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT true) SETTINGS rewrite_in_to_join = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number NOT IN (SELECT true) SETTINGS rewrite_in_to_join = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT anySimpleState(true), 1) SETTINGS rewrite_in_to_join = 1;

DROP TABLE IF EXISTS t_bool_set;
CREATE TABLE t_bool_set (b Bool) ENGINE = Set;
INSERT INTO t_bool_set VALUES (true);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN t_bool_set;

DROP TABLE IF EXISTS t_bool_in_key;
CREATE TABLE t_bool_in_key (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_bool_in_key SELECT number FROM numbers(4);
SELECT arraySort(groupArray(x)) FROM t_bool_in_key WHERE x IN (SELECT true) SETTINGS use_primary_key = 0;
SELECT arraySort(groupArray(x)) FROM t_bool_in_key WHERE x IN (SELECT true) SETTINGS use_primary_key = 1;
SELECT arraySort(groupArray(x)) FROM t_bool_in_key WHERE x NOT IN (SELECT true) SETTINGS use_primary_key = 1;

-- A `Variant` reaches the set as a whole in a multi-column key and in the null-aware membership.
DROP TABLE IF EXISTS t_bool_in_variant;
CREATE TABLE t_bool_in_variant (x Variant(UInt64, Float64, String)) ENGINE = Memory SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO t_bool_in_variant VALUES (0), (1), (2), (300), (0.5), ('true'), ('abc'), (NULL);
SELECT arraySort(groupArray(if(isNull(x), 'NULL', toString(x)))) FROM t_bool_in_variant WHERE (x, 1) IN (SELECT true, 1);
SELECT arraySort(groupArray(if(isNull(x), 'NULL', toString(x)))) FROM t_bool_in_variant WHERE (x, 1) NOT IN (SELECT true, 1);
SELECT arraySort(groupArray(if(isNull(x), 'NULL', toString(x)))) FROM t_bool_in_variant WHERE nullIn(x, (SELECT true));
SELECT arraySort(groupArray(if(isNull(x), 'NULL', toString(x)))) FROM t_bool_in_variant WHERE x IN (SELECT true) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(if(isNull(x), 'NULL', toString(x)))) FROM t_bool_in_variant WHERE x NOT IN (SELECT true) SETTINGS transform_null_in = 1;

-- A `Bool` holding the byte 2 is `true` for a `Bool` key, also one inside `SimpleAggregateFunction`, also with `rewrite_in_to_join`.
DROP TABLE IF EXISTS t_bool_byte;
CREATE TABLE t_bool_byte (b Bool) ENGINE = Memory;
INSERT INTO t_bool_byte SELECT reinterpret(toUInt8(2), 'Bool');
SELECT b IN (SELECT true), b IN (SELECT anySimpleState(true)), b NOT IN (SELECT true), b NOT IN (SELECT anySimpleState(true)) FROM t_bool_byte;
SELECT b IN (SELECT anySimpleState(true)), b NOT IN (SELECT anySimpleState(true)), (b, 1) IN (SELECT anySimpleState(true), 1)
    FROM t_bool_byte SETTINGS rewrite_in_to_join = 1, allow_correlated_subqueries = 1;
DROP TABLE IF EXISTS t_saf_bool_byte;
CREATE TABLE t_saf_bool_byte (b SimpleAggregateFunction(any, Bool)) ENGINE = Memory;
INSERT INTO t_saf_bool_byte SELECT reinterpret(toUInt8(2), 'Bool');
SELECT count() FROM t_saf_bool_byte WHERE b IN (SELECT anySimpleState(true)) SETTINGS rewrite_in_to_join = 1, allow_correlated_subqueries = 1;
SELECT count() FROM t_saf_bool_byte WHERE b NOT IN (SELECT anySimpleState(true)) SETTINGS rewrite_in_to_join = 1, allow_correlated_subqueries = 1;

-- A JOIN compares the bytes, also through the `Set` of its exact runtime filter.
DROP TABLE IF EXISTS t_bool_join_left;
DROP TABLE IF EXISTS t_bool_join_right;
DROP TABLE IF EXISTS t_bool_join_canonical;
CREATE TABLE t_bool_join_left (b SimpleAggregateFunction(any, Bool)) ENGINE = Memory;
CREATE TABLE t_bool_join_right (b SimpleAggregateFunction(any, Bool)) ENGINE = Memory;
CREATE TABLE t_bool_join_canonical (b SimpleAggregateFunction(any, Bool)) ENGINE = Memory;
INSERT INTO t_bool_join_left SELECT reinterpret(toUInt8(number + 2), 'Bool') FROM numbers(2);
INSERT INTO t_bool_join_right SELECT * FROM t_bool_join_left;
INSERT INTO t_bool_join_canonical VALUES (false), (true);
SELECT count() FROM t_bool_join_left INNER JOIN t_bool_join_right USING b
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    join_runtime_filter_from_fixed_hash_table = 0;
SELECT count() FROM t_bool_join_left LEFT ANTI JOIN t_bool_join_canonical USING b
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    join_runtime_filter_from_fixed_hash_table = 0;

DROP TABLE t_bool_set;
DROP TABLE t_bool_in_key;
DROP TABLE t_bool_in_variant;
DROP TABLE t_bool_byte;
DROP TABLE t_saf_bool_byte;
DROP TABLE t_bool_join_left;
DROP TABLE t_bool_join_right;
DROP TABLE t_bool_join_canonical;

-- The elements of a tuple follow the same rules as separate keys.
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT (true, 1));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) NOT IN (SELECT (true, 1));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (toNullable(number), 1) IN (SELECT (true, 1));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE ((number, 1), 2) IN (SELECT ((true, 1), 2));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE ((number, 1), 2) IN (SELECT (true, 1), 2);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT (anySimpleState(true), 1));
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT (true, 1)) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (number, 1) IN (SELECT (true, 1)) SETTINGS rewrite_in_to_join = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE [number] IN (SELECT [true]);

-- Every nonzero byte of a stored `Bool` is `true`, as a key, in a tuple, and in the set.
DROP TABLE IF EXISTS t_bool_bytes;
CREATE TABLE t_bool_bytes (b Bool) ENGINE = Memory;
INSERT INTO t_bool_bytes SELECT reinterpret(toUInt8(number), 'Bool') FROM numbers(4);
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE (b, 1) IN (SELECT true, 1);
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE (b, 1) IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE (b, 1) NOT IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE b IN (SELECT b FROM t_bool_bytes WHERE toUInt8(b) = 2);
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE (b, 1) IN (SELECT (b, 1) FROM t_bool_bytes WHERE toUInt8(b) = 2);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE number IN (SELECT b FROM t_bool_bytes WHERE toUInt8(b) = 2);

-- A literal number other than 0 and 1 is not a `Bool`.
SELECT true IN (2), true NOT IN (2), true IN (2, 1), (true, 1) IN ((2, 1)), ((true, 1), 2) IN (((2, 1), 2)), true IN (NULL, 2);

-- A nested tuple in a literal is converted by position, and only its numbers in place of a `Bool` are checked.
WITH tuple(CAST((2, true), 'Tuple(a UInt8, b Bool)')) AS key, tuple(CAST((2, true), 'Tuple(b UInt8, a Bool)')) AS literal
SELECT key IN (literal), key NOT IN (literal);
WITH tuple(CAST((true, 1), 'Tuple(a Bool, b UInt8)')) AS key, tuple(CAST((2, true), 'Tuple(b Float64, a Bool)')) AS literal
SELECT key IN (literal), key NOT IN (literal);
SELECT ((true, [reinterpret(toUInt8(2), 'Bool')]), 1) IN (((true, [2]), 1));

-- The bytes are compared with `transform_null_in = 1`, and always in arrays and maps, also with a `UInt8`.
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE b IN (2) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM t_bool_bytes WHERE (b, 1) NOT IN ((2, 1)) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE toUInt8(number) IN (SELECT b FROM t_bool_bytes WHERE toUInt8(b) = 2) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE (toUInt8(number), 1) IN (SELECT (b, 1) FROM t_bool_bytes WHERE toUInt8(b) = 2) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE toNullable(toUInt8(number)) IN (SELECT true) SETTINGS transform_null_in = 1;
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE [toUInt8(number)] IN (SELECT [b] FROM t_bool_bytes WHERE toUInt8(b) = 2);
SELECT arraySort(groupArray(number)) FROM numbers(4) WHERE map('k', toUInt8(number)) IN (SELECT map('k', b) FROM t_bool_bytes WHERE toUInt8(b) = 2);

-- A JOIN compares the bytes of a `Bool` in a tuple too, also through the `Set` of its exact runtime filter.
SELECT count() FROM (SELECT (b, 1) AS t FROM t_bool_bytes WHERE toUInt8(b) >= 2) AS l LEFT ANTI JOIN (SELECT (b, 1) AS t FROM t_bool_bytes WHERE toUInt8(b) < 2) AS r ON l.t = r.t
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    join_runtime_filter_from_fixed_hash_table = 0;

DROP TABLE t_bool_bytes;
