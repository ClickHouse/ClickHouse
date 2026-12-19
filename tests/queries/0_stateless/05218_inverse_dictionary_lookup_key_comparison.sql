-- Tags: no-replicated-database
-- The `EXPLAIN` output contains database-specific identifiers.

SET optimize_inverse_dictionary_lookup = 1;

CREATE TABLE comparison_source (k UInt16, s String, attr String) ENGINE = Memory;
INSERT INTO comparison_source VALUES (1, 'a', 'hit'), (2, 'b', 'hit'), (3, 'a', 'other');
CREATE DICTIONARY comparison_single (k UInt16, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'comparison_source')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE DICTIONARY comparison_simple (k UInt64, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'comparison_source')) LAYOUT(HASHED()) LIFETIME(0);
CREATE DICTIONARY comparison_first (k UInt16, s String, attr String DEFAULT '')
PRIMARY KEY k, s SOURCE(CLICKHOUSE(TABLE 'comparison_source')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE DICTIONARY comparison_second (s String, k UInt16, attr String DEFAULT '')
PRIMARY KEY s, k SOURCE(CLICKHOUSE(TABLE 'comparison_source')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE comparison_probes
(
    k UInt8,
    w UInt32,
    s String,
    narrow Tuple(UInt8, String),
    wide Tuple(UInt32, String),
    reversed Tuple(String, UInt32)
) ENGINE = Memory;
INSERT INTO comparison_probes VALUES
    (1, 1, 'a', (1, 'a'), (1, 'a'), ('a', 1)),
    (2, 2, 'b', (2, 'b'), (2, 'b'), ('b', 2)),
    (4, 4, 'a', (4, 'a'), (4, 'a'), ('a', 4));

-- Widening comparisons preserve the lookup for scalar keys, tuple calls, and tuple columns.
-- These plans also exercise SQL serialization of optimized expressions.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_single', 'attr', tuple(k)) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_first', 'attr', narrow) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_simple', 'attr', w) = 'other';

-- Narrowing conversions keep the original lookup in serialized SQL for every key shape.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_single', 'attr', tuple(w)) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_first', 'attr', (w, s)) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_first', 'attr', wide) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_second', 'attr', (s, w)) = 'other';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_second', 'attr', reversed) = 'other';

-- Parsing a string key also retains the lookup, including for a simple-key dictionary.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT k FROM comparison_probes WHERE dictGet('comparison_simple', 'attr', toString(k)) = 'other';

SELECT k,
    dictGet('comparison_single', 'attr', tuple(k)) = 'hit',
    dictGet('comparison_single', 'attr', tuple(w)) = 'hit',
    dictGet('comparison_simple', 'attr', w) = 'hit',
    dictGet('comparison_simple', 'attr', toString(k)) = 'hit',
    dictGet('comparison_first', 'attr', narrow) = 'hit',
    dictGet('comparison_first', 'attr', wide) = 'hit',
    dictGet('comparison_second', 'attr', reversed) = 'hit'
FROM comparison_probes ORDER BY k;
SELECT k,
    dictGet('comparison_single', 'attr', tuple(k)) = 'hit',
    dictGet('comparison_single', 'attr', tuple(w)) = 'hit',
    dictGet('comparison_simple', 'attr', w) = 'hit',
    dictGet('comparison_simple', 'attr', toString(k)) = 'hit',
    dictGet('comparison_first', 'attr', narrow) = 'hit',
    dictGet('comparison_first', 'attr', wide) = 'hit',
    dictGet('comparison_second', 'attr', reversed) = 'hit'
FROM comparison_probes ORDER BY k SETTINGS optimize_inverse_dictionary_lookup = 0;

-- A conversion error is preserved even when no dictionary attribute matches the predicate.
INSERT INTO comparison_probes VALUES (5, 65536, 'a', (5, 'a'), (65536, 'a'), ('a', 65536));
SELECT count() FROM comparison_probes WHERE dictGet('comparison_single', 'attr', tuple(w)) = 'missing'; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM comparison_probes WHERE dictGet('comparison_first', 'attr', wide) = 'missing'; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM comparison_probes WHERE dictGet('comparison_second', 'attr', reversed) = 'missing'; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM comparison_probes WHERE dictGet('comparison_single', 'attr', tuple(w)) = 'missing'
SETTINGS optimize_inverse_dictionary_lookup = 0; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM comparison_probes WHERE dictGet('comparison_first', 'attr', wide) = 'missing'
SETTINGS optimize_inverse_dictionary_lookup = 0; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM comparison_probes WHERE dictGet('comparison_second', 'attr', reversed) = 'missing'
SETTINGS optimize_inverse_dictionary_lookup = 0; -- { serverError CANNOT_CONVERT_TYPE }

DROP TABLE comparison_probes;
DROP DICTIONARY comparison_second;
DROP DICTIONARY comparison_first;
DROP DICTIONARY comparison_simple;
DROP DICTIONARY comparison_single;
DROP TABLE comparison_source;

-- A probe or a constant of another type is compared without the lookup's conversion only for integers:
-- `IN` converts the constant to the probe type, `=` pads a `FixedString` compared with a `String`.
CREATE TABLE typed_source_dt (k DateTime('UTC'), attr String) ENGINE = Memory;
INSERT INTO typed_source_dt VALUES ('2024-01-01 00:00:00', 'single'), ('2024-01-01 12:00:00', 'many'), ('2024-01-02 12:00:00', 'many');
CREATE DICTIONARY typed_dt (k DateTime('UTC'), attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_dt')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE typed_source_dec (k Decimal(18, 2), attr String) ENGINE = Memory;
INSERT INTO typed_source_dec VALUES (1.50, 'many'), (2.50, 'many');
CREATE DICTIONARY typed_dec (k Decimal(18, 2), attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_dec')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE typed_source_str (k String, attr String) ENGINE = Memory;
INSERT INTO typed_source_str VALUES ('a\0', 'single'), ('a', 'other'), ('b\0', 'many'), ('c\0', 'many');
CREATE DICTIONARY typed_str (k String, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_str')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE typed_source_u64 (k UInt64, attr String) ENGINE = Memory;
INSERT INTO typed_source_u64 VALUES (1, 'many'), (2, 'many'), (3, 'other');
CREATE DICTIONARY typed_simple (k UInt64, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_u64')) LAYOUT(HASHED()) LIFETIME(0);
CREATE TABLE typed_source_u16 (k UInt16, attr String) ENGINE = Memory;
INSERT INTO typed_source_u16 VALUES (1, 'one'), (2, 'two'), (3, 'two');
CREATE DICTIONARY typed_u16 (k UInt16, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_u16')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE typed_source_bool (k Bool, attr String) ENGINE = Memory;
INSERT INTO typed_source_bool VALUES (true, 'yes'), (false, 'no');
CREATE DICTIONARY typed_bool_key (k Bool, attr String DEFAULT '')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'typed_source_bool')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE TABLE typed_source_attr (id UInt64, s String, b Bool, sb SimpleAggregateFunction(any, Bool)) ENGINE = Memory;
INSERT INTO typed_source_attr VALUES (1, 'a\0', true, true), (2, 'a', false, false), (3, 'a\0\0\0', false, false);
CREATE DICTIONARY typed_attr (id UInt64, s String DEFAULT '', b Bool, sb SimpleAggregateFunction(any, Bool))
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'typed_source_attr')) LAYOUT(HASHED()) LIFETIME(0);
CREATE TABLE typed_probes (id UInt64, d Date, i Int32, fs FixedString(4), w UInt32, u UInt8) ENGINE = Memory;
INSERT INTO typed_probes VALUES (1, '2024-01-01', 1, 'a', 1, 0), (2, '2024-01-02', 2, 'b', 2, 1), (3, '2024-01-03', 3, 'c', 4, 2);

EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_dt', 'attr', d) = 'many';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_str', 'attr', fs) = 'many';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_bool_key', 'attr', u) LIKE 'ye%';
-- Integer widening keeps the `IN` constant fold.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_simple', 'attr', w) = 'many';

SELECT id,
    dictGet('typed_dt', 'attr', d) = 'many',
    dictGet('typed_dt', 'attr', d) = 'single',
    dictGet('typed_dec', 'attr', i) = 'many',
    dictGet('typed_str', 'attr', fs) = 'single',
    dictGet('typed_str', 'attr', fs) = 'many',
    dictGet('typed_str', 'attr', fs) = 'other',
    dictGet('typed_simple', 'attr', w) = 'many',
    dictGet('typed_bool_key', 'attr', u) LIKE 'ye%',
    dictGet('typed_bool_key', 'attr', reinterpret(u, 'Bool')) LIKE 'ye%',
    dictGet('typed_u16', 'attr', reinterpret(u, 'Bool')) = 'two',
    dictGet('typed_u16', 'attr', reinterpret(u, 'SimpleAggregateFunction(any, Bool)')) = 'two'
FROM typed_probes ORDER BY id;
SELECT id,
    dictGet('typed_dt', 'attr', d) = 'many',
    dictGet('typed_dt', 'attr', d) = 'single',
    dictGet('typed_dec', 'attr', i) = 'many',
    dictGet('typed_str', 'attr', fs) = 'single',
    dictGet('typed_str', 'attr', fs) = 'many',
    dictGet('typed_str', 'attr', fs) = 'other',
    dictGet('typed_simple', 'attr', w) = 'many',
    dictGet('typed_bool_key', 'attr', u) LIKE 'ye%',
    dictGet('typed_bool_key', 'attr', reinterpret(u, 'Bool')) LIKE 'ye%',
    dictGet('typed_u16', 'attr', reinterpret(u, 'Bool')) = 'two',
    dictGet('typed_u16', 'attr', reinterpret(u, 'SimpleAggregateFunction(any, Bool)')) = 'two'
FROM typed_probes ORDER BY id SETTINGS optimize_inverse_dictionary_lookup = 0;

-- An attribute compared with a constant of another type is matched by the dictionary subquery, not by `dictGetKeys`.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_attr', 's', id) = toFixedString('a', 4);
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = CAST(2 AS Nullable(UInt8));
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = true;

SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 's', id) = toFixedString('a', 4) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 's', id) = toFixedString('a', 4) ORDER BY id)
SETTINGS optimize_inverse_dictionary_lookup = 0;
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = CAST(2 AS Nullable(UInt8)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = CAST(2 AS Nullable(UInt8)) ORDER BY id)
SETTINGS optimize_inverse_dictionary_lookup = 0;
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'sb', id) = CAST(2 AS Nullable(UInt8)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'sb', id) = CAST(2 AS Nullable(UInt8)) ORDER BY id)
SETTINGS optimize_inverse_dictionary_lookup = 0;
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = 1 ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM typed_probes WHERE dictGet('typed_attr', 'b', id) = 1 ORDER BY id)
SETTINGS optimize_inverse_dictionary_lookup = 0;

-- `Date` to `DateTime` is not total: the lookup's conversion error is preserved.
INSERT INTO typed_probes VALUES (4, '2149-01-01', 4, 'd', 5, 0);
SELECT count() FROM typed_probes WHERE dictGet('typed_dt', 'attr', d) = 'single'; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM typed_probes WHERE dictGet('typed_dt', 'attr', d) LIKE 'm%'; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM typed_probes WHERE dictGet('typed_dt', 'attr', d) = 'single'
SETTINGS optimize_inverse_dictionary_lookup = 0; -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM typed_probes WHERE dictGet('typed_dt', 'attr', d) LIKE 'm%'
SETTINGS optimize_inverse_dictionary_lookup = 0; -- { serverError CANNOT_CONVERT_TYPE }

DROP TABLE typed_probes;
DROP DICTIONARY typed_attr;
DROP DICTIONARY typed_bool_key;
DROP DICTIONARY typed_u16;
DROP DICTIONARY typed_simple;
DROP DICTIONARY typed_str;
DROP DICTIONARY typed_dec;
DROP DICTIONARY typed_dt;
DROP TABLE typed_source_attr;
DROP TABLE typed_source_bool;
DROP TABLE typed_source_u16;
DROP TABLE typed_source_u64;
DROP TABLE typed_source_str;
DROP TABLE typed_source_dec;
DROP TABLE typed_source_dt;
