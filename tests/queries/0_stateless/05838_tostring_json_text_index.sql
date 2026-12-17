-- Tags: no-fasttest, no-parallel-replicas, no-replicated-database, no-random-merge-tree-settings, no-random-settings
-- A text index over JSONAllValues(json) also serves filters that wrap the subcolumn into toString(): it renders
-- the text the index stores, like an explicit CAST. No pruning where the predicate does not compare that text or
-- may fail on a row: rendering format settings, typed FixedString paths, a DateTime-shaped needle on a path that
-- may hold a DateTime without a time zone, casts to another type or an array of it, Nullable subcolumns, type-specific reads,
-- a declared JSON or Dynamic path, a non-finite number in the JSON text of an undeclared path, a preprocessor of the index other than a case conversion, a postprocessor of the index other than a case conversion, a column named like the index one, a column named like a path.
SET enable_json_type = 1;

DROP TABLE IF EXISTS test_tostring_json_text_index;

CREATE TABLE test_tostring_json_text_index
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2;

INSERT INTO test_tostring_json_text_index (id, data) VALUES
    (1, '{"host": "host_aaa", "level": "info"}'),
    (2, '{"host": "host_bbb", "level": "info"}'),
    (3, '{"host": "host_ccc", "level": "warn"}'),
    (4, '{"host": "host_aaa", "level": "warn"}'),
    (5, '{"host": "other_aaa", "level": "info"}'),
    (6, '{"host": "other_bbb", "level": "warn"}'),
    (7, '{"n": 42}'),
    (8, '{}');

SELECT 'results: plain subcolumn';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE data.host = 'host_aaa';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE data.host LIKE '%bbb%';

SELECT 'results: toString-wrapped (index path)';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) = 'host_aaa';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) LIKE '%bbb%';

SELECT 'results: toString-wrapped (brute force, no skip indexes)';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) = 'host_aaa' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) LIKE '%bbb%' SETTINGS use_skip_indexes = 0;

SELECT 'results: toString-wrapped, padded FixedString constant (the tokenizer splits at zero bytes, index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) = toFixedString('host_aaa', 10);
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.host) = toFixedString('host_aaa', 10) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: toString-wrapped, padded FixedString constant (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE toString(data.host) = toFixedString('host_aaa', 10))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: plain subcolumn, absent value';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE data.host = 'absent')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'results: toString-wrapped non-string value';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.n) = '42';
SELECT groupArray(id) FROM test_tostring_json_text_index WHERE toString(data.n) = '42' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: toString-wrapped, absent value';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE toString(data.host) = 'absent')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: toString-wrapped, LIKE';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE toString(data.host) LIKE '%zzz%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: toString-wrapped, absent non-string value';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE toString(data.n) = '999')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: toString-wrapped, a format setting that changes no rendering (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index WHERE toString(data.host) = 'host_aaa' SETTINGS output_format_parquet_batch_size = 2)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index;

SELECT 'render settings: conversion-wrapped predicates must not use the index';

DROP TABLE IF EXISTS test_tostring_json_text_index_dt;
CREATE TABLE test_tostring_json_text_index_dt
(
    id UInt32,
    data JSON(ts DateTime64(6, 'UTC')),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_dt (id, data) VALUES
    (1, '{"ts": "2024-01-01 00:00:00.123000"}'),
    (2, '{"ts": "2024-01-01 00:00:00.123456"}'),
    (3, '{"ts": "2024-01-01 00:00:05.000000"}');

SELECT 'results: DateTime64 path, default settings (index still used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123000';
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123000' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: toString-wrapped DateTime64, default settings (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123000')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;

SELECT 'results: DateTime64 path, cut_trailing_zeros (rendered text differs from indexed text)';
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123';
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE CAST(data.ts, 'String') = '2024-01-01 00:00:00.123';
SELECT groupArray(id) FROM test_tostring_json_text_index_dt WHERE CAST(data.ts, 'String') = '2024-01-01 00:00:00.123' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: toString-wrapped, cut_trailing_zeros (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_dt WHERE toString(data.ts) = '2024-01-01 00:00:00.123')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: CAST-wrapped, cut_trailing_zeros (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_dt WHERE CAST(data.ts, 'String') = '2024-01-01 00:00:00.123')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 0;

DROP TABLE test_tostring_json_text_index_dt;

DROP TABLE IF EXISTS test_tostring_json_text_index_bool;
CREATE TABLE test_tostring_json_text_index_bool
(
    id UInt32,
    data JSON(b Bool),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_bool (id, data) VALUES (1, '{"b": true}');

SELECT 'results: Bool path, cast to a non-String type (the index stores the text, not the value)';
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE CAST(data.b, 'Int8') = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE CAST(data.b, 'Int8') = 1 SETTINGS use_skip_indexes = 0;

SELECT 'results: Bool path, cast to a non-String type under a wrapper (no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE toNullable(CAST(data.b, 'Int8')) = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE toNullable(CAST(data.b, 'Int8')) = 1 SETTINGS use_skip_indexes = 0;
SELECT 'index condition: Bool path, cast to a non-String type under a wrapper (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_bool WHERE toNullable(CAST(data.b, 'Int8')) = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET bool_true_representation = 'YES';

SELECT 'results: Bool path, custom representation';
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE toString(data.b) = 'YES';
SELECT groupArray(id) FROM test_tostring_json_text_index_bool WHERE toString(data.b) = 'YES' SETTINGS use_skip_indexes = 0;

SET bool_true_representation = 'true';

DROP TABLE test_tostring_json_text_index_bool;

SELECT 'typed FixedString path: the index keeps the trailing zero bytes that toString() and CAST drop';
DROP TABLE IF EXISTS test_tostring_json_text_index_fs;
CREATE TABLE test_tostring_json_text_index_fs
(
    id UInt32,
    data JSON(fs FixedString(3)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_fs (id, data) VALUES (1, '{"fs": "a"}'), (2, '{"fs": "abc"}'), (3, '{}');

SELECT 'results: FixedString path, padded value';
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE toString(data.fs) = 'a';
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE toString(data.fs) = 'a' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE CAST(data.fs, 'String') = 'a';
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE CAST(data.fs, 'String') = 'a' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE toString(data.fs) IN ('a', 'abc');
SELECT groupArray(id) FROM test_tostring_json_text_index_fs WHERE toString(data.fs) IN ('a', 'abc') SETTINGS use_skip_indexes = 0;

SELECT 'index condition: FixedString path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_fs WHERE toString(data.fs) = 'a')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_fs WHERE CAST(data.fs, 'String') = 'a')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_fs;

SELECT 'typed Nullable path: toString() keeps NULL, a cast to String does not (no pruning for the cast)';
DROP TABLE IF EXISTS test_tostring_json_text_index_nullable;
CREATE TABLE test_tostring_json_text_index_nullable
(
    id UInt32,
    data JSON(s Nullable(String)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_nullable (id, data) VALUES (1, '{"s": "ab"}'), (2, '{"s": null}'), (3, '{}');

SELECT 'results: Nullable path, toString-wrapped (NULL compares as false)';
SELECT groupArray(id) FROM test_tostring_json_text_index_nullable WHERE toString(data.s) = 'ab';
SELECT groupArray(id) FROM test_tostring_json_text_index_nullable WHERE toString(data.s) = 'ab' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: Nullable path, toString-wrapped (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nullable WHERE toString(data.s) = 'ab')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'index condition: Nullable path, CAST-wrapped (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nullable WHERE CAST(data.s, 'String') = 'ab')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: Nullable path, toNullable(CAST-wrapped) (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nullable WHERE toNullable(CAST(data.s, 'String')) = 'ab')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_nullable;

SELECT 'Nullable JSON column: a path reads as Nullable while the column is NULL';
DROP TABLE IF EXISTS test_tostring_json_text_index_nullable_json;
CREATE TABLE test_tostring_json_text_index_nullable_json
(
    id UInt32,
    data Nullable(JSON(s String)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_nullable_json (id, data) VALUES (1, NULL), (2, '{"s": "ab"}');

SELECT 'results: Nullable JSON column, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_nullable_json WHERE toString(data.s) = 'ab';
SELECT groupArray(id) FROM test_tostring_json_text_index_nullable_json WHERE toString(data.s) = 'ab' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: Nullable JSON column, toString-wrapped (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nullable_json WHERE toString(data.s) = 'ab')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: Nullable JSON column, CAST-wrapped (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nullable_json WHERE CAST(data.s, 'String') = 'ab')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_nullable_json;

SELECT 'typed Variant path with a FixedString alternative: the index keeps the trailing zero bytes';
DROP TABLE IF EXISTS test_tostring_json_text_index_variant;
CREATE TABLE test_tostring_json_text_index_variant
(
    id UInt32,
    data JSON(x Variant(FixedString(3), UInt64)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_variant (id, data) VALUES (1, '{"x": "a"}'), (2, '{"x": 5}');

SELECT 'results: Variant path, FixedString value';
SELECT groupArray(id) FROM test_tostring_json_text_index_variant WHERE toString(data.x) = 'a';
SELECT groupArray(id) FROM test_tostring_json_text_index_variant WHERE toString(data.x) = 'a' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: Variant path with a FixedString alternative (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_variant WHERE toString(data.x) = 'a')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_variant;

SELECT 'type-specific read of a path: a missing or other-typed path reads the type default';
DROP TABLE IF EXISTS test_tostring_json_text_index_typed_read;
CREATE TABLE test_tostring_json_text_index_typed_read
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_typed_read (id, data) VALUES (1, '{}'), (2, '{"x": "str"}'), (3, '{"x": [1, 2]}');

SELECT 'results: type-specific read, needle equal to the default text (no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Int64)`) = '[]';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Int64)`) = '[]' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Int64)`) IN ('[]', 'zz');
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Int64)`) IN ('[]', 'zz') SETTINGS use_skip_indexes = 0;

SELECT 'results: length of a type-specific read (no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`.size0) = '2';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`.size0) = '2' SETTINGS use_skip_indexes = 0;

SELECT 'results: type-specific read, needle other than the default (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`) = '[1,2]';
SELECT groupArray(id) FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`) = '[1,2]' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: type-specific read, needle equal to the default (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Int64)`) = '[]')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: length of a type-specific read (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`.size0) = '2')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: type-specific read, needle other than the default (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_typed_read WHERE toString(data.x.:`Array(Nullable(Int64))`) = '[1,2]')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_typed_read;

SELECT 'a format setting that changes the rendering: the index keeps the default rendering';
DROP TABLE IF EXISTS test_tostring_json_text_index_float;
CREATE TABLE test_tostring_json_text_index_float
(
    id UInt32,
    data JSON(f Array(Float64)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_float (id, data) VALUES (1, '{"f": [1.5, 0.25]}'), (2, '{}');

SET output_format_float_precision = 1;

SELECT 'results: Array(Float64) path, output_format_float_precision = 1';
SELECT groupArray(id) FROM test_tostring_json_text_index_float WHERE toString(data.f) = '[1.5,0.3]';
SELECT groupArray(id) FROM test_tostring_json_text_index_float WHERE toString(data.f) = '[1.5,0.3]' SETTINGS use_skip_indexes = 0;

SELECT 'index condition: Array(Float64) path, output_format_float_precision = 1 (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_float WHERE toString(data.f) = '[1.5,0.3]')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET output_format_float_precision = 0;

DROP TABLE test_tostring_json_text_index_float;

SELECT 'typed DateTime path without an explicit time zone: the index text is rendered in the time zone of the session that wrote the part';
DROP TABLE IF EXISTS test_tostring_json_text_index_tz;
CREATE TABLE test_tostring_json_text_index_tz
(
    id UInt32,
    data JSON(ts Array(DateTime), tu DateTime('UTC')),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_tz (id, data) VALUES (1, '{"ts": ["2024-01-01 00:00:00"], "tu": "2024-01-01 00:00:00"}');

SELECT 'results: Array(DateTime) path without a time zone (no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_tz WHERE toString(data.ts) = '[\'2024-01-01 00:00:00\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_tz WHERE toString(data.ts) = '[\'2024-01-01 00:00:00\']' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: Array(DateTime) path without a time zone (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz WHERE toString(data.ts) = '[\'2024-01-01 00:00:00\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: DateTime(UTC) path (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz WHERE toString(data.tu) = '2024-01-01 00:00:00')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = 'Asia/Tokyo';

SELECT 'results: DateTime(UTC) path, session time zone Asia/Tokyo (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_tz WHERE toString(data.tu) = '2024-01-01 00:00:00';
SELECT groupArray(id) FROM test_tostring_json_text_index_tz WHERE toString(data.tu) = '2024-01-01 00:00:00' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: DateTime(UTC) path, session time zone Asia/Tokyo (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz WHERE toString(data.tu) = '2024-01-01 00:00:00')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = '';

DROP TABLE test_tostring_json_text_index_tz;

SELECT 'needle padding and Variant constants: the comparison drops the padding, the text searched for keeps it';
DROP TABLE IF EXISTS test_tostring_json_text_index_needle;
CREATE TABLE test_tostring_json_text_index_needle
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_needle (id, data) VALUES (1, '{}'), (2, '{"x": "a"}'), (3, '{"x": [1, 2]}');

SELECT 'results: Variant constant with a FixedString alternative (no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_needle WHERE toString(data.x) = CAST(toFixedString('a', 3), 'Variant(FixedString(3), UInt64)');
SELECT groupArray(id) FROM test_tostring_json_text_index_needle WHERE toString(data.x) = CAST(toFixedString('a', 3), 'Variant(FixedString(3), UInt64)') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: Variant constant (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_needle WHERE toString(data.x) = CAST(toFixedString('a', 3), 'Variant(FixedString(3), UInt64)'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: padded FixedString constant (no single token covers every padding)';
SELECT groupArray(id) FROM test_tostring_json_text_index_needle WHERE toString(data.x) = toFixedString('a', 3);
SELECT groupArray(id) FROM test_tostring_json_text_index_needle WHERE toString(data.x) = toFixedString('a', 3) SETTINGS use_skip_indexes = 0;

DROP TABLE test_tostring_json_text_index_needle;

SELECT 'padded FixedString constant equal to the default of a type-specific read (no pruning)';
DROP TABLE IF EXISTS test_tostring_json_text_index_needle_ngrams;
CREATE TABLE test_tostring_json_text_index_needle_ngrams
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = ngrams(2))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_needle_ngrams (id, data) VALUES (1, '{}'), (2, '{"x": "str"}'), (3, '{"x": [1, 2]}');

SELECT 'results: padded FixedString constant equal to the default';
SELECT groupArray(id) FROM test_tostring_json_text_index_needle_ngrams WHERE toString(data.x.:`Array(Int64)`) = toFixedString('[]', 3);
SELECT groupArray(id) FROM test_tostring_json_text_index_needle_ngrams WHERE toString(data.x.:`Array(Int64)`) = toFixedString('[]', 3) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: padded FixedString constant equal to the default (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_needle_ngrams WHERE toString(data.x.:`Array(Int64)`) = toFixedString('[]', 3))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_needle_ngrams;

SELECT 'a needle that may be a rendering of a DateTime without an explicit time zone cannot prune an undeclared path; other needles keep the index under any session time zone';
DROP TABLE IF EXISTS test_tostring_json_text_index_tz_dynamic;
CREATE TABLE test_tostring_json_text_index_tz_dynamic
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_tz_dynamic (id, data) VALUES (1, '{"host": "host_aaa", "ts": "2024-01-01 00:00:00"}'), (2, '{"code": "v2"}');

SELECT 'index condition: DateTime-shaped needle on an undeclared path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz_dynamic WHERE toString(data.ts) = '2024-01-01 00:00:00')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = 'Asia/Tokyo';

SELECT 'index condition: other needle under a session time zone (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz_dynamic WHERE toString(data.host) = 'host_aaa')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: DateTime-shaped needle under a session time zone (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz_dynamic WHERE toString(data.ts) = '2024-01-01 00:00:00')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = '';

SELECT 'index condition: token with a digit and a letter on an undeclared path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz_dynamic WHERE hasToken(toString(data.code), 'v2'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: pattern with a digit and a letter on an undeclared path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_tz_dynamic WHERE toString(data.code) LIKE '%v2%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_tz_dynamic;

SELECT 'a regexp with a digit matches the rendering of a DateTime in the time zone of the session, not the one of the part';
DROP TABLE IF EXISTS test_tostring_json_text_index_regexp_ngrams;
CREATE TABLE test_tostring_json_text_index_regexp_ngrams
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = ngrams(3))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

SET session_timezone = 'UTC';

INSERT INTO test_tostring_json_text_index_regexp_ngrams (id, data) VALUES (1, '{"ts": "2023-12-31 20:00:00"}'), (2, '{"host": "lazy dog"}');

SET session_timezone = 'Asia/Tokyo';

SELECT 'results: regexp anchored at a digit';
SELECT groupArray(id) FROM test_tostring_json_text_index_regexp_ngrams WHERE match(toString(data.ts), '^2024');
SELECT groupArray(id) FROM test_tostring_json_text_index_regexp_ngrams WHERE match(toString(data.ts), '^2024') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: regexp with a digit on an undeclared path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_regexp_ngrams WHERE match(toString(data.ts), '^2024'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'index condition: regexp without a digit on an undeclared path (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_regexp_ngrams WHERE match(toString(data.host), 'lazy dog'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = '';

DROP TABLE test_tostring_json_text_index_regexp_ngrams;

SELECT 'a path read as JSON with a subpath keeps the index for plain predicates; a cast or a text conversion of it cannot prune';
DROP TABLE IF EXISTS test_tostring_json_text_index_json_read;
CREATE TABLE test_tostring_json_text_index_json_read
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_json_read (id, data) VALUES (1, '{"labels": [{"id": 1, "name": "bug"}, {"id": 2, "name": "enhancement"}]}'), (2, '{"labels": [{"id": 3, "name": "documentation"}]}'), (3, '{}');

SELECT 'results: plain predicate over the elements';
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE has(data.labels[].name, 'bug');
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE has(data.labels[].name, 'bug') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: plain predicate over the elements (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_json_read WHERE has(data.labels[].name, 'bug'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: cast to an array of strings';
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].name, 'Array(String)') = ['bug', 'enhancement'];
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].name, 'Array(String)') = ['bug', 'enhancement'] SETTINGS use_skip_indexes = 0;
SELECT 'index condition: cast to an array of strings (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].name, 'Array(String)') = ['bug', 'enhancement'])
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: cast to another type';
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].id, 'Array(Int64)') = [1, 2];
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].id, 'Array(Int64)') = [1, 2] SETTINGS use_skip_indexes = 0;
SELECT 'index condition: cast to another type (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_json_read WHERE CAST(data.labels[].id, 'Array(Int64)') = [1, 2])
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: text conversion of the elements';
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE toString(data.labels[].name) LIKE '%bug%';
SELECT groupArray(id) FROM test_tostring_json_text_index_json_read WHERE toString(data.labels[].name) LIKE '%bug%' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: text conversion of the elements (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_json_read WHERE toString(data.labels[].name) LIKE '%bug%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_json_read;

SELECT 'more format settings change a rendering: a setting that changes one declines every text conversion';
DROP TABLE IF EXISTS test_tostring_json_text_index_rendering;
CREATE TABLE test_tostring_json_text_index_rendering
(
    id UInt32,
    data JSON(b Bool, fa Array(Float64), as Array(String), i Int64, f Float64, de Decimal(18, 6), t Tuple(a Nullable(UInt8), b UInt8), m Map(String, UInt8), dt DateTime('UTC'), d64 DateTime64(6, 'UTC'), dta Array(DateTime('UTC')), dea Array(Decimal(18, 6)), s String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
INSERT INTO test_tostring_json_text_index_rendering (id, data) VALUES
    (1, '{"b": false, "fa": [1, 1.2345], "as": ["a\'b"], "i": 1, "f": 0.567, "de": 1.100000, "t": {"a": null, "b": 2}, "m": {"k": 1}, "dt": "2024-01-01 00:00:00", "d64": "2024-01-01 00:00:00.100000", "dta": ["2024-01-01 00:00:00"], "dea": [1.100000], "s": "a/b", "ao":[{"i": 1, "f": 0.567, "s": "a/b"}]}'),
    (2, '{"b": true, "fa": [2.5], "as": ["c"], "i": 2, "f": 1.5, "de": 2.5, "t": {"a": 1, "b": 3}, "m": {"k": 2}, "dt": "2024-01-02 00:00:00", "d64": "2024-01-02 00:00:00.200000", "dta": ["2024-01-02 00:00:00"], "dea": [2.500000], "s": "c"}');

SELECT 'output_format_float_precision = 2, Array(Float64) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1,1.23]' SETTINGS output_format_float_precision = 2;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1,1.23]' SETTINGS output_format_float_precision = 2, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1,1.23]' SETTINGS output_format_float_precision = 2)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_decimal_trailing_zeros = 1, Array(Decimal) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dea) = '[1.100000]' SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dea) = '[1.100000]' SETTINGS output_format_decimal_trailing_zeros = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.dea) = '[1.100000]' SETTINGS output_format_decimal_trailing_zeros = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_quote_64bit_integers = 1, a JSON text inside a dynamic array';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":"1","s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":"1","s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_integers = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":"1","s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_integers = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_quote_decimals = 1, Decimal path, rendering unchanged';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.de) = '1.1' SETTINGS output_format_json_quote_decimals = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.de) = '1.1' SETTINGS output_format_json_quote_decimals = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.de) = '1.1' SETTINGS output_format_json_quote_decimals = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_quote_64bit_floats = 1, a JSON text inside a dynamic array';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":"0.567","i":1,"s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_floats = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":"0.567","i":1,"s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_floats = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":"0.567","i":1,"s":"a\\\\/b"}\']' SETTINGS output_format_json_quote_64bit_floats = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_escape_forward_slashes = 0, a JSON text inside a dynamic array';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":1,"s":"a/b"}\']' SETTINGS output_format_json_escape_forward_slashes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":1,"s":"a/b"}\']' SETTINGS output_format_json_escape_forward_slashes = 0, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.ao) = '[\'{"f":0.567,"i":1,"s":"a/b"}\']' SETTINGS output_format_json_escape_forward_slashes = 0)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_map_as_array_of_tuples = 1, Map path, rendering unchanged';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.m) = '{\'k\':1}' SETTINGS output_format_json_map_as_array_of_tuples = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.m) = '{\'k\':1}' SETTINGS output_format_json_map_as_array_of_tuples = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.m) = '{\'k\':1}' SETTINGS output_format_json_map_as_array_of_tuples = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_named_tuples_as_objects = 0, Tuple path, rendering unchanged';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_named_tuples_as_objects = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_named_tuples_as_objects = 0, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_named_tuples_as_objects = 0)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_json_skip_null_value_in_named_tuples = 1, Tuple path, rendering unchanged';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_skip_null_value_in_named_tuples = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_skip_null_value_in_named_tuples = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.t) = '(NULL,2)' SETTINGS output_format_json_skip_null_value_in_named_tuples = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'type_json_skip_null_typed_paths = 1, Int64 path, rendering unchanged';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.i) = '1' SETTINGS type_json_skip_null_typed_paths = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.i) = '1' SETTINGS type_json_skip_null_typed_paths = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.i) = '1' SETTINGS type_json_skip_null_typed_paths = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'date_time_output_format = \'iso\', Array(DateTime) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'2024-01-01T00:00:00Z\']' SETTINGS date_time_output_format = 'iso';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'2024-01-01T00:00:00Z\']' SETTINGS date_time_output_format = 'iso', use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'2024-01-01T00:00:00Z\']' SETTINGS date_time_output_format = 'iso')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'date_time_output_format = \'unix_timestamp\', Array(DateTime) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'1704067200\']' SETTINGS date_time_output_format = 'unix_timestamp';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'1704067200\']' SETTINGS date_time_output_format = 'unix_timestamp', use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.dta) = '[\'1704067200\']' SETTINGS date_time_output_format = 'unix_timestamp')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_always_write_decimal_point_in_float_and_decimal = 1, Array(Float64) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1.,1.2345]' SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1.,1.2345]' SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.fa) = '[1.,1.2345]' SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'bool_false_representation = \'NO\', Bool path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.b) = 'NO' SETTINGS bool_false_representation = 'NO';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.b) = 'NO' SETTINGS bool_false_representation = 'NO', use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.b) = 'NO' SETTINGS bool_false_representation = 'NO')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'output_format_values_escape_quote_with_quote = 1, Array(String) path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.as) = '[\'a\'\'b\']' SETTINGS output_format_values_escape_quote_with_quote = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.as) = '[\'a\'\'b\']' SETTINGS output_format_values_escape_quote_with_quote = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.as) = '[\'a\'\'b\']' SETTINGS output_format_values_escape_quote_with_quote = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1, DateTime64 path';
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.d64) = '2024-01-01 00:00:00.100' SETTINGS date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;
SELECT groupArray(id) FROM test_tostring_json_text_index_rendering WHERE toString(data.d64) = '2024-01-01 00:00:00.100' SETTINGS date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1, use_skip_indexes = 0;
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_rendering WHERE toString(data.d64) = '2024-01-01 00:00:00.100' SETTINGS date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1)
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_rendering;
SELECT 'a cast to an array of strings renders the elements as strings, which the stored text does not have';
DROP TABLE IF EXISTS test_tostring_json_text_index_array_cast;
CREATE TABLE test_tostring_json_text_index_array_cast
(
    id UInt32,
    data JSON(a Array(Int64)),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_array_cast (id, data) VALUES (1, '{"a": [1, 2]}');

SELECT 'results: cast to an array of strings';
SELECT groupArray(id) FROM test_tostring_json_text_index_array_cast WHERE CAST(data.a, 'Array(String)') = ['1', '2'];
SELECT groupArray(id) FROM test_tostring_json_text_index_array_cast WHERE CAST(data.a, 'Array(String)') = ['1', '2'] SETTINGS use_skip_indexes = 0;
SELECT 'index condition: cast to an array of strings (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_array_cast WHERE CAST(data.a, 'Array(String)') = ['1', '2'])
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_array_cast;

SELECT 'a declared nested JSON path is not pruned by its text, whatever the needle: a DateTime in a dynamic path is rendered in the time zone of the session, and the rest at the settings of the query';
DROP TABLE IF EXISTS test_tostring_json_text_index_nested_json;
CREATE TABLE test_tostring_json_text_index_nested_json
(
    id UInt32,
    data JSON(j JSON),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

SET session_timezone = 'UTC';

INSERT INTO test_tostring_json_text_index_nested_json (id, data) VALUES (1, '{"j": {"ts": "2023-12-31 20:00:00"}}'), (2, '{"j": {"k": "v"}}');

SET session_timezone = 'Asia/Tokyo';

SELECT 'results: declared nested JSON path';
SELECT groupArray(id) FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"ts":"2024-01-01 05:00:00"}';
SELECT groupArray(id) FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"k":"v"}';
SELECT 'results: declared nested JSON path, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"ts":"2024-01-01 05:00:00"}' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"k":"v"}' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: declared nested JSON path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"ts":"2024-01-01 05:00:00"}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_nested_json WHERE toString(data.j) = '{"k":"v"}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SET session_timezone = '';

DROP TABLE test_tostring_json_text_index_nested_json;
SELECT 'a declared JSON or Dynamic path is rendered by the index as a whole, at its own settings: no text conversion of it prunes';
DROP TABLE IF EXISTS test_tostring_json_text_index_declared_json;
CREATE TABLE test_tostring_json_text_index_declared_json
(
    id UInt32,
    data JSON(j JSON(f Float64), d Dynamic, a Array(JSON), m Map(String, JSON), s String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
INSERT INTO test_tostring_json_text_index_declared_json (id, data) VALUES
    (1, '{"j": {"f": "nan"}, "d": {"g": "inf"}, "a": [{"f": "nan"}], "m": {"k": {"f": "inf"}}, "s": "x"}'),
    (2, '{"j": {"f": 1.5}, "d": 5, "a": [{"f": 1}], "m": {"k": {"f": 2}}, "s": "y"}');

SELECT 'results: declared JSON and Dynamic paths, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) = '{"f":null}';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) IN ('{"f":null}');
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE has(['{"f":null}'], toString(data.j));
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) LIKE '%';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j.:`JSON`) = '{"f":null}';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.d) = '{"g":"inf"}';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.a) = '[\'{"f":"nan"}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.m) = '{\'k\':\'{"f":"inf"}\'}';
SELECT 'results: declared JSON and Dynamic paths, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) = '{"f":null}' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) IN ('{"f":null}') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE has(['{"f":null}'], toString(data.j)) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) LIKE '%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.j.:`JSON`) = '{"f":null}' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.d) = '{"g":"inf"}' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.a) = '[\'{"f":"nan"}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.m) = '{\'k\':\'{"f":"inf"}\'}' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: declared JSON and Dynamic paths (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) = '{"f":null}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) IN ('{"f":null}'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE has(['{"f":null}'], toString(data.j)))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.j) LIKE '%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.j.:`JSON`) = '{"f":null}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.d) = '{"g":"inf"}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.a) = '[\'{"f":"nan"}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.m) = '{\'k\':\'{"f":"inf"}\'}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: a String path of the same table (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.s) = 'x';
SELECT groupArray(id) FROM test_tostring_json_text_index_declared_json WHERE toString(data.s) = 'x' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a String path of the same table (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_declared_json WHERE toString(data.s) = 'x')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_declared_json;
SELECT 'a dotted key is stored escaped when json_type_escape_dots_in_keys is on at the INSERT, and rendered as written';
SET json_type_escape_dots_in_keys = 1;

DROP TABLE IF EXISTS test_tostring_json_text_index_dotted_keys;
CREATE TABLE test_tostring_json_text_index_dotted_keys
(
    id UInt32,
    data JSON(j JSON, d Dynamic),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_dotted_keys (id, data) VALUES (1, '{"j": {"a.b": "v"}, "d": {"a.b": "w"}}'), (2, '{"j": {"a": "v"}, "d": "w"}');

SELECT 'results: dotted keys, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.j) = '{"a.b":"v"}';
SELECT groupArray(id) FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.d) = '{"a.b":"w"}';
SELECT 'results: dotted keys, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.j) = '{"a.b":"v"}' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.d) = '{"a.b":"w"}' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: dotted keys (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.j) = '{"a.b":"v"}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_dotted_keys WHERE toString(data.d) = '{"a.b":"w"}')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_dotted_keys;

SET json_type_escape_dots_in_keys = 0;
SELECT 'a non-finite number inside a JSON text of an undeclared path: the index keeps it as a quoted string, a text conversion renders null; a needle that can cover that null is not looked up';
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_array;
CREATE TABLE test_tostring_json_text_index_non_finite_array
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_tokens;
CREATE TABLE test_tostring_json_text_index_non_finite_tokens
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_ngrams;
CREATE TABLE test_tostring_json_text_index_non_finite_ngrams
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = ngrams(3))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_shared;
CREATE TABLE test_tostring_json_text_index_non_finite_shared
(
    id UInt32,
    data JSON(max_dynamic_paths = 0),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_declared;
CREATE TABLE test_tostring_json_text_index_non_finite_declared
(
    id UInt32,
    data JSON(s String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;
DROP TABLE IF EXISTS test_tostring_json_text_index_non_finite_plain;
CREATE TABLE test_tostring_json_text_index_non_finite_plain
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

SET input_format_json_try_infer_numbers_from_strings = 1;
INSERT INTO test_tostring_json_text_index_non_finite_array (id, data) VALUES (1, '{"a": [{"key": "foo", "num": "inf"}]}'), (2, '{"a": [{"key": "bar", "num": 1.5}]}');
INSERT INTO test_tostring_json_text_index_non_finite_tokens (id, data) VALUES (1, '{"a": [{"key": "foo", "num": "inf"}]}'), (2, '{"a": [{"key": "bar", "num": 1.5}]}');
INSERT INTO test_tostring_json_text_index_non_finite_ngrams (id, data) VALUES (1, '{"a": [{"key": "foo", "num": "inf"}]}'), (2, '{"a": [{"key": "bar", "num": 1.5}]}');
INSERT INTO test_tostring_json_text_index_non_finite_shared (id, data) VALUES (1, '{"a": [{"key": "foo", "num": "inf"}]}'), (2, '{"a": [{"key": "bar", "num": 1.5}]}');
INSERT INTO test_tostring_json_text_index_non_finite_declared (id, data) VALUES (1, '{"s": "x:null,y", "a": [{"key": "foo", "num": "inf"}]}'), (2, '{"s": "other", "a": [{"key": "bar", "num": 1.5}]}');
INSERT INTO test_tostring_json_text_index_non_finite_plain (id, data) VALUES (1, '{"s": "x:null,y"}'), (2, '{"s": "other"}');
SET input_format_json_try_infer_numbers_from_strings = 0;

SELECT 'results: a non-finite number in the JSON text of an undeclared path, toString- and CAST-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']', '[\'{"key":"bar","num":1.5}\']');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a));
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%null}%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%foo%null}%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) ILIKE '%NuLl}%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE endsWith(toString(data.a), 'null}\']');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'null');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAllTokens(toString(data.a), ['null']);
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAnyTokens(toString(data.a), ['zz', 'null']);
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasPhrase(toString(data.a), 'null');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%null%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%"num":null}%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'null');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%null%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%nu_l}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_shared WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT 'results: a non-finite number in the JSON text of an undeclared path, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']', '[\'{"key":"bar","num":1.5}\']') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a)) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%null}%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%foo%null}%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) ILIKE '%NuLl}%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE endsWith(toString(data.a), 'null}\']') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'null') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAllTokens(toString(data.a), ['null']) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAnyTokens(toString(data.a), ['zz', 'null']) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasPhrase(toString(data.a), 'null') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%null%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%"num":null}%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'null') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%null%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%nu_l}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_shared WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a non-finite number in the JSON text of an undeclared path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']', '[\'{"key":"bar","num":1.5}\']'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a)))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%null}%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%foo%null}%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) ILIKE '%NuLl}%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE endsWith(toString(data.a), 'null}\']'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'null'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAllTokens(toString(data.a), ['null']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE hasAnyTokens(toString(data.a), ['zz', 'null']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE hasPhrase(toString(data.a), 'null'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%null%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE toString(data.a) LIKE '%"num":null}%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'null'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%null%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) LIKE '%nu_l}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE startsWith(toString(data.a), '[\'{"key":"foo","num":n'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_shared WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'a needle that cannot cover the null of a non-finite number, a plain predicate over an undeclared path and a declared path whose text has one: the index is used';
SELECT 'results: a needle that cannot cover the null of a non-finite number, a plain predicate over an undeclared path, a declared path (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_declared WHERE data.s = 'x:null,y';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'foo');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'bar');
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_declared WHERE toString(data.s) = 'x:null,y';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_plain WHERE data.s = 'x:null,y';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%nullx%';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%xnull%';
SELECT 'results: a needle that cannot cover the null of a non-finite number, a plain predicate over an undeclared path, a declared path, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_declared WHERE data.s = 'x:null,y' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'foo') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'bar') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_declared WHERE toString(data.s) = 'x:null,y' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_plain WHERE data.s = 'x:null,y' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%nullx%' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%xnull%' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a needle that cannot cover the null of a non-finite number, a plain predicate over an undeclared path, a declared path (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_declared WHERE data.s = 'x:null,y')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_tokens WHERE hasToken(toString(data.a), 'foo'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE match(toString(data.a), 'bar'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_ngrams WHERE toString(data.a) = '[\'{"key":"bar","num":1.5}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_declared WHERE toString(data.s) = 'x:null,y')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_plain WHERE data.s = 'x:null,y')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%nullx%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_non_finite_array WHERE toString(data.a) LIKE '%xnull%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_non_finite_array;
DROP TABLE test_tostring_json_text_index_non_finite_tokens;
DROP TABLE test_tostring_json_text_index_non_finite_ngrams;
DROP TABLE test_tostring_json_text_index_non_finite_shared;
DROP TABLE test_tostring_json_text_index_non_finite_declared;
DROP TABLE test_tostring_json_text_index_non_finite_plain;


SELECT 'a preprocessor of the index other than a case conversion of its column moves the tokens of the stored text; a text conversion is not pruned';
DROP TABLE IF EXISTS test_tostring_json_text_index_preprocessor_replace;
CREATE TABLE test_tostring_json_text_index_preprocessor_replace
(
    id UInt32,
    data JSON(key String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, preprocessor = replaceAll(JSONAllValues(data), 'a b', 'c'))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_preprocessor_replace (id, data) VALUES (1, '{"key": "a b"}'), (2, '{"key": "a"}');

SELECT 'results: preprocessor replaceAll, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE hasToken(toString(data.key), 'a');
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) = 'a b';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) IN ('a b');
SELECT 'results: preprocessor replaceAll, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE hasToken(toString(data.key), 'a') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) = 'a b' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) IN ('a b') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor replaceAll (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_replace WHERE hasToken(toString(data.key), 'a'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) = 'a b')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_replace WHERE toString(data.key) IN ('a b'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_preprocessor_replace;

SELECT 'a lower of an expression that is not the index column is not a case conversion of the column: the stored tokens move, a text conversion is not pruned';
DROP TABLE IF EXISTS test_tostring_json_text_index_preprocessor_lower_nested;
CREATE TABLE test_tostring_json_text_index_preprocessor_lower_nested
(
    id UInt32,
    data JSON(key String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(replaceAll(JSONAllValues(data), 'a b', 'c')))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_preprocessor_lower_nested (id, data) VALUES (1, '{"key": "a b"}'), (2, '{"key": "a"}');

SELECT 'results: preprocessor lower of another expression, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE hasToken(toString(data.key), 'a');
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE toString(data.key) = 'a b';
SELECT 'results: preprocessor lower of another expression, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE hasToken(toString(data.key), 'a') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE toString(data.key) = 'a b' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lower of another expression (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE hasToken(toString(data.key), 'a'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_nested WHERE toString(data.key) = 'a b')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_preprocessor_lower_nested;

SELECT 'a plain lower of the index column keeps every token of the text, only in another case: a string needle goes through the preprocessor and the index is used';
DROP TABLE IF EXISTS test_tostring_json_text_index_preprocessor_lower;
CREATE TABLE test_tostring_json_text_index_preprocessor_lower
(
    id UInt32,
    data JSON(key String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_preprocessor_lower (id, data) VALUES (1, '{"key": "Foo Bar"}'), (2, '{"key": "foo"}');

SELECT 'results: preprocessor lower, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) = 'Foo Bar';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) LIKE '%bar%';
SELECT 'results: preprocessor lower, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) = 'Foo Bar' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) LIKE '%bar%' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lower (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) = 'Foo Bar')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE toString(data.key) LIKE '%bar%')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'an array needle carries its tokens verbatim, and the preprocessor does not reach them: no pruning';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), 'Foo Bar');
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), 'Foo zz');
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), 'Foo Bar');
SELECT 'results: preprocessor lower, string needles of the token functions, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), 'Foo Bar') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), 'Foo zz') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), 'Foo Bar') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lower, string needles of the token functions (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), 'Foo Bar'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), 'Foo zz'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), 'Foo Bar'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'an array needle carries its tokens verbatim, and the preprocessor does not reach them: no pruning';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), ['Foo']);
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), ['Foo', 'zz']);
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), ['Foo', 'Bar']);
SELECT 'results: preprocessor lower, array needles, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), ['Foo']) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), ['Foo', 'zz']) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), ['Foo', 'Bar']) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lower, array needles (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAllTokens(toString(data.key), ['Foo']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasAnyTokens(toString(data.key), ['Foo', 'zz']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower WHERE hasPhrase(toString(data.key), ['Foo', 'Bar']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_preprocessor_lower;

SELECT 'a lowerUTF8 of the index column keeps every token as well, some in another case or split: the index is used';
DROP TABLE IF EXISTS test_tostring_json_text_index_preprocessor_lower_utf8;
CREATE TABLE test_tostring_json_text_index_preprocessor_lower_utf8
(
    id UInt32,
    data JSON(key String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lowerUTF8(JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_preprocessor_lower_utf8 (id, data) VALUES (1, '{"key": "Foo Straße"}'), (2, '{"key": "foo"}');

SELECT 'results: preprocessor lowerUTF8, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE toString(data.key) = 'Foo Straße';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'STRASSE');
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'Straße');
SELECT 'results: preprocessor lowerUTF8, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE toString(data.key) = 'Foo Straße' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'STRASSE') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'Straße') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lowerUTF8 (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE toString(data.key) = 'Foo Straße')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'STRASSE'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasToken(toString(data.key), 'Straße'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

SELECT 'an array needle carries its tokens verbatim under lowerUTF8 as well: no pruning';
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasAllTokens(toString(data.key), ['Straße']);
SELECT groupArray(id) FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasAllTokens(toString(data.key), ['Straße']) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: preprocessor lowerUTF8, array needle (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_preprocessor_lower_utf8 WHERE hasAllTokens(toString(data.key), ['Straße']))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_preprocessor_lower_utf8;

SELECT 'a column of the table can carry the name of the index column: only the index function over a JSON column stores the text of a path';
DROP TABLE IF EXISTS test_tostring_json_text_index_same_name;
CREATE TABLE test_tostring_json_text_index_same_name
(
    id UInt32,
    data JSON(a String),
    `JSONAllValues(data)` Array(String),
    INDEX vals `JSONAllValues(data)` TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_same_name (id, data, `JSONAllValues(data)`) VALUES (1, '{"a": "needle"}', ['unrelated']), (2, '{"a": "other"}', ['needle']);

SELECT 'results: a column named like the index column, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE toString(data.a) = 'needle';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE toString(data.a) IN ('needle');
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE has(['needle'], toString(data.a));
SELECT 'results: a column named like the index column, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE toString(data.a) = 'needle' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE toString(data.a) IN ('needle') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name WHERE has(['needle'], toString(data.a)) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a column named like the index column (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name WHERE toString(data.a) = 'needle')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name WHERE toString(data.a) IN ('needle'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name WHERE has(['needle'], toString(data.a)))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';

DROP TABLE test_tostring_json_text_index_same_name;

SELECT 'a postprocessor of the index other than a case conversion maps the tokens of the needle elsewhere: the rule of the null of a non-finite number does not see them, and a text conversion is not pruned';
DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_if;
CREATE TABLE test_tostring_json_text_index_postprocessor_if
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = if(JSONAllValues(data) = 'null', 'xyz', JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

SET input_format_json_try_infer_numbers_from_strings = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_if (id, data) VALUES (1, '{"a":[{"key":"foo","num":"inf"}]}');

SET input_format_json_try_infer_numbers_from_strings = 0;

SELECT 'results: a postprocessor other than a case conversion, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']');
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a));
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE hasToken(toString(data.a), 'null');
SELECT 'results: a postprocessor other than a case conversion, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a)) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_if WHERE hasToken(toString(data.a), 'null') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a postprocessor other than a case conversion (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_if WHERE CAST(data.a AS String) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_if WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_if WHERE has(['[\'{"key":"foo","num":null}\']'], toString(data.a)))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_if WHERE hasToken(toString(data.a), 'null'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_if;

SELECT 'a lower of an expression that is not the index column is not a case conversion of the column, as a postprocessor as well: a text conversion is not pruned';
DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_lower_of_another_expression;
CREATE TABLE test_tostring_json_text_index_postprocessor_lower_of_another_expression
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(replaceAll(JSONAllValues(data), 'null', 'xyz')))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

SET input_format_json_try_infer_numbers_from_strings = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_lower_of_another_expression (id, data) VALUES (1, '{"a":[{"key":"foo","num":"inf"}]}');

SET input_format_json_try_infer_numbers_from_strings = 0;

SELECT 'results: a postprocessor lower of another expression, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']');
SELECT 'results: a postprocessor lower of another expression, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']') SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a postprocessor lower of another expression (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_lower_of_another_expression WHERE toString(data.a) IN ('[\'{"key":"foo","num":null}\']'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_lower_of_another_expression;

SELECT 'a postprocessor that is a case conversion of the index column keeps every token of the needle: the rule of the null still sees it, and a needle away from the null prunes';
DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_lower;
CREATE TABLE test_tostring_json_text_index_postprocessor_lower
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_lower (id, data) VALUES (1, '{"a":[{"key":"Foo","num":"1"}]}'), (2, '{"a":[{"key":"bar","num":"2"}]}');

SELECT 'results: a postprocessor lower, toString-wrapped (a needle away from the null: index used; the null: no pruning)';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']';
SELECT 'results: a postprocessor lower, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a postprocessor lower (index used; the null: no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_lower WHERE toString(data.a) = '[\'{"key":"foo","num":null}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_lower;

SELECT 'upper and lowerUTF8 as the postprocessor are case conversions of the index column as well';
DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_upper;
CREATE TABLE test_tostring_json_text_index_postprocessor_upper
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = upper(JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_upper (id, data) VALUES (1, '{"a":[{"key":"Foo","num":"1"}]}'), (2, '{"a":[{"key":"bar","num":"2"}]}');

SELECT 'results: a postprocessor upper, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_upper WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']';
SELECT 'results: a postprocessor upper, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_upper WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a postprocessor upper (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_upper WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_upper;

DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_lower_utf8;
CREATE TABLE test_tostring_json_text_index_postprocessor_lower_utf8
(
    id UInt32,
    data JSON,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lowerUTF8(JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_lower_utf8 (id, data) VALUES (1, '{"a":[{"key":"Foo","num":"1"}]}'), (2, '{"a":[{"key":"bar","num":"2"}]}');

SELECT 'results: a postprocessor lowerUTF8, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_utf8 WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']';
SELECT 'results: a postprocessor lowerUTF8, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_lower_utf8 WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a postprocessor lowerUTF8 (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_lower_utf8 WHERE toString(data.a) = '[\'{"key":"Foo","num":"1"}\']')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_lower_utf8;

SELECT 'a declared path is stored as rendered: a postprocessor other than a case conversion maps the tokens of the needle and of the stored text alike, and the index is used';
DROP TABLE IF EXISTS test_tostring_json_text_index_postprocessor_declared;
CREATE TABLE test_tostring_json_text_index_postprocessor_declared
(
    id UInt32,
    data JSON(key String),
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha, postprocessor = if(JSONAllValues(data) = 'null', 'xyz', JSONAllValues(data)))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_postprocessor_declared (id, data) VALUES (1, '{"key": "Foo Bar"}'), (2, '{"key": "baz"}');

SELECT 'results: a declared path under a postprocessor other than a case conversion, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_declared WHERE toString(data.key) = 'Foo Bar';
SELECT 'results: a declared path under a postprocessor other than a case conversion, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_postprocessor_declared WHERE toString(data.key) = 'Foo Bar' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a declared path under a postprocessor other than a case conversion (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_postprocessor_declared WHERE toString(data.key) = 'Foo Bar')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_postprocessor_declared;

SELECT 'a column of the table can carry the name of a path: the predicate reads that column, and the index of the JSON column is not used';
DROP TABLE IF EXISTS test_tostring_json_text_index_same_name_path;
CREATE TABLE test_tostring_json_text_index_same_name_path
(
    id UInt32,
    data JSON(b String),
    `data.a` String,
    INDEX vals JSONAllValues(data) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_same_name_path (id, data, `data.a`) VALUES (1, '{"a": "other", "b": "x"}', 'needle'), (2, '{"a": "needle", "b": "y"}', 'other');

SELECT 'results: a column named like a path, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) = 'needle';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE CAST(`data.a` AS String) = 'needle';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE `data.a` = 'needle';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) IN ('needle');
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE has(['needle'], toString(`data.a`));
SELECT 'results: a column named like a path, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) = 'needle' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE CAST(`data.a` AS String) = 'needle' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE `data.a` = 'needle' SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) IN ('needle') SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE has(['needle'], toString(`data.a`)) SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a column named like a path (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) = 'needle')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE CAST(`data.a` AS String) = 'needle')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE `data.a` = 'needle')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE toString(`data.a`) IN ('needle'))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE has(['needle'], toString(`data.a`)))
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
SELECT 'results: a path of the same table that no column shadows, toString-wrapped (index used)';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(data.b) = 'x';
SELECT 'results: a path of the same table that no column shadows, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_same_name_path WHERE toString(data.b) = 'x' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a path of the same table that no column shadows (index used)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_same_name_path WHERE toString(data.b) = 'x')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_same_name_path;

SELECT 'a name binds to the shortest JSON column it can: the index of a longer one is not used';
DROP TABLE IF EXISTS test_tostring_json_text_index_shortest_json_column;
CREATE TABLE test_tostring_json_text_index_shortest_json_column
(
    id UInt32,
    j JSON,
    `j.a` JSON,
    INDEX vals JSONAllValues(`j.a`) TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO test_tostring_json_text_index_shortest_json_column (id, j, `j.a`) VALUES (1, '{"a": {"b": "hello"}}', '{"x": "1"}'), (2, '{"z": "2"}', '{"y": "2"}');

SELECT 'results: a name bound to the shortest JSON column, toString-wrapped';
SELECT groupArray(id) FROM test_tostring_json_text_index_shortest_json_column WHERE toString(j.a.b) = 'hello';
SELECT 'results: a name bound to the shortest JSON column, brute force';
SELECT groupArray(id) FROM test_tostring_json_text_index_shortest_json_column WHERE toString(j.a.b) = 'hello' SETTINGS use_skip_indexes = 0;
SELECT 'index condition: a name bound to the shortest JSON column (no pruning)';
SELECT groupArray(line) FROM (
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS line FROM (EXPLAIN indexes = 1 SELECT count() FROM test_tostring_json_text_index_shortest_json_column WHERE toString(j.a.b) = 'hello')
) WHERE line LIKE 'Parts: %' OR line LIKE 'Granules: %' OR line LIKE 'Name: vals%' OR line LIKE 'Condition: %';
DROP TABLE test_tostring_json_text_index_shortest_json_column;