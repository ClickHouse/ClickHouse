-- Keys hashed as a row carry a cheap tag of the row in their fingerprint, and probes test a filter of the tags of
-- the keys before they compute the hash. Each query takes one path; every count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- A small set and a partitioned set, with probes that mostly miss, so the filter settles them, and probes that all
-- match, so the filter switches off.
SELECT 'small set', count() FROM numbers(4000) WHERE (number, toString(number)) IN (SELECT number * 3, toString(number * 3) FROM numbers(1000));
SELECT 'partitioned set, misses', count() FROM numbers(1000000) WHERE (number, toString(number)) IN (SELECT number * 31, toString(number * 31) FROM numbers(100000));
SELECT 'partitioned set, matches', count() FROM numbers(300000) WHERE (number % 100000, toString(number % 100000)) IN (SELECT number, toString(number) FROM numbers(100000));

-- A `FixedString` too long to pack is a row that carries a tag too: a small set and a partitioned set.
SELECT 'long fixed string, small set', count() FROM numbers(4000) WHERE toFixedString(hex(sipHash128(number)), 40) IN (SELECT toFixedString(hex(sipHash128(number * 3)), 40) FROM numbers(1000));
SELECT 'long fixed string, partitioned set', count() FROM numbers(1000000) WHERE toFixedString(hex(sipHash128(number)), 40) IN (SELECT toFixedString(hex(sipHash128(number * 31)), 40) FROM numbers(100000));

-- Every width of a part of the tag: numbers of 1 to 32 bytes, a `FixedString` of another width, strings shorter and
-- longer than 16 bytes, and a `Nullable` string.
SELECT 'every width', count() FROM numbers(300000)
WHERE (toUInt8(number % 7), toUInt16(number % 11), toUInt32(number), number, toUInt128(number), toUInt256(number), toFixedString(toString(number % 100), 3), repeat('x', number % 40), toNullable(toString(number)))
    IN (SELECT toUInt8(number % 7), toUInt16(number % 11), toUInt32(number), number, toUInt128(number), toUInt256(number), toFixedString(toString(number % 100), 3), repeat('x', number % 40), toNullable(toString(number)) FROM numbers(100000) WHERE number % 3 = 0);

-- Strings that differ only between the windows of the tag share it, so the hash tells them apart.
SELECT 'between the windows', count() FROM numbers(200000)
WHERE (1, concat(repeat('a', 30), toString(100000 + number), repeat('b', 60))) IN (SELECT 1, concat(repeat('a', 30), toString(100000 + number * 2), repeat('b', 60)) FROM numbers(50000));

-- NULLs in a tuple, which are not keys with `transform_null_in = 0` and are with 1.
SELECT 'nulls', count() FROM numbers(300000) WHERE (if(number % 5 = 0, NULL, toString(number)), number % 4) IN (SELECT if(number % 7 = 0, NULL, toString(number)), number % 4 FROM numbers(200000));
SELECT 'nulls, transform_null_in', count() FROM numbers(300000) WHERE (if(number % 5 = 0, NULL, toString(number)), number % 4) IN (SELECT if(number % 7 = 0, NULL, toString(number)), number % 4 FROM numbers(200000)) SETTINGS transform_null_in = 1;

-- Keys without tags: an `Array`, and a tuple with a `LowCardinality` element.
SELECT 'array', count() FROM numbers(300000) WHERE ([number, number + 1], toString(number)) IN (SELECT [number * 3, number * 3 + 1], toString(number * 3) FROM numbers(100000));
SELECT 'low cardinality element', count() FROM numbers(300000) WHERE tuple(toLowCardinality(toString(number)), number) IN (SELECT tuple(toLowCardinality(toString(number * 3)), number * 3) FROM numbers(100000));

-- Probes of a constant and of a sparse column, which reach the set as full columns, as the keys of the build do.
SELECT 'constant probe', count() FROM numbers(10) WHERE (6, '6') IN (SELECT number * 3, toString(number * 3) FROM numbers(100000));
DROP TABLE IF EXISTS sparse_probes;
CREATE TABLE sparse_probes (a UInt64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse_probes SELECT if(number % 16 = 0, number, 0), if(number % 16 = 0, toString(number), '') FROM numbers(1000000);
SELECT 'sparse probe', count() FROM sparse_probes WHERE (a, s) IN (SELECT number * 32, toString(number * 32) FROM numbers(100000));
DROP TABLE sparse_probes;

-- The set on disk holds the fingerprints with their tags, as the tables do, so its probes compute their tags too.
SELECT 'on disk', count() FROM numbers(1000000) WHERE (number, toString(number)) IN (SELECT number * 3, toString(number * 3) FROM numbers(300000)) SETTINGS max_bytes_before_external_set = 1;
