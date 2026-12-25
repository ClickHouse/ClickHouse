-- A `COMPLEX_KEY_DIRECT` dictionary sends the requested keys to the source as text, and the source can answer
-- with a key that is not byte-identical to the requested one: `0` for `-0.0`, or the canonical NaN for a NaN
-- with another bit pattern. `dictHas` and the `direct` JOIN must report such keys as missing.
-- For a batch requesting both `0.` and `-0.`, the returned `0.` matches the first request, not the second.
-- Such a batch does not exercise the unknown-source-key branch. The same applies to the two NaN encodings,
-- so the unmatched-key batches below leave out `0.` and the canonical NaN.

DROP DICTIONARY IF EXISTS dict;
DROP TABLE IF EXISTS src;

CREATE TABLE src (a Float64, v UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO src VALUES (0, 1), (nan, 2);

CREATE DICTIONARY dict (a Float64, v UInt8) PRIMARY KEY a SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(COMPLEX_KEY_DIRECT());

SELECT 'dictHas';
SELECT dictHas('dict', tuple(0.));
SELECT dictHas('dict', tuple(-0.));
SELECT dictHas('dict', tuple(nan));
SELECT dictHas('dict', tuple(reinterpretAsFloat64(toUInt64(9221120237041090561))));
SELECT dictHas('dict', tuple(k)) FROM (SELECT arrayJoin([-0., reinterpretAsFloat64(toUInt64(9221120237041090561))]) AS k);

SELECT 'dictGetOrDefault';
SELECT dictGetOrDefault('dict', 'v', tuple(0.), 42);
SELECT dictGetOrDefault('dict', 'v', tuple(-0.), 42);
SELECT dictGetOrDefault('dict', 'v', tuple(nan), 42);
SELECT dictGetOrDefault('dict', 'v', tuple(reinterpretAsFloat64(toUInt64(9221120237041090561))), 42);
SELECT dictGetOrDefault('dict', 'v', tuple(k), 42) FROM (SELECT arrayJoin([-0., reinterpretAsFloat64(toUInt64(9221120237041090561))]) AS k);

SELECT 'direct JOIN matched keys';
SELECT l.n, d.v
FROM (SELECT number AS n, [0., nan][number + 1] AS k FROM numbers(2)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

SELECT 'direct JOIN unmatched keys';
SELECT l.n, d.v
FROM (SELECT number AS n, [-0., reinterpretAsFloat64(toUInt64(9221120237041090561))][number + 1] AS k FROM numbers(2)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

-- The other join algorithms do not probe `hasKeys`: they read the whole dictionary and match the keys by their
-- own rules, so one batch with all four keys is enough for them. The hash-based algorithms treat `-0.` and `0.`
-- as one key and compare NaNs by their bits. `partial_merge` compares the keys as numbers, where all NaNs are equal.
-- `full_sorting_merge` cannot have a dictionary as the right table.
SELECT 'hash JOIN';
SELECT l.n, d.v
FROM (SELECT number AS n, [0., -0., nan, reinterpretAsFloat64(toUInt64(9221120237041090561))][number + 1] AS k FROM numbers(4)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'hash', join_use_nulls = 0;

SELECT 'parallel_hash JOIN';
SELECT l.n, d.v
FROM (SELECT number AS n, [0., -0., nan, reinterpretAsFloat64(toUInt64(9221120237041090561))][number + 1] AS k FROM numbers(4)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'parallel_hash', join_use_nulls = 0;

SELECT 'grace_hash JOIN';
SELECT l.n, d.v
FROM (SELECT number AS n, [0., -0., nan, reinterpretAsFloat64(toUInt64(9221120237041090561))][number + 1] AS k FROM numbers(4)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'grace_hash', join_use_nulls = 0;

SELECT 'partial_merge JOIN';
SELECT l.n, d.v
FROM (SELECT number AS n, [0., -0., nan, reinterpretAsFloat64(toUInt64(9221120237041090561))][number + 1] AS k FROM numbers(4)) AS l
LEFT JOIN dict AS d ON l.k = d.a
ORDER BY l.n
SETTINGS join_algorithm = 'partial_merge', join_use_nulls = 0;

DROP DICTIONARY dict;
DROP TABLE src;
