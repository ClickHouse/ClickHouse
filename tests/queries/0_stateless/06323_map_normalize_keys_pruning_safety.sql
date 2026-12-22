SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_safe;
DROP TABLE IF EXISTS t_safe_repl;
DROP TABLE IF EXISTS t_safe_addcol;

CREATE TABLE t_safe
(
    id UInt64,
    ms Map(String, LowCardinality(Nullable(String))),
    mstr Map(String, String),
    mi Map(String, Int64),
    ma Map(String, Array(String))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 4,
    index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

-- 8 granules (32 rows):
--   g=0: k1='a', k1_null=NULL, mstr={'s': ''}, mi={'n': 0}, ma={'arr': []}
--   g=1: k1='b', mstr={'s': 'foo'}, mi={'n': 5}, ma={'arr': ['x']}
--   g=2: k2='c', mi={'n': -3}
--   g=3..7: empty maps (absent keys!)
INSERT INTO t_safe
SELECT
    number AS id,
    multiIf(
        intDiv(number, 4) = 0, map('k1', toNullable('a'), 'k1_null', CAST(NULL, 'Nullable(String)')),
        intDiv(number, 4) = 1, map('k1', toNullable('b')),
        intDiv(number, 4) = 2, map('k2', toNullable('c')),
        map()
    ),
    multiIf(
        intDiv(number, 4) = 0, map('s', ''),
        intDiv(number, 4) = 1, map('s', 'foo'),
        map()
    ),
    multiIf(
        intDiv(number, 4) = 0, map('n', toInt64(0)),
        intDiv(number, 4) = 1, map('n', toInt64(5)),
        intDiv(number, 4) = 2, map('n', toInt64(-3)),
        map()
    ),
    multiIf(
        intDiv(number, 4) = 0, map('arr', CAST([], 'Array(String)')),
        intDiv(number, 4) = 1, map('arr', ['x']),
        map()
    )
FROM numbers(32);

-- Every assertion checks that `use_skip_indexes = 1` returns the EXACT same row count as `use_skip_indexes = 0`.
SELECT '--- 1. Nullable predicates (isNull, isNotDistinctFrom, coalesce, NOT, transform_null_in) ---';
SELECT
    (SELECT count() FROM t_safe WHERE ms['k1'] IS NULL SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE ms['k1'] IS NULL SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE ms['k1'] <=> NULL SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE ms['k1'] <=> NULL SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE coalesce(ms['k1'], 'fb') = 'fb' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE coalesce(ms['k1'], 'fb') = 'fb' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE ifNull(ms['k1'], 'fb') = 'fb' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE ifNull(ms['k1'], 'fb') = 'fb' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE NOT mapContains(ms, 'k1') SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE NOT mapContains(ms, 'k1') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE ms['k1'] IN ('a', NULL) SETTINGS use_skip_indexes = 1, transform_null_in = 0)
    = (SELECT count() FROM t_safe WHERE ms['k1'] IN ('a', NULL) SETTINGS use_skip_indexes = 0, transform_null_in = 0),
    (SELECT count() FROM t_safe WHERE ms['k1'] IN ('a', NULL) SETTINGS use_skip_indexes = 1, transform_null_in = 1)
    = (SELECT count() FROM t_safe WHERE ms['k1'] IN ('a', NULL) SETTINGS use_skip_indexes = 0, transform_null_in = 1),
    (SELECT count() FROM t_safe WHERE ms['k1'] NOT IN ('a') SETTINGS use_skip_indexes = 1, transform_null_in = 1)
    = (SELECT count() FROM t_safe WHERE ms['k1'] NOT IN ('a') SETTINGS use_skip_indexes = 0, transform_null_in = 1);

SELECT '--- 2. Non-Nullable String / Int64 / Array default-matching predicates ---';
SELECT
    (SELECT count() FROM t_safe WHERE mstr['s'] = '' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mstr['s'] = '' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mstr['s'] != '' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mstr['s'] != '' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mstr['s'] LIKE '%' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mstr['s'] LIKE '%' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mstr['s'] LIKE 'foo%' SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mstr['s'] LIKE 'foo%' SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mi['n'] <= 0 SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mi['n'] <= 0 SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mi['n'] < 0 SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mi['n'] < 0 SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mi['n'] IN (0, 5) SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mi['n'] IN (0, 5) SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE mi['n'] NOT IN (5, -3) SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE mi['n'] NOT IN (5, -3) SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE length(ma['arr']) = 0 SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE length(ma['arr']) = 0 SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE NOT has(ma['arr'], 'x') SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE NOT has(ma['arr'], 'x') SETTINGS use_skip_indexes = 0);

SELECT '--- 3. Nested AND/OR boolean trees ---';
SELECT
    (SELECT count() FROM t_safe WHERE (ms['k1'] = 'a' AND mi['n'] = 0) OR (ms['k2'] = 'c' AND mi['n'] < 0) SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE (ms['k1'] = 'a' AND mi['n'] = 0) OR (ms['k2'] = 'c' AND mi['n'] < 0) SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM t_safe WHERE (ms['k1'] = 'b' AND mi['n'] > 0) OR (ms['k2'] IS NULL AND id = 20) SETTINGS use_skip_indexes = 1)
    = (SELECT count() FROM t_safe WHERE (ms['k1'] = 'b' AND mi['n'] > 0) OR (ms['k2'] IS NULL AND id = 20) SETTINGS use_skip_indexes = 0);

SELECT '--- 4. ReplacingMergeTree FINAL must never drop newer empty-map tombstones ---';
CREATE TABLE t_safe_repl
(
    id UInt64,
    ver UInt64,
    m Map(String, Nullable(String))
)
ENGINE = ReplacingMergeTree(ver)
ORDER BY id
SETTINGS
    index_granularity = 4,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

-- Part 1: id=1 has k='old'. Part 2: id=1 updated to empty map {} (k removed!).
INSERT INTO t_safe_repl VALUES (1, 1, {'k': 'old'}), (2, 1, {'k': 'keep'});
INSERT INTO t_safe_repl VALUES (1, 2, {});

-- With FINAL, id=1's latest version has NO key 'k', so WHERE m['k'] = 'old' MUST return 0!
SELECT count() FROM t_safe_repl FINAL WHERE m['k'] = 'old' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_safe_repl FINAL WHERE m['k'] = 'keep' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_safe_repl FINAL WHERE m['k'] IS NULL SETTINGS use_skip_indexes = 1;

SELECT '--- 5. ALTER ADD COLUMN DEFAULT on existing part must NOT be falsely pruned ---';
CREATE TABLE t_safe_addcol
(
    id UInt64
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 4,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_safe_addcol SELECT number FROM numbers(8);
ALTER TABLE t_safe_addcol ADD COLUMN m Map(String, Int64) DEFAULT map('d', 42);
INSERT INTO t_safe_addcol SELECT number + 100, map('other', 1) FROM numbers(8);

-- Old part lacks physical column m (default produces 'd' -> 42); MUST NOT be pruned!
SELECT count(), sum(m['d']) FROM t_safe_addcol WHERE m['d'] = 42 SETTINGS use_skip_indexes = 1;

DROP TABLE t_safe_addcol;
DROP TABLE t_safe_repl;
DROP TABLE t_safe;
