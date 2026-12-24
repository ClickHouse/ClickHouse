-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas -- direct read is not compatible with parallel replicas

-- Tests `has(<constant array>, col)` on a text index: the index answers it like `col IN <array>`.

SET explain_query_plan_default = 'legacy';
SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET query_plan_direct_read_from_text_index = 1;
-- Keep `has` as it is, do not rewrite it to `IN`.
SET optimize_rewrite_has_to_in = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    s String,
    n Nullable(String),
    lc LowCardinality(String),
    INDEX idx_s s TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_n n TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_lc lc TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;

-- Three granules: rows (1, 2), (3, 4) and (5, 6).
INSERT INTO tab VALUES (1, 'John', 'John', 'John'), (2, 'Robert', NULL, 'Robert'), (3, 'Ksenia', 'Ksenia', 'Ksenia'), (4, 'Alice', NULL, 'Alice'), (5, 'Smith John', 'Smith John', 'Smith John'), (6, '', NULL, '');

SELECT '-- the index prunes granules as for IN';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM tab WHERE has(['Ksenia', 'Alice'], s)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition: (%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM tab WHERE has(['Ksenia', 'Alice'], n)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition: (%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM tab WHERE has(['Ksenia', 'Alice'], lc)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition: (%' OR explain LIKE '%Granules:%';

SELECT '-- same rows as IN';
SELECT 's has', id FROM tab WHERE has(['Robert', 'John'], s) ORDER BY id;
SELECT 's in', id FROM tab WHERE s IN ('Robert', 'John') ORDER BY id;
SELECT 's scan', id FROM tab WHERE has(['Robert', 'John'], s) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'n has', id FROM tab WHERE has(['Robert', 'John'], n) ORDER BY id;
SELECT 'n in', id FROM tab WHERE n IN ('Robert', 'John') ORDER BY id;
SELECT 'n scan', id FROM tab WHERE has(['Robert', 'John'], n) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'lc has', id FROM tab WHERE has(['Robert', 'John'], lc) ORDER BY id;
SELECT 'lc in', id FROM tab WHERE lc IN ('Robert', 'John') ORDER BY id;
SELECT 'lc scan', id FROM tab WHERE has(['Robert', 'John'], lc) ORDER BY id SETTINGS use_skip_indexes = 0;

SELECT '-- no element matches';
SELECT 'idx', count() FROM tab WHERE has(['Smith', 'Bob'], s);
SELECT 'scan', count() FROM tab WHERE has(['Smith', 'Bob'], s) SETTINGS use_skip_indexes = 0;

SELECT '-- has returns 0 for a NULL value, so NOT has returns the NULL rows';
SELECT 'idx', id FROM tab WHERE NOT has(['John', 'Ksenia'], n) ORDER BY id;
SELECT 'scan', id FROM tab WHERE NOT has(['John', 'Ksenia'], n) ORDER BY id SETTINGS use_skip_indexes = 0;

SELECT '-- a NULL element matches the NULL rows, which the index does not have, so it is not used';
SELECT 'idx', id FROM tab WHERE has(['John', NULL], n) ORDER BY id;
SELECT 'scan', id FROM tab WHERE has(['John', NULL], n) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'not used', count() FROM (EXPLAIN indexes = 1 SELECT id FROM tab WHERE has(['John', NULL], n)) WHERE explain LIKE '%Name: idx_n%';

SELECT '-- the empty string is not indexed, so the index is not used';
SELECT 'idx', id FROM tab WHERE has(['John', ''], s) ORDER BY id;
SELECT 'scan', id FROM tab WHERE has(['John', ''], s) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'not used', count() FROM (EXPLAIN indexes = 1 SELECT id FROM tab WHERE has(['John', ''], s)) WHERE explain LIKE '%Name: idx_s%';

SELECT '-- an empty array';
SELECT 'idx', count() FROM tab WHERE has([], s);
SELECT 'idx', count() FROM tab WHERE has(CAST([], 'Array(String)'), s);
SELECT 'scan', count() FROM tab WHERE has(CAST([], 'Array(String)'), s) SETTINGS use_skip_indexes = 0;

SELECT '-- a tuple';
SELECT 'idx', id FROM tab WHERE has([('John', 1), ('Ksenia', 5)], (s, id)) ORDER BY id;
SELECT 'scan', id FROM tab WHERE has([('John', 1), ('Ksenia', 5)], (s, id)) ORDER BY id SETTINGS use_skip_indexes = 0;

SELECT '-- combined with AND and OR';
SELECT 'and idx', id FROM tab WHERE has(['Robert', 'John'], s) AND has(['John', 'Ksenia'], lc) ORDER BY id;
SELECT 'and scan', id FROM tab WHERE has(['Robert', 'John'], s) AND has(['John', 'Ksenia'], lc) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'or idx', id FROM tab WHERE has(['Alice'], s) OR has(['Robert', 'Ksenia'], lc) ORDER BY id;
SELECT 'or scan', id FROM tab WHERE has(['Alice'], s) OR has(['Robert', 'Ksenia'], lc) ORDER BY id SETTINGS use_skip_indexes = 0;

DROP TABLE tab;

SELECT '-- the array tokenizer: exact direct read';

DROP TABLE IF EXISTS tab_array;

CREATE TABLE tab_array
(
    id UInt32,
    s String,
    n Nullable(String),
    lc LowCardinality(String),
    f FixedString(5),
    t String,
    INDEX idx_s s TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_n n TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_lc lc TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_f f TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_t t TYPE text(tokenizer = 'array', preprocessor = lower(t)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;

INSERT INTO tab_array VALUES (1, 'error', 'error', 'error', 'error', 'Error'), (2, 'warn', NULL, 'warn', 'warn', 'warn'), (3, 'info', 'info', 'info', 'info', 'info'), (4, 'debug', 'debug', 'debug', 'debug', 'debug');

SELECT 's idx', id FROM tab_array WHERE has(['error', 'warn'], s) ORDER BY id;
SELECT 's scan', id FROM tab_array WHERE has(['error', 'warn'], s) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 's replaced', count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE has(['error', 'warn'], s)) WHERE explain LIKE '%__text_index_idx_s_has%';
SELECT 's not idx', id FROM tab_array WHERE NOT has(['error', 'warn'], s) ORDER BY id;
SELECT 's not scan', id FROM tab_array WHERE NOT has(['error', 'warn'], s) ORDER BY id SETTINGS use_skip_indexes = 0;

SELECT 'lc idx', id FROM tab_array WHERE has(['error', 'warn'], lc) ORDER BY id;
SELECT 'lc scan', id FROM tab_array WHERE has(['error', 'warn'], lc) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'lc replaced', count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE has(['error', 'warn'], lc)) WHERE explain LIKE '%__text_index_idx_lc_has%';

-- Unlike `IN`, `has` returns 0 for a NULL value, which a `UInt8` virtual column can carry.
SELECT 'n idx', id FROM tab_array WHERE has(['error', 'warn'], n) ORDER BY id;
SELECT 'n scan', id FROM tab_array WHERE has(['error', 'warn'], n) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'n replaced', count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE has(['error', 'warn'], n)) WHERE explain LIKE '%__text_index_idx_n_has%';
SELECT 'n not idx', id FROM tab_array WHERE has(['error', 'info'], n) AND NOT has(['error'], n) ORDER BY id;
SELECT 'n not scan', id FROM tab_array WHERE has(['error', 'info'], n) AND NOT has(['error'], n) ORDER BY id SETTINGS use_skip_indexes = 0;

-- `has` with a constant array compares a `FixedString` with its padding: 'warn' does not match 'warn\0'. No direct read.
SELECT 'f idx', id FROM tab_array WHERE has(['error', 'warn'], f) ORDER BY id;
SELECT 'f scan', id FROM tab_array WHERE has(['error', 'warn'], f) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'f not replaced', count() FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE has(['error', 'warn'], f)) WHERE explain LIKE '%__text_index%';

-- The index stores lowercase values, while `has` compares the original ones. No direct read.
SELECT 'preprocessor idx', id FROM tab_array WHERE has(['error', 'warn'], t) ORDER BY id;
SELECT 'preprocessor scan', id FROM tab_array WHERE has(['error', 'warn'], t) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'preprocessor not replaced', count() FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE has(['error', 'warn'], t)) WHERE explain LIKE '%__text_index%';

DROP TABLE tab_array;

SELECT '-- the keyValuePairs tokenizer';

DROP TABLE IF EXISTS tab_kv;

CREATE TABLE tab_kv
(
    id UInt32,
    m Map(String, String),
    INDEX idx m TYPE text(tokenizer = 'keyValuePairs') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;

INSERT INTO tab_kv VALUES (1, {'level':'error','service':'api'}), (2, {'level':'warn','service':'api'}), (3, {'level':'info','service':'error'}), (4, {});

SELECT 'idx', id FROM tab_kv WHERE has(['error', 'warn'], m['level']) ORDER BY id;
SELECT 'scan', id FROM tab_kv WHERE has(['error', 'warn'], m['level']) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'replaced', count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_kv WHERE has(['error', 'warn'], m['level'])) WHERE explain LIKE '%__text_index_idx_has%';

DROP TABLE tab_kv;

SELECT '-- a nullable column with a part without a materialized index';

DROP TABLE IF EXISTS tab_partial_nullable;

CREATE TABLE tab_partial_nullable
(
    id UInt32,
    n Nullable(String)
)
ENGINE = MergeTree
ORDER BY id;

SYSTEM STOP MERGES tab_partial_nullable;

INSERT INTO tab_partial_nullable VALUES (1, 'a'), (2, NULL);

ALTER TABLE tab_partial_nullable ADD INDEX idx n TYPE text(tokenizer = 'array') GRANULARITY 1;

INSERT INTO tab_partial_nullable VALUES (3, 'b'), (4, NULL);

SELECT 'idx', id FROM tab_partial_nullable WHERE has(['a', 'b'], n) ORDER BY id;
SELECT 'scan', id FROM tab_partial_nullable WHERE has(['a', 'b'], n) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'not idx', id FROM tab_partial_nullable WHERE NOT has(['a', 'b'], n) ORDER BY id;
SELECT 'not scan', id FROM tab_partial_nullable WHERE NOT has(['a', 'b'], n) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT 'replaced', count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_partial_nullable WHERE has(['a', 'b'], n)) WHERE explain LIKE '%__text_index_idx_has%';

DROP TABLE tab_partial_nullable;
