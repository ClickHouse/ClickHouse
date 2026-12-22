-- Tags: no-parallel-replicas
-- With parallel replicas, the steps above the subquery are not rewritten.
-- Random settings limits: optimize_if_transform_strings_to_enum=(0, 0)
-- The enum rewrite changes an `if` ALIAS expression, so it no longer matches the index expression.

-- Text-search functions on an ALIAS column use the text index preprocessor, tokenizer and postprocessor also when
-- the step computing the column is not merged into the step that evaluates the function.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    provider Nullable(String),
    name String ALIAS ifNull(provider, 'default_name'),
    INDEX idx(name) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(name))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(provider) VALUES ('Hello World'), ('FOO bar'), (NULL);

SELECT count() FROM tab WHERE hasToken(name, 'HELLO') SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasToken(name, 'HELLO') SETTINGS query_plan_merge_expressions = 0;
SELECT count() FROM tab WHERE hasToken(name, 'DEFAULT') SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasAllTokens(name, 'HELLO WORLD') SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasPhrase(name, 'HELLO WORLD') SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasToken(name, 'HELLO') SETTINGS query_plan_enable_optimizations = 0, use_skip_indexes = 0;
SELECT provider, hasToken(name, 'HELLO') FROM tab ORDER BY provider DESC NULLS LAST SETTINGS query_plan_enable_optimizations = 0;
SELECT countIf(hasToken(name, 'HELLO')) FROM tab WHERE provider IS NOT NULL SETTINGS query_plan_enable_optimizations = 0;
SELECT x, hasToken(x, 'HELLO') FROM (SELECT name AS x FROM tab) ORDER BY x;

DROP TABLE tab;

CREATE TABLE tab
(
    s Nullable(String),
    a String ALIAS ifNull(s, ''),
    INDEX idx(a) TYPE text(tokenizer = splitByString([' ']))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(s) VALUES ('foo-qux'), ('foo-bar baz');

SELECT count() FROM tab WHERE hasAnyTokens(a, 'foo-qux') SETTINGS query_plan_enable_optimizations = 0;
SELECT s, hasAnyTokens(a, 'foo-qux') FROM tab ORDER BY s SETTINGS query_plan_enable_optimizations = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    provider Nullable(String),
    name String ALIAS ifNull(provider, 'default_name'),
    INDEX idx(name) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(name))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(provider) VALUES ('Hello World'), ('FOO bar'), (NULL);

SELECT count() FROM tab WHERE hasToken(name, 'HELLO') SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasAnyTokens(name, 'HELLO') SETTINGS query_plan_enable_optimizations = 0;
SELECT provider, hasToken(name, 'HELLO') FROM tab ORDER BY provider DESC NULLS LAST SETTINGS query_plan_enable_optimizations = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    src String,
    a String ALIAS arrayStringConcat(arrayMap(s -> concat(s, 'x'), splitByChar(' ', src)), ' '),
    INDEX idx(a) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(a))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(src) VALUES ('Hello World'), ('FOO bar');

SELECT count() FROM tab WHERE hasToken(a, 'HELLOX') SETTINGS query_plan_enable_optimizations = 0;
SELECT src, hasToken(a, 'HELLOX') FROM tab ORDER BY src SETTINGS query_plan_enable_optimizations = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    src String,
    a String ALIAS arrayStringConcat(arrayMap(s -> concat(s, src), splitByChar(' ', src)), ' '),
    INDEX idx(a) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(a))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(src) VALUES ('Hi');

SELECT count() FROM tab WHERE hasToken(a, 'HIHI') SETTINGS query_plan_enable_optimizations = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    src String,
    a String ALIAS if(src = 'foo', 'yes', 'no'),
    INDEX idx_src(src) TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX idx_a(a) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(a))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(src) VALUES ('foo');

SELECT hasToken(a, 'YES') FROM tab WHERE src = 'foo' AND a != '' SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT hasToken(a, 'YES') FROM tab WHERE src = 'foo' AND a != '' SETTINGS query_plan_direct_read_from_text_index = 0;

DROP TABLE tab;

-- A text search rewritten in a step below no longer computes the index expression, so the steps above do not match it.
CREATE TABLE tab
(
    s String,
    m Map(String, String),
    a String ALIAS if(hasToken(s, 'FOO'), 'yes', 'no'),
    b String ALIAS concat(s, ' bar'),
    c String ALIAS if(hasToken(m['a'], 'FOO'), 'yes', 'no'),
    INDEX idx_s(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)),
    INDEX idx_m(mapValues(m)) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(mapValues(m))),
    INDEX idx_a(a) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(a)),
    INDEX idx_b(b) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(b)),
    INDEX idx_c(c) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(c))
)
ENGINE = MergeTree ORDER BY tuple()
-- A map with buckets reads `m['a']` as a subcolumn, which no longer matches the index expression of `c`.
SETTINGS map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

INSERT INTO tab(s, m) VALUES ('foo', map('a', 'FOO'));

SELECT hasToken(a, 'YES') FROM tab;
SELECT hasToken(a, 'YES') FROM (SELECT a FROM tab ORDER BY a LIMIT 1);
SELECT hasToken(a, 'YES') FROM tab SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM (SELECT a FROM tab ORDER BY a LIMIT 1) WHERE hasToken(a, 'YES');
SELECT count() FROM tab WHERE hasToken(a, 'YES') SETTINGS query_plan_enable_optimizations = 0, use_skip_indexes = 0;
-- Another column of that step is still matched.
SELECT h, hasToken(x, 'BAR') FROM (SELECT b AS x, hasToken(s, 'FOO') AS h FROM tab ORDER BY x LIMIT 1);
-- So is one over a text search that the rewrite leaves unchanged (the preprocessor of `mapValues(m)` does not apply to `m['a']`).
SELECT hasToken(c, 'YES') FROM (SELECT c FROM tab ORDER BY c LIMIT 1);

DROP TABLE tab;

-- Index analysis removes casts and `materialize`, so repeating them does not prevent matching the index expression.
CREATE TABLE tab
(
    s String,
    INDEX idx(concat(s, lower(s))) TYPE text(tokenizer = splitByString([' ']))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab VALUES ('FOO-QUX ');

SELECT hasAnyTokens(concat(CAST(s, 'String'), lower(CAST(s, 'String'))), 'FOO') FROM tab;
SELECT hasAnyTokens(concat(materialize(s), lower(materialize(s))), 'FOO') FROM tab;
SELECT hasAnyTokens(concat(CAST(x, 'String'), lower(CAST(x, 'String'))), 'FOO') FROM (SELECT s AS x FROM tab ORDER BY x LIMIT 1);
SELECT count() FROM tab WHERE hasAnyTokens(concat(CAST(s, 'String'), lower(CAST(s, 'String'))), 'FOO') SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;

DROP TABLE tab;

-- `m[key]` matches the index on `mapValues(m)` whatever the key is, also when the key or `m[key]` is computed in a step below.
CREATE TABLE tab
(
    m Map(String, String),
    k String,
    v String ALIAS m[multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k)],
    INDEX idx(mapValues(m)) TYPE text(tokenizer = splitByString([' ']))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab VALUES (map('a', 'FOO-QUX '), 'A');

SELECT hasAnyTokens(m[multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k)], 'FOO') FROM tab;
SELECT hasAnyTokens(m[key], 'FOO') FROM (SELECT m, multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k = 'F', 'f', k) AS key FROM tab ORDER BY key LIMIT 1);
SELECT hasAnyTokens(v, 'FOO') FROM (SELECT m[multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k = 'F', 'f', k)] AS v FROM tab ORDER BY v LIMIT 1);
SELECT count() FROM tab WHERE hasAnyTokens(m[multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k)], 'FOO') SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;
SELECT hasAnyTokens(v, 'FOO') FROM (SELECT m[multiIf(k = 'A', 'a', k = 'B', 'b', k = 'C', 'c', k = 'D', 'd', k = 'E', 'e', k)] AS v FROM tab ORDER BY v LIMIT 1);
SELECT hasAnyTokens(v, 'FOO') FROM tab SETTINGS query_plan_enable_optimizations = 0;
SELECT count() FROM tab WHERE hasAnyTokens(v, 'FOO') SETTINGS query_plan_enable_optimizations = 0, use_skip_indexes = 0;

DROP TABLE tab;

-- An index on `mapKeys(m)` or `JSONAllPaths(j)` does not change a token search on a function of `m['a']` or `j.a`, also when computed below.
CREATE TABLE tab
(
    m Map(String, String),
    j JSON(a String),
    v String ALIAS reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(m['a'])))))))))))))))))),
    w String ALIAS reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(reverse(j.a)))))))))))))))))),
    INDEX idx_m(mapKeys(m)) TYPE text(tokenizer = splitByString([' '])),
    INDEX idx_j(JSONAllPaths(j)) TYPE text(tokenizer = splitByString([' ']))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(m, j) VALUES (map('a', 'FOO-QUX '), '{"a" : "FOO-QUX "}');

SELECT hasAnyTokens(v, 'FOO'), hasAnyTokens(w, 'FOO') FROM tab;
SELECT count() FROM tab WHERE hasAnyTokens(v, 'FOO') AND hasAnyTokens(w, 'FOO');
-- The key and path indexes still skip granules.
SELECT countIf(explain LIKE '%__text_index_idx_m_mapContainsKey%') > 0, countIf(explain LIKE '%__text_index_idx_j_JSONPathExists%') > 0, countIf(explain LIKE '%splitByString%') = 0
FROM (EXPLAIN actions = 1 SELECT count() FROM tab WHERE hasAnyTokens(v, 'FOO') AND hasAnyTokens(w, 'FOO') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1);
SELECT hasAnyTokens(v, 'FOO'), hasAnyTokens(w, 'FOO') FROM tab SETTINGS query_plan_enable_optimizations = 0;
SELECT hasAnyTokens(v, 'FOO'), hasAnyTokens(w, 'FOO') FROM (SELECT v, w FROM tab ORDER BY v LIMIT 1);
SELECT count() FROM tab WHERE hasAnyTokens(v, 'FOO') SETTINGS query_plan_enable_optimizations = 0, use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokens(w, 'FOO') SETTINGS query_plan_enable_optimizations = 0, use_skip_indexes = 0;
-- The same over shared subexpressions of a step above a column renamed below.
WITH if(x = 'a', 'b', x) AS y1, if(y1 = 'a', 'b', y1) AS y2, if(y2 = 'a', 'b', y2) AS y3, if(y3 = 'a', 'b', y3) AS y4, if(y4 = 'a', 'b', y4) AS y5, if(y5 = 'a', 'b', y5) AS y6, if(y6 = 'a', 'b', y6) AS y7, if(y7 = 'a', 'b', y7) AS y8, if(y8 = 'a', 'b', y8) AS y9, if(y9 = 'a', 'b', y9) AS y10 SELECT hasAnyTokens(y10, 'FOO') FROM (SELECT j.a AS x FROM tab ORDER BY x LIMIT 1);

DROP TABLE tab;

-- Steps referencing a column twice share subexpressions: matching a function on the composed DAG must not expand them.
CREATE TABLE tab
(
    src String,
    INDEX idx(src) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(src))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab VALUES ('x');

SELECT hasAnyTokens(x, 'x') FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT src AS x FROM tab) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) SETTINGS max_memory_usage = '500M';
SELECT hasAnyTokens(x, 'x') FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT src AS x FROM tab))))))))))))))))))) SETTINGS query_plan_enable_optimizations = 0, max_memory_usage = '500M';
SELECT hasAnyTokens(x, 'x') FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT toString(rand()) AS x FROM tab) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) SETTINGS max_memory_usage = '500M';
SELECT hasAnyTokens(concat(src, x), 'x') FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, if(x = 'a', 'b', x) AS x FROM (SELECT src, toString(rand()) AS x FROM tab) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) SETTINGS max_memory_usage = '500M';
SELECT hasAnyTokens(x, repeat('a', 1000000)) FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT if(x = 'a', 'b', x) AS x FROM (SELECT src AS x FROM tab) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) SETTINGS max_memory_usage = '50M';

SELECT hasAnyTokens(x, 'x') FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT arrayStringConcat(arrayMap(y -> if(y = x, x, if(y > x, x, y)), ['a'])) AS x FROM (SELECT src AS x FROM tab) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1) ORDER BY x LIMIT 1);

DROP TABLE tab;
