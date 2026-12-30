-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/141298
-- With `asciiCJK`, `.`, `:` and `'` join characters into one token: `xx.foo.yy` has no token `foo`, so `%.foo.%` must not require it.
-- Each query is paired with the same query with `use_skip_indexes = 0`: a skip index must never change the result.

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = asciiCJK)
)
ENGINE = MergeTree
ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO tab VALUES (1, 'xx.foo.yy'), (2, 'a\'b'), (3, 'xx.foo bar.yy'), (4, 'v1.5 x'), (5, 'foo.bar yy'), (6, 'xx:foo:yy'), (7, 'a quick brown fox'), (8, 'nothing here');

SELECT '-- LIKE';

SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo.%';
SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo.%' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE '_\'b';
SELECT groupArray(id) FROM tab WHERE msg LIKE '_\'b' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo bar.%';
SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo bar.%' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE '%.5 %';
SELECT groupArray(id) FROM tab WHERE msg LIKE '%.5 %' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE 'foo.%yy';
SELECT groupArray(id) FROM tab WHERE msg LIKE 'foo.%yy' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE '%:foo:%';
SELECT groupArray(id) FROM tab WHERE msg LIKE '%:foo:%' SETTINGS use_skip_indexes = 0;

SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo.%yy';
SELECT groupArray(id) FROM tab WHERE msg LIKE '%.foo.%yy' SETTINGS use_skip_indexes = 0;

SELECT '-- the index still prunes';

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE msg LIKE '%a quick brown%') WHERE explain ILIKE '%Granules: 1/8%';

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE msg LIKE 'a qu%k brown f%') WHERE explain ILIKE '%Granules: 1/8%';

DROP TABLE tab;

CREATE TABLE tab (
    id UInt32,
    m Map(String, String),
    INDEX map_keys_idx mapKeys(m) TYPE text(tokenizer = asciiCJK),
    INDEX map_values_idx mapValues(m) TYPE text(tokenizer = asciiCJK)
)
ENGINE = MergeTree
ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO tab VALUES (1, {'xx.foo.yy':'v1'}), (2, {'k2':'xx.foo.yy'}), (3, {'nothing':'here'});

SELECT '-- mapContainsKeyLike';

SELECT groupArray(id) FROM tab WHERE mapContainsKeyLike(m, '%.foo.%');
SELECT groupArray(id) FROM tab WHERE mapContainsKeyLike(m, '%.foo.%') SETTINGS use_skip_indexes = 0;

SELECT '-- mapContainsValueLike';

SELECT groupArray(id) FROM tab WHERE mapContainsValueLike(m, '%.foo.%');
SELECT groupArray(id) FROM tab WHERE mapContainsValueLike(m, '%.foo.%') SETTINGS use_skip_indexes = 0;

DROP TABLE tab;

SELECT '-- tokensForLikePattern';

SELECT tokensForLikePattern('%.foo.%', 'asciiCJK');
SELECT tokensForLikePattern('foo.', 'asciiCJK');
SELECT tokensForLikePattern('% foo.%', 'asciiCJK');
SELECT tokensForLikePattern('% foo .%', 'asciiCJK');
SELECT tokensForLikePattern('%..foo %', 'asciiCJK');
SELECT tokensForLikePattern('% foo.\%', 'asciiCJK');
