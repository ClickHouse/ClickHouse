-- Tags: no-parallel-replicas
-- no-parallel-replicas: the plan of the initiator does not show the use of the index on replicas.

-- Tests `mapContainsKeyLike` and `mapContainsValueLike` evaluated by a dictionary scan of a text index on `mapKeys` or `mapValues`.

SET explain_query_plan_default = 'legacy';
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET optimize_move_to_prewhere = 1;
SET use_query_condition_cache = 0;
-- `groupArray` returns the ids in the physical order of the rows.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab_array;
DROP TABLE IF EXISTS tab_split;

CREATE TABLE tab_array
(
    id UInt32,
    m Map(String, String),
    m_lc Map(LowCardinality(String), LowCardinality(String)) DEFAULT m,
    m_fixed Map(FixedString(10), FixedString(16)) DEFAULT m,
    INDEX idx_keys mapKeys(m) TYPE text(tokenizer = array),
    INDEX idx_values mapValues(m) TYPE text(tokenizer = array),
    INDEX idx_lc_keys mapKeys(m_lc) TYPE text(tokenizer = array),
    INDEX idx_lc_values mapValues(m_lc) TYPE text(tokenizer = array),
    INDEX idx_fixed_keys mapKeys(m_fixed) TYPE text(tokenizer = array),
    INDEX idx_fixed_values mapValues(m_fixed) TYPE text(tokenizer = array)
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

CREATE TABLE tab_split
(
    id UInt32,
    m Map(String, String),
    m_lc Map(LowCardinality(String), LowCardinality(String)) DEFAULT m,
    m_fixed Map(FixedString(10), FixedString(16)) DEFAULT m,
    INDEX idx_keys mapKeys(m) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_values mapValues(m) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_lc_keys mapKeys(m_lc) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_lc_values mapValues(m_lc) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_fixed_keys mapKeys(m_fixed) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_fixed_values mapValues(m_fixed) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO tab_array (id, m) VALUES
    (1, {'host_ip':'172.27.163.225', 'env':'production'}),
    (2, {'host_ip':'10.0.0.1', 'env':'staging'}),
    (3, {'peer_ip':'172.27.99.1', 'env':'pre production'}),
    (4, {'env':'', '':'production-172'}),
    (5, {}),
    (6, {'100%':'under_score', 'hostname':'100% 172.27.163'});

INSERT INTO tab_split (id, m) SELECT id, m FROM tab_array;

-- Each query returns the rows found with the index and the rows found by a full scan, which have to be the same.

SELECT 'Tokenizer array, values';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, 'prod%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, 'prod%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%172%163%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%172%163%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, 'production') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, 'production');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%er\\_sco%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%er\\_sco%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%100\\%%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%100\\%%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '_') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '_');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m, '%nonexistent%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m, '%nonexistent%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE NOT mapContainsValueLike(m, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE NOT mapContainsValueLike(m, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE NOT mapContainsValueLike(m, 'prod%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE NOT mapContainsValueLike(m, 'prod%');

SELECT 'Tokenizer array, keys';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, 'host%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, 'host%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, '%name') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, '%name');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, '%host%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, '%\\_ip') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, '%\\_ip');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, 'host_ip') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, 'host_ip');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m, '%nonexistent%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m, '%nonexistent%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE NOT mapContainsKeyLike(m, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE NOT mapContainsKeyLike(m, '%host%');

SELECT 'Tokenizer array, LowCardinality';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_lc, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_lc, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_lc, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_lc, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_lc, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_lc, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m_lc, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m_lc, '%host%');

SELECT 'Tokenizer array, FixedString is matched with its zero padding';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_fixed, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_fixed, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_fixed, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_fixed, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsValueLike(m_fixed, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsValueLike(m_fixed, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_array WHERE mapContainsKeyLike(m_fixed, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_array WHERE mapContainsKeyLike(m_fixed, '%host%');

SELECT 'Tokenizer splitByNonAlpha, values';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, 'prod%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, 'prod%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%172%163%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%172%163%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, 'production') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, 'production');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%er\\_sco%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%er\\_sco%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%100\\%%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%100\\%%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '_') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '_');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m, '%nonexistent%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m, '%nonexistent%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE NOT mapContainsValueLike(m, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE NOT mapContainsValueLike(m, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE NOT mapContainsValueLike(m, 'prod%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE NOT mapContainsValueLike(m, 'prod%');

SELECT 'Tokenizer splitByNonAlpha, keys';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, 'host%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, 'host%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, '%name') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, '%name');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, '%host%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, '%\\_ip') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, '%\\_ip');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, 'host_ip') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, 'host_ip');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m, '%nonexistent%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m, '%nonexistent%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE NOT mapContainsKeyLike(m, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE NOT mapContainsKeyLike(m, '%host%');

SELECT 'Tokenizer splitByNonAlpha, LowCardinality';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_lc, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_lc, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_lc, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_lc, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_lc, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_lc, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m_lc, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m_lc, '%host%');

SELECT 'Tokenizer splitByNonAlpha, FixedString is matched with its zero padding';

SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_fixed, '172.27.163.%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_fixed, '172.27.163.%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_fixed, '%product%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_fixed, '%product%');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsValueLike(m_fixed, '%tion') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsValueLike(m_fixed, '%tion');
SELECT groupArray(id), (SELECT groupArray(id) FROM tab_split WHERE mapContainsKeyLike(m_fixed, '%host%') SETTINGS use_skip_indexes = 0) FROM tab_split WHERE mapContainsKeyLike(m_fixed, '%host%');

SELECT 'A scan that reads too many posting lists evaluates the original condition';

DROP TABLE IF EXISTS tab_large;
CREATE TABLE tab_large (id UInt32, m Map(String, String), INDEX idx_values mapValues(m) TYPE text(tokenizer = array)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_large SELECT number, map('k', format('service-{}-prod', number % 100)) FROM numbers(10000);
SELECT count() FROM tab_large WHERE mapContainsValueLike(m, 'service-%-prod') SETTINGS text_index_like_max_postings_to_read = 1;
SELECT count() FROM tab_large WHERE mapContainsValueLike(m, 'service-4%') SETTINGS text_index_like_max_postings_to_read = 1;
SELECT count() FROM tab_large WHERE mapContainsValueLike(m, 'service-4%') SETTINGS text_index_like_max_postings_to_read = 100;
DROP TABLE tab_large;

SELECT 'The array tokenizer answers any pattern, splitByNonAlpha answers an infix and gives a hint for a prefix';

-- Columns: does the plan read the index, does it still evaluate the original function.

SELECT 'array, values, prefix', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE mapContainsValueLike(m, '172.27.163.%'));
SELECT 'array, values, several needles', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE mapContainsValueLike(m, '%172%163%'));
SELECT 'array, keys, suffix', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsKeyLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE mapContainsKeyLike(m, '%name'));
SELECT 'array, values, short needle', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE mapContainsValueLike(m, '%pre%'));
SELECT 'array, values, scan is disabled', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_array WHERE mapContainsValueLike(m, '172.27.163.%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0);
SELECT 'splitByNonAlpha, values, infix', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_split WHERE mapContainsValueLike(m, '%product%'));
SELECT 'splitByNonAlpha, keys, infix', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsKeyLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_split WHERE mapContainsKeyLike(m, '%host%'));
SELECT 'splitByNonAlpha, values, prefix', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_split WHERE mapContainsValueLike(m, 'prod%'));
SELECT 'splitByNonAlpha, values, complete tokens', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_split WHERE mapContainsValueLike(m, '172.27.163.%'));
SELECT 'splitByNonAlpha, values, scan is disabled', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION mapContainsValueLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab_split WHERE mapContainsValueLike(m, '%product%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0);

SELECT 'The index skips granules';

-- The scan is used on both tokenizers, and granules without a matching value are skipped.

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM tab_array WHERE mapContainsValueLike(m, '172.27.163.%') SETTINGS use_skip_indexes_on_data_read = 0)
WHERE explain LIKE '%Name: idx%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM tab_split WHERE mapContainsValueLike(m, '%product%') SETTINGS use_skip_indexes_on_data_read = 0)
WHERE explain LIKE '%Name: idx%' OR explain LIKE '%Granules:%';

DROP TABLE tab_array;
DROP TABLE tab_split;
