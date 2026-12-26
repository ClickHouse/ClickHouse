-- Each row prints the function result next to an `arrayExists(x -> x = needle, v)` oracle.
-- The two columns must be equal, except where a comment says otherwise.
SET optimize_rewrite_array_exists_to_has = 0;

DROP TABLE IF EXISTS fs;
CREATE TABLE fs (v Array(FixedString(4))) ENGINE = Memory;
INSERT INTO fs SELECT [CAST('a', 'FixedString(4)')];

SELECT has(v, unhex('6100')), arrayExists(x -> x = unhex('6100'), v) FROM fs;
SELECT has(v, materialize(unhex('6100'))), arrayExists(x -> x = materialize(unhex('6100')), v) FROM fs;
SELECT indexOf(v, unhex('6100')), arrayExists(x -> x = unhex('6100'), v) FROM fs;
SELECT countEqual(v, unhex('6100')), arrayExists(x -> x = unhex('6100'), v) FROM fs;
SELECT indexOfAssumeSorted(v, unhex('6100')), arrayExists(x -> x = unhex('6100'), v) FROM fs;
SELECT notHas(v, unhex('6100')), NOT arrayExists(x -> x = unhex('6100'), v) FROM fs;
SELECT has(v, toNullable(unhex('6100'))), arrayExists(x -> x = toNullable(unhex('6100')), v) FROM fs;

-- A needle whose tail is not a zero byte is a different value and must not match.
SELECT has(v, 'abcd'), arrayExists(x -> x = 'abcd', v) FROM fs;
SELECT has(v, unhex('6100000001')), arrayExists(x -> x = unhex('6100000001'), v) FROM fs;

-- Needles that already matched before, both narrower and wider than the element.
SELECT has(v, 'a'), arrayExists(x -> x = 'a', v) FROM fs;
SELECT has(v, toFixedString('a', 4)), arrayExists(x -> x = toFixedString('a', 4), v) FROM fs;
SELECT has(v, materialize(toFixedString('a', 2))), arrayExists(x -> x = materialize(toFixedString('a', 2)), v) FROM fs;
SELECT has(v, toFixedString('a', 6)), arrayExists(x -> x = toFixedString('a', 6), v) FROM fs;

-- The reported position and the count must be the real ones, not just non-zero.
DROP TABLE IF EXISTS fs_repeat;
CREATE TABLE fs_repeat (v Array(FixedString(4))) ENGINE = Memory;
INSERT INTO fs_repeat SELECT [CAST('z', 'FixedString(4)'), CAST('a', 'FixedString(4)'), CAST('a', 'FixedString(4)')];
SELECT indexOf(v, unhex('6100')), 2 FROM fs_repeat;
SELECT countEqual(v, unhex('6100')), 2 FROM fs_repeat;

-- indexOfAssumeSorted over an array sorted by its stored bytes.
DROP TABLE IF EXISTS fs_sorted;
CREATE TABLE fs_sorted (v Array(FixedString(4))) ENGINE = Memory;
INSERT INTO fs_sorted SELECT [CAST('aa', 'FixedString(4)'), CAST('ab', 'FixedString(4)'), CAST('b', 'FixedString(4)')];
SELECT indexOfAssumeSorted(v, unhex('6161')), indexOf(v, unhex('6161')) FROM fs_sorted;
SELECT indexOfAssumeSorted(v, unhex('6162')), indexOf(v, unhex('6162')) FROM fs_sorted;
SELECT indexOfAssumeSorted(v, unhex('62')), indexOf(v, unhex('62')) FROM fs_sorted;

-- A needle read from a column. The `a` and `b` rows arrive in one block and carry their own needle
-- each, so a comparison that reads the block's first needle for every row answers `b` wrongly; the
-- `c` row is the one whose needle does not match. `max_block_size` keeps the two rows together.
DROP TABLE IF EXISTS fs_needle_col;
CREATE TABLE fs_needle_col (v Array(FixedString(4)), s String, f FixedString(2)) ENGINE = Memory;
INSERT INTO fs_needle_col
SELECT [CAST(c, 'FixedString(4)')], concat(c, unhex('00')), toFixedString(c, 2)
FROM (SELECT arrayJoin(['a', 'b']) AS c);
INSERT INTO fs_needle_col SELECT [CAST('c', 'FixedString(4)')], unhex('6100'), toFixedString('a', 2);
SELECT has(v, s), arrayExists(x -> x = s, v) FROM fs_needle_col ORDER BY v[1] SETTINGS max_block_size = 1000;
SELECT has(v, f), arrayExists(x -> x = f, v) FROM fs_needle_col ORDER BY v[1] SETTINGS max_block_size = 1000;

-- Elements that are all zero bytes, or carry a zero byte in the middle.
DROP TABLE IF EXISTS fs_zero;
CREATE TABLE fs_zero (v Array(FixedString(4))) ENGINE = Memory;
INSERT INTO fs_zero SELECT [CAST('', 'FixedString(4)')];
SELECT has(v, unhex('00')), arrayExists(x -> x = unhex('00'), v) FROM fs_zero;
SELECT has(v, ''), arrayExists(x -> x = '', v) FROM fs_zero;

DROP TABLE IF EXISTS fs_interior;
CREATE TABLE fs_interior (v Array(FixedString(4))) ENGINE = Memory;
INSERT INTO fs_interior SELECT [CAST(unhex('61006200'), 'FixedString(4)')];
SELECT has(v, unhex('61006200')), arrayExists(x -> x = unhex('61006200'), v) FROM fs_interior;
SELECT has(v, unhex('610062')), arrayExists(x -> x = unhex('610062'), v) FROM fs_interior;
SELECT has(v, unhex('6100620000')), arrayExists(x -> x = unhex('6100620000'), v) FROM fs_interior;

-- Widths other than 4.
DROP TABLE IF EXISTS fs3;
CREATE TABLE fs3 (v Array(FixedString(3))) ENGINE = Memory;
INSERT INTO fs3 SELECT [CAST('foo', 'FixedString(3)')];
SELECT has(v, 'foo'), arrayExists(x -> x = 'foo', v) FROM fs3;
SELECT has(v, toFixedString('foo', 5)), arrayExists(x -> x = toFixedString('foo', 5), v) FROM fs3;
SELECT has(v, unhex('666f6f00')), arrayExists(x -> x = unhex('666f6f00'), v) FROM fs3;

-- LowCardinality element, materialized needle. A constant needle is resolved to a dictionary index
-- in LowCardinalityExecutionHelpers.h instead, which this comparison does not reach.
DROP TABLE IF EXISTS fs_lc;
CREATE TABLE fs_lc (v Array(LowCardinality(FixedString(4)))) ENGINE = Memory;
INSERT INTO fs_lc SELECT [CAST('a', 'FixedString(4)')];
SELECT has(v, materialize(unhex('6100'))), arrayExists(x -> x = materialize(unhex('6100')), v) FROM fs_lc;

-- Nullable element.
DROP TABLE IF EXISTS fs_null;
CREATE TABLE fs_null (v Array(Nullable(FixedString(4)))) ENGINE = Memory;
INSERT INTO fs_null SELECT [NULL, CAST('a', 'FixedString(4)')];
SELECT has(v, unhex('6100')), arrayExists(x -> x = unhex('6100'), v) FROM fs_null;
SELECT indexOf(v, unhex('6100')), 2 FROM fs_null;

-- A NULL needle matches only a NULL element, never the element that is all zero bytes.
DROP TABLE IF EXISTS fs_null_needle;
CREATE TABLE fs_null_needle (v Array(FixedString(4)), n Nullable(String)) ENGINE = Memory;
INSERT INTO fs_null_needle SELECT [CAST('', 'FixedString(4)')], NULL;
SELECT has(v, n), arrayExists(x -> x = n, v) FROM fs_null_needle;
SELECT indexOf(v, n), 0 FROM fs_null_needle;
SELECT countEqual(v, n), 0 FROM fs_null_needle;

DROP TABLE IF EXISTS fs_null_both;
CREATE TABLE fs_null_both (v Array(Nullable(FixedString(4))), n Nullable(String)) ENGINE = Memory;
INSERT INTO fs_null_both SELECT [CAST('', 'FixedString(4)')], NULL;
INSERT INTO fs_null_both SELECT [NULL], NULL;
SELECT has(v, n), 0 FROM fs_null_both WHERE isNotNull(v[1]);
SELECT has(v, n), 1 FROM fs_null_both WHERE isNull(v[1]);

-- Map keys and values reach the same comparison. Pinned: with the setting on, each call is rewritten
-- to `has` over `m.keys` or `m.values`, and the Map adapter is not the function under test any more.
DROP TABLE IF EXISTS fs_map_key;
CREATE TABLE fs_map_key (m Map(FixedString(4), UInt8)) ENGINE = Memory;
INSERT INTO fs_map_key SELECT map(CAST('a', 'FixedString(4)'), 1);
SELECT mapContainsKey(m, unhex('6100')), arrayExists(x -> x = unhex('6100'), mapKeys(m)) FROM fs_map_key
SETTINGS optimize_functions_to_subcolumns = 0;
SELECT has(m, unhex('6100')), arrayExists(x -> x = unhex('6100'), mapKeys(m)) FROM fs_map_key
SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS fs_map_value;
CREATE TABLE fs_map_value (m Map(UInt8, FixedString(4))) ENGINE = Memory;
INSERT INTO fs_map_value SELECT map(1, CAST('a', 'FixedString(4)'));
SELECT mapContainsValue(m, unhex('6100')), arrayExists(x -> x = unhex('6100'), mapValues(m)) FROM fs_map_value
SETTINGS optimize_functions_to_subcolumns = 0;

-- A skip index must select the same rows the query returns without it.
DROP TABLE IF EXISTS fs_index;
CREATE TABLE fs_index (id UInt8, v Array(FixedString(4)), INDEX idx v TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO fs_index SELECT 1, [CAST('a', 'FixedString(4)')];
INSERT INTO fs_index SELECT 2, [CAST('b', 'FixedString(4)')];
INSERT INTO fs_index SELECT 3, [CAST('c', 'FixedString(4)')];
SELECT count() FROM fs_index WHERE has(v, materialize(unhex('6100'))) SETTINGS use_skip_indexes = 1;
SELECT count() FROM fs_index WHERE has(v, materialize(unhex('6100'))) SETTINGS use_skip_indexes = 0;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM fs_index WHERE has(v, unhex('6100')))
WHERE explain ILIKE '%Granules: 1/3%';

-- The same for the ngram and sparse grams indexes, with a needle longer than the element by a zero byte.
DROP TABLE IF EXISTS fs_token_index;
CREATE TABLE fs_token_index
(
    id UInt8,
    v_ngram Array(FixedString(4)),
    v_sparse Array(FixedString(4)),
    m_keys Map(FixedString(4), UInt8),
    m_values Map(UInt8, FixedString(4)),
    INDEX i_ngram v_ngram TYPE ngrambf_v1(4, 512, 3, 0) GRANULARITY 1,
    INDEX i_sparse v_sparse TYPE sparse_grams(3, 100, 512, 3, 0) GRANULARITY 1,
    INDEX i_keys mapKeys(m_keys) TYPE ngrambf_v1(4, 512, 3, 0) GRANULARITY 1,
    INDEX i_values mapValues(m_values) TYPE ngrambf_v1(4, 512, 3, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO fs_token_index SELECT 1, [CAST('abcd', 'FixedString(4)')], [CAST('abcd', 'FixedString(4)')],
    map(CAST('abcd', 'FixedString(4)'), 1), map(1, CAST('abcd', 'FixedString(4)'));
INSERT INTO fs_token_index SELECT 2, [CAST('wxyz', 'FixedString(4)')], [CAST('wxyz', 'FixedString(4)')],
    map(CAST('wxyz', 'FixedString(4)'), 1), map(1, CAST('wxyz', 'FixedString(4)'));
SELECT count() FROM fs_token_index WHERE has(v_ngram, unhex('6162636400')) SETTINGS use_skip_indexes = 0;
SELECT count() FROM fs_token_index WHERE has(v_ngram, unhex('6162636400')) SETTINGS force_data_skipping_indices = 'i_ngram';
SELECT count() FROM fs_token_index WHERE has(v_sparse, unhex('6162636400')) SETTINGS force_data_skipping_indices = 'i_sparse';
SELECT count() FROM fs_token_index WHERE mapContainsKey(m_keys, unhex('6162636400'))
SETTINGS force_data_skipping_indices = 'i_keys', optimize_functions_to_subcolumns = 0;
SELECT count() FROM fs_token_index WHERE has(m_keys, unhex('6162636400'))
SETTINGS force_data_skipping_indices = 'i_keys', optimize_functions_to_subcolumns = 0;
SELECT count() FROM fs_token_index WHERE mapContainsValue(m_values, unhex('6162636400'))
SETTINGS force_data_skipping_indices = 'i_values', optimize_functions_to_subcolumns = 0;

-- An empty or all-zero needle matches the empty element.
INSERT INTO fs_token_index SELECT 3, [CAST('', 'FixedString(4)')], [CAST('', 'FixedString(4)')],
    map(CAST('', 'FixedString(4)'), 1), map(1, CAST('', 'FixedString(4)'));
SELECT count() FROM fs_token_index WHERE has(v_ngram, '') SETTINGS force_data_skipping_indices = 'i_ngram';
SELECT count() FROM fs_token_index WHERE has(v_sparse, unhex('0000')) SETTINGS force_data_skipping_indices = 'i_sparse';
SELECT count() FROM fs_token_index WHERE mapContainsKey(m_keys, '')
SETTINGS force_data_skipping_indices = 'i_keys', optimize_functions_to_subcolumns = 0;
SELECT count() FROM fs_token_index WHERE mapContainsValue(m_values, unhex('00'))
SETTINGS force_data_skipping_indices = 'i_values', optimize_functions_to_subcolumns = 0;

-- An element ending in an incomplete UTF-8 sequence: the tokenizer joins it with the first zero byte of the padding.
DROP TABLE IF EXISTS fs_token_utf8;
CREATE TABLE fs_token_utf8
(
    id UInt8,
    v_ngram Array(FixedString(4)),
    v_sparse Array(FixedString(4)),
    m_keys Map(FixedString(4), UInt8),
    m_values Map(UInt8, FixedString(4)),
    INDEX i_ngram v_ngram TYPE ngrambf_v1(1, 512, 3, 0) GRANULARITY 1,
    INDEX i_sparse v_sparse TYPE sparse_grams(3, 100, 512, 3, 0) GRANULARITY 1,
    INDEX i_keys mapKeys(m_keys) TYPE ngrambf_v1(1, 512, 3, 0) GRANULARITY 1,
    INDEX i_values mapValues(m_values) TYPE ngrambf_v1(1, 512, 3, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO fs_token_utf8 SELECT 1, [CAST(unhex('6162C2'), 'FixedString(4)')], [CAST(unhex('6162C2'), 'FixedString(4)')],
    map(CAST(unhex('6162C2'), 'FixedString(4)'), 1), map(1, CAST(unhex('6162C2'), 'FixedString(4)'));
INSERT INTO fs_token_utf8 SELECT 2, [CAST('wxyz', 'FixedString(4)')], [CAST('wxyz', 'FixedString(4)')],
    map(CAST('wxyz', 'FixedString(4)'), 1), map(1, CAST('wxyz', 'FixedString(4)'));
SELECT count() FROM fs_token_utf8 WHERE has(v_ngram, CAST(unhex('6162C200'), 'FixedString(4)')) SETTINGS use_skip_indexes = 0;
SELECT count() FROM fs_token_utf8 WHERE has(v_ngram, CAST(unhex('6162C200'), 'FixedString(4)'))
SETTINGS force_data_skipping_indices = 'i_ngram';
SELECT count() FROM fs_token_utf8 WHERE has(v_ngram, unhex('6162C2')) SETTINGS force_data_skipping_indices = 'i_ngram';
SELECT count() FROM fs_token_utf8 WHERE has(v_sparse, unhex('6162C200')) SETTINGS force_data_skipping_indices = 'i_sparse';
SELECT count() FROM fs_token_utf8 WHERE mapContainsKey(m_keys, unhex('6162C2'))
SETTINGS force_data_skipping_indices = 'i_keys', optimize_functions_to_subcolumns = 0;
SELECT count() FROM fs_token_utf8 WHERE mapContainsValue(m_values, CAST(unhex('6162C200'), 'FixedString(4)'))
SETTINGS force_data_skipping_indices = 'i_values', optimize_functions_to_subcolumns = 0;
-- A complete sequence is a different element, and the index still prunes the granule without a match.
SELECT count() FROM fs_token_utf8 WHERE has(v_ngram, unhex('6162C2A9')) SETTINGS force_data_skipping_indices = 'i_ngram';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM fs_token_utf8 WHERE has(v_ngram, unhex('6162C2')))
WHERE explain ILIKE '%Granules: 1/2%';

DROP TABLE IF EXISTS fs;
DROP TABLE IF EXISTS fs_repeat;
DROP TABLE IF EXISTS fs_sorted;
DROP TABLE IF EXISTS fs_needle_col;
DROP TABLE IF EXISTS fs_zero;
DROP TABLE IF EXISTS fs_interior;
DROP TABLE IF EXISTS fs3;
DROP TABLE IF EXISTS fs_lc;
DROP TABLE IF EXISTS fs_null;
DROP TABLE IF EXISTS fs_null_needle;
DROP TABLE IF EXISTS fs_null_both;
DROP TABLE IF EXISTS fs_map_key;
DROP TABLE IF EXISTS fs_map_value;
DROP TABLE IF EXISTS fs_index;
DROP TABLE IF EXISTS fs_token_index;
DROP TABLE IF EXISTS fs_token_utf8;
