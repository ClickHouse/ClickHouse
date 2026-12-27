-- Verify `bloom_filter` skip index pruning for `startsWith`, `endsWith`, and `hasSubstr` on `Array(T)` columns.

DROP TABLE IF EXISTS t_bf_arr_affix;

CREATE TABLE t_bf_arr_affix
(
    id UInt64,
    nums Array(Int64),
    tags Array(String),
    s String,
    f Array(Float64),
    INDEX idx_nums nums TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_tags tags TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_s s TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_f f TYPE bloom_filter(0.001) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_bf_arr_affix VALUES
    (1, [1, 2, 3], ['a', 'b', 'c'], 'abc', [-0.0, 1.5]),
    (2, [3, 2, 1], ['c', 'b', 'a'], 'cba', [2.5, 3.5]),
    (3, [1, 9, 2], ['a', 'x', 'b'], 'axb', [4.5, 5.5]),
    (4, [10, 20, 30], ['p', 'q', 'r'], 'pqr', [6.5, 7.5]),
    (5, [1, 10, 20], ['a', 'p', 'q'], 'apq', [8.5, 9.5]),
    (6, [], [], '', []),
    (7, [1], ['a'], 'a', [10.5]);

SELECT '-- Pruning and exact results on Array(Int64) and Array(String)';
SELECT id FROM t_bf_arr_affix WHERE startsWith(nums, [1, 2]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_nums';
SELECT id FROM t_bf_arr_affix WHERE endsWith(nums, [2, 3]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_nums';
SELECT id FROM t_bf_arr_affix WHERE hasSubstr(nums, [2, 3]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_nums';
SELECT id FROM t_bf_arr_affix WHERE starts_with(tags, ['a', 'b']) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_tags';
SELECT id FROM t_bf_arr_affix WHERE ends_with(tags, [toFixedString('b', 4), toFixedString('c', 4)]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_tags';
SELECT id FROM t_bf_arr_affix WHERE hasSubstr(tags, ['b', 'c']) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_tags';

SELECT '-- Granules pruned via EXPLAIN indexes = 1';
-- Parallel replicas wrap the plan differently, which changes the `EXPLAIN` output.
SET enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_bf_arr_affix WHERE startsWith(nums, [1, 2])) WHERE explain LIKE '%Name: idx_nums%' OR explain LIKE '%Granules: %/%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_bf_arr_affix WHERE endsWith(nums, [2, 3])) WHERE explain LIKE '%Name: idx_nums%' OR explain LIKE '%Granules: %/%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_bf_arr_affix WHERE hasSubstr(nums, [2, 3])) WHERE explain LIKE '%Name: idx_nums%' OR explain LIKE '%Granules: %/%';

SELECT '-- Negation and empty constant array must not falsely prune';
SELECT count() FROM t_bf_arr_affix WHERE NOT startsWith(nums, [1, 2]);
SELECT count() FROM t_bf_arr_affix WHERE NOT endsWith(nums, [2, 3]);
SELECT count() FROM t_bf_arr_affix WHERE NOT hasSubstr(nums, [2, 3]);
SELECT count() FROM t_bf_arr_affix WHERE startsWith(nums, []) SETTINGS force_data_skipping_indices = 'idx_nums';
SELECT count() FROM t_bf_arr_affix WHERE endsWith(nums, []) SETTINGS force_data_skipping_indices = 'idx_nums';
SELECT count() FROM t_bf_arr_affix WHERE hasSubstr(nums, []) SETTINGS force_data_skipping_indices = 'idx_nums';

SELECT '-- Reversed constant LHS, non-constant RHS, and String columns must not use bloom_filter';
SELECT groupArray(id) FROM (SELECT id FROM t_bf_arr_affix WHERE startsWith([1, 2], nums) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_bf_arr_affix WHERE endsWith([2, 1], nums) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_bf_arr_affix WHERE hasSubstr([1, 2], nums) ORDER BY id);
SELECT id FROM t_bf_arr_affix WHERE startsWith([1, 2], nums) SETTINGS force_data_skipping_indices = 'idx_nums'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE endsWith([2, 1], nums) SETTINGS force_data_skipping_indices = 'idx_nums'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE hasSubstr([1, 2], nums) SETTINGS force_data_skipping_indices = 'idx_nums'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE startsWith(nums, [1, toInt64(id)]) SETTINGS force_data_skipping_indices = 'idx_nums'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE startsWith(s, 'ab') SETTINGS force_data_skipping_indices = 'idx_s'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE endsWith(s, 'bc') SETTINGS force_data_skipping_indices = 'idx_s'; -- { serverError INDEX_NOT_USED }

SELECT '-- Signed floating-point zero declines index; non-zero floats prune';
SELECT id FROM t_bf_arr_affix WHERE startsWith(f, [0.0, 1.5]) ORDER BY id;
SELECT id FROM t_bf_arr_affix WHERE hasSubstr(f, [0.0, 1.5]) ORDER BY id;
SELECT id FROM t_bf_arr_affix WHERE startsWith(f, [0.0]) SETTINGS force_data_skipping_indices = 'idx_f'; -- { serverError INDEX_NOT_USED }
SELECT id FROM t_bf_arr_affix WHERE startsWith(f, [2.5, 3.5]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_f';
SELECT id FROM t_bf_arr_affix WHERE endsWith(f, [2.5, 3.5]) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_f';

DROP TABLE t_bf_arr_affix;

SELECT '-- A date or time needle of a different type than the elements declines the index';
CREATE TABLE t_bf_arr_dates
(
    a Array(DateTime('UTC')),
    INDEX idx_a a TYPE bloom_filter(0.001) GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bf_arr_dates SELECT [toDateTime('2024-01-01 21:00:00', 'UTC')];
SELECT count() FROM t_bf_arr_dates WHERE startsWith(a, [toDate32('2024-01-02')]) SETTINGS session_timezone = 'Europe/Moscow';
SELECT count() FROM t_bf_arr_dates WHERE endsWith(a, [toDate32('2024-01-02')]) SETTINGS session_timezone = 'Europe/Moscow';
SELECT count() FROM t_bf_arr_dates WHERE hasSubstr(a, [toDate32('2024-01-02')]) SETTINGS session_timezone = 'Europe/Moscow';
SELECT count() FROM t_bf_arr_dates WHERE startsWith(a, [toDateTime('2024-01-01 21:00:00', 'UTC')]) SETTINGS force_data_skipping_indices = 'idx_a';
DROP TABLE t_bf_arr_dates;

SELECT '-- A needle that the element type cannot hold directly declines the index instead of throwing';
CREATE TABLE t_bf_arr_mixed
(
    e Array(Enum8('one' = 1)),
    u Array(UInt32),
    INDEX idx_e e TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_u u TYPE bloom_filter(0.001) GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bf_arr_mixed VALUES (['one'], [1]);
SELECT count() FROM t_bf_arr_mixed WHERE startsWith(e, [1.]) SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_bf_arr_mixed WHERE endsWith(e, [2]) SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_bf_arr_mixed WHERE hasSubstr(u, [toIPv4('0.0.0.1')]) SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_bf_arr_mixed WHERE startsWith(e, ['one']) SETTINGS force_data_skipping_indices = 'idx_e';
DROP TABLE t_bf_arr_mixed;
