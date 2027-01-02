-- A merge that applies column TTLs can use the vertical algorithm and must give the part of a horizontal merge.
-- The merges that would leave a `MATERIALIZED` column computed from a reset column stale stay horizontal.

DROP TABLE IF EXISTS t_column_ttl_vertical;
DROP TABLE IF EXISTS t_column_ttl_horizontal;

CREATE TABLE t_column_ttl_vertical
(
    k UInt64,
    d DateTime,
    de DateTime,
    keep_until DateTime,
    s String TTL d + INTERVAL 1 DAY,
    lc LowCardinality(String) TTL d + INTERVAL 1 DAY,
    n Nullable(UInt32) TTL d + INTERVAL 1 DAY,
    i Int32 DEFAULT 7 TTL d + INTERVAL 1 DAY,
    e String TTL de + INTERVAL 1 DAY,
    v1 UInt64,
    v2 String,
    v3 Float64,
    v4 Array(UInt32),
    INDEX idx_s s TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
TTL keep_until
-- No background merge: only OPTIMIZE merges the parts.
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

-- The rows of each part fall into all four combinations of a due column TTL and a due rows TTL,
-- and `e` is past its TTL in every row.
INSERT INTO t_column_ttl_vertical (k, d, de, keep_until, s, lc, n, i, e, v1, v2, v3, v4)
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), '2000-01-01 00:00:00',
        if(number % 5 = 0, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), toString(number % 10),
        if(number % 4 = 0, NULL, number), number, 'e' || toString(number), number * 7, repeat('v', number % 9), number / 3, range(number % 4)
    FROM numbers(0, 3000) SETTINGS max_insert_threads = 1;
INSERT INTO t_column_ttl_vertical (k, d, de, keep_until, s, lc, n, i, e, v1, v2, v3, v4)
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), '2000-01-01 00:00:00',
        if(number % 5 = 0, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), toString(number % 10),
        if(number % 4 = 0, NULL, number), number, 'e' || toString(number), number * 7, repeat('v', number % 9), number / 3, range(number % 4)
    FROM numbers(1500, 3000) SETTINGS max_insert_threads = 1;
INSERT INTO t_column_ttl_vertical (k, d, de, keep_until, s, lc, n, i, e, v1, v2, v3, v4)
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), '2000-01-01 00:00:00',
        if(number % 5 = 0, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), toString(number % 10),
        if(number % 4 = 0, NULL, number), number, 'e' || toString(number), number * 7, repeat('v', number % 9), number / 3, range(number % 4)
    FROM numbers(6000, 2000) SETTINGS max_insert_threads = 1;

CREATE TABLE t_column_ttl_horizontal AS t_column_ttl_vertical;
ALTER TABLE t_column_ttl_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_column_ttl_horizontal ATTACH PARTITION tuple() FROM t_column_ttl_vertical;

OPTIMIZE TABLE t_column_ttl_vertical FINAL;
OPTIMIZE TABLE t_column_ttl_horizontal FINAL;

SELECT count(), countIf(s = ''), countIf(lc = ''), countIf(n IS NULL), countIf(i = 7), countIf(e = ''), sum(v1), sum(length(v4))
FROM t_column_ttl_vertical;

SELECT 'rows only in vertical', count() FROM (SELECT * FROM t_column_ttl_vertical EXCEPT SELECT * FROM t_column_ttl_horizontal);
SELECT 'rows only in horizontal', count() FROM (SELECT * FROM t_column_ttl_horizontal EXCEPT SELECT * FROM t_column_ttl_vertical);

SELECT table, groupArray(column) FROM
(
    SELECT table, column FROM system.parts_columns
    WHERE database = currentDatabase() AND table IN ('t_column_ttl_vertical', 't_column_ttl_horizontal') AND active
    ORDER BY table, column
)
GROUP BY table ORDER BY table;

-- The skip index on a TTL column describes the reset values.
SELECT count() FROM t_column_ttl_vertical WHERE s = '7' SETTINGS force_data_skipping_indices = 'idx_s';
SELECT count() FROM t_column_ttl_vertical WHERE s = '8' SETTINGS force_data_skipping_indices = 'idx_s';
SELECT count() FROM t_column_ttl_horizontal WHERE s = '8' SETTINGS force_data_skipping_indices = 'idx_s';
SELECT count() FROM t_column_ttl_vertical WHERE s = '' SETTINGS force_data_skipping_indices = 'idx_s', optimize_trivial_count_query = 0;
SELECT count() FROM t_column_ttl_horizontal WHERE s = '' SETTINGS force_data_skipping_indices = 'idx_s', optimize_trivial_count_query = 0;
SELECT table, secondary_indices_compressed_bytes > 0 FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_column_ttl_vertical', 't_column_ttl_horizontal') AND active
ORDER BY table;

-- A merging mode that drops rows itself: the newest version of each key is kept, then the column TTL applies.
DROP TABLE IF EXISTS t_column_ttl_replacing_vertical;
DROP TABLE IF EXISTS t_column_ttl_replacing_horizontal;

CREATE TABLE t_column_ttl_replacing_vertical
(
    k UInt64,
    ver UInt64,
    d DateTime,
    s String TTL d + INTERVAL 1 DAY,
    v1 UInt64,
    v2 String
)
ENGINE = ReplacingMergeTree(ver) ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_column_ttl_replacing_vertical
    SELECT number, 1, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), 'a' || toString(number), number, 'x'
    FROM numbers(2000) SETTINGS max_insert_threads = 1;
INSERT INTO t_column_ttl_replacing_vertical
    SELECT number, 2, if(number % 3, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), 'b' || toString(number), number * 2, 'y'
    FROM numbers(1000, 2000) SETTINGS max_insert_threads = 1;

CREATE TABLE t_column_ttl_replacing_horizontal AS t_column_ttl_replacing_vertical;
ALTER TABLE t_column_ttl_replacing_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_column_ttl_replacing_horizontal ATTACH PARTITION tuple() FROM t_column_ttl_replacing_vertical;

OPTIMIZE TABLE t_column_ttl_replacing_vertical FINAL;
OPTIMIZE TABLE t_column_ttl_replacing_horizontal FINAL;

SELECT count(), countIf(s = ''), countIf(ver = 2), sum(v1) FROM t_column_ttl_replacing_vertical;
SELECT 'replacing rows only in vertical', count() FROM (SELECT * FROM t_column_ttl_replacing_vertical EXCEPT SELECT * FROM t_column_ttl_replacing_horizontal);
SELECT 'replacing rows only in horizontal', count() FROM (SELECT * FROM t_column_ttl_replacing_horizontal EXCEPT SELECT * FROM t_column_ttl_replacing_vertical);

-- A `MATERIALIZED` column that the TTL step recomputes from a column it resets keeps the merge horizontal:
-- (i) `m` reads `a`, which no part stores, next to a column TTL; (ii) `m2` reads `x`, which has a due column TTL.
DROP TABLE IF EXISTS t_ttl_missing_dependency_column_ttl;
DROP TABLE IF EXISTS t_ttl_missing_dependency_column_ttl_horizontal;
DROP TABLE IF EXISTS t_ttl_dependency_on_ttl_column;
DROP TABLE IF EXISTS t_ttl_dependency_on_ttl_column_horizontal;
DROP TABLE IF EXISTS t_column_ttl_setting_off;
DROP TABLE IF EXISTS t_column_ttl_setting_on;
DROP TABLE IF EXISTS t_ttl_default_expression;
DROP TABLE IF EXISTS t_ttl_default_expression_horizontal;
DROP TABLE IF EXISTS t_ttl_nested_array;
DROP TABLE IF EXISTS t_ttl_nested_array_horizontal;

CREATE TABLE t_ttl_missing_dependency_column_ttl
(
    k UInt64,
    d DateTime,
    s String TTL d + INTERVAL 1 DAY,
    m String,
    v UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

CREATE TABLE t_ttl_dependency_on_ttl_column
(
    k UInt64,
    d DateTime,
    x UInt64 TTL d + INTERVAL 1 DAY,
    m2 UInt64 MATERIALIZED x * 2,
    v UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_ttl_missing_dependency_column_ttl
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), 'old', number FROM numbers(1000)
    SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_missing_dependency_column_ttl
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), 'old', number FROM numbers(1000, 1000)
    SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_dependency_on_ttl_column (k, d, x, v)
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), number + 1, number FROM numbers(1000)
    SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_dependency_on_ttl_column (k, d, x, v)
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), number + 1, number FROM numbers(1000, 1000)
    SETTINGS max_insert_threads = 1;

ALTER TABLE t_ttl_missing_dependency_column_ttl ADD COLUMN a UInt64;
ALTER TABLE t_ttl_missing_dependency_column_ttl MODIFY COLUMN m String MATERIALIZED if(a = 0, 'fresh', 'old');

CREATE TABLE t_ttl_missing_dependency_column_ttl_horizontal AS t_ttl_missing_dependency_column_ttl;
ALTER TABLE t_ttl_missing_dependency_column_ttl_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_missing_dependency_column_ttl_horizontal ATTACH PARTITION tuple() FROM t_ttl_missing_dependency_column_ttl;
CREATE TABLE t_ttl_dependency_on_ttl_column_horizontal AS t_ttl_dependency_on_ttl_column;
ALTER TABLE t_ttl_dependency_on_ttl_column_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_dependency_on_ttl_column_horizontal ATTACH PARTITION tuple() FROM t_ttl_dependency_on_ttl_column;

OPTIMIZE TABLE t_ttl_missing_dependency_column_ttl FINAL;
OPTIMIZE TABLE t_ttl_missing_dependency_column_ttl_horizontal FINAL;
OPTIMIZE TABLE t_ttl_dependency_on_ttl_column FINAL;
OPTIMIZE TABLE t_ttl_dependency_on_ttl_column_horizontal FINAL;

SELECT '(i)', count(), countIf(s = ''), groupUniqArray(m), sum(v) FROM t_ttl_missing_dependency_column_ttl;
SELECT '(i) differing rows', count() FROM
(
    (SELECT k, d, s, m, v, a FROM t_ttl_missing_dependency_column_ttl EXCEPT SELECT k, d, s, m, v, a FROM t_ttl_missing_dependency_column_ttl_horizontal)
    UNION ALL
    (SELECT k, d, s, m, v, a FROM t_ttl_missing_dependency_column_ttl_horizontal EXCEPT SELECT k, d, s, m, v, a FROM t_ttl_missing_dependency_column_ttl)
);
SELECT '(ii)', count(), countIf(x = 0), countIf(m2 = x * 2), sum(v) FROM t_ttl_dependency_on_ttl_column;
SELECT '(ii) differing rows', count() FROM
(
    (SELECT k, d, x, m2, v FROM t_ttl_dependency_on_ttl_column EXCEPT SELECT k, d, x, m2, v FROM t_ttl_dependency_on_ttl_column_horizontal)
    UNION ALL
    (SELECT k, d, x, m2, v FROM t_ttl_dependency_on_ttl_column_horizontal EXCEPT SELECT k, d, x, m2, v FROM t_ttl_dependency_on_ttl_column)
);

-- (iii) a column TTL with `vertical_merge_optimize_ttl_delete = 0` stays horizontal and gives the rows of the same
-- table with the setting on, which merges vertically. Also horizontal: (iv) a column TTL on a column whose default
-- reads another column; (v) a column TTL on an array of a `Nested` structure.
CREATE TABLE t_column_ttl_setting_off
(
    k UInt64,
    d DateTime,
    s String TTL d + INTERVAL 1 DAY,
    v1 UInt64,
    v2 String
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0,
    vertical_merge_optimize_ttl_delete = 0;

INSERT INTO t_column_ttl_setting_off
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), number, 'x' FROM numbers(1000)
    SETTINGS max_insert_threads = 1;
INSERT INTO t_column_ttl_setting_off
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), number, 'x' FROM numbers(1000, 1000)
    SETTINGS max_insert_threads = 1;

CREATE TABLE t_column_ttl_setting_on AS t_column_ttl_setting_off;
ALTER TABLE t_column_ttl_setting_on MODIFY SETTING vertical_merge_optimize_ttl_delete = 1;
ALTER TABLE t_column_ttl_setting_on ATTACH PARTITION tuple() FROM t_column_ttl_setting_off;

OPTIMIZE TABLE t_column_ttl_setting_off FINAL;
OPTIMIZE TABLE t_column_ttl_setting_on FINAL;

SELECT '(iii)', count(), countIf(s = ''), sum(v1) FROM t_column_ttl_setting_off;
SELECT '(iii) differing rows', count() FROM
(
    (SELECT * FROM t_column_ttl_setting_on EXCEPT SELECT * FROM t_column_ttl_setting_off)
    UNION ALL
    (SELECT * FROM t_column_ttl_setting_off EXCEPT SELECT * FROM t_column_ttl_setting_on)
);

CREATE TABLE t_ttl_default_expression
(
    k UInt64,
    d DateTime,
    v UInt64,
    s String DEFAULT concat('def', toString(v)) TTL d + INTERVAL 1 DAY,
    w String
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

CREATE TABLE t_ttl_nested_array
(
    k UInt64,
    d DateTime,
    `n.a` Array(String) TTL d + INTERVAL 1 DAY,
    `n.b` Array(String),
    v UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_ttl_default_expression
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), number * 3, concat('x', toString(number)), 'w'
    FROM numbers(1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_default_expression
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), number * 3, concat('x', toString(number)), 'w'
    FROM numbers(1000, 1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_nested_array
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), [toString(number), 'q'], ['b1', 'b2'], number
    FROM numbers(1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_nested_array
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), [toString(number), 'q'], ['b1', 'b2'], number
    FROM numbers(1000, 1000) SETTINGS max_insert_threads = 1;

CREATE TABLE t_ttl_default_expression_horizontal AS t_ttl_default_expression;
ALTER TABLE t_ttl_default_expression_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_default_expression_horizontal ATTACH PARTITION tuple() FROM t_ttl_default_expression;
CREATE TABLE t_ttl_nested_array_horizontal AS t_ttl_nested_array;
ALTER TABLE t_ttl_nested_array_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_nested_array_horizontal ATTACH PARTITION tuple() FROM t_ttl_nested_array;

OPTIMIZE TABLE t_ttl_default_expression FINAL;
OPTIMIZE TABLE t_ttl_default_expression_horizontal FINAL;
OPTIMIZE TABLE t_ttl_nested_array FINAL;
OPTIMIZE TABLE t_ttl_nested_array_horizontal FINAL;

SELECT '(iv)', count(), countIf(s = concat('def', toString(v))), countIf(startsWith(s, 'x')) FROM t_ttl_default_expression;
SELECT '(iv) differing rows', count() FROM
(
    (SELECT k, d, v, s, w FROM t_ttl_default_expression EXCEPT SELECT k, d, v, s, w FROM t_ttl_default_expression_horizontal)
    UNION ALL
    (SELECT k, d, v, s, w FROM t_ttl_default_expression_horizontal EXCEPT SELECT k, d, v, s, w FROM t_ttl_default_expression)
);
SELECT '(v)', count(), countIf(`n.a` = ['', '']), sum(length(`n.b`)), sum(v) FROM t_ttl_nested_array;
SELECT '(v) differing rows', count() FROM
(
    (SELECT k, d, `n.a`, `n.b`, v FROM t_ttl_nested_array EXCEPT SELECT k, d, `n.a`, `n.b`, v FROM t_ttl_nested_array_horizontal)
    UNION ALL
    (SELECT k, d, `n.a`, `n.b`, v FROM t_ttl_nested_array_horizontal EXCEPT SELECT k, d, `n.a`, `n.b`, v FROM t_ttl_nested_array)
);

-- Also horizontal on a table with a column TTL: (vi) `n.a`, added after the inserts and so stored by no part, is read
-- by a projection next to its stored sibling `n.b`; (vii) `x`, added after the inserts, has a skip index.
DROP TABLE IF EXISTS t_ttl_unstored_nested_member;
DROP TABLE IF EXISTS t_ttl_unstored_nested_member_horizontal;
DROP TABLE IF EXISTS t_ttl_unstored_index_column;
DROP TABLE IF EXISTS t_ttl_unstored_index_column_horizontal;

CREATE TABLE t_ttl_unstored_nested_member
(
    k UInt64,
    d DateTime,
    s String TTL d + INTERVAL 1 DAY,
    `n.b` Array(UInt64),
    v UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

CREATE TABLE t_ttl_unstored_index_column
(
    k UInt64,
    d DateTime,
    s String TTL d + INTERVAL 1 DAY,
    v UInt64
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 128,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_ttl_unstored_nested_member
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), [1, 2], number
    FROM numbers(1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_unstored_nested_member
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), [1, 2], number
    FROM numbers(1000, 1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_unstored_index_column
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), number
    FROM numbers(1000) SETTINGS max_insert_threads = 1;
INSERT INTO t_ttl_unstored_index_column
    SELECT number, if(number % 2, '2000-01-01 00:00:00', '2100-01-01 00:00:00'), toString(number), number
    FROM numbers(1000, 1000) SETTINGS max_insert_threads = 1;

ALTER TABLE t_ttl_unstored_nested_member ADD COLUMN `n.a` Array(UInt64);
ALTER TABLE t_ttl_unstored_nested_member ADD PROJECTION p (SELECT k, length(`n.a`) AS len ORDER BY k);
ALTER TABLE t_ttl_unstored_index_column ADD COLUMN x UInt64;
ALTER TABLE t_ttl_unstored_index_column ADD INDEX idx_x x TYPE minmax GRANULARITY 1;

CREATE TABLE t_ttl_unstored_nested_member_horizontal AS t_ttl_unstored_nested_member;
ALTER TABLE t_ttl_unstored_nested_member_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_unstored_nested_member_horizontal ATTACH PARTITION tuple() FROM t_ttl_unstored_nested_member;
CREATE TABLE t_ttl_unstored_index_column_horizontal AS t_ttl_unstored_index_column;
ALTER TABLE t_ttl_unstored_index_column_horizontal MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_ttl_unstored_index_column_horizontal ATTACH PARTITION tuple() FROM t_ttl_unstored_index_column;

OPTIMIZE TABLE t_ttl_unstored_nested_member FINAL;
OPTIMIZE TABLE t_ttl_unstored_nested_member_horizontal FINAL;
OPTIMIZE TABLE t_ttl_unstored_index_column FINAL;
OPTIMIZE TABLE t_ttl_unstored_index_column_horizontal FINAL;

SELECT '(vi)', count(), sum(length(`n.a`)) FROM t_ttl_unstored_nested_member;
SELECT '(vi) projection', count(), sum(length(`n.a`)) FROM mergeTreeProjection(currentDatabase(), t_ttl_unstored_nested_member, p);
SELECT '(vi) projection horizontal', count(), sum(length(`n.a`))
FROM mergeTreeProjection(currentDatabase(), t_ttl_unstored_nested_member_horizontal, p);
SELECT '(vii)', table, secondary_indices_compressed_bytes > 0 FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_ttl_unstored_index_column', 't_ttl_unstored_index_column_horizontal') AND active
ORDER BY table;

SYSTEM FLUSH LOGS part_log;
SELECT table, merge_algorithm, rows FROM system.part_log
WHERE database = currentDatabase() AND event_type = 'MergeParts'
ORDER BY table;

DROP TABLE t_column_ttl_vertical;
DROP TABLE t_column_ttl_horizontal;
DROP TABLE t_column_ttl_replacing_vertical;
DROP TABLE t_column_ttl_replacing_horizontal;
DROP TABLE t_ttl_missing_dependency_column_ttl;
DROP TABLE t_ttl_missing_dependency_column_ttl_horizontal;
DROP TABLE t_ttl_dependency_on_ttl_column;
DROP TABLE t_ttl_dependency_on_ttl_column_horizontal;
DROP TABLE t_column_ttl_setting_off;
DROP TABLE t_column_ttl_setting_on;
DROP TABLE t_ttl_default_expression;
DROP TABLE t_ttl_default_expression_horizontal;
DROP TABLE t_ttl_nested_array;
DROP TABLE t_ttl_nested_array_horizontal;
DROP TABLE t_ttl_unstored_nested_member;
DROP TABLE t_ttl_unstored_nested_member_horizontal;
DROP TABLE t_ttl_unstored_index_column;
DROP TABLE t_ttl_unstored_index_column_horizontal;
