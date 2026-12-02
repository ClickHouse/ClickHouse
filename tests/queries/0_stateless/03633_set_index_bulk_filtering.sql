-- Tags: no-parallel-replicas
-- Random settings limits: compile_expressions=(0, 0)
DROP TABLE IF EXISTS tbulk;
CREATE TABLE tbulk (
    g UInt64, s Int32, k Int64, x UInt64,
    INDEX gset g TYPE set (0) GRANULARITY 100
)
engine=MergeTree
order by (x, k, s)
as select number%3, 1, 4, number%10 from numbers(1e6);

select count(x) from tbulk where g = 1 and k = 1 settings secondary_indices_enable_bulk_filtering=0;
select count(x) from tbulk where g = 1 and k = 1 settings secondary_indices_enable_bulk_filtering=1;

-- With `use_skip_indexes_for_disjunctions`, the set index is evaluated in bulk too, with the same result as per granule.
DROP TABLE IF EXISTS tbulk_or;
CREATE TABLE tbulk_or (k UInt64, a UInt32, b UInt64, c UInt64, s String,
    INDEX ia a TYPE set(0) GRANULARITY 1, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
-- Every granule holds `a = 0` and `a = 99`, so the set's min/max pre-check prunes nothing.
INSERT INTO tbulk_or SETTINGS max_insert_threads = 1 SELECT number, multiIf(number % 8 = 0, 0, number % 8 = 1, 99, intHash32(number) % 100), intHash64(number) % 100, intHash64(number + 1) % 100, toString(number) FROM numbers(8000);
SELECT sum(marks) FROM system.parts WHERE database = currentDatabase() AND table = 'tbulk_or' AND active;

SET use_query_condition_cache = 0, max_threads = 1, use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_for_disjunctions_max_rpn_elements = 128, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

-- The `OR` holds no index leaf.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_q1_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_q1_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_q1_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_q1_dr1_b1';

-- An `OR` across two other indexes, the set leaf is a conjunct.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_q2_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_q2_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_q2_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_q2_dr1_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes_for_disjunctions = 0, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_q2nodisj';

-- The set leaves are inside the `OR`.
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_q3_dr0_b0';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_q3_dr0_b1';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_q3_dr1_b0';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_q3_dr1_b1';

-- A non-zero seek gap.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_q2s_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_q2s_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_q2s_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_q2s_dr1_b1';

-- One value per granule, so the set's min/max pre-check prunes granules and records partial results.
DROP TABLE IF EXISTS tbulk_or_c;
CREATE TABLE tbulk_or_c (k UInt64, a UInt32, s LowCardinality(Nullable(String)), sn Nullable(String), an Nullable(UInt32), b UInt64, c UInt64,
    INDEX ia a TYPE set(0) GRANULARITY 1, INDEX is s TYPE set(0) GRANULARITY 1, INDEX isn sn TYPE set(0) GRANULARITY 1, INDEX ian an TYPE set(0) GRANULARITY 1, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO tbulk_or_c SETTINGS max_insert_threads = 1 SELECT number, intDiv(number, 8) % 10, if(number % 64 = 3, NULL, toString(intDiv(number, 8) % 10)), if(number % 64 = 3, NULL, toString(intDiv(number, 8) % 10)), if(number % 64 = 3, NULL, intDiv(number, 8) % 10), intHash64(number) % 100, intHash64(number + 1) % 100 FROM numbers(8000);
SELECT sum(marks) FROM system.parts WHERE database = currentDatabase() AND table = 'tbulk_or_c' AND active;

-- Only the pre-check prunes `s`.
SELECT count() FROM tbulk_or_c WHERE s IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE s IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c1_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE s IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c1_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE s IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c1_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE s IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c1_dr1_b1';

-- The set's partial results decide the `OR`.
SELECT count() FROM tbulk_or_c WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 5 AND c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 5 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c2_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 5 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c2_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 5 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c2_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 5 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c2_dr1_b1';

-- The pre-check keeps the granules with `a = 0` away from `intDiv`.
SELECT count() FROM tbulk_or_c WHERE a > 0 AND intDiv(1, a) = 1 AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE a > 0 AND intDiv(1, a) = 1 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c3_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE a > 0 AND intDiv(1, a) = 1 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c3_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE a > 0 AND intDiv(1, a) = 1 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c3_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE a > 0 AND intDiv(1, a) = 1 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c3_dr1_b1';

-- `isNull` keeps the granules holding a NULL.
SELECT count() FROM tbulk_or_c WHERE (s IN ('1', '2', '3') OR isNull(s)) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE (s IN ('1', '2', '3') OR isNull(s)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c4_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE (s IN ('1', '2', '3') OR isNull(s)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c4_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE (s IN ('1', '2', '3') OR isNull(s)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c4_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE (s IN ('1', '2', '3') OR isNull(s)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c4_dr1_b1';

-- The same on `Nullable(String)`, still per granule, and on `Nullable(UInt32)`, in bulk.
SELECT count() FROM tbulk_or_c WHERE (sn IN ('1', '2', '3') OR isNull(sn)) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE (sn IN ('1', '2', '3') OR isNull(sn)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c5_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE (sn IN ('1', '2', '3') OR isNull(sn)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c5_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE (sn IN ('1', '2', '3') OR isNull(sn)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c5_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE (sn IN ('1', '2', '3') OR isNull(sn)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c5_dr1_b1';
SELECT count() FROM tbulk_or_c WHERE (an IN (1, 2, 3) OR isNull(an)) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE (an IN (1, 2, 3) OR isNull(an)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c6_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE (an IN (1, 2, 3) OR isNull(an)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c6_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE (an IN (1, 2, 3) OR isNull(an)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c6_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE (an IN (1, 2, 3) OR isNull(an)) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c6_dr1_b1';

-- A `String` computed from a number is still evaluated per granule.
SELECT count() FROM tbulk_or_c WHERE toString(a) IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE toString(a) IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c7_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE toString(a) IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c7_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE toString(a) IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c7_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE toString(a) IN ('1', '2', '3') AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c7_dr1_b1';

-- So is a condition with a function that has observable side effects.
SELECT count() FROM tbulk_or_c WHERE a IN (1, 2, 3) AND sleepEachRow(0) = 0 AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_c WHERE a IN (1, 2, 3) AND sleepEachRow(0) = 0 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_c8_dr0_b0';
SELECT count() FROM tbulk_or_c WHERE a IN (1, 2, 3) AND sleepEachRow(0) = 0 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_c8_dr0_b1';
SELECT count() FROM tbulk_or_c WHERE a IN (1, 2, 3) AND sleepEachRow(0) = 0 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_c8_dr1_b0';
SELECT count() FROM tbulk_or_c WHERE a IN (1, 2, 3) AND sleepEachRow(0) = 0 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_c8_dr1_b1';

-- A bounded `set(N)` index is still evaluated per granule with an `OR`. 8 rows per granule, so it never overflows.
DROP TABLE IF EXISTS tbulk_or_n;
CREATE TABLE tbulk_or_n (k UInt64, a UInt32, b UInt64, c UInt64,
    INDEX ia a TYPE set(100) GRANULARITY 1, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO tbulk_or_n SETTINGS max_insert_threads = 1 SELECT number, multiIf(number % 8 = 0, 0, number % 8 = 1, 99, intHash32(number) % 100), intHash64(number) % 100, intHash64(number + 1) % 100 FROM numbers(8000);

SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_n2_dr0_b0';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_n2_dr0_b1';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_n2_dr1_b0';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_n2_dr1_b1';

-- A `LowCardinality` index is still evaluated per granule with an `OR`. `toFixedString` throws on 'long', which only the granules dropped by the min/max check hold.
-- A compact part: a wide part's shared dictionary would reach the query itself.
DROP TABLE IF EXISTS tbulk_or_lc;
CREATE TABLE tbulk_or_lc (k UInt64, s LowCardinality(String), t Tuple(LowCardinality(String)), b UInt64,
    INDEX is (s, t) TYPE set(0) GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = '10Gi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO tbulk_or_lc SETTINGS max_insert_threads = 1 SELECT number, if(intDiv(number, 8) % 2, 'long', 'a'), tuple(if(intDiv(number, 8) % 2, 'long', 'a')), number % 5 FROM numbers(800);

SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(s, 1) = 'a' AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_l1_dr0_b0';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(s, 1) = 'a' AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_l1_dr0_b1';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(s, 1) = 'a' AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_l1_dr1_b0';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(s, 1) = 'a' AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_l1_dr1_b1';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(tupleElement(t, 1), 1) = 'a' AND (b = 1 OR b = 3) SETTINGS optimize_functions_to_subcolumns = 0, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '03633_l2_dr0_b0';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(tupleElement(t, 1), 1) = 'a' AND (b = 1 OR b = 3) SETTINGS optimize_functions_to_subcolumns = 0, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '03633_l2_dr0_b1';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(tupleElement(t, 1), 1) = 'a' AND (b = 1 OR b = 3) SETTINGS optimize_functions_to_subcolumns = 0, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '03633_l2_dr1_b0';
SELECT count() FROM tbulk_or_lc WHERE s != 'long' AND toFixedString(tupleElement(t, 1), 1) = 'a' AND (b = 1 OR b = 3) SETTINGS optimize_functions_to_subcolumns = 0, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '03633_l2_dr1_b1';

-- An index column named like the internal granule number column.
DROP TABLE IF EXISTS tbulk_or_g;
CREATE TABLE tbulk_or_g (k UInt64, _granule_num UInt32, b UInt64,
    INDEX ig _granule_num TYPE set(0) GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO tbulk_or_g SETTINGS max_insert_threads = 1 SELECT number, 1000000 + intDiv(number, 8) % 7, number % 5 FROM numbers(800);
SELECT count() FROM tbulk_or_g WHERE _granule_num = 1000003 AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM tbulk_or_g WHERE _granule_num = 1000003 AND (b = 1 OR b = 3) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1;
SELECT count() FROM tbulk_or_g WHERE _granule_num = 1000003 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;

SYSTEM FLUSH LOGS query_log;

-- Per query and path: whether bulk filtering ran, and whether it selected the same marks.
SELECT q, dr,
    maxIf(fe, bulk = 0) - maxIf(fe, bulk = 1) >= 100 AS bulk_mode,
    maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^03633_(q[0-9a-z]+)_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^03633_q[0-9a-z]+_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

SELECT q, dr, maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^03633_([cl][0-9])_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^03633_[cl][0-9]_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

SELECT q, dr,
    maxIf(fe, bulk = 0) - maxIf(fe, bulk = 1) >= 100 AS bulk_mode,
    maxIf(fe, bulk = 0) = maxIf(fe, bulk = 1) AS per_granule
FROM
(
    SELECT
        extract(log_comment, '^03633_([cl][0-9])_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^03633_[cl][0-9]_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

SELECT q, dr,
    maxIf(fe, bulk = 0) = maxIf(fe, bulk = 1) AS per_granule,
    maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^03633_(n[0-9])_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^03633_n[0-9]_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

-- The disjunction analysis still prunes while the set index is in bulk mode.
SELECT maxIf(ProfileEvents['SelectedMarks'], log_comment = '03633_q2nodisj') > maxIf(ProfileEvents['SelectedMarks'], log_comment = '03633_q2_dr0_b1')
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND log_comment IN ('03633_q2nodisj', '03633_q2_dr0_b1');

DROP TABLE tbulk_or;
DROP TABLE tbulk_or_c;
DROP TABLE tbulk_or_n;
DROP TABLE tbulk_or_lc;
DROP TABLE tbulk_or_g;
