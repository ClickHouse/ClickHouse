-- Tags: no-fasttest
-- no-fasttest: Parquet

-- The Parquet reader reorders the PREWHERE steps of a read by what they have cost and rejected in the files read so far.
-- Steps that move:
--  1. pair: red if the setting doesn't gate it, the result changes, or as many rows reach the conditions as in the planned order.
--  2. row_subgroups: red if the order is chosen per file, not per row subgroup.
--  3. written: red if a PREWHERE written in the query keeps its order, or loses it with `allow_reorder_prewhere_conditions = 0`.
--  4. same_columns: red if two conditions on one column, moved next to each other, become one step: the planned order then runs.
--  5. nullable: red if the cast of the last step's condition to a Nullable PREWHERE result keeps the step in place.
--  6. threads: red if the result changes, or no row subgroup reorders, when several streams measure and choose at once.
-- Steps that stay:
--  7. throw_last: red if a condition that can throw moves, or shares a step with a condition moved next to it.
--  8. cast: red if a condition moves whose column is cast from String, which can fail.
--  9. null: red if a condition moves whose column throws on NULL.
-- 10. intermediate: red if a step moves when a step passes a column it computed to a later step, or the result changes.
-- Runtime filters that move:
-- 11. rf: red if a join runtime filter isn't measured, or doesn't move.
-- 12. rf_safe_cast: red if a runtime filter on a column cast from UInt32 to UInt64 doesn't move.
-- Runtime filters that stay:
-- 13. rf_cast: red if a runtime filter moves whose column is cast from String.
-- 14. rf_missing: red if a runtime filter moves whose column the file doesn't store.
-- 15. variant: red if a runtime filter moves whose column is a variant read as JSON.

-- One reader reads the files in order, so the later ones see what the earlier ones measured. `threads` reads on eight.
SET max_threads = 1, max_parsing_threads = 1;
-- One row group per file, read as one row subgroup.
SET output_format_parquet_row_group_size = 32768, output_format_parquet_row_group_size_bytes = 536870912,
    input_format_parquet_max_block_size = 32768, input_format_parquet_prefer_block_bytes = 0;
-- The pages and the codec of the files are not what the test checks, and a tiny gzip page per batch takes minutes to write in a
-- sanitizer build.
SET output_format_parquet_data_page_size = 1048576, output_format_parquet_compression_method = 'zstd';
-- No row group, page or decoded column skipped before the conditions run.
SET use_query_condition_cache = 0, use_columns_cache = 0, input_format_parquet_filter_push_down = 0,
    input_format_parquet_page_filter_push_down = 0, input_format_parquet_bloom_filter_push_down = 0,
    input_format_parquet_dictionary_filter_push_down = 0;
-- The conditions go to PREWHERE, where the Parquet reader runs each as a step and may reorder them.
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1;
-- A rerun rewrites the files.
SET engine_file_truncate_on_insert = 1;

-- Six files: the weak `a < 90` passes 90% of the rows, the selective `b < 10` 1%.
INSERT INTO FUNCTION file(currentDatabase() || '_05858/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b UInt64, c UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 100, intHash32(number) % 1000, number * 7 % 1000 FROM numbers(6 * 32768);
SELECT 'pair';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 0, log_comment = '05858_off';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_pair';

-- One file of one row group, read as 32 row subgroups: the first 16 measure the planned order.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_row_subgroups/f.parquet', Parquet, 'a UInt8, b UInt64, c UInt64')
SELECT number % 100, intHash32(number) % 1000, number * 7 % 1000 FROM numbers(8 * 32768)
SETTINGS output_format_parquet_row_group_size = 262144;
SELECT 'row_subgroups';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_row_subgroups/f.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 0, input_format_parquet_max_block_size = 8192;
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_row_subgroups/f.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 1, input_format_parquet_max_block_size = 8192, log_comment = '05858_row_subgroups';

SELECT 'written';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 WHERE c != b
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_written';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 WHERE c != b
SETTINGS parquet_adaptive_prewhere_step_order = 1, allow_reorder_prewhere_conditions = 0, log_comment = '05858_written_kept';

SELECT 'same_columns';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 AND a >= 5
SETTINGS parquet_adaptive_prewhere_step_order = 0;
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 AND a >= 5
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_same_columns';

-- `a` is Nullable, so the PREWHERE's result is Nullable too.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_nullable/f{_partition_id}.parquet', Parquet, 'k UInt8, a Nullable(UInt8), b UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 100, intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'nullable';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_nullable/f*.parquet') WHERE a < 90 AND b < 10
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_nullable';

-- The six files at once, each as 8 row subgroups: the row subgroups of a trial are read while those of the other files choose.
SELECT 'threads';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 0, max_threads = 8, input_format_parquet_max_block_size = 4096;
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS parquet_adaptive_prewhere_step_order = 1, max_threads = 8, input_format_parquet_max_block_size = 4096, log_comment = '05858_threads';

-- `addDays(s, 1)` throws on the rows `s != 'bad'` removes. The three conditions ahead of it move.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_throw_last/f{_partition_id}.parquet', Parquet, 'k UInt8, s String, a UInt8, c UInt64')
PARTITION BY k SELECT intDiv(number, 32768), if(number % 101 = 0, 'bad', toString(toDate('2020-01-01') + number % 300)), number % 100,
    intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'throw_last';
SELECT count() FROM file(currentDatabase() || '_05858_throw_last/f*.parquet')
PREWHERE s != 'bad' AND a < 80 AND c < 10 AND addDays(s, 1) > '2020-02-01'
SETTINGS parquet_adaptive_prewhere_step_order = 0;
SELECT count() FROM file(currentDatabase() || '_05858_throw_last/f*.parquet')
PREWHERE s != 'bad' AND a < 80 AND c < 10 AND addDays(s, 1) > '2020-02-01'
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_throw_last';

-- Files store `b` as String and the query reads it as UInt64: the cast fails on the rows `a < 90` removes.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b String')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a, if(a >= 90, 'x', toString(intHash32(number) % 1000)) FROM numbers(6 * 32768);
SELECT 'cast';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_cast/f*.parquet', Parquet, 'a UInt8, b UInt64') WHERE a < 90 AND b < 10
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_cast';

-- Files store `b` as Nullable, read as UInt64 with `input_format_null_as_default = 0`: a NULL throws, and the rows `a < 90`
-- removes hold the NULLs.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_null/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b Nullable(UInt64)')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a, if(a >= 90, NULL, intHash32(number) % 1000) FROM numbers(6 * 32768);
SELECT 'null';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_null/f*.parquet', Parquet, 'a UInt8, b UInt64') WHERE a < 90 AND b < 10
SETTINGS input_format_null_as_default = 0, parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_null';

-- The first step computes `a + 1` and passes it to the last. `same_columns`, which shares no such column, moves on the same files.
SELECT 'intermediate';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a + 1 < 91 AND b < 10 AND a + 1 >= 6
SETTINGS parquet_adaptive_prewhere_step_order = 0;
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a + 1 < 91 AND b < 10 AND a + 1 >= 6
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_intermediate';

-- Two join runtime filters: the weak one on `a` is planned first, the selective one on `b` second.
CREATE TABLE build_a (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_a SELECT number FROM numbers(500);
CREATE TABLE build_b (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_b SELECT number * 100 FROM numbers(10);
-- The hash join builds a runtime filter for every probe; the joins run in query order, on one node, with the file as the probe
-- side; no row group is pruned by a filter's key range.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, enable_join_runtime_filters_index_analysis = 0;
-- No filter disables itself: a block that a disabled filter on `a` passes whole would reach the cast in either order.
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
-- The filters are exact sets: a false positive of a bloom filter on `a` would reach the cast too.
SET join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 524288;

INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000, intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'rf';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf/f*.parquet') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_rf';

-- Files store `b` as UInt32 and the query reads it as UInt64: a cast that can't fail.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_safe_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b UInt32')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000, intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'rf_safe_cast';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_safe_cast/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_rf_safe_cast';

-- Files store `b` as String and the query reads it as UInt64: the cast fails on the rows the filter on `a` removes.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b String')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000 AS a, if(a >= 500, 'x', toString(intHash32(number) % 1000)) FROM numbers(6 * 32768);
SELECT 'rf_cast';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_cast/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_rf_cast';

-- Files don't store `b`: the reader fills it with 0, which `build_b_nonzero` doesn't hold, so the filter on `b` rejects every row.
CREATE TABLE build_b_nonzero (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_b_nonzero SELECT number * 100 + 1 FROM numbers(10);
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_missing/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000 FROM numbers(6 * 32768);
SELECT 'rf_missing';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_missing/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b_nonzero AS s ON p.b = s.k
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_rf_missing';

-- A variant column read as JSON: decoding throws on the values that are not objects, which `a < 90` removes. The filter on `v`
-- passes 1%.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_variant/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, v Dynamic')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a,
    multiIf(a >= 90, 'x'::Dynamic, intHash32(number) % 100 = 0, '{"x":1}'::JSON::Dynamic, '{"x":2}'::JSON::Dynamic) FROM numbers(6 * 32768);
SELECT 'variant';
SELECT count() FROM file(currentDatabase() || '_05858_variant/f*.parquet', Parquet, 'a UInt8, v JSON') AS l
JOIN (SELECT '{"x":1}'::JSON AS v) AS r ON l.v = r.v WHERE l.a < 90
SETTINGS parquet_adaptive_prewhere_step_order = 1, log_comment = '05858_variant';

SYSTEM FLUSH LOGS query_log;
SELECT 'reordered files';
SELECT log_comment, ProfileEvents['ParquetPrewhereConditionsReordered'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN
    ('05858_off', '05858_pair', '05858_written', '05858_written_kept', '05858_same_columns', '05858_nullable', '05858_threads',
     '05858_throw_last', '05858_cast', '05858_null', '05858_intermediate', '05858_rf', '05858_rf_safe_cast', '05858_rf_cast',
     '05858_rf_missing', '05858_variant')
ORDER BY event_time_microseconds;

SELECT 'reordered row subgroups of one file';
SELECT ProfileEvents['ParquetPrewhereConditionsReordered'] BETWEEN 1 AND 16
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05858_row_subgroups';

SELECT 'fewer rows reach the conditions than in the planned order';
SELECT log_comment, ProfileEvents['ParquetRowsFilterExpression'] < (
    SELECT ProfileEvents['ParquetRowsFilterExpression'] FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05858_off')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05858_pair';

DROP TABLE build_a;
DROP TABLE build_b;
DROP TABLE build_b_nonzero;
