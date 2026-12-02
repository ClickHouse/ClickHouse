-- Tags: no-fasttest
-- no-fasttest: Parquet

-- Parquet files: the weak `a < 90` (passes 90%) planned first, the selective `b < 10` (1%) second, `c != b` last. Once the first
-- files have measured them, the later ones run `b < 10` first.

-- One reader reads the files in order, so the later ones see what the earlier ones measured.
SET max_threads = 1, max_parsing_threads = 1;
-- One row group per file, read as one row subgroup.
SET output_format_parquet_row_group_size = 32768, output_format_parquet_row_group_size_bytes = 536870912,
    input_format_parquet_max_block_size = 32768, input_format_parquet_prefer_block_bytes = 0;
-- No row group, page or decoded column skipped before the conditions run.
SET use_query_condition_cache = 0, use_columns_cache = 0, input_format_parquet_filter_push_down = 0,
    input_format_parquet_page_filter_push_down = 0, input_format_parquet_bloom_filter_push_down = 0,
    input_format_parquet_dictionary_filter_push_down = 0;
-- The conditions in PREWHERE, which the Parquet reader runs as a step each and may reorder.
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1;
-- A rerun rewrites the files.
SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05858/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b UInt64, c UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 100, intHash32(number) % 1000, number * 7 % 1000 FROM numbers(6 * 32768);

-- The same result with `adaptive_prewhere_step_order` 0 and 1; with 1 the later files run `b < 10` first, so fewer rows reach the
-- conditions behind it.
SELECT 'adaptive';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS adaptive_prewhere_step_order = 0, log_comment = '05858_off';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') WHERE a < 90 AND b < 10 AND c != b
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_pair';

-- A PREWHERE written in the query moves too, and keeps its order with `allow_reorder_prewhere_conditions = 0`.
SELECT 'written';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 WHERE c != b
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_written';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 WHERE c != b
SETTINGS adaptive_prewhere_step_order = 1, allow_reorder_prewhere_conditions = 0, log_comment = '05858_written_kept';

-- `a < 90` and `a >= 5` apart are steps of their own measurements, as a step's are keyed by its conditions: the later files run
-- `b < 10` first.
SELECT 'same columns apart';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 AND a >= 5
SETTINGS adaptive_prewhere_step_order = 0;
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858/f*.parquet') PREWHERE a < 90 AND b < 10 AND a >= 5
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_same_columns';

-- `addDays(s, 1)` throws on the rows `s != 'bad'` removes, so it stays in place, and the split would run the two as one step if they
-- were adjacent. It starts a step of its own, so the three ahead of it move.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_join/f{_partition_id}.parquet', Parquet, 'k UInt8, s String, a UInt8, c UInt64')
PARTITION BY k SELECT intDiv(number, 32768), if(number % 101 = 0, 'bad', toString(toDate('2020-01-01') + number % 300)), number % 100,
    intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'next to a condition that stays';
SELECT count() FROM file(currentDatabase() || '_05858_join/f*.parquet')
PREWHERE s != 'bad' AND a < 80 AND c < 10 AND addDays(s, 1) > '2020-02-01'
SETTINGS adaptive_prewhere_step_order = 0;
SELECT count() FROM file(currentDatabase() || '_05858_join/f*.parquet')
PREWHERE s != 'bad' AND a < 80 AND c < 10 AND addDays(s, 1) > '2020-02-01'
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_join';

-- `toUInt64(t)` throws on the rows `g != 'bad'` removes, so it stays behind it, although it rejects far more.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_throw/f{_partition_id}.parquet', Parquet, 'k UInt8, g String, t String')
PARTITION BY k SELECT intDiv(number, 32768), if(number % 20 = 0, 'bad', 'good'), multiIf(number % 20 = 0, 'bad', number % 100 = 1, '1', '1000')
FROM numbers(6 * 32768);
SELECT 'throwing';
SELECT count() FROM file(currentDatabase() || '_05858_throw/f*.parquet') WHERE g != 'bad' AND toUInt64(t) < 10
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_throw';

-- Files storing `b` as String, read as UInt64: the cast parses `b` on the rows `b < 10` sees, and fails on the rows `a < 90`
-- removes. So `b < 10` stays behind it.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b String')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a, if(a >= 90, 'x', toString(intHash32(number) % 1000)) FROM numbers(6 * 32768);
SELECT 'cast';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_cast/f*.parquet', Parquet, 'a UInt8, b UInt64') WHERE a < 90 AND b < 10
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_cast';

-- Files storing `b` as Nullable, read as UInt64 with `input_format_null_as_default = 0`: a NULL throws, and the rows
-- `a < 90` removes hold the NULLs. So `b < 10` stays behind it.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_null/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, b Nullable(UInt64)')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a, if(a >= 90, NULL, intHash32(number) % 1000) FROM numbers(6 * 32768);
SELECT 'null';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_null/f*.parquet', Parquet, 'a UInt8, b UInt64') WHERE a < 90 AND b < 10
SETTINGS input_format_null_as_default = 0, adaptive_prewhere_step_order = 1, log_comment = '05858_null';

-- A variant column read as JSON: decoding throws on the values that are not objects, which `a < 90` removes. So the runtime
-- filter on it stays behind, although it passes 1%.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_variant/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt8, v Dynamic')
PARTITION BY k SELECT intDiv(number, 32768), number % 100 AS a,
    multiIf(a >= 90, 'x'::Dynamic, intHash32(number) % 100 = 0, '{"x":1}'::JSON::Dynamic, '{"x":2}'::JSON::Dynamic) FROM numbers(6 * 32768);
SELECT 'variant';
SELECT count() FROM file(currentDatabase() || '_05858_variant/f*.parquet', Parquet, 'a UInt8, v JSON') AS l
JOIN (SELECT '{"x":1}'::JSON AS v) AS r ON l.v = r.v WHERE l.a < 90
SETTINGS enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    enable_parallel_replicas = 0, adaptive_prewhere_step_order = 1, log_comment = '05858_variant';

-- A Nullable `a` first: the split casts the last step's condition `b < 10` to the PREWHERE's Nullable type. It is measured
-- and moves all the same.
INSERT INTO FUNCTION file(currentDatabase() || '_05858_nullable/f{_partition_id}.parquet', Parquet, 'k UInt8, a Nullable(UInt8), b UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 100, intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT 'nullable';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_nullable/f*.parquet') WHERE a < 90 AND b < 10
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_nullable';

-- Two join runtime filters, the weak one on `a` planned first: the one on `b` moves in files storing `b` as UInt64, and stays behind
-- in files storing it as String, whose cast to UInt64 fails on the rows the filter on `a` removes.
CREATE TABLE build_a (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_a SELECT number FROM numbers(500);
CREATE TABLE build_b (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_b SELECT number * 100 FROM numbers(10);
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b UInt64')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000, intHash32(number) % 1000 FROM numbers(6 * 32768);
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b String')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000 AS a, if(a >= 500, 'x', toString(intHash32(number) % 1000)) FROM numbers(6 * 32768);
-- Runtime filters built for every probe by the hash join, the joins in query order with the file as the probe side on one node,
-- and no row group pruned by a filter's key range.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, enable_join_runtime_filters_index_analysis = 0;
-- No filter switches itself off: a block the filter on `a` passed unprobed would reach the cast in either order.
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SELECT 'runtime filters';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf/f*.parquet') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_rf';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_cast/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_rf_cast';

-- Files that don't store `b`, or store it as UInt32: the reader fills `b` with the type's default or casts it row by row. A safe
-- cast moves; a filled column doesn't. `build_b_nonzero` holds no 0: the filter on `b` rejects every row without `b`.
CREATE TABLE build_b_nonzero (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_b_nonzero SELECT number * 100 + 1 FROM numbers(10);
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_missing/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000 FROM numbers(6 * 32768);
INSERT INTO FUNCTION file(currentDatabase() || '_05858_rf_safe_cast/f{_partition_id}.parquet', Parquet, 'k UInt8, a UInt32, b UInt32')
PARTITION BY k SELECT intDiv(number, 32768), number % 1000, intHash32(number) % 1000 FROM numbers(6 * 32768);
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_missing/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b_nonzero AS s ON p.b = s.k
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_rf_missing';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_safe_cast/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS adaptive_prewhere_step_order = 1, log_comment = '05858_rf_safe_cast';
SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_05858_rf_safe_cast/f*.parquet', Parquet, 'a UInt32, b UInt64') AS p
JOIN build_a AS w ON p.a = w.k JOIN build_b AS s ON p.b = s.k
SETTINGS enable_join_runtime_filters = 0;

SYSTEM FLUSH LOGS query_log;
SELECT 'reordered files';
SELECT log_comment, ProfileEvents['ParquetPrewhereConditionsReordered'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN
    ('05858_off', '05858_pair', '05858_written', '05858_written_kept', '05858_same_columns', '05858_throw', '05858_cast', '05858_null',
     '05858_variant', '05858_nullable', '05858_rf', '05858_rf_cast', '05858_rf_missing', '05858_rf_safe_cast',
     '05858_join')
ORDER BY event_time_microseconds;

SELECT 'fewer rows reach the conditions than in the planned order';
SELECT log_comment, ProfileEvents['ParquetRowsFilterExpression'] < (
    SELECT ProfileEvents['ParquetRowsFilterExpression'] FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05858_off')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05858_pair'
ORDER BY event_time_microseconds;
