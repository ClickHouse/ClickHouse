-- Pruning by the dictionaries of `LowCardinality` columns must not change the result of a query or make it fail.

SET use_low_cardinality_dictionaries_for_part_pruning = 1;
SET optimize_use_implicit_projections = 0;
SET min_marks_per_part_to_load_statistics = 0;
-- The row numbers below depend on the order of the rows, which this setting reverses when the table is created.
SET force_primary_key_reverse_order = 0;

-- Functions that depend on the block or the row are not evaluated on the dictionary values.
DROP TABLE IF EXISTS t_lc_nondeterministic;
CREATE TABLE t_lc_nondeterministic (id UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, write_low_cardinality_complete_dictionaries_marker = 1;
INSERT INTO t_lc_nondeterministic SELECT number, 'a' FROM numbers(10000);
SELECT 'blockSize', count() FROM t_lc_nondeterministic WHERE s = 'absent' OR blockSize() > 10 SETTINGS optimize_move_to_prewhere = 0, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000;
SELECT 'rowNumberInBlock', count() FROM t_lc_nondeterministic WHERE s = 'absent' OR (rowNumberInBlock() = 10 AND id < 100) SETTINGS optimize_move_to_prewhere = 0, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000;
DROP TABLE t_lc_nondeterministic;

-- The filter is evaluated on the values of the rows skipped by the primary key, so it must not throw on them.
DROP TABLE IF EXISTS t_lc_throw;
CREATE TABLE t_lc_throw (id UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, write_low_cardinality_complete_dictionaries_marker = 1;
SYSTEM STOP MERGES t_lc_throw;
INSERT INTO t_lc_throw VALUES (0, 'a');
INSERT INTO t_lc_throw VALUES (100, '[');
INSERT INTO t_lc_throw VALUES (200, '1');
INSERT INTO t_lc_throw VALUES (300, 'invalid');
-- The column is the pattern of `match`, which is invalid in a skipped part.
SELECT 'match pattern', count() FROM t_lc_throw WHERE id = 0 AND match('a', s);
-- A conversion inside `indexHint` throws on a value of a skipped part.
SELECT 'indexHint', count() FROM t_lc_throw WHERE id = 200 AND s != 'absent' AND indexHint(toUInt32(s) = 1);
-- The column is the haystack of `match`, which is safe, so the parts are still skipped.
SELECT 'match haystack', count() FROM t_lc_throw WHERE match(s, '^inv');
SELECT 'match haystack', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_throw WHERE match(s, '^inv'));
DROP TABLE t_lc_throw;

-- A merged dictionary can have blocks compressed with different codecs.
DROP TABLE IF EXISTS t_lc_codecs;
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_lc_codecs (id UInt64, s LowCardinality(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, write_low_cardinality_complete_dictionaries_marker = 1,
    enable_adaptive_codec_selection = 1, adaptive_codec_selection_period = 1, min_compress_block_size = 1024, max_compress_block_size = 1024;
INSERT INTO t_lc_codecs SELECT number, number FROM numbers(4000);
INSERT INTO t_lc_codecs SELECT number, cityHash64(number) FROM numbers(4000, 4000);
OPTIMIZE TABLE t_lc_codecs FINAL;
SELECT 'mixed codecs', count() FROM t_lc_codecs WHERE s = 100;
SELECT 'mixed codecs', count() FROM t_lc_codecs WHERE s = 100 SETTINGS use_low_cardinality_dictionaries_for_part_pruning = 0;
DROP TABLE t_lc_codecs;

-- The `set` index evaluates every argument of `or` and `and`, so a function that does not depend on any column
-- must not throw either, even if the row filter short-circuits it.
DROP TABLE IF EXISTS t_lc_short_circuit;
CREATE TABLE t_lc_short_circuit (id UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, write_low_cardinality_complete_dictionaries_marker = 1;
INSERT INTO t_lc_short_circuit SELECT number, 'a' FROM numbers(1000);
SELECT 'throwIf in or', count() FROM t_lc_short_circuit WHERE s = 'a' OR throwIf(1) SETTINGS optimize_move_to_prewhere = 0, short_circuit_function_evaluation = 'enable';
SELECT 'throwIf in or, prewhere', count() FROM t_lc_short_circuit PREWHERE s = 'a' OR throwIf(1) SETTINGS short_circuit_function_evaluation = 'enable';
SELECT 'throwIf in indexHint', count() FROM t_lc_short_circuit WHERE s = 'a' AND indexHint(throwIf(materialize(1)) = 0);
-- A pattern that is not folded to a constant is compiled only for the rows the function is evaluated on,
-- and a constant pattern is not compiled at all inside of `indexHint`, so an invalid pattern must not be compiled either.
SELECT 'invalid match pattern in or', count() FROM t_lc_short_circuit WHERE s = 'a' OR match(s, materialize('[')) SETTINGS optimize_move_to_prewhere = 0, short_circuit_function_evaluation = 'enable';
SELECT 'invalid match pattern in or, prewhere', count() FROM t_lc_short_circuit PREWHERE s = 'a' OR match(s, materialize('[')) SETTINGS short_circuit_function_evaluation = 'enable';
SELECT 'invalid like pattern in or', count() FROM t_lc_short_circuit WHERE s = 'a' OR s LIKE materialize('a\\') SETTINGS optimize_move_to_prewhere = 0, short_circuit_function_evaluation = 'enable';
SELECT 'invalid match pattern in indexHint', count() FROM t_lc_short_circuit WHERE s = 'a' AND indexHint(match(s, materialize('[')));
SELECT 'invalid constant match pattern in indexHint', count() FROM t_lc_short_circuit WHERE s = 'a' AND indexHint(match(s, '['));
SELECT 'invalid constant like pattern in indexHint', count() FROM t_lc_short_circuit WHERE s = 'a' AND indexHint(s LIKE 'a\\');
-- Valid constant patterns still skip the part.
SELECT 'valid patterns', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_short_circuit WHERE match(s, '^b') OR s LIKE 'b%' OR s ILIKE 'B_');
DROP TABLE t_lc_short_circuit;

-- Comparisons of a `LowCardinality(Nullable(...))` column have the type `LowCardinality(Nullable(UInt8))`.
DROP TABLE IF EXISTS t_lc_nullable;
CREATE TABLE t_lc_nullable (id UInt64, s LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, write_low_cardinality_complete_dictionaries_marker = 1;
SYSTEM STOP MERGES t_lc_nullable;
INSERT INTO t_lc_nullable VALUES (0, NULL), (1, 'x');
INSERT INTO t_lc_nullable VALUES (2, 'y'), (3, 'w');
INSERT INTO t_lc_nullable VALUES (4, ''), (5, 'v');
SELECT 'nullable equals', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s = 'y')) FROM t_lc_nullable WHERE s = 'y';
SELECT 'nullable like', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s LIKE 'y%')) FROM t_lc_nullable WHERE s LIKE 'y%';
SELECT 'nullable greater', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s > 'w')) FROM t_lc_nullable WHERE s > 'w';
SELECT 'nullable not equals', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s != 'v')) FROM t_lc_nullable WHERE s != 'v';
SELECT 'nullable not', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE NOT (s = 'x'))) FROM t_lc_nullable WHERE NOT (s = 'x');
SELECT 'nullable is null', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s IS NULL)) FROM t_lc_nullable WHERE s IS NULL;
-- The marker of complete dictionaries tells apart the parts with `NULL` and with the default value of the nested type.
SELECT 'nullable equals default', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s = '')) FROM t_lc_nullable WHERE s = '';
SELECT 'nullable empty', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE empty(s))) FROM t_lc_nullable WHERE empty(s);
SELECT 'nullable in', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s IN ('', 'zz'))) FROM t_lc_nullable WHERE s IN ('', 'zz');
SELECT 'nullable less', arraySort(groupArray(id)), (SELECT sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_nullable WHERE s < 'c')) FROM t_lc_nullable WHERE s < 'c';
DROP TABLE t_lc_nullable;

-- `position` throws for a `FixedString` haystack. The row filter does not evaluate the arguments of `indexHint`, so neither may the dictionaries.
DROP TABLE IF EXISTS t_lc_fixed_string;
CREATE TABLE t_lc_fixed_string (id UInt64, s LowCardinality(FixedString(1))) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', write_low_cardinality_complete_dictionaries_marker = 1;
INSERT INTO t_lc_fixed_string VALUES (0, 'a'), (1, 'a');
SELECT 'position fixed string', count() FROM t_lc_fixed_string WHERE s = 'a' AND indexHint(position(s, 'a') = 1) SETTINGS use_query_condition_cache = 0;
SELECT 'positionUTF8 fixed string', count() FROM t_lc_fixed_string WHERE s = 'a' AND indexHint(positionUTF8(s, 'a') = 1) SETTINGS use_query_condition_cache = 0;
DROP TABLE t_lc_fixed_string;

-- A part excluded by the dictionaries because of `indexHint` contains rows that match the filter, so the exclusion recorded
-- in the query condition cache must not be used by a query that does not prune by the dictionaries, or prunes with other settings.
-- Both when the parts are pruned right before they are read, and by index analysis.
DROP TABLE IF EXISTS t_lc_cache_on_read;
DROP TABLE IF EXISTS t_lc_cache_analysis;
CREATE TABLE t_lc_cache_on_read (id UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', write_low_cardinality_complete_dictionaries_marker = 1;
CREATE TABLE t_lc_cache_analysis AS t_lc_cache_on_read;
INSERT INTO t_lc_cache_on_read VALUES (0, 'a'), (1, 'a');
INSERT INTO t_lc_cache_analysis VALUES (0, 'a'), (1, 'a');
SET use_query_condition_cache = 1, optimize_move_to_prewhere = 0, use_statistics_for_part_pruning = 0, max_threads = 1;

-- A throwing `max_rows_to_read` (set by the test profile) makes index analysis prune instead of the read.
SET max_rows_to_read = 0, max_rows_to_read_leaf = 0;
SET use_skip_indexes_on_data_read = 1;
SELECT count() FROM t_lc_cache_on_read WHERE s != 'absent' AND indexHint(s = 'missing') FORMAT Null;
SELECT 'cache on read, disabled', count() FROM t_lc_cache_on_read WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS use_low_cardinality_dictionaries_for_part_pruning = 0;
SELECT 'cache on read, too small', count() FROM t_lc_cache_on_read WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS max_low_cardinality_dictionaries_bytes_for_part_pruning = 0;

SET use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_lc_cache_analysis WHERE s != 'absent' AND indexHint(s = 'missing') FORMAT Null;
SELECT 'cache analysis, disabled', count() FROM t_lc_cache_analysis WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS use_low_cardinality_dictionaries_for_part_pruning = 0;
SELECT 'cache analysis, too small', count() FROM t_lc_cache_analysis WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS max_low_cardinality_dictionaries_bytes_for_part_pruning = 0;

DROP TABLE t_lc_cache_on_read;
DROP TABLE t_lc_cache_analysis;

-- Index analysis compares `min_marks_per_part_to_load_statistics` with the average number of marks of the parts, and the
-- read with the number of marks of each part, so a part excluded by analysis because of `indexHint` may not be excluded on
-- read. Such exclusions are not recorded in the query condition cache.
DROP TABLE IF EXISTS t_lc_cache_modes;
CREATE TABLE t_lc_cache_modes (id UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 1, index_granularity_bytes = 0,
    auto_statistics_types = '', write_low_cardinality_complete_dictionaries_marker = 1;
SYSTEM STOP MERGES t_lc_cache_modes;
INSERT INTO t_lc_cache_modes SELECT number, 'a' FROM numbers(200);
INSERT INTO t_lc_cache_modes VALUES (1000, 'a');
SET use_low_cardinality_dictionaries_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 64, optimize_use_implicit_projections = 0;
-- The read compares the threshold with the marks of each read task, so parallel replicas and the randomized splitting of
-- the ranges, which divide a part into smaller tasks, would keep it from being excluded.
SET enable_parallel_replicas = 0, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SELECT 'cache modes, on read', count() FROM t_lc_cache_modes WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS use_query_condition_cache = 0, use_skip_indexes_on_data_read = 1;
SELECT 'cache modes, analysis', count() FROM t_lc_cache_modes WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'cache modes, on read after analysis', count() FROM t_lc_cache_modes WHERE s != 'absent' AND indexHint(s = 'missing') SETTINGS use_skip_indexes_on_data_read = 1;
DROP TABLE t_lc_cache_modes;
