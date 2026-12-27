-- Short-circuit evaluation of AND exists to prevent exceptions that a preceding condition
-- rules out: `a = 'one' AND toDateTime64(s, 3) > '2020-01-01'` does not parse `s` in the rows
-- where `a != 'one'` (see the descriptions of `short_circuit_function_evaluation` and of
-- `optimize_move_to_prewhere_respect_short_circuit`). The projection reader wraps the PREWHERE
-- filter in an alias, and the conjunction behind that alias may be split into separate read
-- steps only while the guarantee holds for every call in the lazy argument: a call that is
-- shared with another expression, or whose result is not fixed by its arguments alone, may run
-- on rows the guard rejects, so such an expression has to stay inside the conjunction.
-- Below, `d` is 0 exactly on the rows that `flag` rejects, so no query may divide by zero.
-- Splitting may not change an answer, it changes how much is read, so every query is checked
-- twice: for its result, and for the number of PREWHERE read steps it was split into.

SET enable_analyzer = 1, max_threads = 1, max_block_size = 65536;
SET enable_multiple_prewhere_read_steps = 1, use_query_cache = 0, use_query_condition_cache = 0;
SET optimize_use_projections = 1, prefer_optimize_projection = 1, short_circuit_function_evaluation = 'enable';
SET log_queries = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;
-- The read-step count below is a local counter of the query that owns the PREWHERE readers, so
-- the read must stay on one replica: with parallel replicas the granules are split among the
-- replicas and `SelectedRows` would also count the rows the followers report.
SET enable_parallel_replicas = 0, parallel_replicas_for_non_replicated_merge_tree = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS guarded_rows;
CREATE TABLE guarded_rows
(
    id UInt64, flag UInt8, d UInt8,
    PROJECTION p (SELECT id, flag, d ORDER BY (id, flag))
) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = 10485760, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO guarded_rows SELECT number, number % 16 = 0, if(number % 16 = 0, 5, 0) FROM numbers(32768);

DROP TABLE IF EXISTS guarded_rows_divisors;
CREATE TABLE guarded_rows_divisors (k UInt8, v UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO guarded_rows_divisors VALUES (5, 5);

-- `flag` is a non-nullable input, so the 2048 rows it keeps are exactly the rows on which the
-- lazy argument runs. Every call in that argument is private to it and depends on nothing but
-- its arguments, so the division may be split out into a read step of its own.
SELECT count() FROM guarded_rows PREWHERE flag AND toUInt8(intDiv(100, d))
SETTINGS force_optimize_projection_name = 'p', log_comment = 'guarded_rows_split';

-- The same division, used twice. The shared call may be computed for the whole block, before
-- the guard has selected its rows, so the conjunction has to stay intact - and the answer does
-- not change.
SELECT count() FROM guarded_rows PREWHERE flag AND toUInt8(intDiv(intDiv(100, d), intDiv(100, d)))
SETTINGS force_optimize_projection_name = 'p', log_comment = 'guarded_rows_shared';

-- `joinGet` reads another table, so its result is not fixed by its arguments alone, and the
-- conjunction has to stay intact here as well. It answers 5 for the key 5, so the divisor on
-- the rows that `flag` keeps is the same as above.
SELECT count() FROM guarded_rows PREWHERE flag AND toUInt8(intDiv(100, joinGet('guarded_rows_divisors', 'v', d)))
SETTINGS force_optimize_projection_name = 'p', log_comment = 'guarded_rows_joinget';

SYSTEM FLUSH LOGS query_log;

-- `RowsReadByPrewhereReaders` counts, for each PREWHERE read step, the rows of the granules
-- that step read, summed over the steps; `SelectedRows` counts the rows of the granules the
-- query selected. Every granule here keeps rows, so no step may skip one, and the quotient is
-- the number of read steps the condition became. It is 2 only for the first query; the two
-- others stayed one step, which is what keeps their division behind the guard.
SELECT log_comment, intDiv(ProfileEvents['RowsReadByPrewhereReaders'], ProfileEvents['SelectedRows'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
  AND log_comment LIKE 'guarded_rows_%'
ORDER BY log_comment;

-- The three answers above hold only because the guard decides which rows the division sees.
-- Without short-circuit evaluation the division is computed for every row of the block, and the
-- rows where `flag` is 0 carry the divisor 0.
SELECT count() FROM guarded_rows PREWHERE flag AND toUInt8(intDiv(100, d))
SETTINGS force_optimize_projection_name = 'p', short_circuit_function_evaluation = 'disable'; -- { serverError ILLEGAL_DIVISION }

DROP TABLE guarded_rows_divisors;
DROP TABLE guarded_rows;
