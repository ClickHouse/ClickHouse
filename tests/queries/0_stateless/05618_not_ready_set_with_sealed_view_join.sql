-- Tags: no-parallel, no-fasttest
-- - no-parallel - global failpoint `prepared_sets_build_ordered_set_inplace_fail`
-- - no-fasttest - tests that run alone are kept out of the fast test

-- An `IN` subquery over a sealed view (`SQL SECURITY NONE` with a `WHERE`) whose body is a `JOIN`.
-- The view's plan is optimized together with the plan that reads it, so the source plan that
-- `FutureSetFromSubquery::buildOrderedSetInplace` clones still holds a `JoinStepLogical`, and the clone
-- and the source are optimized separately.
--
-- The failpoint makes the speculative in-place build stop once without creating the set; it only fires
-- on the recoverable build of a cloned source. The set is then built by the deferred pipeline from the
-- preserved source, so the subquery runs twice. A non-clonable source is consumed by the in-place build
-- (the failpoint does not fire there) and the subquery runs once, so the rows read by the query tell
-- which path was taken.

-- Disable force_primary_key_reverse_order: with a descending key the range of marks selected for the set covers one more row of `t_outer_sv`
-- (the main query reads 11 rows instead of 10).
SET force_primary_key_reverse_order = 0;

DROP VIEW IF EXISTS v_sealed_join;
DROP TABLE IF EXISTS t_outer_sv;
DROP TABLE IF EXISTS t_small_sv;
DROP TABLE IF EXISTS t_big_sv;

-- No implicit min-max index on `k`: it would prune the main query with the set built by the deferred
-- pipeline, so the rows read would no longer tell which path was taken.
CREATE TABLE t_outer_sv (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1;
INSERT INTO t_outer_sv SELECT number FROM numbers(1000);

CREATE TABLE t_small_sv (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_small_sv SELECT number FROM numbers(20);
CREATE TABLE t_big_sv (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_big_sv SELECT number FROM numbers(1000);

-- The `WHERE` makes the view sealed, so it is read through `ReadFromSealedView`. It keeps [0, 10).
-- Not `SQL SECURITY DEFINER` with `DEFINER = CURRENT_USER`: a view queried by its own definer is read
-- transparently, without `ReadFromSealedView`.
CREATE VIEW v_sealed_join SQL SECURITY NONE AS
    SELECT s.k AS k FROM t_small_sv AS s INNER JOIN t_big_sv AS b ON s.k = b.k WHERE s.k < 10;

SET use_index_for_in_with_subqueries = 1;
SET enable_analyzer = 1;
-- `HashJoin` supports `IJoin::clone`; with spilling enabled it would be wrapped into `SpillingHashJoin`,
-- which does not.
SET join_algorithm = 'hash';
SET max_bytes_before_external_join = 0;
SET max_bytes_ratio_before_external_join = 0;
SET use_query_condition_cache = 0;
-- The rows read by the query tell which path was taken, so keep them exact: the injected split of
-- ranges into intersecting and non-intersecting reads one more row of `t_outer_sv`, and with parallel
-- replicas the main query is not planned locally where the speculative in-place build happens.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET enable_parallel_replicas = 0;

-- Without runtime filters the source is cloned and the deferred build recovers.
SET enable_join_runtime_filters = 0;

SELECT count() FROM t_outer_sv WHERE k IN (SELECT k FROM v_sealed_join) SETTINGS log_comment = '05618_clone';

SYSTEM ENABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;
SELECT count() FROM t_outer_sv WHERE k IN (SELECT k FROM v_sealed_join) SETTINGS log_comment = '05618_clone_recovered';
SYSTEM DISABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;

-- With runtime filters the deferred build recovers as well: they are added when the clone and the source
-- are optimized, so each gets its own lookup keys. A clone sharing the keys with the source would register
-- the same runtime filter twice and fail with "Trying to insert into runtime filter after it was marked as finished".
SET enable_join_runtime_filters = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_from_fixed_hash_table = 0;

SYSTEM ENABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;
SELECT count() FROM t_outer_sv WHERE k IN (SELECT k FROM v_sealed_join) SETTINGS log_comment = '05618_runtime_filters';
SYSTEM DISABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;

-- The join algorithm is also chosen when the plan is optimized, so one without `IJoin::clone` does not
-- keep the source from being cloned, and the deferred build recovers.
SET enable_join_runtime_filters = 0;
SET join_algorithm = 'partial_merge';

SYSTEM ENABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;
SELECT count() FROM t_outer_sv WHERE k IN (SELECT k FROM v_sealed_join) SETTINGS log_comment = '05618_partial_merge';
SYSTEM DISABLE FAILPOINT prepared_sets_build_ordered_set_inplace_fail;

-- The subquery reads 20 + 1000 rows. The main query reads 10 rows of `t_outer_sv` when primary key
-- analysis has the set, and all 1000 rows when the speculative build was abandoned, in which case the
-- deferred build also reads the subquery once more. The body of the `SQL SECURITY NONE` view is also logged
-- as a child query with the same `log_comment`, so only the initial queries are selected.
-- The last two columns tell that the runtime filters were built and that the join was not a hash join.
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    read_rows,
    ProfileEvents['RuntimeFiltersCreated'] > 0 AS has_runtime_filters,
    arrayExists(event -> event LIKE 'HashJoinBuiltWith%', mapKeys(ProfileEvents)) AS is_hash_join
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment IN ('05618_clone', '05618_clone_recovered', '05618_runtime_filters', '05618_partial_merge')
ORDER BY event_time_microseconds;

DROP VIEW v_sealed_join;
DROP TABLE t_outer_sv;
DROP TABLE t_small_sv;
DROP TABLE t_big_sv;
