-- A unique key of a table has at most as many distinct values in an input of a join as the input has rows,
-- but not fewer than the keys of the table in the value range of the other input.
-- A filter on the table gives the first limit with the statistics. A join that reduces the table must give the same estimate,
-- or join reordering prefers to reduce the table by a join only because that looks cheaper.

SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
    use_hash_table_stats_for_join_reordering = 0, enable_join_runtime_filters = 0, enable_join_transitive_predicates = 0,
    enable_parallel_replicas = 0, explain_query_plan_default = 'legacy', use_statistics = 1, materialize_statistics_on_insert = 1,
    query_plan_filter_push_down = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

CREATE TABLE fact (d UInt64, v UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = 'uniq, minmax';
CREATE TABLE dim (d UInt64, w UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = 'uniq, minmax';
CREATE TABLE sel (w UInt64) ENGINE = MergeTree ORDER BY w SETTINGS auto_statistics_types = 'uniq, minmax';
CREATE TABLE pick (v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS auto_statistics_types = 'uniq, minmax';
CREATE TABLE wide (d UInt64, v UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = 'uniq, minmax';
CREATE TABLE far (d UInt64, v UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = 'uniq, minmax';

-- `fact` uses 50 of the 10000 keys of `dim`. A row of `dim` with `w < 10` has a key below 100, so all rows of `fact` have a match.
INSERT INTO fact SELECT number % 50, number FROM numbers(100000);
INSERT INTO dim SELECT number, intDiv(number, 10) FROM numbers(10000);
INSERT INTO sel SELECT number FROM numbers(10);
INSERT INTO pick SELECT number * 7 FROM numbers(10);
-- `wide` uses two thirds of the keys of `dim`, over their full range.
INSERT INTO wide SELECT intDiv(number % 6667 * 3, 2), number FROM numbers(100000);
-- The keys of `far` are outside the range of the keys of `dim`.
INSERT INTO far SELECT 20000 + number % 50, number FROM numbers(100000);

SELECT 'dim is reduced by a filter';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM fact JOIN dim ON fact.d = dim.d WHERE dim.w < 10)
WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %';
SELECT count() FROM fact JOIN dim ON fact.d = dim.d WHERE dim.w < 10;

SELECT 'dim is reduced by a join';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM fact JOIN dim ON fact.d = dim.d JOIN sel ON dim.w = sel.w)
WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %';
SELECT count() FROM fact JOIN dim ON fact.d = dim.d JOIN sel ON dim.w = sel.w;

-- The keys of `wide` cover the range of the keys of `dim`, so the join with `sel` does not select the keys that `wide` uses:
-- a row of the reduced `dim` matches as many rows of `wide` as a row of the full `dim`.
SELECT 'dim is reduced by a join, the other table uses its full key range';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM wide JOIN dim ON wide.d = dim.d JOIN sel ON dim.w = sel.w)
WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %';
SELECT count() FROM wide JOIN dim ON wide.d = dim.d JOIN sel ON dim.w = sel.w;

-- No row of `far` has a match in `dim`. The row count of the reduced `dim` is not a limit then: it would raise the estimate.
SELECT 'dim is reduced by a join, the other table has no key in its range';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM far JOIN dim ON far.d = dim.d JOIN sel ON dim.w = sel.w)
WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %';
SELECT count() FROM far JOIN dim ON far.d = dim.d JOIN sel ON dim.w = sel.w;

-- `fact.d` is not a unique key: its distinct count stands for the keys that `fact` uses, and it stays as it is
-- when a join reduces `fact`. So the filter on `dim` still reduces the estimate.
SELECT 'fact is reduced by a join';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM fact JOIN pick ON fact.v = pick.v JOIN dim ON fact.d = dim.d WHERE dim.w < 2)
WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %';
SELECT count() FROM fact JOIN pick ON fact.v = pick.v JOIN dim ON fact.d = dim.d WHERE dim.w < 2;
