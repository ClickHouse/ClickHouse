-- Column statistics describe all rows of a part, including the ones a row policy hides. A read under a row policy is
-- estimated as without statistics, so `EXPLAIN` and the plans built from the estimates do not depend on the values of
-- the hidden rows. Pruning parts by statistics under a row policy is covered by 05255.

SET send_logs_level = 'fatal';
SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET use_query_condition_cache = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET optimize_move_to_prewhere = 1;
SET move_all_conditions_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
SET move_primary_key_columns_to_end_of_prewhere = 0;

DROP ROW POLICY IF EXISTS pay_policy ON pay;
DROP ROW POLICY IF EXISTS pay_alias_policy ON pay_alias;
DROP TABLE IF EXISTS pay_alias;
DROP TABLE IF EXISTS pay;
DROP TABLE IF EXISTS dim;

CREATE TABLE pay (id UInt64, dept String, salary UInt64, bonus UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0;

-- Visible rows have `salary` below 150, hidden rows from 1001 to 1999; `bonus` is uniform in [0, 1000).
INSERT INTO pay SELECT number, if(number % 2 = 0, 'public', 'exec'), if(number % 2 = 0, 100 + number % 50, 1000 + number), number FROM numbers(1000);

CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO dim SELECT number FROM numbers(1000);

CREATE TABLE pay_alias ENGINE = Alias('pay');

SELECT '-- T1-U: without a row policy the join estimate of `p` comes from the statistics and follows the predicate';
WITH
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1500) WHERE explain LIKE '%Join:%') AS a,
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1900) WHERE explain LIKE '%Join:%') AS b
SELECT a NOT LIKE 'no_stats%' AND b NOT LIKE 'no_stats%' AND a != b;

SELECT '-- T3-U: without a row policy the PREWHERE condition order follows the selectivity of `salary`';
WITH
    (SELECT position(explain, 'salary') < position(explain, 'bonus') FROM (EXPLAIN actions = 1 SELECT count() FROM pay WHERE salary > 100 AND bonus > 500) WHERE explain LIKE '%Prewhere filter column%') AS a,
    (SELECT position(explain, 'salary') < position(explain, 'bonus') FROM (EXPLAIN actions = 1 SELECT count() FROM pay WHERE salary > 1998 AND bonus > 500) WHERE explain LIKE '%Prewhere filter column%') AS b
SELECT a != b;

CREATE ROW POLICY pay_policy ON pay FOR SELECT USING dept = 'public' TO CURRENT_USER;

-- The row count rendered after `no_stats~` is an implementation detail: a build may substitute the row count of the
-- primary key analysis for an unknown one. So the checks under a row policy assert only that the estimate does not
-- come from the statistics (the `no_stats` tag) and does not follow the predicate over the hidden values (`a = b`).
SELECT '-- T1-R: under a row policy the join estimate of `p` does not use the statistics';
WITH
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1500) WHERE explain LIKE '%Join:%') AS a,
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1900) WHERE explain LIKE '%Join:%') AS b
SELECT a LIKE 'no_stats%' AND b LIKE 'no_stats%' AND a = b;

SELECT '-- T3-R: under a row policy the PREWHERE condition order does not depend on the hidden values of `salary`';
WITH
    (SELECT position(explain, 'salary') < position(explain, 'bonus') FROM (EXPLAIN actions = 1 SELECT count() FROM pay WHERE salary > 100 AND bonus > 500) WHERE explain LIKE '%Prewhere filter column%') AS a,
    (SELECT position(explain, 'salary') < position(explain, 'bonus') FROM (EXPLAIN actions = 1 SELECT count() FROM pay WHERE salary > 1998 AND bonus > 500) WHERE explain LIKE '%Prewhere filter column%') AS b
SELECT a = b;

SELECT '-- T5: under a row policy with use_statistics = 0';
SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') LIKE 'no_stats%' FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1500 SETTINGS use_statistics = 0) WHERE explain LIKE '%Join:%';

SELECT '-- T6: under a row policy without a predicate the estimate is the number of rows of the parts, not a statistics estimate';
SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay AS p JOIN dim AS d ON p.id = d.id) WHERE explain LIKE '%Join:%';

DROP ROW POLICY pay_policy ON pay;
CREATE ROW POLICY pay_alias_policy ON pay_alias FOR SELECT USING dept = 'public' TO CURRENT_USER;

SELECT '-- T4: a row policy pushed from a wrapper (`Alias`)';
WITH
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay_alias AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1500) WHERE explain LIKE '%Join:%') AS a,
    (SELECT extract(explain, '\\bp\\[([^\\]]*)\\]') FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM pay_alias AS p JOIN dim AS d ON p.id = d.id WHERE p.salary > 1900) WHERE explain LIKE '%Join:%') AS b
SELECT a LIKE 'no_stats%' AND b LIKE 'no_stats%' AND a = b;

DROP ROW POLICY pay_alias_policy ON pay_alias;
DROP TABLE pay_alias;
DROP TABLE pay;
DROP TABLE dim;
