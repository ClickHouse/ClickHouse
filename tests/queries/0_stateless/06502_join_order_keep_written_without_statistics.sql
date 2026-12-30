-- When the row count of an input of three or more joined relations is unknown because its `MergeTree` table has no column
-- statistics (a filter outside the primary key, or a join over such tables), the join keeps its written order. Unknown
-- counts used to cost one row, and the join could then build its hash table from the largest table.
-- Hints, statistics, the primary key, row policies and sources that never have statistics do not pin the order, and neither
-- does an input whose row count would be unknown with statistics as well.
-- Each case prints the top join with its inputs, `a ⋈ b ⋈ c` is `(a ⋈ b) ⋈ c`. The right input is built.
-- https://github.com/ClickHouse/ClickHouse/issues/129254

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'dpsub,greedy';
SET query_plan_optimize_join_order_conflict_detector = 'c';
SET query_plan_join_order_keep_written_without_statistics = 1;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET collect_hash_table_stats_during_joins = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET enable_analyzer = 1;
-- Pin the settings randomized in CI that change the join graph or the plan shape (to their defaults).
SET enable_join_transitive_predicates = 1;
SET use_join_disjunctions_push_down = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_merge_filters = 1;
SET query_plan_merge_expression_into_join = 1;
SET query_plan_remove_unused_columns = 1;
SET query_plan_join_order_use_interesting_orders = 0;
SET optimize_move_to_prewhere = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;
-- For the sort-merge join of the case that turns `query_plan_join_order_use_interesting_orders` on.
SET optimize_read_in_order = 1;
SET optimize_sorting_by_input_stream_properties = 1;
SET max_rows_in_set_to_optimize_join = 0;
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS customer;
DROP TABLE IF EXISTS nation;
DROP TABLE IF EXISTS nation_stats;
DROP TABLE IF EXISTS nation_by_name;
DROP TABLE IF EXISTS nation_log;
DROP TABLE IF EXISTS nation_policy;
DROP TABLE IF EXISTS nation_tags;

CREATE TABLE orders (id UInt64, customer_id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
CREATE TABLE customer (id UInt64, nation_id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
CREATE TABLE nation (id UInt64, name String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
CREATE TABLE nation_stats (id UInt64, name String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE nation_by_name (id UInt64, name String) ENGINE = MergeTree ORDER BY name SETTINGS auto_statistics_types = '', index_granularity = 8, index_granularity_bytes = '10Mi';
CREATE TABLE nation_policy (id UInt64, name String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE nation_tags (id UInt64, tags Array(String)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE nation_log (id UInt64, name String) ENGINE = Log;

INSERT INTO orders SELECT number, number % 1000 FROM numbers(5000);
INSERT INTO customer SELECT number, number % 25 FROM numbers(1000);
-- The tables whose row count has to be unknown are large, because the row count of a small table can be taken as its estimate.
INSERT INTO nation SELECT number, concat('n', toString(number)) FROM numbers(60000);
INSERT INTO nation_stats SELECT number, concat('n', toString(number)) FROM numbers(60000);
INSERT INTO nation_by_name SELECT number, concat('n', toString(number)) FROM numbers(25);
INSERT INTO nation_policy SELECT number, concat('n', toString(number)) FROM numbers(25);
INSERT INTO nation_tags SELECT number, ['x', 'y'] FROM numbers(25);
INSERT INTO nation_log SELECT number, concat('n', toString(number)) FROM numbers(25);

CREATE ROW POLICY OR REPLACE policy_06502 ON nation_policy USING id != 3 TO ALL;

SELECT '-- a filter that the primary key cannot estimate, inner joins: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- the same with greedy: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
    SETTINGS query_plan_optimize_join_order_algorithm = 'greedy'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- the two tables with a row count still swap: orders are not built';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM customer AS c JOIN orders AS o ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a filter below an aggregation: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT id, count() AS cnt FROM nation WHERE name != 'n7' GROUP BY id) AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a join below an aggregation, over tables without statistics: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT a.id AS id FROM nation AS a JOIN nation AS b ON a.id = b.id GROUP BY a.id) AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- query_plan_join_swap_table = true: written order, both joins swapped';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
    SETTINGS query_plan_join_swap_table = 'true'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a filter on the primary key: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation_by_name AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a table with statistics: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation_stats AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a table of an engine that never has statistics (`Log`): reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation_log AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a filtered `arrayJoin` over a constant: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT arrayJoin(range(25)) AS id) AS n ON n.id = c.nation_id WHERE n.id > 7
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;

SELECT '-- a row count hint: reordered';
SET param__internal_join_table_stat_hints = '{"nation": {"cardinality": 1, "distinct_keys": {}}}';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|×') LIMIT 1;
SET param__internal_join_table_stat_hints = '{}';

-- The hint gives the two tables sorted by the join key the sizes at which a sort-merge join is cheaper than a hash join.
-- This case prints all the joins, and the join algorithm under a sort-merge join.
SELECT '-- two sorted tables with a row count and a filtered table, interesting orders: written order, a sort-merge join of the sorted tables';
SET param__internal_join_table_stat_hints = '{"orders": {"cardinality": 5000000, "distinct_keys": {}}, "customer": {"cardinality": 5000000, "distinct_keys": {}}}';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
    SETTINGS query_plan_join_order_use_interesting_orders = 1, query_plan_join_shard_by_pk_ranges = 1
)
WHERE match(explain, '⋈|⟕|Algorithm: FullSortingMergeJoin');
SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
SETTINGS query_plan_join_order_use_interesting_orders = 1, query_plan_join_shard_by_pk_ranges = 1;
SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- the same with inner joins';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
    SETTINGS query_plan_join_order_use_interesting_orders = 1, query_plan_join_shard_by_pk_ranges = 1
)
WHERE match(explain, '⋈|⟕|Algorithm: FullSortingMergeJoin');
SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
SETTINGS query_plan_join_order_use_interesting_orders = 1, query_plan_join_shard_by_pk_ranges = 1;
SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- the same with greedy, which plans no sort-merge joins: written order, hash joins';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.customer_id), sum(c.nation_id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
    SETTINGS query_plan_join_order_use_interesting_orders = 1, query_plan_join_shard_by_pk_ranges = 1, query_plan_optimize_join_order_algorithm = 'greedy'
)
WHERE match(explain, '⋈|⟕|Algorithm: FullSortingMergeJoin');
SET param__internal_join_table_stat_hints = '{}';

SELECT '-- LEFT JOIN: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7';
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name = 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- two LEFT JOINs: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 LEFT JOIN nation AS n ON n.id = o.id AND n.name != 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 LEFT JOIN nation AS n ON n.id = o.id AND n.name != 'n7';
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 LEFT JOIN nation AS n ON n.id = o.id AND n.name != 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- LEFT JOIN below an inner join: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.nation_id != 3 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.nation_id != 3 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7';
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.nation_id != 3 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- FULL JOIN: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = o.id FULL JOIN customer AS c ON c.id = o.customer_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = o.id FULL JOIN customer AS c ON c.id = o.customer_id;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = o.id FULL JOIN customer AS c ON c.id = o.customer_id
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- LEFT SEMI JOIN: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT SEMI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT SEMI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id;
SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT SEMI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- LEFT ANTI JOIN: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT ANTI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT ANTI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id;
SELECT count(), sum(o.id), sum(c.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id LEFT ANTI JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- LEFT ANTI JOIN below an inner join: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT ANTI JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT ANTI JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7';
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT ANTI JOIN customer AS c ON c.id = o.customer_id AND c.id > 10 JOIN nation AS n ON n.id = o.id WHERE n.name != 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- a CROSS JOIN between sides that are equal through a later table: written order, without the cross product';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN customer AS c JOIN customer AS c2 ON c2.id = o.customer_id AND c2.id = c.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
-- The written order without the optimizer builds the cross product, so the results are compared on a part of `orders`.
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN customer AS c JOIN customer AS c2 ON c2.id = o.customer_id AND c2.id = c.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7' AND o.id < 500;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN customer AS c JOIN customer AS c2 ON c2.id = o.customer_id AND c2.id = c.id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7' AND o.id < 500
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- a CROSS JOIN that only another order avoids: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN nation AS n JOIN customer AS c ON c.id = o.customer_id AND c.nation_id = n.id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN nation AS n JOIN customer AS c ON c.id = o.customer_id AND c.nation_id = n.id WHERE n.name = 'n7';
SELECT count(), sum(o.id), sum(c.id), sum(n.id) FROM orders AS o CROSS JOIN nation AS n JOIN customer AS c ON c.id = o.customer_id AND c.nation_id = n.id WHERE n.name = 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT '-- a CROSS JOIN that no order avoids: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id CROSS JOIN nation_stats AS s WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- statistics are not used: written order';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation_stats AS n ON n.id = c.nation_id WHERE n.name = 'n7'
    SETTINGS use_statistics = 0
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- the setting is off: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
    SETTINGS query_plan_join_order_keep_written_without_statistics = 0
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

-- `compatibility` does not change a setting that is set explicitly.
SET query_plan_join_order_keep_written_without_statistics = DEFAULT;
SET compatibility = '26.12';
SELECT '-- compatibility with the previous version: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;
SET compatibility = '';
SET query_plan_join_order_keep_written_without_statistics = 1;

SELECT '-- statistics under a row policy are never used: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation_policy AS n ON n.id = c.nation_id WHERE n.name = 'n7'
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- an aggregation over a union, whose row count is unknown with statistics as well: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT id, count() AS cnt FROM (SELECT id FROM nation_stats UNION ALL SELECT id FROM nation_stats) GROUP BY id) AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- the same for a filtered array join, with statistics: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT id, tag, count() AS cnt FROM nation_tags ARRAY JOIN tags AS tag WHERE tag = 'x' GROUP BY id, tag) AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- a join that contains such an input: reordered';
SELECT replaceRegexpAll(extract(explain, '[^│├└─ ].*'), '\\[[^\\]]*\\]', '')
FROM (
    EXPLAIN SELECT count() FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT a.id AS id FROM nation AS a JOIN (SELECT id FROM nation_stats UNION ALL SELECT id FROM nation_stats) AS b ON a.id = b.id GROUP BY a.id) AS n ON n.id = c.nation_id
)
WHERE match(explain, '⋈|⟕|⟖|⟗|⋉|⋊|×') LIMIT 1;

SELECT '-- the results do not depend on the join order';
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7';
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o JOIN customer AS c ON c.id = o.customer_id JOIN nation AS n ON n.id = c.nation_id WHERE n.name = 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.id < 500 LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name != 'n7';
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT JOIN customer AS c ON c.id = o.customer_id AND c.id < 500 LEFT JOIN nation AS n ON n.id = c.nation_id AND n.name != 'n7'
SETTINGS query_plan_optimize_join_order_limit = 0;
SELECT count(), sum(o.id), sum(n.id) FROM customer AS c LEFT JOIN orders AS o ON c.id = o.customer_id AND o.id > 100 RIGHT JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id;
SELECT count(), sum(o.id), sum(n.id) FROM customer AS c LEFT JOIN orders AS o ON c.id = o.customer_id AND o.id > 100 RIGHT JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = c.nation_id
SETTINGS query_plan_optimize_join_order_limit = 0;
SELECT count(), sum(o.id), sum(n.id) FROM customer AS c CROSS JOIN (SELECT * FROM nation WHERE name IN ('n7', 'n8')) AS n JOIN orders AS o ON o.customer_id = c.id AND o.id % 25 = n.id;
SELECT count(), sum(o.id), sum(n.id) FROM customer AS c CROSS JOIN (SELECT * FROM nation WHERE name IN ('n7', 'n8')) AS n JOIN orders AS o ON o.customer_id = c.id AND o.id % 25 = n.id
SETTINGS query_plan_optimize_join_order_limit = 0;
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT SEMI JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = o.id LEFT JOIN customer AS c2 ON c2.id = n.id;
SELECT count(), sum(o.id), sum(n.id) FROM orders AS o LEFT SEMI JOIN customer AS c ON c.id = o.customer_id JOIN (SELECT * FROM nation WHERE name != 'n7') AS n ON n.id = o.id LEFT JOIN customer AS c2 ON c2.id = n.id
SETTINGS query_plan_optimize_join_order_limit = 0;

DROP TABLE orders;
DROP TABLE customer;
DROP TABLE nation;
DROP TABLE nation_stats;
DROP TABLE nation_by_name;
DROP TABLE nation_log;
DROP ROW POLICY policy_06502 ON nation_policy;
DROP TABLE nation_policy;
DROP TABLE nation_tags;
