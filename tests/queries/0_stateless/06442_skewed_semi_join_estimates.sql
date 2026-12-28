-- https://github.com/ClickHouse/ClickHouse/issues/146579
SET explain_query_plan_default = 'pretty';
SET enable_cascades_optimizer = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET join_algorithm = 'hash';
SET query_plan_optimize_join_order_algorithm = 'dpsub';
SET query_plan_optimize_join_order_conflict_detector = 'c';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET enable_join_transitive_predicates = 1;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;

CREATE TABLE vertices (id UInt32, neg_id Int32) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE edges (src UInt32, dst UInt32, neg_dst Int32) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO vertices SELECT number, -toInt32(number) FROM numbers(10000);
INSERT INTO edges
SELECT number % 10000, if(number < 120000, number % 20, number % 10000) AS dst, -toInt32(dst) FROM numbers(360000);

-- The 20 most popular destinations receive 120480 edges. All of them survive the first
-- `SEMI JOIN`, so both hash tables should be built from vertices.
SELECT countIf(explain LIKE '%Type: left%'), countIf(explain LIKE '%Type: right%')
FROM (
    EXPLAIN actions = 1 SELECT count(), sum(e.src), sum(e.dst)
    FROM edges AS e
    LEFT SEMI JOIN vertices AS a ON e.dst = a.id
    LEFT SEMI JOIN vertices AS b ON e.src = b.id
    WHERE e.dst < 20
);

-- Mirroring the destination keys puts the concentration near the maximum of a signed column.
SELECT countIf(explain LIKE '%Type: left%'), countIf(explain LIKE '%Type: right%')
FROM (
    EXPLAIN actions = 1 SELECT count(), sum(e.src), sum(e.neg_dst)
    FROM edges AS e
    LEFT SEMI JOIN vertices AS a ON e.neg_dst = a.neg_id
    LEFT SEMI JOIN vertices AS b ON e.src = b.id
    WHERE e.neg_dst > -20
);

-- The same range on the uniformly distributed sources selects just 720 edges.
-- Building the second hash table from the matching edges is cheaper here.
SELECT countIf(explain LIKE '%Type: left%'), countIf(explain LIKE '%Type: right%')
FROM (
    EXPLAIN actions = 1 SELECT count(), sum(e.src), sum(e.dst)
    FROM edges AS e
    LEFT SEMI JOIN vertices AS a ON e.src = a.id
    LEFT SEMI JOIN vertices AS b ON e.dst = b.id
    WHERE e.src < 20
);

DROP TABLE edges;
DROP TABLE vertices;
