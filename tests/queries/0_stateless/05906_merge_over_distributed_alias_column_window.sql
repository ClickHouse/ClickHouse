-- An `ALIAS` column read through a `Merge` table over a `Distributed` table, in a query with a window
-- function. The shards compute the query up to `WithMergeableState` and send the inputs of the inlined
-- `ALIAS` body instead of the `ALIAS` column, in an order of their own. The column came back empty or
-- with the value of another column whenever the shard header was not narrower than the `Merge` header.
-- Labels are separate statements: a constant in the projection changes the shard header.

DROP TABLE IF EXISTS t_05906_merge_merge;
DROP TABLE IF EXISTS t_05906_merge_def;
DROP TABLE IF EXISTS t_05906_merge_remote;
DROP TABLE IF EXISTS t_05906_merge;
DROP TABLE IF EXISTS t_05906_dist_remote;
DROP TABLE IF EXISTS t_05906_dist;
DROP TABLE IF EXISTS t_05906;

CREATE TABLE t_05906
(
    a UInt64,
    cat LowCardinality(String),
    cur LowCardinality(String),
    dt DateTime,
    kal String ALIAS cat,
    kexp String ALIAS concat(cat, 'X'),
    k2 String ALIAS concat(cat, '+', cur)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_05906 VALUES (1, 'CAT_VAL', 'CUR_VAL', '2024-01-01 00:00:00');

-- Both shards of each cluster read the same table, so every query returns two rows.
CREATE TABLE t_05906_dist AS t_05906 ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_05906, rand());
CREATE TABLE t_05906_dist_remote AS t_05906 ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_05906, rand());
CREATE TABLE t_05906_merge AS t_05906 ENGINE = Merge(currentDatabase(), '^t_05906_dist$');
CREATE TABLE t_05906_merge_remote AS t_05906 ENGINE = Merge(currentDatabase(), '^t_05906_dist_remote$');
CREATE TABLE t_05906_merge_def
(
    a UInt64,
    cat LowCardinality(String),
    cur LowCardinality(String),
    dt DateTime,
    kal String ALIAS concat(cat, 'M')
)
ENGINE = Merge(currentDatabase(), '^t_05906_dist$');
CREATE TABLE t_05906_merge_merge AS t_05906 ENGINE = Merge(currentDatabase(), '^t_05906_merge$');

SELECT 'alias before its sibling';
SELECT kal, cur, row_number() OVER (PARTITION BY a ORDER BY dt DESC) FROM t_05906_merge ORDER BY ALL;

SELECT 'alias after its sibling';
SELECT cur, kal, row_number() OVER (PARTITION BY a ORDER BY dt DESC) FROM t_05906_merge ORDER BY ALL;

SELECT 'expression alias';
SELECT kexp, cur, row_number() OVER (PARTITION BY a ORDER BY dt DESC) FROM t_05906_merge ORDER BY ALL;

SELECT 'alias of two columns alone';
SELECT k2, row_number() OVER (ORDER BY a) FROM t_05906_merge ORDER BY ALL;

SELECT 'alias of two columns and one of them';
SELECT k2, cat, row_number() OVER (ORDER BY a) FROM t_05906_merge ORDER BY ALL;

SELECT 'alias next to its input';
SELECT kal, cat, row_number() OVER (ORDER BY a) FROM t_05906_merge ORDER BY ALL;

SELECT 'remote shard';
SELECT kal, cur, row_number() OVER (ORDER BY a) FROM t_05906_merge_remote ORDER BY ALL;
SELECT k2, row_number() OVER (ORDER BY a) FROM t_05906_merge_remote ORDER BY ALL;

-- The value is computed from the `Merge` table's own `ALIAS` definition, as on every other path.
SELECT 'merge definition';
SELECT cur, kal, row_number() OVER (ORDER BY a) FROM t_05906_merge_def ORDER BY ALL;

SELECT 'duplicate keys';
SELECT cat, kal, k2, count() FROM t_05906_merge GROUP BY cat, kal, k2 ORDER BY ALL
SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, distributed_aggregation_memory_efficient = 1;

SELECT 'no window';
SELECT kal, cur, k2 FROM t_05906_merge ORDER BY ALL;

SELECT 'local table';
SELECT kal, cur, k2, row_number() OVER (ORDER BY a) FROM t_05906 ORDER BY ALL;

SELECT 'merge over merge';
SELECT kal, cur, row_number() OVER (ORDER BY a) FROM t_05906_merge_merge ORDER BY ALL;

DROP TABLE t_05906_merge_merge;
DROP TABLE t_05906_merge_def;
DROP TABLE t_05906_merge_remote;
DROP TABLE t_05906_merge;
DROP TABLE t_05906_dist_remote;
DROP TABLE t_05906_dist;
DROP TABLE t_05906;
