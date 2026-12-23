-- Tags: no-random-settings, no-random-merge-tree-settings
-- no-random-settings, no-random-merge-tree-settings: the plan depends on them

-- plan passes look through every ARRAY JOIN, index analysis only through one that a DAG gives exactly

SET max_threads = 8, enable_parallel_replicas = 0, explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_aj_dag;
CREATE TABLE t_aj_dag (k UInt32, arr Array(UInt32), brr Array(UInt32), m Map(String, UInt32), INDEX i_arr arr TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() PARTITION BY k % 8 SETTINGS index_granularity = 64;
INSERT INTO t_aj_dag SELECT number % 32, [number, number + 1], range(number % 4), map('a', number) FROM numbers(10000);

SELECT '-- DISTINCT by a table column reads each partition through its own port';
SELECT countIf(explain LIKE '%separate port%') FROM (EXPLAIN actions = 1 SELECT DISTINCT k FROM t_aj_dag ARRAY JOIN arr AS x);
SELECT countIf(explain LIKE '%separate port%') FROM (EXPLAIN actions = 1 SELECT DISTINCT k FROM t_aj_dag LEFT ARRAY JOIN arr AS x);
SELECT countIf(explain LIKE '%separate port%') FROM (EXPLAIN actions = 1 SELECT DISTINCT k FROM t_aj_dag LEFT ARRAY JOIN m AS x);
SELECT countIf(explain LIKE '%separate port%') FROM (EXPLAIN actions = 1 SELECT DISTINCT k FROM t_aj_dag ARRAY JOIN arr AS x, brr AS y SETTINGS enable_unaligned_array_join = 1);

SELECT '-- the bloom filter is used for the aligned and the LEFT join only';
SELECT countIf(explain LIKE '%Name: i_arr%') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_aj_dag ARRAY JOIN arr AS x WHERE x = 5000);
SELECT countIf(explain LIKE '%Name: i_arr%') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_aj_dag LEFT ARRAY JOIN arr AS x WHERE x = 5000);
SELECT countIf(explain LIKE '%Name: i_arr%') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_aj_dag ARRAY JOIN arr AS x, brr AS y WHERE x = 5000 SETTINGS enable_unaligned_array_join = 1);

SELECT '-- an unaligned join pads the shorter array, so a filter on the default value must read all rows';
SELECT count() FROM t_aj_dag ARRAY JOIN arr AS x, brr AS y WHERE x = 0 SETTINGS enable_unaligned_array_join = 1;

DROP TABLE t_aj_dag;

SELECT '-- the padding of a LEFT join is not taken for a key that is the same function';
DROP TABLE IF EXISTS t_aj_dag_pad;
CREATE TABLE t_aj_dag_pad (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple() PARTITION BY length(emptyArrayToSingle(a));
INSERT INTO t_aj_dag_pad SELECT range(1 + number % 8) FROM numbers(4096);
SELECT countIf(explain LIKE '%Skip stream merging: 1%') FROM (EXPLAIN actions = 1 SELECT DISTINCT x, emptyArrayToSingle(a) FROM t_aj_dag_pad LEFT ARRAY JOIN a AS x SETTINGS force_distinct_partitions_independently = 1);
DROP TABLE t_aj_dag_pad;
