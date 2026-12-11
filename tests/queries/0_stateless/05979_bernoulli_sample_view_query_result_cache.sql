-- A stored view whose body uses Bernoulli sampling (`SAMPLE` on a table without a `SAMPLE BY` key) with
-- `bernoulli_sample_seed = 0` draws a fresh sample for every query, even though the outer query has no `SAMPLE`.
-- The query result cache must treat such a query as non-deterministic. An explicit nonzero seed stays cacheable.
-- The cache is shared between test runs, so the queries name the view with its database and only their entries are counted.

SET allow_experimental_bernoulli_sample = 1;
SET use_query_cache = 0, query_cache_for_subqueries = 0;
SET enable_reads_from_query_cache = 0, enable_writes_to_query_cache = 1;
SET query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;
SET query_cache_nondeterministic_function_handling = 'throw';
SET query_cache_tag = '05979_bernoulli_sample_view_query_result_cache';

DROP VIEW IF EXISTS v_bernoulli_qrc;
DROP TABLE IF EXISTS t_bernoulli_qrc;
CREATE TABLE t_bernoulli_qrc (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_bernoulli_qrc SELECT number FROM numbers(10000);
CREATE VIEW v_bernoulli_qrc AS SELECT id FROM t_bernoulli_qrc SAMPLE 0.1;

SELECT 'zero seed, throw';
SELECT sum(id) > 0 FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_qrc SETTINGS use_query_cache = 1, bernoulli_sample_seed = 0; -- { serverError QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS }

SELECT 'zero seed, ignore';
SELECT sum(id) > 0 FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_qrc SETTINGS use_query_cache = 1, bernoulli_sample_seed = 0, query_cache_nondeterministic_function_handling = 'ignore';
SELECT count() FROM system.query_cache WHERE tag = '05979_bernoulli_sample_view_query_result_cache' AND query LIKE '%' || currentDatabase() || '.v_bernoulli_qrc%';

SELECT 'nonzero seed: cached';
SELECT sum(id) > 0 FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_qrc SETTINGS use_query_cache = 1, bernoulli_sample_seed = 42;
SELECT count() FROM system.query_cache WHERE tag = '05979_bernoulli_sample_view_query_result_cache' AND query LIKE '%' || currentDatabase() || '.v_bernoulli_qrc%';

DROP VIEW v_bernoulli_qrc;
DROP TABLE t_bernoulli_qrc;
