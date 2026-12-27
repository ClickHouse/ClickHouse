-- The subquery result cache and Bernoulli sampling (`SAMPLE` on a table without a `SAMPLE BY` key) with
-- `bernoulli_sample_seed = 0`, which draws a fresh sample for every query:
--  - a subquery that reads a stored view whose body samples is non-deterministic, although the subquery's own AST has
--    no `SAMPLE` and its read has not drawn the seed yet when its cache is checked;
--  - a deterministic subquery stays cacheable when a sibling subquery of the same query samples with the zero seed: the
--    zero seed drawn for the whole query by the sibling's read is not evidence against it, so it must not throw.
-- The cache is shared between test runs, so only the entries with this test's tag and database are counted.

SET allow_experimental_bernoulli_sample = 1, bernoulli_sample_seed = 0;
-- With parallel replicas the subquery is read by the replicas and its result is not put in the subquery cache at all.
SET enable_parallel_replicas = 0;
SET use_query_cache = 0, query_cache_for_subqueries = 0;
SET enable_reads_from_query_cache = 0, enable_writes_to_query_cache = 1;
SET query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;
SET query_cache_nondeterministic_function_handling = 'throw';
SET query_cache_tag = '06501_bernoulli_sample_subquery_view_query_result_cache';

DROP VIEW IF EXISTS v_bernoulli_sub_qrc_nested;
DROP VIEW IF EXISTS v_bernoulli_sub_qrc;
DROP VIEW IF EXISTS v_bernoulli_sub_qrc_seeded;
DROP TABLE IF EXISTS t_bernoulli_sub_qrc;
CREATE TABLE t_bernoulli_sub_qrc (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_bernoulli_sub_qrc SELECT number FROM numbers(10000) SETTINGS max_insert_threads = 1;
CREATE VIEW v_bernoulli_sub_qrc AS SELECT id FROM t_bernoulli_sub_qrc SAMPLE 0.1;
CREATE VIEW v_bernoulli_sub_qrc_nested AS SELECT id FROM v_bernoulli_sub_qrc;
CREATE VIEW v_bernoulli_sub_qrc_seeded AS SELECT id FROM t_bernoulli_sub_qrc SAMPLE 0.1 SETTINGS bernoulli_sample_seed = 42;

SELECT 'subquery over a sampled view, throw';
SELECT sum(id) > 0 FROM (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_sub_qrc SETTINGS use_query_cache = 1); -- { serverError QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS }

SELECT 'subquery over a view over a sampled view, throw';
SELECT sum(id) > 0 FROM (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_sub_qrc_nested SETTINGS use_query_cache = 1); -- { serverError QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS }

SELECT 'subquery over a sampled view, ignore';
SELECT sum(id) > 0 FROM (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_sub_qrc SETTINGS use_query_cache = 1, query_cache_nondeterministic_function_handling = 'ignore');
SELECT count() FROM system.query_cache WHERE tag = '06501_bernoulli_sample_subquery_view_query_result_cache' AND query LIKE '%' || currentDatabase() || '.v_bernoulli_sub_qrc%';

SELECT 'subquery over a view with an explicit seed in its body: cached';
SELECT sum(id) > 0 FROM (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.v_bernoulli_sub_qrc_seeded SETTINGS use_query_cache = 1);
SELECT count() FROM system.query_cache WHERE tag = '06501_bernoulli_sample_subquery_view_query_result_cache' AND query LIKE '%' || currentDatabase() || '.v_bernoulli_sub_qrc_seeded%';

SELECT 'deterministic subquery next to a zero-seed sampled one: no exception';
SELECT
    (SELECT sum(id) > 0 FROM t_bernoulli_sub_qrc SAMPLE 0.1),
    (SELECT sum(id) FROM t_bernoulli_sub_qrc SETTINGS use_query_cache = 1);

DROP VIEW v_bernoulli_sub_qrc_nested;
DROP VIEW v_bernoulli_sub_qrc;
DROP VIEW v_bernoulli_sub_qrc_seeded;
DROP TABLE t_bernoulli_sub_qrc;
