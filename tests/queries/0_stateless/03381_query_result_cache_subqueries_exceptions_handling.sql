-- Tags: no-parallel, no-parallel-replicas
-- Tag no-parallel: Messes with internal cache
-- Tag no-parallel-replicas: Subquery results are not cached in plans built for plan-based parallel replicas

SYSTEM DROP QUERY CACHE;

-- If an exception is thrown during query execution, results for sub-queries can (not necessarily) appear in QC
SELECT throwIf(1), * FROM (SELECT avg(number) FROM numbers(1, 100)) SETTINGS use_query_cache = true, query_cache_for_subqueries = true; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- Zero records
SELECT COUNT(*) FROM system.query_cache;

-- If an exception is thrown during query execution, results for sub-queries can (not necessarily) appear in QC
SELECT number, (SELECT avg(number) FROM numbers(1, 100)), throwIf(1) FROM numbers(1, 3)
SETTINGS use_query_cache = true, query_cache_for_subqueries = true; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- One record: the scalar sub-query is evaluated completely (and its result is stored) before the outer query throws
SELECT COUNT(*) FROM system.query_cache;

SYSTEM DROP QUERY CACHE;
