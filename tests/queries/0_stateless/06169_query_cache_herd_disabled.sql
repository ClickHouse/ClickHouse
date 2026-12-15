SET enable_analyzer = 1, parallel_replicas_plan_based = 0;

-- With coalescing disabled the enclosing query still owns cache finalization.
-- An exception after scalar evaluation must leave no entry for the subquery.
SELECT number, (SELECT avg(number) FROM numbers(1, 100)), throwIf(number = 1)
FROM numbers(1, 3)
SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, query_cache_herd_wait_timeout = 0,
         query_cache_tag = '06169_query_cache_herd_disabled'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT count() FROM system.query_cache WHERE tag = '06169_query_cache_herd_disabled';
