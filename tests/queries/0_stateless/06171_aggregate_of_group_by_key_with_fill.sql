-- Filled rows use the default aggregate value even when the argument is the fill key.
SELECT k, max(k), min(k), any(k), maxIf(k, 1), minIf(k, 1), anyIf(k, 1)
FROM (SELECT number * 2 + 1 AS k FROM numbers(2))
GROUP BY k
ORDER BY k WITH FILL
SETTINGS enable_analyzer = 1, optimize_aggregators_of_group_by_keys = 1,
    empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
