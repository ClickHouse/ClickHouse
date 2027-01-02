SET max_threads = 1, max_rows_to_group_by = 0, enable_group_by_top_k_optimization = 1;
SET group_by_top_k_optimization_observation_rows = 0, query_plan_max_limit_for_top_k_optimization = 1000;

-- With `LIMIT 3` the first two trims keep the last three inserted keys.
-- A later out-of-order insert requires selection, and retained keys repeat after compaction.
SELECT k, count()
FROM (SELECT arrayJoin(CAST([-5, -4, -3, -2, -1, -3, -3, 0, 1, 1, -5, 3, 2, 2, 2, 0, -2, 1], 'Array(Int64)')) AS k)
GROUP BY k ORDER BY k DESC LIMIT 3;

-- Improving unsigned keys in the opposite direction. Revisit the survivors of each trim.
SELECT k, sum(number)
FROM (SELECT number, toUInt64(1000 - intDiv(number % 1000, 2)) AS k FROM numbers(3000))
GROUP BY k ORDER BY k LIMIT 3;
