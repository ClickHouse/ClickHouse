SET query_plan_convert_distinct_to_aggregation = 1;
SET force_distinct_to_aggregation = 0;
SET optimize_distinct_in_order = 0;
SET query_plan_remove_redundant_distinct = 0;
SET max_threads = 1;
SET max_bytes_before_external_distinct = 0;
SET max_bytes_ratio_before_external_distinct = 0;

-- Reconstructing negative zero from the normalized key would change the sign of the reciprocal.
SELECT sum(1 / k), groupArray(reinterpretAsUInt64(k))
FROM (SELECT DISTINCT materialize(-0.) AS k FROM numbers(2));

-- Force mode must also preserve the sign of zero inside `Nullable`.
SET force_distinct_to_aggregation = 1;
SELECT sum(1 / k) FROM (SELECT DISTINCT toNullable(materialize(-0.)) AS k FROM numbers(2));

-- An array and a variable-width composite key both use a 128-bit hash in the set.
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT [number] FROM numbers(10));
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT number, toString(number) FROM numbers(10));

-- A packed composite key can still use aggregation. A floating-point constant is restored separately.
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT number, toUInt32(number), -0. FROM numbers(10));
