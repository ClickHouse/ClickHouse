-- Two equalities compare the right key `k` with and without its trailing zero byte.
-- The join must build the runtime filter of `l.s = r.k` from the values that this equality compares.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_runtime_filter_exact_values_limit = 1;
SET join_runtime_bloom_filter_built_by_join = 'forced', join_runtime_bloom_filter_bytes = 65536;
SET query_plan_join_swap_table = 0;

SELECT count()
FROM (SELECT toFixedString(toString(number), 8) AS f, concat(toString(number), char(0)) AS s FROM numbers(4096)) AS l
INNER JOIN (SELECT concat(toString(number), char(0)) AS k FROM numbers(4096)) AS r
ON (l.f <=> r.k) AND (l.s = r.k)
SETTINGS join_algorithm = 'grace_hash';
