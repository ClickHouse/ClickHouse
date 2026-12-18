-- In legacy mode `max_rows_in_join` spills, also with a spill threshold. The join switches to `grace_hash` with 2 buckets of
-- 150000 keys each, one more than the limit, so each bucket must split before its hash table is used: 4 buckets at least.
SET max_threads = 1, max_block_size = 120000, max_rows_in_join = 149999, legacy_join_size_limits_trigger_spilling = 1;
SET max_bytes_before_external_join = 9000000, max_bytes_ratio_before_external_join = 0, grace_hash_join_initial_buckets = 2;
SET join_algorithm = 'hash', hash_join_layout = 'serial', query_plan_join_swap_table = 0, enable_join_runtime_filters = 0;
SET collect_hash_table_stats_during_joins = 0, enable_join_fixed_hash_table_conversion = 0;

SELECT count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(300000)) AS l ALL INNER JOIN (SELECT number AS k, number AS v FROM numbers(300000)) AS r USING (k);

SELECT toFloat64(extract(explain, 'buckets ([0-9.]+)')) >= 4 FROM
(
    EXPLAIN ANALYZE
    SELECT count(), sum(r.v)
    FROM (SELECT number AS k FROM numbers(300000)) AS l ALL INNER JOIN (SELECT number AS k, number AS v FROM numbers(300000)) AS r USING (k)
)
WHERE explain LIKE '%buckets%';
