-- One right block with 60,000 distinct dictionary values, about 2 MB. The spill threshold is 1 MB, so the join splits it. Each split
-- must also free the values that moved to the other buckets. Otherwise the join never fits, and the files of its buckets fill the memory.
SET hash_join_layout = 'serial', max_threads = 1, max_block_size = 65409, max_memory_usage = 268435456,
    max_bytes_before_external_join = 1000000, max_bytes_ratio_before_external_join = 0, grace_hash_join_initial_buckets = 1,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

SELECT count(), sum(r.v) FROM
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k FROM numbers(10)
) AS l
INNER JOIN
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k, number AS v FROM numbers(60000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash';

SELECT count(), sum(r.v) FROM
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k FROM numbers(10)
) AS l
INNER JOIN
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k, number AS v FROM numbers(60000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash';

-- The dictionary is inside a tuple.
SELECT count(), sum(length(r.v.1)) FROM (SELECT number AS k FROM numbers(10)) AS l
INNER JOIN
(
    SELECT number AS k, tuple(toLowCardinality(toString(number) || repeat('x', 20))) AS v FROM numbers(60000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash';

-- The second block arrives after the first split.
SELECT count(), sum(r.v) FROM
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k FROM numbers(10)
) AS l
INNER JOIN
(
    SELECT toLowCardinality(toString(number) || repeat('x', 20)) AS k, number AS v FROM numbers(130000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash';

-- 1,000 long values, each in many rows: a part has more rows than the dictionary has values, but uses only some of them.
SELECT count(), sum(r.v) FROM
(
    SELECT toLowCardinality(toString(number) || repeat('x', 2000)) AS k FROM numbers(10)
) AS l
INNER JOIN
(
    SELECT toLowCardinality(toString(number % 1000) || repeat('x', 2000)) AS k, number AS v FROM numbers(60000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash';
