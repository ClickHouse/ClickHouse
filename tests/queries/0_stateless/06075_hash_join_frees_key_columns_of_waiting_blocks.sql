-- The joins store no right key column, so each waiting block keeps its keys for the insert, and only a round frees them. A
-- join that cannot spill runs a round before the next block would not fit next to them, and fits in the memory limit.

SET join_algorithm = 'hash', max_threads = 1, max_block_size = 32768;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 0, max_memory_usage = 80000000;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

SELECT count(), sum(r.v)
FROM (SELECT toFixedString('0', 1000) AS k) AS l
INNER JOIN (SELECT toFixedString(toString(number % 100), 1000) AS k, number AS v FROM numbers(100000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'parallel';

SELECT count(), sum(r.v)
FROM (SELECT toFixedString('0', 1000) AS k) AS l
INNER JOIN (SELECT toFixedString(toString(number % 100), 1000) AS k, number AS v FROM numbers(100000)) AS r ON l.k = r.k
SETTINGS hash_join_layout = 'serial';

-- A `LowCardinality` key joined with a `String` one is converted to a full column.
SELECT count(), sum(r.v)
FROM (SELECT concat('0', repeat('x', 1000)) AS k) AS l
INNER JOIN (SELECT toLowCardinality(concat(toString(number % 100), repeat('x', 1000))) AS k, number AS v FROM numbers(100000)) AS r
    ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0;

-- A join whose spill threshold is far above the memory limit runs the same round. Both keys are `LowCardinality`.
SELECT count(), sum(r.v)
FROM (SELECT toLowCardinality(concat('0', repeat('x', 1000))) AS k) AS l
INNER JOIN (SELECT toLowCardinality(concat(toString(number % 100), repeat('x', 1000))) AS k, number AS v FROM numbers(100000)) AS r
    ON l.k = r.k
SETTINGS hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0, max_bytes_before_external_join = 1000000000;
