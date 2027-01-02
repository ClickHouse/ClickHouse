SET join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 8, max_block_size = 2053, query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 0;

SELECT 'Skewed key in every block';
SELECT count(), sum(r.v), countIf(r.k = 0)
FROM (SELECT number AS k FROM numbers(4096)) AS l
ALL INNER JOIN
(
    SELECT if(number % 3 = 0, 0, number % 4096) AS k, number AS v
    FROM numbers_mt(262144)
) AS r ON l.k = r.k;

SELECT 'A full join keeps filtered rows and rows with null keys';
SELECT count(), count(l.k), countIf(isNull(l.k)), countIf(isNull(r.v))
FROM (SELECT number AS k FROM numbers(32769)) AS l
ALL FULL JOIN
(
    SELECT if(number % 7 = 0, NULL, number % 32768) AS k, number AS v, number % 5 != 0 AS keep
    FROM numbers_mt(131072)
) AS r ON l.k = r.k AND r.keep
SETTINGS join_use_nulls = 1;

SELECT 'Duplicate string keys across blocks';
SELECT count(), sum(r.v)
FROM (SELECT toString(number) AS k FROM numbers(16384)) AS l
ANY LEFT JOIN
(
    SELECT toString(number % 16384) AS k, number % 16384 + 1 AS v
    FROM numbers_mt(131072)
) AS r ON l.k = r.k
SETTINGS enable_packed_string_keys_in_hash_join = 0, max_bytes_before_external_join = '64Mi';

SELECT 'Null timestamps leave gaps in a time series';
SELECT count(), sum(r.v)
FROM (SELECT toString(number) AS k, toString(number % 3) AS b, toUInt64(65535) AS t FROM numbers(1024)) AS l
ASOF LEFT JOIN
(
    SELECT toString(number % 1024) AS k, toString(number % 3) AS b, if(number % 17 = 0, NULL, number) AS t, number + 1 AS v
    FROM numbers_mt(131072)
) AS r ON l.k = r.k AND l.b = r.b AND l.t >= r.t;

SELECT 'Each half matches a different join clause';
SELECT count(), sum(l.k)
FROM (SELECT number AS k, number + 1 AS b FROM numbers(1024)) AS l
LEFT SEMI JOIN
(
    SELECT number % 4096 + 512 AS k, if(number < 512, number + 1, number + 8192) AS b
    FROM numbers_mt(131072)
) AS r ON l.k = r.k OR l.b = r.b;

SELECT 'The last row of a key in a block replaces the earlier ones';
SELECT count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1024)) AS l
ANY LEFT JOIN
(
    SELECT number % 1024 AS k, number AS v
    FROM numbers(60000)
) AS r ON l.k = r.k
SETTINGS join_any_take_last_row = 1, max_block_size = 65536;

SELECT 'A round without room under the spill threshold moves the join to disk';
SELECT count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(4096)) AS l
ALL INNER JOIN
(
    SELECT number % 4096 AS k, number AS v
    FROM numbers_mt(400000)
) AS r ON l.k = r.k
SETTINGS max_bytes_before_external_join = '14Mi';
