-- Tags: long, no-fasttest, no-random-settings
-- A bucket whose right side is one key can't be split, so it must not be repartitioned on every block.

SET query_plan_join_swap_table = 0, max_threads = 2, max_block_size = 65409, max_memory_usage = '400Mi',
    max_bytes_before_external_join = 0, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 1024,
    max_rows_to_read = 0;

SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT toUInt64(0) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0;

SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT toUInt64(0) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0.5;

SELECT count() FROM numbers(10) AS l LEFT JOIN (SELECT toUInt64(0) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0.5;

SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT toUInt64(0) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5;

-- A `Nullable` key whose values are not NULL is still one key: what counts is the rows the bucket holds, not the type.
SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT toNullable(toUInt64(0)) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5;

SELECT count() FROM numbers(10) AS l LEFT JOIN (SELECT toNullable(toUInt64(0)) AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0.5;

-- Two keys can still be split.
SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT number % 2 AS k FROM numbers(8000000)) AS r ON l.number = r.k
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0.5;

-- Rows with a NULL key part are kept for an outer join but are not in the hash table, they can still be split.
SELECT count() FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(16000000)) AS r ON l.nk = r.nk AND l.id = r.id
SETTINGS join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0.5, max_memory_usage = '200Mi';

SELECT count() FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(16000000)) AS r ON l.nk = r.nk AND l.id = r.id
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5, max_memory_usage = '200Mi';

-- Rows the ON filter rejects are kept for an outer join but are not in the hash table, they can still be split.
SELECT count() FROM numbers(10) AS l
RIGHT JOIN (SELECT number AS id FROM numbers(8000000)) AS r ON l.number = r.id AND r.id = 0
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5, max_memory_usage = '200Mi';

-- `ALL` joins keep the rows with a NULL key part as well, so a bucket of one key can still be split for them.
SELECT count() FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
LEFT ALL JOIN (SELECT if(number = 0, toNullable(toUInt64(0)), NULL) AS nk, number AS id FROM numbers(8000000)) AS r
ON l.nk = r.nk AND l.id = r.id
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5, max_memory_usage = '200Mi';

SELECT count() FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
INNER ALL JOIN (SELECT if(number = 0, toNullable(toUInt64(0)), NULL) AS nk, number AS id FROM numbers(8000000)) AS r
ON l.nk = r.nk AND l.id = r.id
SETTINGS join_algorithm = 'grace_hash', max_bytes_ratio_before_external_join = 0.5, max_memory_usage = '200Mi';

-- A bucket of one key that is loaded from disk is not split either.
SELECT count(), sum(r.v) FROM (SELECT number + 1018 AS k FROM numbers(1)) AS l
INNER JOIN (SELECT number % 1 + 1018 AS k, number AS v FROM numbers(2000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', max_threads = 4, max_block_size = 65536, max_bytes_in_join = 0,
    grace_hash_join_initial_buckets = 2, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 8000000;
