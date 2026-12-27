-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: the fail point is global for the server.
-- Tag no-fasttest: the Fast test build has no fail points.

-- Several streams of the query pipeline load a bucket of a grace hash join together (`hash_join_layout = 'parallel'`), and one step
-- of that load throws while the other streams are in the middle of it. The query must end with that exception and nothing else,
-- and the same query must work afterwards.

-- Any `max_bytes_in_join` keeps the load of a bucket on one stream, and `tests/config/users.d/limits.yaml` sets it.
SET max_threads = 8, hash_join_layout = 'parallel', join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, query_plan_join_swap_table = 0,
    join_use_nulls = 0, max_bytes_before_external_join = 24000000, max_bytes_ratio_before_external_join = 0, max_bytes_in_join = 0;

-- The fail point is only in the step of a load that several streams share, so the exception also shows that the bucket was loaded this way.
-- The query reads `r.s`: without it the right side is only the key, a bucket is one part, and one stream loads it.
SYSTEM ENABLE FAILPOINT grace_hash_join_fail_in_bucket_load;

SELECT count(), sum(length(r.s)) FROM (SELECT number * 3 AS k FROM numbers(100000)) AS l
INNER JOIN (SELECT number AS k, concat(toString(number), repeat('x', 90)) AS s FROM numbers(400000)) AS r ON l.k = r.k; -- { serverError FAULT_INJECTED }

SYSTEM DISABLE FAILPOINT grace_hash_join_fail_in_bucket_load;

SELECT count(), sum(length(r.s)) FROM (SELECT number * 3 AS k FROM numbers(100000)) AS l
INNER JOIN (SELECT number AS k, concat(toString(number), repeat('x', 90)) AS s FROM numbers(400000)) AS r ON l.k = r.k;

-- A split of the bucket that throws during such a load leaves the bucket without an in-memory join: the other streams of the
-- load must then end with that exception, not use the join. The rows of key 1 make the second bucket outgrow the threshold
-- while it loads, and the split throws.
SYSTEM ENABLE FAILPOINT hash_join_throw_after_data_release;

SELECT count() FROM (SELECT number AS k FROM numbers(10)) AS l
INNER JOIN (SELECT if(number < 400000, number, 1) AS k, toString(number) AS v FROM numbers(4000000)) AS r ON l.k = r.k
SETTINGS max_bytes_before_external_join = '12Mi', max_rows_to_read = 0, max_bytes_to_read = 0; -- { serverError FAULT_INJECTED }

SYSTEM DISABLE FAILPOINT hash_join_throw_after_data_release;
