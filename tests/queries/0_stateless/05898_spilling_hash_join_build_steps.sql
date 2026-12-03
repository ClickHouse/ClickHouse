-- Tags: no-parallel, no-fasttest
-- The failpoint is global.

-- A parallel build with a spill threshold ends in steps that the build streams run on their own threads: they insert the
-- last round together, or hand the blocks over to `grace_hash` when it does not fit.

SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';

SELECT 'fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;

SELECT 'spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8, max_bytes_before_external_join = '20Mi';

-- The probe side is empty, so the build stops before it is complete.
SELECT 'empty probe side', count()
FROM (SELECT number AS k FROM numbers(0)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;

SELECT 'limit', count() FROM
(
    SELECT r.v
    FROM (SELECT number AS k FROM numbers(1000000)) AS l
    INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
    LIMIT 10
)
SETTINGS max_threads = 8;

-- Three joins build at once on two threads, so a build stream must wait for its step without holding a thread.
SELECT 'three joins', count(), sum(c.v)
FROM (SELECT number AS k FROM numbers(1000)) AS a
INNER JOIN (SELECT number AS k FROM numbers_mt(500000)) AS b ON a.k = b.k
INNER JOIN (SELECT number AS k FROM numbers_mt(500000)) AS d ON a.k = d.k
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(500000)) AS c ON a.k = c.k
SETTINGS max_threads = 2;

-- An exception while the build streams insert the last round fails the query.
SYSTEM ENABLE FAILPOINT hash_join_throw_in_round_share;
SELECT count()
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT hash_join_throw_in_round_share;

SELECT 'after the failure', count()
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;
