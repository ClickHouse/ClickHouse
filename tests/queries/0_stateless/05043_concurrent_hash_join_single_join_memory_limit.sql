-- Tags: no-tsan, no-asan, no-msan, no-ubsan, no-sanitize-coverage, no-parallel-replicas
-- no sanitizers -- the memory a hash join's parallel layout needs is unpredictable with sanitizers

SET max_threads = 256, join_algorithm = 'hash';

-- Keep the parallel layout even when an earlier run left a small row estimate.
SET hash_join_layout = 'parallel';

-- Planning the join allocates less than the 4 MiB a thread may leave uncharged, yet it must count against
-- `max_memory_usage`, so `max_untracked_memory` stays at its default.
-- The limit is on this query only: a session-wide limit would also apply to the `SET` below.
EXPLAIN
SELECT count() FROM (SELECT number AS id, number AS val FROM numbers(1)) AS a
INNER JOIN (SELECT number AS id, number AS val FROM numbers(1)) AS b USING (id)
SETTINGS max_memory_usage = '64Ki'; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- A bucket of the parallel layout gets its cells at the first insert of its slot, so planning the join fits in 1 MiB.
SET max_memory_usage = '1Mi';
SELECT count() > 0 FROM (
    EXPLAIN
    SELECT count() FROM (SELECT number AS id, number AS val FROM numbers(1)) AS a
    INNER JOIN (SELECT number AS id, number AS val FROM numbers(1)) AS b USING (id)
);
