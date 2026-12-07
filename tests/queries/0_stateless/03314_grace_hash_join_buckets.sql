DROP TABLE IF EXISTS t0;
CREATE TABLE t0 (c0 Int) ENGINE = Memory();
SELECT 1 FROM t0 JOIN t0 tx ON tx.c0 = t0.c0 SETTINGS join_algorithm = 'grace_hash', grace_hash_join_max_buckets = 0; -- { clientError BAD_ARGUMENTS }

-- The first split of one bucket goes to the number of buckets that the rows of the right side need, when they are
-- estimated (a table) or counted by a previous run of the join. Without that, the bucket count doubles.
SET grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 1024, max_threads = 1, max_block_size = 4096,
    max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 20000000, query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 64, query_plan_optimize_join_order_randomize = 0, enable_parallel_replicas = 0,
    collect_hash_table_stats_during_joins = 1, max_entries_for_hash_table_stats = 10000, temporary_files_buffer_size = 65536;

CREATE TABLE t_right (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_right SELECT number, toString(number) FROM numbers(500000);
CREATE TABLE t_small (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_small SELECT number, toString(number) FROM numbers(300000);

SELECT 'grace_hash, estimated from the table';
SELECT
    (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN t_right AS r ON l.number = r.k SETTINGS join_algorithm = 'grace_hash')
        WHERE explain LIKE '%rehashes%')
    < (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN t_right AS r ON l.number = r.k
        SETTINGS join_algorithm = 'grace_hash', query_plan_optimize_join_order_limit = 0)
        WHERE explain LIKE '%rehashes%');

-- The bytes per row are taken before the block that took the bucket to the threshold, so the estimate does not start
-- with more buckets than doubling ends with.
SELECT 'grace_hash, no more buckets than by doubling';
SELECT
    (SELECT toUInt32(extract(explain, 'buckets ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(300000) AS l JOIN t_small AS r ON l.number = r.k SETTINGS join_algorithm = 'grace_hash')
        WHERE explain LIKE '%buckets%')
    <= (SELECT toUInt32(extract(explain, 'buckets ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(300000) AS l JOIN t_small AS r ON l.number = r.k
        SETTINGS join_algorithm = 'grace_hash', query_plan_optimize_join_order_limit = 0)
        WHERE explain LIKE '%buckets%');

SELECT 'hash switched to grace_hash, counted by a run in memory';
SELECT count() FROM numbers(500000) AS l JOIN (SELECT number AS k, toString(number) AS v FROM numbers(500017)) AS r
    ON l.number = r.k SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0;
SELECT
    (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN (SELECT number AS k, toString(number) AS v FROM numbers(500017)) AS r
        ON l.number = r.k SETTINGS join_algorithm = 'hash')
        WHERE explain LIKE '%rehashes%')
    < (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN (SELECT number AS k, toString(number) AS v FROM numbers(500017)) AS r
        ON l.number = r.k SETTINGS join_algorithm = 'hash', collect_hash_table_stats_during_joins = 0)
        WHERE explain LIKE '%rehashes%');

-- Here the hash table doubles past the threshold when the bucket splits, which leaves no room for the write buffers of
-- more buckets, so the bucket count doubles.
SELECT 'grace_hash, bucket over the threshold';
SELECT
    (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN t_right AS r ON l.number = r.k
        SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 16000000)
        WHERE explain LIKE '%rehashes%')
    = (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(500000) AS l JOIN t_right AS r ON l.number = r.k
        SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 16000000, query_plan_optimize_join_order_limit = 0)
        WHERE explain LIKE '%rehashes%');

-- Four keys that stay in one bucket modulo 4 overflow on the last two of three blocks of 250000 rows. The doublings that the
-- first split takes at once are skipped at the bucket limit later, so the join completes, as it does by doubling.
SELECT 'grace_hash, keys that do not separate, at the bucket limit';
SELECT count(), sum(r.id) FROM numbers(20) AS l JOIN (SELECT [2, 7, 8, 13][number % 4 + 1] AS k, number AS id FROM numbers(750000)) AS r
    ON l.number = r.k SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0, max_block_size = 250000;
SELECT count(), sum(r.id) FROM numbers(20) AS l JOIN (SELECT [2, 7, 8, 13][number % 4 + 1] AS k, number AS id FROM numbers(750000)) AS r
    ON l.number = r.k SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 20000000, grace_hash_join_max_buckets = 4,
    max_block_size = 250000;
SELECT
    (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count(), sum(r.id) FROM numbers(20) AS l JOIN (SELECT [2, 7, 8, 13][number % 4 + 1] AS k, number AS id FROM numbers(750000)) AS r
        ON l.number = r.k SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 20000000, grace_hash_join_max_buckets = 4,
        max_block_size = 250000)
        WHERE explain LIKE '%rehashes%')
    < (SELECT toUInt32(extract(explain, 'rehashes ([0-9]+)')) FROM (EXPLAIN ANALYZE
        SELECT count(), sum(r.id) FROM numbers(20) AS l JOIN (SELECT [2, 7, 8, 13][number % 4 + 1] AS k, number AS id FROM numbers(750000)) AS r
        ON l.number = r.k SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 20000000, grace_hash_join_max_buckets = 4,
        max_block_size = 250000, collect_hash_table_stats_during_joins = 0)
        WHERE explain LIKE '%rehashes%');

DROP TABLE t_right;
DROP TABLE t_small;
