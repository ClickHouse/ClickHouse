-- The statistics of a run must not make the same query fail under a memory limit that it fits in without them.

SET max_threads = 2, optimize_uniq_exact_radix_partitioning = 1, collect_hash_table_stats_during_aggregation = 1,
    max_untracked_memory = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT 'each value is repeated 10 times, close together';
SELECT uniqExact(intDiv(number, 2000000) * 200000 + number % 200000) FROM numbers_mt(40000000) SETTINGS max_memory_usage = '240Mi';
SELECT uniqExact(intDiv(number, 2000000) * 200000 + number % 200000) FROM numbers_mt(40000000) SETTINGS max_memory_usage = '240Mi';

SET max_threads = 1, max_block_size = 65536;

SELECT 'repeated values, then unique ones';
SELECT uniqExact(if(number < 500000, number % 4000, number)) FROM numbers(2500000) SETTINGS max_memory_usage = '36Mi';
SELECT uniqExact(if(number < 500000, number % 4000, number)) FROM numbers(2500000) SETTINGS max_memory_usage = '36Mi';

DROP TABLE IF EXISTS keys;
CREATE TABLE keys (k UInt64) ENGINE = Memory;

SELECT 'the table grows between the runs';
INSERT INTO keys SELECT intDiv(number, 400000) * 100000 + number % 100000 FROM numbers(1600000);
SELECT uniqExact(k) FROM keys SETTINGS max_memory_usage = '25Mi';
INSERT INTO keys SELECT 400000 + intDiv(number, 400000) * 100000 + number % 100000 FROM numbers(1600000);
SELECT uniqExact(k) FROM keys SETTINGS max_memory_usage = '25Mi';

SELECT 'the table shrinks between the runs';
TRUNCATE TABLE keys;
INSERT INTO keys SELECT number % 200000 FROM numbers(2000000);
SELECT uniqExact(k + 1) FROM keys;
TRUNCATE TABLE keys;
INSERT INTO keys VALUES (1);
SELECT uniqExact(k + 1) FROM keys SETTINGS max_memory_usage = '2Mi';

DROP TABLE keys;
