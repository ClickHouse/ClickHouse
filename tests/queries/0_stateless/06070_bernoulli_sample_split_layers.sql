-- Bernoulli sampling (`SAMPLE` on a table without a `SAMPLE BY` key) must apply to the reads that go through ranges
-- pre-split into primary-key layers by `optimizeWindowByLayers` and by `optimizeReadInOrder` for
-- `optimize_aggregation_in_order`. The sample must not depend on the number of threads.

SET enable_parallel_replicas = 0;
SET allow_experimental_bernoulli_sample = 1;
SET bernoulli_sample_seed = 42;

DROP TABLE IF EXISTS t_bernoulli_layers;

CREATE TABLE t_bernoulli_layers (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 256;
INSERT INTO t_bernoulli_layers SELECT number FROM numbers(100000);

SELECT 'window';
WITH
    (SELECT count() FROM (SELECT row_number() OVER (PARTITION BY id ORDER BY id) FROM t_bernoulli_layers SAMPLE 0.1) SETTINGS max_threads = 1) AS single_thread,
    (SELECT count() FROM (SELECT row_number() OVER (PARTITION BY id ORDER BY id) FROM t_bernoulli_layers SAMPLE 0.1) SETTINGS max_threads = 4) AS multi_thread
SELECT single_thread = multi_thread, single_thread < 20000;

SELECT 'uniqExact with aggregation in order';
SET optimize_aggregation_in_order = 1;
WITH
    (SELECT uniqExact(id) FROM t_bernoulli_layers SAMPLE 0.1 SETTINGS max_threads = 1) AS single_thread,
    (SELECT uniqExact(id) FROM t_bernoulli_layers SAMPLE 0.1 SETTINGS max_threads = 4) AS multi_thread
SELECT single_thread = multi_thread, single_thread < 20000;

DROP TABLE t_bernoulli_layers;
