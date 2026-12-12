-- Automatic `LowCardinality` serialization: the in-order `uniqExact` compares the first row of a chunk
-- with the last row of the previous one, and consecutive chunks can come from parts with and without
-- the encoding of the same `String` column. With one thread the parts are merged by the sorting key; with
-- several threads the read is split into layers, some of which read a single part.

SET allow_experimental_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET optimize_aggregation_in_order = 1, optimize_read_in_order = 1, enable_parallel_replicas = 0, count_distinct_optimization = 0, max_threads = 1, max_block_size = 100;

DROP TABLE IF EXISTS t_auto_lc_uniq_in_order;

CREATE TABLE t_auto_lc_uniq_in_order
(
    s String STATISTICS(uniq)
)
ENGINE = MergeTree
ORDER BY s
SETTINGS
    max_uniq_number_for_low_cardinality = 1000,
    ratio_of_defaults_for_sparse_serialization = 1,
    min_bytes_for_wide_part = 0,
    auto_statistics_types = 'basic';

SYSTEM STOP MERGES t_auto_lc_uniq_in_order;
INSERT INTO t_auto_lc_uniq_in_order SELECT toString(number % 2) FROM numbers(1000);
INSERT INTO t_auto_lc_uniq_in_order SELECT toString(number % 2 + 20) FROM numbers(1000);
ALTER TABLE t_auto_lc_uniq_in_order MODIFY SETTING max_uniq_number_for_low_cardinality = 0;
INSERT INTO t_auto_lc_uniq_in_order SELECT toString(number % 2 + 10) FROM numbers(1000);
INSERT INTO t_auto_lc_uniq_in_order SELECT toString(number % 2 + 30) FROM numbers(1000);

SELECT 'kinds', groupArray(serialization_kind) FROM
(
    SELECT serialization_kind FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_auto_lc_uniq_in_order' AND active AND column = 's'
    ORDER BY name
);

SELECT 'plan', count() > 0 FROM (EXPLAIN PIPELINE SELECT uniqExact(s) FROM t_auto_lc_uniq_in_order) WHERE explain LIKE '%UniqExactInOrderTransform%';
SELECT 'uniqExact', uniqExact(s) FROM t_auto_lc_uniq_in_order;
SELECT 'uniqExact where', uniqExact(s) FROM t_auto_lc_uniq_in_order WHERE s >= '1';
SELECT 'uniqExact layers', uniqExact(s) FROM t_auto_lc_uniq_in_order SETTINGS max_threads = 8;
SELECT 'uniqExact layers where', uniqExact(s) FROM t_auto_lc_uniq_in_order WHERE s >= '1' SETTINGS max_threads = 8;

DROP TABLE t_auto_lc_uniq_in_order;
