-- A join that builds the Bloom filter of a runtime filter itself does not take over a filter on a tuple key:
-- the stream filter hashes a tuple by its elements, the join hashes the bytes of the key.

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build;

CREATE TABLE probe (k Tuple(UInt64, UInt64)) ENGINE = Memory;
CREATE TABLE build (k Tuple(UInt64, UInt64)) ENGINE = Memory;
INSERT INTO probe VALUES ((1, 10)), ((2, 20)), ((3, 30));
INSERT INTO build VALUES ((1, 10)), ((2, 20));
SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k = b.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 1048576, max_bytes_ratio_before_external_join = 0,
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, join_runtime_filter_min_probe_rows = 0,
    enable_join_runtime_filters = 1, join_runtime_bloom_filter_built_by_join = 'forced';
SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 0, join_runtime_filter_min_probe_rows = 0,
    enable_join_runtime_filters = 1, join_runtime_bloom_filter_built_by_join = 'forced';
SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k.1 = b.k.1 AND p.k.2 = b.k.2
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 1048576, max_bytes_ratio_before_external_join = 0,
    query_plan_join_swap_table = 0, join_runtime_filter_min_probe_rows = 0,
    enable_join_runtime_filters = 1, join_runtime_bloom_filter_built_by_join = 'forced', join_runtime_filter_exact_values_limit = 0;

DROP TABLE probe;
DROP TABLE build;
