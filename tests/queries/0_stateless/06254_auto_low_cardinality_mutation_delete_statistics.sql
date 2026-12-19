-- A row-reducing mutation rebuilds the `uniq` statistics of the columns it rewrites. The dictionary of a
-- `LowCardinality` column may keep keys that no row references after the filter, and the statistics must
-- count only the values that are still present: both for a column with automatic `LowCardinality`
-- serialization and for a column of the `LowCardinality` type. One extra default value may be counted.

SET allow_experimental_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_auto_lc_mutation_delete_stats;

CREATE TABLE t_auto_lc_mutation_delete_stats
(
    id UInt64,
    s String STATISTICS(uniq_v2),
    s1 String STATISTICS(uniq),
    lc LowCardinality(String) STATISTICS(uniq_v2),
    lc1 LowCardinality(String) STATISTICS(uniq)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    max_uniq_number_for_low_cardinality = 10,
    min_bytes_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_auto_lc_mutation_delete_stats SELECT number, 'v' || toString(number % 5) AS v, v, v, v FROM numbers(100);
ALTER TABLE t_auto_lc_mutation_delete_stats DELETE WHERE s != 'v1';

SELECT count(), uniqExact(s), uniqExact(s1), uniqExact(lc), uniqExact(lc1) FROM t_auto_lc_mutation_delete_stats;

SELECT column, estimates.cardinality <= 2
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_mutation_delete_stats' AND active AND column IN ('s', 's1', 'lc', 'lc1')
ORDER BY column;

DROP TABLE t_auto_lc_mutation_delete_stats;
