-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-parallel-replicas: the test only checks query plans, which parallel replicas change
SET explain_query_plan_default = 'legacy';
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1; -- CI may inject 0, which would skip grouping/reordering and produce no PREWHERE output

DROP TABLE IF EXISTS prewhere_stats_group;
CREATE TABLE prewhere_stats_group (
    a UInt64 STATISTICS(tdigest, countmin),
    b UInt64 STATISTICS(countmin)
) ENGINE = MergeTree ORDER BY tuple()
-- Pin compact parts whose columns share compressed blocks (no per-column sizes) so PREWHERE ordering is by selectivity alone, stable under CI-randomized part-type/serialization settings.
SETTINGS min_bytes_for_wide_part = 1000000000000, min_rows_for_wide_part = 1000000000000, compress_per_column_in_compact_parts = 0, enable_adaptive_codec_selection = 0;

INSERT INTO prewhere_stats_group SELECT number, number % 200 FROM numbers(5000) SETTINGS materialize_statistics_on_insert = 1;

ALTER TABLE prewhere_stats_group MATERIALIZE STATISTICS all;

SET use_statistics = 1;

SELECT trimLeft(explain) FROM (
    EXPLAIN PLAN actions = 1 SELECT count() FROM prewhere_stats_group WHERE a > 2500 AND b = 1 AND a < 2502
) WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE prewhere_stats_group;
