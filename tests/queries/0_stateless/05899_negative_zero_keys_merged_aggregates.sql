-- `-0.` and `0.` are the same key of `GROUP BY` also when a projection answers it with blocks that are only merged.

SET optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection = 0;

DROP TABLE IF EXISTS nz_partition_expression;
DROP TABLE IF EXISTS nz_aggregate_projection;

CREATE TABLE nz_partition_expression (c0 Int32) ENGINE = MergeTree PARTITION BY c0 ORDER BY tuple();
INSERT INTO nz_partition_expression VALUES (-1), (0), (1);

SELECT '_minmax_count_projection';
SELECT count() FROM (EXPLAIN SELECT c0 * -0. AS v, count() FROM nz_partition_expression GROUP BY v) WHERE explain ILIKE '%_minmax_count_projection%';
SELECT abs(v), c FROM (SELECT c0 * -0. AS v, count() AS c FROM nz_partition_expression GROUP BY v);
SELECT count() FROM (SELECT c0 * -0. AS v FROM nz_partition_expression GROUP BY v);
SELECT abs(v), c FROM (SELECT c0 * -0. AS v, count() AS c FROM nz_partition_expression GROUP BY v) SETTINGS optimize_use_implicit_projections = 0;

CREATE TABLE nz_aggregate_projection (c0 Int32, x UInt8, PROJECTION p (SELECT c0, count() GROUP BY c0)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO nz_aggregate_projection VALUES (-1, 1), (0, 1), (1, 1);

SELECT 'aggregate projection';
SELECT abs(v), c FROM (SELECT c0 * -0. AS v, count() AS c FROM nz_aggregate_projection GROUP BY v) SETTINGS force_optimize_projection = 1;
SELECT abs(v), c FROM (SELECT c0 * -0. AS v, count() AS c FROM nz_aggregate_projection GROUP BY v) SETTINGS optimize_use_projections = 0;

DROP TABLE nz_partition_expression;
DROP TABLE nz_aggregate_projection;
