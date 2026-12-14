-- A merge of projection parts that do not record the frozen default of the parent part rebuilds
-- the projection also with `deduplicate_merge_projection_mode = 'ignore'`: otherwise the merged
-- projection would store the current default of the table, and a query served by the projection
-- would disagree with the parent part.

SET mutations_sync = 2, alter_sync = 2, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_frozen_projection_ignore;

CREATE TABLE t_frozen_projection_ignore
(
    a UInt64, b UInt64, id UInt64,
    PROJECTION p (SELECT * ORDER BY (a, b))
)
ENGINE = MergeTree ORDER BY (a, id)
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 128, deduplicate_merge_projection_mode = 'ignore';

INSERT INTO t_frozen_projection_ignore SELECT 1, number % 1000, number FROM numbers(10000);
ALTER TABLE t_frozen_projection_ignore ADD COLUMN c Int64 DEFAULT -1;
ALTER TABLE t_frozen_projection_ignore MODIFY COLUMN c DEFAULT -2;

SELECT 'base', c FROM t_frozen_projection_ignore WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 0;
SELECT 'projection', c FROM t_frozen_projection_ignore WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 1;

OPTIMIZE TABLE t_frozen_projection_ignore FINAL;

SELECT 'after merge, base', c FROM t_frozen_projection_ignore WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 0;
SELECT 'after merge, projection', c FROM t_frozen_projection_ignore WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_frozen_projection_ignore;
