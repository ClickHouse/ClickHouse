-- Tags: zookeeper

-- A merge that runs before the mutation freezing a default has recorded it in the part must rebuild the projection
-- from the parent part, which reads the frozen default through the pending mutation, instead of merging the
-- projection parts, which would bake in the current default of the table.

SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_frozen_projection_pending SYNC;

CREATE TABLE t_frozen_projection_pending
(
    a UInt64, b UInt64, id UInt64,
    PROJECTION p (SELECT * ORDER BY (a, b))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_projection_pending', 'r1')
ORDER BY (a, id)
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 128, max_replicated_mutations_in_queue = 0;

INSERT INTO t_frozen_projection_pending SELECT 1, number % 1000, number FROM numbers(10000);
ALTER TABLE t_frozen_projection_pending ADD COLUMN y Int64 DEFAULT -1 SETTINGS alter_sync = 2;
ALTER TABLE t_frozen_projection_pending MODIFY COLUMN y DEFAULT -2 SETTINGS alter_sync = 0;
SYSTEM SYNC REPLICA t_frozen_projection_pending;

SELECT 'before merge, base', y FROM t_frozen_projection_pending WHERE a = 1 AND b = 465 GROUP BY y
    SETTINGS optimize_use_projections = 0;
SELECT 'before merge, projection', y FROM t_frozen_projection_pending WHERE a = 1 AND b = 465 GROUP BY y
    SETTINGS optimize_use_projections = 1;

OPTIMIZE TABLE t_frozen_projection_pending FINAL;

SELECT 'after merge, base', y FROM t_frozen_projection_pending WHERE a = 1 AND b = 465 GROUP BY y
    SETTINGS optimize_use_projections = 0;
SELECT 'after merge, projection', y FROM t_frozen_projection_pending WHERE a = 1 AND b = 465 GROUP BY y
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_frozen_projection_pending SYNC;
