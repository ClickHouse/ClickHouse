-- A frozen default recorded in a part must be used also when a query is served by a projection
-- of the part, and when the projection parts are merged.

SET mutations_sync = 2, alter_sync = 2, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_frozen_projection;

CREATE TABLE t_frozen_projection
(
    a UInt64, b UInt64, id UInt64,
    PROJECTION p (SELECT * ORDER BY (a, b))
)
ENGINE = MergeTree ORDER BY (a, id)
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 128;

INSERT INTO t_frozen_projection SELECT 1, number % 1000, number FROM numbers(10000);
ALTER TABLE t_frozen_projection ADD COLUMN c Int64 DEFAULT -1;
ALTER TABLE t_frozen_projection MODIFY COLUMN c DEFAULT -2;

SELECT 'base', c FROM t_frozen_projection WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 0;
SELECT 'projection', c FROM t_frozen_projection WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 1;

INSERT INTO t_frozen_projection (a, b, id) SELECT 1, number % 1000, number FROM numbers(10000, 1000);

SELECT 'before merge', c, count() FROM t_frozen_projection WHERE a = 1 AND b = 465 GROUP BY c ORDER BY c
    SETTINGS optimize_use_projections = 1;

OPTIMIZE TABLE t_frozen_projection FINAL;

SELECT 'after merge, base', c, count() FROM t_frozen_projection WHERE a = 1 AND b = 465 GROUP BY c ORDER BY c
    SETTINGS optimize_use_projections = 0;
SELECT 'after merge, projection', c, count() FROM t_frozen_projection WHERE a = 1 AND b = 465 GROUP BY c ORDER BY c
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_frozen_projection;

-- The `DEFAULT` of a requested column depends on a frozen column that the query does not request.

DROP TABLE IF EXISTS t_frozen_projection_dependent;

CREATE TABLE t_frozen_projection_dependent
(
    a UInt64, b UInt64, id UInt64,
    PROJECTION p (SELECT * ORDER BY (a, b))
)
ENGINE = MergeTree ORDER BY (a, id)
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 128;

INSERT INTO t_frozen_projection_dependent SELECT 1, number % 1000, number FROM numbers(10000);
ALTER TABLE t_frozen_projection_dependent ADD COLUMN y Int64 DEFAULT -1, ADD COLUMN z Int64 DEFAULT y - 10;
ALTER TABLE t_frozen_projection_dependent MODIFY COLUMN y DEFAULT -2;

SELECT 'dependent, base', z FROM t_frozen_projection_dependent WHERE a = 1 AND b = 465 GROUP BY z
    SETTINGS optimize_use_projections = 0;
SELECT 'dependent, projection', z FROM t_frozen_projection_dependent WHERE a = 1 AND b = 465 GROUP BY z
    SETTINGS optimize_use_projections = 1;

OPTIMIZE TABLE t_frozen_projection_dependent FINAL;

SELECT 'dependent, after merge, base', z FROM t_frozen_projection_dependent WHERE a = 1 AND b = 465 GROUP BY z
    SETTINGS optimize_use_projections = 0;
SELECT 'dependent, after merge, projection', z FROM t_frozen_projection_dependent WHERE a = 1 AND b = 465 GROUP BY z
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_frozen_projection_dependent;
