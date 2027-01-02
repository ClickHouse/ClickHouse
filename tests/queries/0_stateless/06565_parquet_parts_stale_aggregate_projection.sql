-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A mutation of a `Parquet` part rewrites all its columns, so `MATERIALIZE PROJECTION` rebuilds a stale aggregate
-- projection whose changed `ALIAS` reads a column added later with a `DEFAULT`.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS aggregate_projection;
CREATE TABLE aggregate_projection
(
    a UInt64,
    b UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, sum(c) GROUP BY a)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_rows_for_parquet_part = 1, min_bytes_for_full_part_storage = 0;

INSERT INTO aggregate_projection (a, b) VALUES (1, 100);
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'aggregate_projection' AND active;

ALTER TABLE aggregate_projection ADD COLUMN d UInt64 DEFAULT 7;
ALTER TABLE aggregate_projection MODIFY COLUMN c UInt64 ALIAS d + 1;
ALTER TABLE aggregate_projection MATERIALIZE PROJECTION p SETTINGS mutations_sync = 1;

SELECT a, sum(c) FROM aggregate_projection WHERE a = 1 GROUP BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE aggregate_projection;
