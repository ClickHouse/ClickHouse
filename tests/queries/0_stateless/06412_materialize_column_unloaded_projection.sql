-- `MATERIALIZE COLUMN` must rebuild a projection that is stored in the part but was not loaded
-- (its definition was absent from the metadata when the part was attached).

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_unloaded_proj;

CREATE TABLE t_unloaded_proj
(
    id UInt64, a UInt64,
    c UInt64 MATERIALIZED a * 10,
    PROJECTION p (SELECT a, c ORDER BY a)
) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_unloaded_proj (id, a) VALUES (1, 5);
ALTER TABLE t_unloaded_proj DETACH PARTITION tuple();
ALTER TABLE t_unloaded_proj DROP PROJECTION p;
ALTER TABLE t_unloaded_proj ATTACH PARTITION tuple();
ALTER TABLE t_unloaded_proj ADD PROJECTION p (SELECT a, c ORDER BY a);
ALTER TABLE t_unloaded_proj MODIFY COLUMN c UInt64 MATERIALIZED a * 100;
ALTER TABLE t_unloaded_proj MATERIALIZE COLUMN c;

SELECT a, c FROM t_unloaded_proj SETTINGS optimize_use_projections = 0;
SELECT a, c FROM t_unloaded_proj ORDER BY a SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_unloaded_proj;

-- The same for a projection over a column reset by a column TTL driven by the materialized column:
-- the sibling `a` must be fed into the mutation and the unloaded projection rebuilt from the reset `y`.
DROP TABLE IF EXISTS t_unloaded_proj_ttl;

CREATE TABLE t_unloaded_proj_ttl
(
    a UInt64, b String,
    c DateTime MATERIALIZED toDateTime(4000000000),
    y UInt64 TTL c + INTERVAL 1 SECOND,
    PROJECTION p (SELECT a, y ORDER BY a)
) ENGINE = MergeTree ORDER BY b
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_unloaded_proj_ttl (a, b, y) VALUES (5, 'x', 100);
ALTER TABLE t_unloaded_proj_ttl DETACH PARTITION tuple();
ALTER TABLE t_unloaded_proj_ttl DROP PROJECTION p;
ALTER TABLE t_unloaded_proj_ttl ATTACH PARTITION tuple();
ALTER TABLE t_unloaded_proj_ttl ADD PROJECTION p (SELECT a, y ORDER BY a);
ALTER TABLE t_unloaded_proj_ttl MODIFY COLUMN c DateTime MATERIALIZED toDateTime(1000000000);
ALTER TABLE t_unloaded_proj_ttl MATERIALIZE COLUMN c;

SELECT a, y FROM t_unloaded_proj_ttl SETTINGS optimize_use_projections = 0;
SELECT a, y FROM t_unloaded_proj_ttl ORDER BY a SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_unloaded_proj_ttl;
