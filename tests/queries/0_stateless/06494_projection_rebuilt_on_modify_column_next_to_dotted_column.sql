-- A mutation rebuilds a projection computed from a column `x` that the part does not store, also if the part stores a column `x.v`,
-- which is not a part of `x`.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_modify;
CREATE TABLE t_modify (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_modify SELECT number FROM numbers(3);
ALTER TABLE t_modify ADD COLUMN x UInt8;
ALTER TABLE t_modify ADD COLUMN `x.v` UInt8 DEFAULT 1;
ALTER TABLE t_modify MATERIALIZE COLUMN `x.v`;
ALTER TABLE t_modify ADD PROJECTION p (SELECT id, x ORDER BY id);
ALTER TABLE t_modify MATERIALIZE PROJECTION p;
ALTER TABLE t_modify MODIFY COLUMN x String;
SELECT 'modify', groupArray(x) FROM (SELECT x FROM t_modify WHERE id >= 0 ORDER BY id)
SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'modify', groupArray(x) FROM (SELECT x FROM t_modify WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 0;
DROP TABLE t_modify;

DROP TABLE IF EXISTS t_materialize;
CREATE TABLE t_materialize (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_materialize SELECT number FROM numbers(3);
ALTER TABLE t_materialize ADD COLUMN x UInt8 DEFAULT 1;
ALTER TABLE t_materialize ADD COLUMN `x.v` UInt8 DEFAULT 1;
ALTER TABLE t_materialize MATERIALIZE COLUMN `x.v`;
ALTER TABLE t_materialize ADD PROJECTION p (SELECT id, x ORDER BY id);
ALTER TABLE t_materialize MATERIALIZE PROJECTION p;
ALTER TABLE t_materialize MODIFY COLUMN x UInt8 DEFAULT 2;
ALTER TABLE t_materialize MATERIALIZE COLUMN x;
SELECT 'materialize', groupArray(x) FROM (SELECT x FROM t_materialize WHERE id >= 0 ORDER BY id)
SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'materialize', groupArray(x) FROM (SELECT x FROM t_materialize WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 0;
DROP TABLE t_materialize;

-- The columns of a `Nested` are mutated by their full names.
DROP TABLE IF EXISTS t_nested;
CREATE TABLE t_nested (id UInt64, `n.a` Array(UInt8), PROJECTION p (SELECT id, `n.a` ORDER BY id)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_nested SELECT number, [number] FROM numbers(3);
ALTER TABLE t_nested ADD COLUMN `n.b` Array(UInt8);
ALTER TABLE t_nested MODIFY COLUMN `n.a` Array(String), MODIFY COLUMN `n.b` Array(String);
SELECT 'nested', groupArray(`n.a`) FROM (SELECT `n.a` FROM t_nested WHERE id >= 0 ORDER BY id)
SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'nested', groupArray(`n.b`) FROM (SELECT `n.b` FROM t_nested ORDER BY id);
DROP TABLE t_nested;
