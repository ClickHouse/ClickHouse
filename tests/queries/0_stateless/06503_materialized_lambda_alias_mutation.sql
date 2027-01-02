-- The same alias denotes a different expression in each lambda.
DROP TABLE IF EXISTS t_mat_alias;
CREATE TABLE t_mat_alias (id UInt32, a Array(UInt32), b Array(UInt32), v UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mat_alias SELECT number, [number], [number * 10], 0 FROM numbers(1, 4);
ALTER TABLE t_mat_alias ADD COLUMN m UInt32 MATERIALIZED
    arrayMap(x -> (x + 1 AS y) + y, a)[1] + arrayMap(x -> (x * 2 AS y) + y, b)[1];

ALTER TABLE t_mat_alias UPDATE v = id WHERE id = 2 SETTINGS mutations_sync = 2;
DELETE FROM t_mat_alias WHERE id = 3 SETTINGS lightweight_delete_mode = 'alter_update', mutations_sync = 2;
SELECT id, v, m FROM t_mat_alias ORDER BY id;
ALTER TABLE t_mat_alias UPDATE a = [10] WHERE id = 1 SETTINGS mutations_sync = 2;
SELECT id, v, m FROM t_mat_alias ORDER BY id;
DROP TABLE t_mat_alias;
