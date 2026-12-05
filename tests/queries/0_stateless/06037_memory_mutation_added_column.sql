-- Tags: memory-engine

-- ALTER TABLE ... UPDATE and MATERIALIZE COLUMN of a Memory table column added by ADD COLUMN after rows were inserted.

DROP TABLE IF EXISTS t_update;
CREATE TABLE t_update (k UInt64) ENGINE = Memory;
INSERT INTO t_update VALUES (1), (2);
ALTER TABLE t_update ADD COLUMN c UInt64;
INSERT INTO t_update VALUES (3, 7);
ALTER TABLE t_update UPDATE c = 99 WHERE k IN (1, 3);
SELECT 'update', k, c FROM t_update ORDER BY k;
DROP TABLE t_update;

DROP TABLE IF EXISTS t_materialize;
CREATE TABLE t_materialize (k UInt64) ENGINE = Memory;
INSERT INTO t_materialize VALUES (1), (2);
ALTER TABLE t_materialize ADD COLUMN c UInt64 DEFAULT k * 2;
ALTER TABLE t_materialize MATERIALIZE COLUMN c;
SELECT 'materialize', k, c FROM t_materialize ORDER BY k;
DROP TABLE t_materialize;
