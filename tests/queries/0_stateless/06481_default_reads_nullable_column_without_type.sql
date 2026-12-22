-- A column without a type that is made Nullable must be seen as Nullable by the defaults that read it.

DROP TABLE IF EXISTS t_default_reads_nullable;

SET data_type_default_nullable = 0;
CREATE TABLE t_default_reads_nullable (x NULL DEFAULT toUInt64(1), y DEFAULT x, z MATERIALIZED x, w ALIAS x) ENGINE = Memory;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_default_reads_nullable' ORDER BY position;
INSERT INTO t_default_reads_nullable (x) VALUES (NULL), (2);
SELECT x, y, z, w FROM t_default_reads_nullable ORDER BY x NULLS FIRST;
DROP TABLE t_default_reads_nullable;

SET data_type_default_nullable = 1;
CREATE TABLE t_default_reads_nullable (x DEFAULT toUInt64(1), y NOT NULL DEFAULT [x]) ENGINE = Memory;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_default_reads_nullable' ORDER BY position;
INSERT INTO t_default_reads_nullable (x) VALUES (NULL), (2);
SELECT x, y FROM t_default_reads_nullable ORDER BY x NULLS FIRST;
DROP TABLE t_default_reads_nullable;
