-- The `RETURNING` query without `FROM` reads the inserted data. With an `IN` subquery and a constant-false `WHERE`, its read
-- of the inserted data used to be discarded while the query was planned, so the row was not inserted although the `INSERT`
-- succeeded. The `File` table also checks that the sink of the insert runs: a debug build aborted on its unfinalized write buffer.

DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_merge_tree;
DROP TABLE IF EXISTS t_file;

CREATE TABLE t_memory (x UInt8) ENGINE = Memory;
CREATE TABLE t_merge_tree (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_file (x UInt8) ENGINE = File(TSV);

INSERT INTO t_memory RETURNING (SELECT 1 IN (SELECT 1) WHERE 0) VALUES (1);
INSERT INTO t_merge_tree RETURNING (SELECT 1 IN (SELECT 1) WHERE 0) VALUES (1);
INSERT INTO t_file RETURNING (SELECT 1 IN (SELECT 1) WHERE 0) VALUES (1);

SELECT count() FROM t_memory;
SELECT count() FROM t_merge_tree;
SELECT count() FROM t_file;

DROP TABLE t_memory;
DROP TABLE t_merge_tree;
DROP TABLE t_file;
