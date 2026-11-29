-- Tags: no-random-detach, no-replicated-database
-- Tag no-random-detach: the test enables the DETACH/ATTACH randomization itself.
-- Tag no-replicated-database: like the rest of the reattach suite.

-- `reattach_tables_before_query_execution` walks the statement to find its tables, and applies the nested
-- `SETTINGS` clauses on the way, as the analyzer does. A clause that names an unknown setting cannot be applied.
-- It is not for the hook to report that: `CREATE VIEW` with an explicit column list does not analyze the body
-- of the view, so the statement succeeds, and it has to succeed with the hook as well.

DROP VIEW IF EXISTS v_05899;
DROP TABLE IF EXISTS t_05899;

CREATE TABLE t_05899 (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_05899 VALUES (1);

SET reattach_tables_before_query_execution = 1, reattach_tables_before_query_execution_probability = 1;

CREATE VIEW v_05899 (x UInt8) AS SELECT * FROM (SELECT x FROM t_05899 SETTINGS max_threds = 1);
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;

-- A statement that does analyze the clause reports the error itself.
SELECT * FROM (SELECT x FROM t_05899 SETTINGS max_threds = 1); -- { serverError UNKNOWN_SETTING }
SELECT count() FROM t_05899;

DROP VIEW v_05899;
DROP TABLE t_05899;
