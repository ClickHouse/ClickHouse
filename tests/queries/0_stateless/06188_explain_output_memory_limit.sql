-- The EXPLAIN output must be refused at the memory limit while it is written, not after the whole text exists.
-- With one correlated scalar subquery per column, `EXPLAIN PIPELINE header = 1` prints far more text than the plan takes.

SET max_threads = 16;

DROP VIEW IF EXISTS v_explain_output_memory_limit;
DROP TABLE IF EXISTS t_explain_output_memory_limit;

CREATE TABLE t_explain_output_memory_limit
(
    c0 String, c1 String, c2 String, c3 String, c4 String, c5 String, c6 String, c7 String,
    c8 String, c9 String, c10 String, c11 String, c12 String, c13 String, c14 String, c15 String,
    c16 String, c17 String, c18 String, c19 String, c20 String, c21 String, c22 String, c23 String,
    c24 String, c25 String, c26 String, c27 String, c28 String, c29 String, c30 String, c31 String
)
ENGINE = Memory;

-- A `SQL SECURITY NONE` view is sealed, so EXPLAIN describes its pipeline into a separate buffer.
CREATE VIEW v_explain_output_memory_limit SQL SECURITY NONE AS SELECT
    (SELECT length(c0)) AS s0, (SELECT length(c1)) AS s1, (SELECT length(c2)) AS s2, (SELECT length(c3)) AS s3,
    (SELECT length(c4)) AS s4, (SELECT length(c5)) AS s5, (SELECT length(c6)) AS s6, (SELECT length(c7)) AS s7,
    (SELECT length(c8)) AS s8, (SELECT length(c9)) AS s9, (SELECT length(c10)) AS s10, (SELECT length(c11)) AS s11,
    (SELECT length(c12)) AS s12, (SELECT length(c13)) AS s13, (SELECT length(c14)) AS s14, (SELECT length(c15)) AS s15,
    (SELECT length(c16)) AS s16, (SELECT length(c17)) AS s17, (SELECT length(c18)) AS s18, (SELECT length(c19)) AS s19,
    (SELECT length(c20)) AS s20, (SELECT length(c21)) AS s21, (SELECT length(c22)) AS s22, (SELECT length(c23)) AS s23,
    (SELECT length(c24)) AS s24, (SELECT length(c25)) AS s25, (SELECT length(c26)) AS s26, (SELECT length(c27)) AS s27,
    (SELECT length(c28)) AS s28, (SELECT length(c29)) AS s29, (SELECT length(c30)) AS s30, (SELECT length(c31)) AS s31
FROM t_explain_output_memory_limit;

SET max_memory_usage = '64M';
EXPLAIN PIPELINE header = 1 SELECT * APPLY x -> (SELECT length(x)) FROM t_explain_output_memory_limit FORMAT Null; -- { serverError MEMORY_LIMIT_EXCEEDED }
EXPLAIN PIPELINE header = 1 SELECT * FROM v_explain_output_memory_limit FORMAT Null; -- { serverError MEMORY_LIMIT_EXCEEDED }
SET max_memory_usage = DEFAULT;

-- Written without the limit, the text takes more than 1 GiB before the query is refused.
SYSTEM FLUSH LOGS query_log;
SELECT query LIKE '%FROM v_explain_output_memory_limit%' AS view, memory_usage < 200000000
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase()
    AND type = 'ExceptionBeforeStart' AND query LIKE 'EXPLAIN PIPELINE header = 1%'
ORDER BY view;

DROP VIEW v_explain_output_memory_limit;
DROP TABLE t_explain_output_memory_limit;
