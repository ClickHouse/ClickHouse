-- Tags: no-parallel
-- ^ creates a user defined function, which is global.

-- The composition and the placeholders are resolved only in the analyzer.

-- The `f | g` operator does not reserve the name it parses into: `__compose` is a legal
-- identifier, and only the operator syntax makes a node a composition.
DROP FUNCTION IF EXISTS __compose;
CREATE FUNCTION __compose AS (x, y) -> x + y;
SELECT __compose(1, 2);
SELECT arrayMap(__compose(_1, 1), [1, 2]);
-- The operator keeps working while such a function exists.
SELECT arrayMap(plus(_, 1) | multiply(_, 2), [1, 2, 3]);
-- The operator is not a call of such a function for the query cache either.
SELECT arrayMap(plus(_, 1) | multiply(_, 2), [1, 2, 3]) SETTINGS use_query_cache = 1, query_cache_nondeterministic_function_handling = 'throw';
-- Also where DDL puts the bodies of SQL functions in place of their calls.
DROP VIEW IF EXISTS v_05054;
DROP VIEW IF EXISTS v_05054_body;
DROP VIEW IF EXISTS v_05054_call;
DROP VIEW IF EXISTS v_05054_rec;
DROP VIEW IF EXISTS v_05054_cap;
DROP ROW POLICY IF EXISTS rp_05054 ON t_05054;
DROP TABLE IF EXISTS t_05054;
DROP FUNCTION IF EXISTS f_05054_body;
DROP FUNCTION IF EXISTS f_05054_cap;
CREATE VIEW v_05054_call AS SELECT __compose(10, 20) AS c;
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> (z -> 0);
CREATE VIEW v_05054 AS SELECT arrayMap(plus(_, 1) | multiply(_, 2), [1, 2, 3]) AS c;
CREATE FUNCTION f_05054_body AS (a) -> arrayMap(plus(_, 1) | multiply(_, 2), a);
CREATE VIEW v_05054_body AS SELECT f_05054_body([1, 2, 3]) AS c;
CREATE TABLE t_05054 (a Array(UInt32), d Array(UInt32) DEFAULT arrayMap(plus(_, 1) | multiply(_, 2), a), e Array(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05054 (a) VALUES ([1, 2, 3]), ([5, 5, 5]);
ALTER TABLE t_05054 UPDATE e = arrayMap(plus(_, 1) | multiply(_, 2), a) WHERE 1 SETTINGS mutations_sync = 2;
-- A row policy filter cannot contain arrayJoin or a column matcher, and the body of such a function is not a part of it.
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> arrayJoin([x, y]);
CREATE ROW POLICY rp_05054 ON t_05054 FOR SELECT USING arrayMap(plus(_, 1) | multiply(_, 2), a) = [4, 6, 8] TO CURRENT_USER;
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> tuple(COLUMNS('a'));
SELECT a, d, e FROM t_05054 SETTINGS log_comment = '05054_policy_read';
DROP ROW POLICY rp_05054 ON t_05054;
-- The operator in the body of such a function is not a recursive call.
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> arrayMap(plus(_, 1) | multiply(_, 2), [x, y]);
SELECT __compose(1, 2);
CREATE VIEW v_05054_rec AS SELECT __compose(1, 2) AS c;
-- A lambda argument renamed in the body of a SQL function: the operator in the lambda is not a call either.
CREATE FUNCTION f_05054_cap AS (y) -> arrayMap(x -> arrayMap(plus(_, 1) | multiply(_, 2), [x + y]), [1]);
CREATE VIEW v_05054_cap AS SELECT f_05054_cap(x) AS c FROM (SELECT 2 AS x);
DROP FUNCTION __compose;
SELECT * FROM v_05054;
SELECT * FROM v_05054_body;
SELECT * FROM v_05054_call;
SELECT * FROM v_05054_rec;
SELECT * FROM v_05054_cap;
SELECT a, d, e FROM t_05054 ORDER BY a;
-- The operator is not a use of such a function in the query log either.
SYSTEM FLUSH LOGS query_log;
SELECT has(used_sql_user_defined_functions, '__compose') FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND query NOT LIKE '%system.query_log%'
    AND (query LIKE '%CREATE ROW POLICY rp_05054 ON%' OR query LIKE '%CREATE VIEW v_05054_cap AS%' OR log_comment = '05054_policy_read')
ORDER BY event_time_microseconds;
DROP VIEW v_05054;
DROP VIEW v_05054_body;
DROP VIEW v_05054_call;
DROP VIEW v_05054_rec;
DROP VIEW v_05054_cap;
DROP TABLE t_05054;
DROP FUNCTION f_05054_body;
DROP FUNCTION f_05054_cap;

-- A name bound in the query keeps priority over the placeholder syntax, including a lambda
-- bound with `WITH`, which lives in the function lookup rather than the expression lookup.
WITH (x -> x + 10) AS _1 SELECT arrayMap(_1, [1, 2]);
WITH (x -> x + 10) AS _1 SELECT arrayMap(_1 | toString, [1, 2]);
WITH (x -> x + 10) AS _ SELECT arrayMap(_, [1, 2]);

-- The alias of a table expression binds a qualified name, but not a bare identifier, so a free
-- bare occurrence of the substituted name inside a scalar subquery is still rejected, while a
-- member access on the alias is local to the subquery and needs no substitution.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT y FROM (SELECT 1 AS z) AS y)), [1]); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT y.z FROM (SELECT 1 AS z) AS y)), [1]);
-- An unrelated alias in the subquery does not suppress the guard either.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT y FROM (SELECT 1 AS z) AS t)), [1]); -- { serverError NOT_IMPLEMENTED }

-- The operator is not a call of a function named `__compose` either where DDL puts the bodies of SQL functions in
-- place of their calls, checks a row policy filter, creates a SQL function or decides whether a result can be cached.
DROP VIEW IF EXISTS v_05054_operator;
DROP VIEW IF EXISTS v_05054_operator_in_body;
DROP VIEW IF EXISTS v_05054_operator_recursive;
DROP VIEW IF EXISTS v_05054_operator_capture;
DROP ROW POLICY IF EXISTS rp_05054_operator ON t_05054_operator;
DROP TABLE IF EXISTS t_05054_operator;
DROP FUNCTION IF EXISTS f_05054_operator;
DROP FUNCTION IF EXISTS f_05054_operator_capture;
DROP TABLE IF EXISTS t_05054_operator_default;
CREATE TABLE t_05054_operator_default (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t_05054_operator_default;
INSERT INTO t_05054_operator_default VALUES ([1, 2, 3]);
ALTER TABLE t_05054_operator_default ADD COLUMN d Array(UInt32) DEFAULT arrayMap(plus(_, 1) | multiply(_, 2), a);
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> (z -> 0);
SELECT 'query cache', arrayMap(plus(_, 1) | multiply(_, 2), [1, 2, 3]) SETTINGS use_query_cache = 1, query_cache_nondeterministic_function_handling = 'throw', log_comment = '05054_operator_cache';
-- Nor where the PREWHERE optimization checks the default of a missing column.
SELECT d FROM t_05054_operator_default WHERE d = [4, 6, 8] SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, log_comment = '05054_operator_default';
CREATE VIEW v_05054_operator AS SELECT arrayMap(plus(_, 1) | multiply(_, 2), [1, 2, 3]) AS c;
CREATE FUNCTION f_05054_operator AS (a) -> arrayMap(plus(_, 1) | multiply(_, 2), a);
CREATE VIEW v_05054_operator_in_body AS SELECT f_05054_operator([1, 2, 3]) AS c;
CREATE FUNCTION f_05054_operator_capture AS (a) -> arrayMap(x -> arrayMap(plus(_, 1) | multiply(_, 2), [x + a]), [1, 2]);
CREATE VIEW v_05054_operator_capture AS SELECT f_05054_operator_capture(x) AS c FROM (SELECT 1 AS x);
CREATE TABLE t_05054_operator (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05054_operator VALUES ([1, 2, 3]), ([5, 5, 5]);
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> arrayJoin([x, y]);
CREATE ROW POLICY rp_05054_operator ON t_05054_operator FOR SELECT USING arrayMap(plus(_, 1) | multiply(_, 2), a) = [4, 6, 8] TO CURRENT_USER;
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> tuple(COLUMNS('a'));
SELECT a FROM t_05054_operator SETTINGS log_comment = '05054_operator_read';
DROP ROW POLICY rp_05054_operator ON t_05054_operator;
CREATE OR REPLACE FUNCTION __compose AS (x, y) -> arrayMap(plus(_, 1) | multiply(_, 2), [x, y]);
CREATE VIEW v_05054_operator_recursive AS SELECT __compose(1, 2) AS c;
DROP FUNCTION __compose;
SELECT * FROM v_05054_operator;
SELECT * FROM v_05054_operator_in_body;
SELECT * FROM v_05054_operator_capture;
SELECT * FROM v_05054_operator_recursive;
-- Nor is the operator a use of such a function in the query log.
SYSTEM FLUSH LOGS query_log;
SELECT has(used_sql_user_defined_functions, '__compose') FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND query NOT LIKE '%system.query_log%'
    AND (log_comment IN ('05054_operator_cache', '05054_operator_default', '05054_operator_read')
        OR query LIKE '%CREATE VIEW v_05054_operator%' OR query LIKE '%CREATE ROW POLICY rp_05054_operator ON%')
ORDER BY event_time_microseconds;
DROP VIEW v_05054_operator;
DROP VIEW v_05054_operator_in_body;
DROP VIEW v_05054_operator_recursive;
DROP VIEW v_05054_operator_capture;
DROP TABLE t_05054_operator;
DROP TABLE t_05054_operator_default;
DROP FUNCTION f_05054_operator;
DROP FUNCTION f_05054_operator_capture;
