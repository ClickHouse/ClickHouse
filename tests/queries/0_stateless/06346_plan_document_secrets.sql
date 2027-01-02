-- Tags: no-fasttest

-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- The server runs a plan document as it is, so a document cannot have a value in a hidden form. When the document of
-- a query would show a value that the server hides, the server does not return the document.

DROP TABLE IF EXISTS t_doc_secret;
DROP VIEW IF EXISTS v_doc_secret;

CREATE TABLE t_doc_secret (x String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_secret VALUES ('payload');
CREATE VIEW v_doc_secret AS SELECT hex(encrypt('aes-128-ecb', x, 'Sixteen byte key')) AS encrypted FROM t_doc_secret;

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET format_display_secrets_in_show_and_select = 0;

SELECT '-- a secret argument of a function';
EXPLAIN plan_document = 1 SELECT hex(encrypt('aes-128-ecb', x, 'Sixteen byte key')) AS encrypted FROM t_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- a secret argument in a condition';
EXPLAIN plan_document = 1 SELECT x FROM t_doc_secret WHERE encrypt('aes-128-ecb', x, 'Sixteen byte key') != ''; -- { serverError ACCESS_DENIED }
SELECT '-- a secret argument in the query of a view';
EXPLAIN plan_document = 1 SELECT encrypted FROM v_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- credentials in a URL';
EXPLAIN plan_document = 1 SELECT concat(x, 'https://user:K06346PASSWORD@host/path') AS y FROM t_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- no value to hide';
EXPLAIN plan_document = 1 SELECT concat(x, ' text') AS y FROM t_doc_secret FORMAT TSVRaw;

DROP VIEW v_doc_secret;
DROP TABLE t_doc_secret;

-- ------------------------------------------------------------

-- The SQL texts of a plan document can have a value that the logs of a query hide, such as the key of `encrypt`.
-- The logs of `RUN PLAN` hide the values that they hide in the same texts of a `SELECT` query.

DROP TABLE IF EXISTS t_doc_log_secret;

CREATE TABLE t_doc_log_secret (x String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_log_secret VALUES ('payload');

SELECT '-- a secret argument in a column of a `project` node';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["hex(encrypt('aes-128-ecb', x, 'K06348_secretkey')) AS e"]}]}$plan$;

SELECT '-- a secret argument in a key of a `sort` node, which must be a column';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["encrypt('aes-128-ecb', x, 'K06348_secretkey') DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a secret argument in a text that the error message quotes';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "w", "op": "window", "input": "r",
   "functions": ["encrypt('aes-128-ecb', x, 'K06348_secretkey')"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a string literal in a text with a syntax error';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x != 'K06348_secretkey' AND"}]}$plan$; -- { serverError SYNTAX_ERROR }

SELECT '-- a document that is not JSON';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x != 'K06348_secretkey'"$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- no value to hide';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_log_secret", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x != 'not a secret'"}]}$plan$;

SYSTEM FLUSH LOGS query_log, text_log;

SELECT '-- the query texts and the errors in `system.query_log`';
SELECT type, position(exception, 'K06348_secretkey') > 0 AS error_shows_secret, query
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type != 'QueryStart' AND query LIKE 'RUN PLAN%'
ORDER BY event_time_microseconds;

SELECT '-- the lines of `system.text_log`: all, and the ones that show the secret';
SELECT count() > 0, countIf(position(message, 'K06348_secretkey') > 0)
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id IN (
    SELECT query_id FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query LIKE 'RUN PLAN%');

DROP TABLE t_doc_log_secret;
