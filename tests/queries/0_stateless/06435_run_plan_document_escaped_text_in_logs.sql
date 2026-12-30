-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- JSON can write one text in several ways, such as `https:\/\/` for `https://`. The logs hide a password in a URL of a
-- plan document whatever way the document writes it. They also hide the value of a query parameter that is a secret there.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('https:\/\/user:K06435_password@host/path') AS n"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'escaped slashes';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('https://user:K06435_pass\u0077ord@host/path') AS n"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'escaped letter';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('https\u003a//user:K06435_password@host/path') AS n"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'escaped colon';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('https://user:K06435_password@host/path') AS n"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'plain';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('https://user:K06435_password@host/path') AS n", "length(encrypt('aes-128-ecb', 'x', 'K06435_secretkey')) AS e"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'plain, with another secret';
-- In a quoted string SQL has escapes of its own.
RUN PLAN '{"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length(''https:\/\/user:K06435_password@host/path'') AS n"]}]}'
SETTINGS log_queries = 1, log_comment = 'escaped slashes in a quoted string';
RUN PLAN '{"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length(''https:\x2f\x2fuser:K06435_password@host/path'') AS n"]}]}'
SETTINGS log_queries = 1, log_comment = 'escaped code in a quoted string';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length('a \"quoted\" text \/ \\\\ \n') AS n"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'no secret';

-- A document cannot use query parameters, but a failed query is in the logs too.
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["encrypt('aes-128-ecb', 'x', {key:String}) AS e"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'parameter', param_key = 'K06435_secretkey', param_other = 'visible'; -- { serverError UNKNOWN_QUERY_PARAMETER }
-- The document is not JSON, so it is not known which parameters are secrets.
RUN PLAN $plan${"version": 1, encrypt('aes-128-ecb', 'x', {key:String})$plan$
SETTINGS log_queries = 1, log_comment = 'parameter, not JSON', param_key = 'K06435_secretkey'; -- { serverError BAD_ARGUMENTS }
-- A short secret, which the messages of the query do not hide.
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["length(encrypt('aes-128-ecb', 'x', 'K06435_')) AS e"]}]}$plan$
SETTINGS log_queries = 1, log_comment = 'short secret', param_key = 'K06435_'; -- { serverError BAD_ARGUMENTS }

SYSTEM FLUSH LOGS query_log, text_log;

SELECT log_comment, query
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type != 'QueryStart' AND query LIKE 'RUN PLAN%'
ORDER BY event_time_microseconds;

SELECT '-- the lines of `system.text_log`: all, and the ones that show a secret';
SELECT count() > 0, countIf(position(message, 'K06435_') > 0)
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id IN (
    SELECT query_id FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query LIKE 'RUN PLAN%');
