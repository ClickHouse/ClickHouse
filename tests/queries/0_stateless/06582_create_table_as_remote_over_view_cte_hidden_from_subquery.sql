-- A table defined by `remote` over `view` reads the same tables as the query of the `view`. A common table expression that
-- a subquery does not see because of `enable_global_with_statement` does not hide the table of the same name there.

CREATE TABLE src (s String) ENGINE = Memory;
INSERT INTO src VALUES ('table');

WITH src AS (SELECT 'cte' AS s) SELECT 'query', * FROM (SELECT * FROM src SETTINGS enable_global_with_statement = 0);

CREATE TABLE hidden_in_subquery (s String) AS remote('127.0.0.1', view(
    WITH src AS (SELECT 'cte' AS s) SELECT * FROM (SELECT * FROM src SETTINGS enable_global_with_statement = 0)));
CREATE TABLE visible (s String) AS remote('127.0.0.1', view(
    WITH src AS (SELECT 'cte' AS s) SELECT * FROM (SELECT * FROM src)));

SET enable_global_with_statement = 0;
CREATE TABLE hidden_in_session (s String) AS remote('127.0.0.1', view(
    WITH src AS (SELECT 'cte' AS s) SELECT * FROM (SELECT * FROM src)));
SET enable_global_with_statement = 1;

-- With `prefer_localhost_replica = 0` the query is sent with another current database.
SET prefer_localhost_replica = 0;

SELECT 'hidden_in_subquery', * FROM hidden_in_subquery;
SELECT 'hidden_in_session', * FROM hidden_in_session;
SELECT 'visible', * FROM visible;

DETACH TABLE hidden_in_subquery;
DETACH TABLE hidden_in_session;
DETACH TABLE visible;
ATTACH TABLE hidden_in_subquery;
ATTACH TABLE hidden_in_session;
ATTACH TABLE visible;

SELECT 'attached again: hidden_in_subquery', * FROM hidden_in_subquery;
SELECT 'attached again: hidden_in_session', * FROM hidden_in_session;
SELECT 'attached again: visible', * FROM visible;

DROP TABLE hidden_in_subquery;
DROP TABLE hidden_in_session;
DROP TABLE visible;
DROP TABLE src;
