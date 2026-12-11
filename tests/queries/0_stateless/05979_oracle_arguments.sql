-- The arguments of the `Oracle` table engine and the `oracle` table function, which are checked without a server.
-- Nothing listens on the port 1.

SET enable_oracle = 1;

SELECT * FROM oracle(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', 'schema', 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A query is passed as a text, not as a subquery in the dialect of ClickHouse.
SELECT * FROM oracle('127.0.0.1:1', 'service', (SELECT 1), 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', query(''), 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', query('SELECT 1 FROM dual'), 'user', 'password', 'schema'); -- { serverError BAD_ARGUMENTS }

-- There is no way to write these names in a query for Oracle.
SELECT * FROM oracle('127.0.0.1:1', 'service', '', 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'a"b', 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', '""', 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', 'sch"ema'); -- { serverError BAD_ARGUMENTS }

-- The parts of the connect descriptor cannot be escaped.
SELECT * FROM oracle('127.0.0.1:1', 'ser)(vice', 'table', 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', '', 'table', 'user', 'password'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', '', 'password'); -- { serverError BAD_ARGUMENTS }

SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS no_such_setting = 1); -- { serverError UNKNOWN_SETTING }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS connect_timeout = 0); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS read_write_timeout = 0); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS connect_timeout = 9223372036855); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS read_write_timeout = 18446744073709551615); -- { serverError BAD_ARGUMENTS }

SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password'); -- { serverError ALL_CONNECTION_TRIES_FAILED }

-- A table with a structure does not connect to the server until it is used.
DROP TABLE IF EXISTS oracle_table;
CREATE TABLE oracle_table (ID Int64, NAME Nullable(String))
ENGINE = Oracle('127.0.0.1:1', 'service', 'employees', 'user', 'secret_password')
SETTINGS fetch_size = 100, read_write_timeout = 60;

SELECT replaceRegexpOne(create_table_query, '^CREATE TABLE \\S+', 'CREATE TABLE oracle_table') FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_table';
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_table';

SELECT * FROM oracle_table; -- { serverError ALL_CONNECTION_TRIES_FAILED }
INSERT INTO oracle_table VALUES (1, 'a'); -- { serverError ALL_CONNECTION_TRIES_FAILED }
DROP TABLE oracle_table;

CREATE TABLE oracle_table (ID Int64) ENGINE = Oracle('127.0.0.1:1', 'service', 'employees', 'user', 'password') SETTINGS no_such_setting = 1; -- { serverError UNKNOWN_SETTING }

-- The result of a query is read-only.
CREATE TABLE oracle_table (X Int64) ENGINE = Oracle('127.0.0.1:1', 'service', query('SELECT 1 AS x FROM dual'), 'user', 'password');
INSERT INTO oracle_table VALUES (1); -- { serverError INCORRECT_QUERY }
-- A filter that cannot be added to the query is refused in the strict mode before a connection is made.
SELECT * FROM oracle_table WHERE X = 1 SETTINGS external_table_strict_query = 1; -- { serverError INCORRECT_QUERY }
DROP TABLE oracle_table;

-- A table that is created from the table function with a query is read (it gets as far as connecting), and is read-only.
CREATE TABLE oracle_table (X Int64) AS oracle('127.0.0.1:1', 'service', query('SELECT 1 AS x FROM dual'), 'user', 'password');
SELECT X FROM oracle_table; -- { serverError ALL_CONNECTION_TRIES_FAILED }
INSERT INTO oracle_table VALUES (1); -- { serverError INCORRECT_QUERY }
DROP TABLE oracle_table;

-- An insert into the table function with a query is refused before a connection is made: Oracle is not asked for the structure.
INSERT INTO FUNCTION oracle('127.0.0.1:1', 'service', query('SELECT 1 AS x FROM dual'), 'user', 'password') VALUES (1); -- { serverError INCORRECT_QUERY }
INSERT INTO FUNCTION oracle('127.0.0.1:1', 'service', query('SELECT 1 AS x FROM dual'), 'user', 'password') SELECT 1 AS x; -- { serverError INCORRECT_QUERY }
-- An insert into a table connects.
INSERT INTO FUNCTION oracle('127.0.0.1:1', 'service', 'employees', 'user', 'password') (ID) VALUES (1); -- { serverError ALL_CONNECTION_TRIES_FAILED }

-- The settings of the table function are kept in the definition of a table that is created from it.
CREATE TABLE oracle_table (X Int64) AS oracle('127.0.0.1:1', 'service', 'employees', 'user', 'password', SETTINGS connect_timeout = 3, fetch_size = 100);
SELECT extract(create_table_query, 'SETTINGS .*\)') FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_table';
DETACH TABLE oracle_table;
ATTACH TABLE oracle_table;
SELECT extract(create_table_query, 'SETTINGS .*\)') FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_table';
DROP TABLE oracle_table;

SELECT name FROM system.table_functions WHERE name = 'oracle';
SELECT name FROM system.table_engines WHERE name = 'Oracle';
