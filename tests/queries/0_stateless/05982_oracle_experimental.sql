-- The `Oracle` table engine and the `oracle` table function are experimental: they need the `enable_oracle` setting.
-- Nothing listens on the port 1, and the queries do not get as far as connecting.

SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }
DESCRIBE TABLE oracle('127.0.0.1:1', 'service', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }
INSERT INTO FUNCTION oracle('127.0.0.1:1', 'service', 'table', 'user', 'password') (id) VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE oracle_experimental (id Int32) ENGINE = Oracle('127.0.0.1:1', 'service', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }

SET enable_oracle = 1;
CREATE TABLE oracle_experimental (id Int32) ENGINE = Oracle('127.0.0.1:1', 'service', 'table', 'user', 'password');

-- The setting is for creating a table: a table that exists is attached without it.
SET enable_oracle = 0;
DETACH TABLE oracle_experimental;
ATTACH TABLE oracle_experimental;
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_experimental';

DROP TABLE oracle_experimental;

-- The definition of a table that is created from the table function keeps the table function,
-- and its arguments are read again when the table is attached. This does not need the setting either.
SET enable_oracle = 1;
CREATE TABLE oracle_experimental_function (id Int32) AS oracle('127.0.0.1:1', 'service', 'table', 'user', 'password');
SET enable_oracle = 0;
DETACH TABLE oracle_experimental_function;
ATTACH TABLE oracle_experimental_function;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'oracle_experimental_function';
SELECT * FROM oracle_experimental_function; -- { serverError ALL_CONNECTION_TRIES_FAILED }

DROP TABLE oracle_experimental_function;
-- Temporary line to make the flaky check run this test.
