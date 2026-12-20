-- Expressions in `Values` data are interpreted only in a context with a user.

-- The query of a user.
SELECT * FROM format(Values, 'x UInt64', '(1 + 1)');

-- `SQL SECURITY DEFINER`: the view runs as its definer.
CREATE VIEW v_definer SQL SECURITY DEFINER AS SELECT * FROM format(Values, 'x UInt64', '(2 + 2)');
SELECT * FROM v_definer;

-- `SQL SECURITY NONE`: the view runs without a user, so only literals are accepted.
CREATE VIEW v_none SQL SECURITY NONE AS SELECT * FROM format(Values, 'x UInt64', '(3 + 3)');
SELECT * FROM v_none; -- { serverError INCORRECT_DATA }

CREATE VIEW v_none_literal SQL SECURITY NONE AS SELECT * FROM format(Values, 'x UInt64', '(4)');
SELECT * FROM v_none_literal;

-- The storage of a table defined by a table function reads the data without a user.
-- A new `CREATE TABLE ... AS format(...)` is not supported: the table is defined by a full `ATTACH`,
-- which needs no `UUID` in a `Memory` database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_as_format (x UInt64) AS format(Values, 'x UInt64', '(5 + 5)');
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_as_format; -- { serverError INCORRECT_DATA }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP VIEW v_none_literal;
DROP VIEW v_none;
DROP VIEW v_definer;
