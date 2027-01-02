-- Tags: no-replicated-database

-- A table defined by a table function keeps its comment: the comment is not passed to the
-- table function (unlike to a table engine), so it has to be applied to the storage explicitly,
-- both when the table is defined and when its definition is loaded back from the metadata.
-- The table is defined by a full `ATTACH` (a new `CREATE TABLE ... AS numbers(...)` is not supported),
-- which needs no `UUID` in an `Ordinary` database.

SET allow_deprecated_database_ordinary = 1;
-- An `Ordinary` database and a full `ATTACH` log warnings.
SET send_logs_level = 'fatal';
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;

USE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH TABLE t_comment_table_function (number UInt64) AS numbers(1) COMMENT 'Union of one';

SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 't_comment_table_function';

DETACH TABLE t_comment_table_function;
ATTACH TABLE t_comment_table_function;

SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 't_comment_table_function';

DROP TABLE t_comment_table_function;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
