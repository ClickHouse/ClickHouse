DROP TABLE IF EXISTS table3;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

-- A new `CREATE TABLE ... AS numbers(...)` is not supported. A table that exists is defined by a full `ATTACH`,
-- which needs no `UUID` in a `Memory` database.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table2 (number UInt64) AS numbers(5);
-- A copy would be a new table defined by `numbers`.
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE:Identifier}.table3 AS table2; -- { serverError SUPPORT_IS_DISABLED }
USE {CLICKHOUSE_DATABASE:Identifier};

SHOW CREATE {CLICKHOUSE_DATABASE_1:Identifier}.table2;

SELECT count(), sum(number) FROM {CLICKHOUSE_DATABASE_1:Identifier}.table2;

DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table2;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
