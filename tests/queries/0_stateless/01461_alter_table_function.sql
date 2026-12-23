DROP TABLE IF EXISTS table_from_remote;
DROP TABLE IF EXISTS table_from_select;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE table_from_remote (number UInt64) AS remote('localhost', 'system', 'numbers');

SHOW CREATE TABLE table_from_remote;

ALTER TABLE table_from_remote ADD COLUMN col UInt8;

SHOW CREATE TABLE table_from_remote;

-- A new `CREATE TABLE ... AS numbers(...)` is not supported. A table that exists is defined by a full `ATTACH`,
-- which needs no `UUID` in a `Memory` database.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table_from_numbers (number UInt64) AS numbers(1000);

SHOW CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table_from_numbers;

ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table_from_numbers ADD COLUMN col UInt8; --{serverError NOT_IMPLEMENTED}

SHOW CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.table_from_numbers;

CREATE TABLE table_from_select ENGINE = MergeTree() ORDER BY tuple() AS SELECT number from system.numbers LIMIT 1;

SHOW CREATE TABLE table_from_select;

ALTER TABLE table_from_select ADD COLUMN col UInt8;

SHOW CREATE TABLE table_from_select;

DROP TABLE IF EXISTS table_from_remote;
DROP TABLE IF EXISTS table_from_select;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
