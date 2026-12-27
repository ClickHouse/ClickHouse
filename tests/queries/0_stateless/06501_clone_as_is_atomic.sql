-- Tags: no-replicated-database, no-ordinary-database
-- Tag no-replicated-database: `CREATE TABLE ... CLONE AS` is not supported in a `Replicated` database.
-- Tag no-ordinary-database: the table is populated under a temporary name only in an `Atomic` database.

-- A failed `CREATE TABLE ... CLONE AS` must not leave an empty table: https://github.com/ClickHouse/ClickHouse/issues/146259

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dst_if_not_exists;

CREATE TABLE src (p UInt8, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x;
INSERT INTO src VALUES (1, 1), (2, 2), (2, 3);

SELECT 'failed clone';
CREATE TABLE dst CLONE AS src SETTINGS max_table_size_rows = 1; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
CREATE TABLE IF NOT EXISTS dst_if_not_exists CLONE AS src SETTINGS max_table_size_rows = 1; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;

SELECT 'retry';
CREATE TABLE dst CLONE AS src;
CREATE TABLE IF NOT EXISTS dst_if_not_exists CLONE AS src;
SELECT * FROM dst ORDER BY x;
SELECT * FROM dst_if_not_exists ORDER BY x;
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;

SELECT 'existing table';
INSERT INTO src VALUES (3, 4);
CREATE TABLE dst CLONE AS src; -- { serverError TABLE_ALREADY_EXISTS }
CREATE TABLE IF NOT EXISTS dst CLONE AS src;
SELECT count() FROM dst;

SELECT 'detached table';
DETACH TABLE dst;
CREATE TABLE dst CLONE AS src; -- { serverError TABLE_ALREADY_EXISTS }
CREATE TABLE IF NOT EXISTS dst CLONE AS src;
ATTACH TABLE dst;
SELECT count() FROM dst;

SELECT 'the clone is independent of the source';
DROP TABLE src SYNC;
INSERT INTO dst VALUES (4, 5);
OPTIMIZE TABLE dst FINAL;
DETACH TABLE dst;
ATTACH TABLE dst;
SELECT * FROM dst ORDER BY x;

DROP TABLE dst;
DROP TABLE dst_if_not_exists;
