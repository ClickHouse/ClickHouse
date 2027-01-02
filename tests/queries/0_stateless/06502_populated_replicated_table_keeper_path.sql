-- Tags: zookeeper, no-replicated-database, no-ordinary-database, no-shared-merge-tree
-- Tag no-replicated-database: `CREATE TABLE ... CLONE AS` is not supported in a `Replicated` database.
-- Tag no-ordinary-database: the table is populated under a temporary name only in an `Atomic` database.
-- Tag no-shared-merge-tree: the test checks the paths of `ReplicatedMergeTree`.

-- `CREATE TABLE ... CLONE AS` and `CREATE TABLE ... AS SELECT` populate a table under a temporary name.
-- The table must get the same path in Keeper as if it was created under its final name.

-- `CLONE AS` requires the same sorting key, and this setting would reverse only the key of `src`.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS cloned;
DROP TABLE IF EXISTS selected;
DROP TABLE IF EXISTS retried_clone;
DROP TABLE IF EXISTS retried_select;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO src VALUES (1), (2);

SELECT 'macro {table}';
CREATE TABLE cloned CLONE AS src ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r_{table}') ORDER BY x;
CREATE TABLE selected ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r_{table}') ORDER BY x AS SELECT * FROM src;
SELECT table, replaceOne(zookeeper_path, currentDatabase(), 'db'), replica_name
FROM system.replicas WHERE database = currentDatabase() ORDER BY table;
SELECT count() FROM cloned;
SELECT count() FROM selected;

SELECT 'the path does not change after rename';
RENAME TABLE cloned TO renamed;
SELECT table, replaceOne(zookeeper_path, currentDatabase(), 'db')
FROM system.replicas WHERE database = currentDatabase() AND table = 'renamed';
RENAME TABLE renamed TO cloned;

-- A failed query releases the path at once, even if tables are dropped with a delay.
SET database_atomic_wait_for_drop_and_detach_synchronously = 0;

SELECT 'retry with the same path';
CREATE TABLE retried_clone CLONE AS src ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/retried_clone', 'r1') ORDER BY x SETTINGS max_table_size_rows = 1; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
CREATE TABLE retried_clone CLONE AS src ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/retried_clone', 'r1') ORDER BY x;
SELECT count() FROM retried_clone;

CREATE TABLE retried_select (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r1') ORDER BY x AS SELECT throwIf(x = 2) FROM src; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
CREATE TABLE retried_select (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r1') ORDER BY x AS SELECT x FROM src;
SELECT count() FROM retried_select;

SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_tmp_replace_');

DROP TABLE cloned SYNC;
DROP TABLE selected SYNC;
DROP TABLE retried_clone SYNC;
DROP TABLE retried_select SYNC;
DROP TABLE src;
