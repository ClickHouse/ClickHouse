-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the table engine is replaced.

-- `ATTACH PARTITION ALL FROM` a table with a more granular partition key does not charge the parts that are already attached.

CREATE TABLE src (p UInt8, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x;
SYSTEM STOP MERGES src;
INSERT INTO src SELECT number, number FROM numbers(2);

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS max_rows = 2;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dst (p UInt8, x UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1') ORDER BY x;

ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dst ATTACH PARTITION 0 FROM src;
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dst ATTACH PARTITION ALL FROM src;
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.dst;

INSERT INTO src SELECT 2, 2;
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dst ATTACH PARTITION ALL FROM src; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.dst;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE src;
