-- `dictGetChildren` and `dictGetDescendants` are allowed in a sorting or partition key, so such a table can be created and attached.
CREATE TABLE src_06343 (k UInt64, parent UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_06343 VALUES (1, 0), (2, 1);
CREATE DICTIONARY d_06343 (k UInt64, parent UInt64 HIERARCHICAL) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src_06343')) LIFETIME(0) LAYOUT(HASHED());

CREATE TABLE t_06343 (k UInt64) ENGINE = MergeTree PARTITION BY length(dictGetDescendants({CLICKHOUSE_DATABASE:String} || '.d_06343', k)) ORDER BY length(dictGetChildren({CLICKHOUSE_DATABASE:String} || '.d_06343', k));
INSERT INTO t_06343 VALUES (1), (2);
DETACH TABLE t_06343;
ATTACH TABLE t_06343;
SELECT k FROM t_06343 ORDER BY k;

DROP TABLE t_06343;
DROP DICTIONARY d_06343;
DROP TABLE src_06343;
