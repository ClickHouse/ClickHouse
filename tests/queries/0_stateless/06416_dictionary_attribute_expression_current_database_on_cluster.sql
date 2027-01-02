-- Tags: distributed, no-replicated-database
-- Tag no-replicated-database: ON CLUSTER is not allowed

-- `ON CLUSTER` keeps `currentDatabase()` that is the whole `EXPRESSION` of a dictionary attribute,
-- because a string literal there is the text of the expression.

SET distributed_ddl_output_mode = 'none';

CREATE TABLE src (k UInt64) ENGINE = Memory;
INSERT INTO src VALUES (5);

CREATE DICTIONARY d_cluster ON CLUSTER test_shard_localhost
(
    k UInt64,
    db String EXPRESSION currentDatabase(),
    db_alias String EXPRESSION database(),
    nested String EXPRESSION concat(currentDatabase(), '')
)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);

CREATE DICTIONARY d_local (k UInt64, db String EXPRESSION currentDatabase())
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);

SELECT dictGet('d_cluster', 'db', 5::UInt64) = dictGet('d_local', 'db', 5::UInt64);
SELECT dictGet('d_cluster', 'db_alias', 5::UInt64) = dictGet('d_local', 'db', 5::UInt64);
SELECT dictGet('d_cluster', 'nested', 5::UInt64) = currentDatabase();

DROP DICTIONARY d_cluster;
DROP DICTIONARY d_local;
DROP TABLE src;
