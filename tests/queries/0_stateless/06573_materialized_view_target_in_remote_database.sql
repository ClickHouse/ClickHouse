-- Tags: no-replicated-database
-- Tag no-replicated-database: the other replicas do not have the `Remote` database of the view's target

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE source (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE target (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO target VALUES (1), (2), (3);

-- A `Remote` database creates a new table object on every lookup.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Remote('127.0.0.{2,3}', {CLICKHOUSE_DATABASE:String}, 'default', '');
CREATE MATERIALIZED VIEW mv TO {CLICKHOUSE_DATABASE_1:Identifier}.target (x UInt8) AS SELECT x FROM source;
CREATE MATERIALIZED VIEW refreshable_mv REFRESH EVERY 1 YEAR APPEND TO {CLICKHOUSE_DATABASE_1:Identifier}.target (x UInt8) EMPTY AS SELECT x FROM source;

SELECT count(), sum(x) FROM mv;
SELECT count() FROM mv GLOBAL RIGHT JOIN target USING (x);
SELECT count() FROM refreshable_mv GLOBAL FULL JOIN target USING (x);

DROP TABLE refreshable_mv, mv;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE source, target;
