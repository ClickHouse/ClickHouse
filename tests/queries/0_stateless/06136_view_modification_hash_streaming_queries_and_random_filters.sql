-- Tags: no-ordinary-database
-- no-ordinary-database: a view has no modification hash without a table UUID.

-- A view or a materialized view must not report a modification hash when its rows can change while every
-- table it reads stays the same:
-- - a `STREAM` read in the stored query reads only the safe streaming prefix, which can grow without any
--   change of the parts that the hash covers;
-- - an `additional_table_filters` expression (in the stored query or in the caller's settings) that is
--   non-deterministic only after it is resolved (`arrayReduce` of an unseeded `groupArraySample`).
-- The seeded forms are deterministic and keep the hash.

SET enable_streaming_queries = 1;

DROP VIEW IF EXISTS v_stream;
DROP VIEW IF EXISTS v_plain;
DROP VIEW IF EXISTS v_filter;
DROP VIEW IF EXISTS v_filter_seeded;
DROP VIEW IF EXISTS mv;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS tgt;
DROP TABLE IF EXISTS t;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO src VALUES (0), (1);
CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (0), (1);
CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE VIEW v_stream AS SELECT * FROM src STREAM BOUNDED;
CREATE VIEW v_plain AS SELECT * FROM src;

CREATE VIEW v_filter SQL SECURITY INVOKER AS SELECT x FROM t
SETTINGS additional_table_filters = {'t': 'x = arrayReduce(\'groupArraySample(1)\', range(2))[1]'};
CREATE VIEW v_filter_seeded SQL SECURITY INVOKER AS SELECT x FROM t
SETTINGS additional_table_filters = {'t': 'x = arrayReduce(\'groupArraySample(1, 42)\', range(2))[1]'};

CREATE MATERIALIZED VIEW mv TO tgt AS SELECT x FROM src;

SELECT name, modification_hash IS NULL
FROM system.tables
WHERE database = currentDatabase() AND name LIKE 'v\\_%'
ORDER BY name;

SELECT 'mv, unseeded filter', modification_hash IS NULL
FROM system.tables
WHERE database = currentDatabase() AND name = 'mv'
SETTINGS additional_table_filters = {'mv': 'x = arrayReduce(\'groupArraySample(1)\', range(2))[1]'};

SELECT 'mv, seeded filter', modification_hash IS NULL
FROM system.tables
WHERE database = currentDatabase() AND name = 'mv'
SETTINGS additional_table_filters = {'mv': 'x = arrayReduce(\'groupArraySample(1, 42)\', range(2))[1]'};

DROP VIEW v_stream;
DROP VIEW v_plain;
DROP VIEW v_filter;
DROP VIEW v_filter_seeded;
DROP VIEW mv;
DROP TABLE src;
DROP TABLE tgt;
DROP TABLE t;
