DROP TABLE IF EXISTS t;

CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (1), (2), (3);

SELECT sum(a) FROM (SELECT a FROM t SETTINGS use_query_cache = 1);
SELECT sum(a) FROM (SELECT a FROM t UNION ALL SELECT a FROM t SETTINGS use_query_cache = 1);

ALTER TABLE t MODIFY COLUMN a UInt64;

SELECT sum(a) FROM (SELECT a FROM t SETTINGS use_query_cache = 1);
SELECT sum(a) FROM (SELECT a FROM t UNION ALL SELECT a FROM t SETTINGS use_query_cache = 1);

-- Another table with the same name.
DROP TABLE t;
CREATE TABLE t (a Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (10);

SELECT sum(a) FROM (SELECT a FROM t SETTINGS use_query_cache = 1);
SELECT sum(a) FROM (SELECT a FROM t UNION ALL SELECT a FROM t SETTINGS use_query_cache = 1);

DROP TABLE t;
