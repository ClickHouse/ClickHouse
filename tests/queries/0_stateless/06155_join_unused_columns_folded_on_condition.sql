-- Random settings limits: query_plan_remove_unused_columns=(1, None)

-- A join condition that folds to a constant only in the query plan, while the child join replaces its columns by a dummy one.
-- The constant is at least 1 MiB, so the analyzer does not fold it.

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;
DROP TABLE IF EXISTS fs;
DROP TABLE IF EXISTS s1;
DROP TABLE IF EXISTS s2;

CREATE TABLE t1 (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t2 (b UInt64) ENGINE = MergeTree ORDER BY b;
CREATE TABLE t3 (c UInt64) ENGINE = MergeTree ORDER BY c;
INSERT INTO t1 SELECT number FROM numbers(3);
INSERT INTO t2 SELECT number FROM numbers(4);
INSERT INTO t3 SELECT number FROM numbers(5);

CREATE TABLE fs (x FixedString(3)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE s1 (y String) ENGINE = MergeTree ORDER BY y;
CREATE TABLE s2 (z String) ENGINE = MergeTree ORDER BY z;
INSERT INTO fs VALUES ('a');
INSERT INTO s1 SELECT 'a' FROM numbers(100);
INSERT INTO s2 SELECT 'a\0\0' FROM numbers(100);

SELECT count() FROM fs INNER JOIN s1 ON x = y INNER JOIN s2 ON (x = z) OR length(decodeHTMLComponent(repeat('&nGt;', 200000))) OR (y = z) SETTINGS enable_join_transitive_predicates = 0;
SELECT count() FROM t1 JOIN t2 ON a = b JOIN t3 ON a = c OR length(repeat('ab', 600000)) OR b = c;
SELECT count() FROM t1 JOIN t2 ON a = b JOIN t3 ON a = c OR b = c OR length(repeat('ab', 600000));

DROP TABLE t1;
DROP TABLE t2;
DROP TABLE t3;
DROP TABLE fs;
DROP TABLE s1;
DROP TABLE s2;
