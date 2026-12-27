-- The join key is selected twice in a subquery and `USING` changes its type, so two outputs of the join are the same
-- column. Dropping one of them after the runtime filters are added must keep the other.
-- Without the pinned settings the outputs are not dropped at this point.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS c;
DROP TABLE IF EXISTS f;
DROP TABLE IF EXISTS s;

CREATE TABLE a (k UInt8) ENGINE = Memory;
CREATE TABLE b (k UInt8) ENGINE = Memory;
CREATE TABLE c (k UInt64) ENGINE = Memory;
CREATE TABLE f (k FixedString(3)) ENGINE = Memory;
CREATE TABLE s (k String) ENGINE = Memory;

INSERT INTO a VALUES (1), (3);
INSERT INTO b VALUES (1), (2);
INSERT INTO c VALUES (1), (2), (3), (4);
INSERT INTO f VALUES ('a'), ('b');
INSERT INTO s VALUES ('a'), ('c');

SELECT '-- repeated on the right of FULL JOIN';
SELECT * FROM a FULL JOIN (SELECT k, k FROM b) t2 USING (k) INNER JOIN c USING (k) ORDER BY k;

SELECT '-- repeated on the left of FULL JOIN';
SELECT * FROM (SELECT k, k FROM a) t1 FULL JOIN b USING (k) INNER JOIN c USING (k) ORDER BY k;

SELECT '-- LEFT SEMI JOIN';
SELECT * FROM a FULL JOIN (SELECT k, k FROM b) t2 USING (k) LEFT SEMI JOIN c USING (k) ORDER BY k;

SELECT '-- join_use_nulls';
SELECT k, a.k, t2.k FROM a FULL JOIN (SELECT k, k FROM b) t2 USING (k) INNER JOIN c USING (k) ORDER BY k SETTINGS join_use_nulls = 1;

SELECT '-- FixedString and String';
SELECT * FROM (SELECT k, k FROM f) t1 INNER JOIN s USING (k);

DROP TABLE a;
DROP TABLE b;
DROP TABLE c;
DROP TABLE f;
DROP TABLE s;
