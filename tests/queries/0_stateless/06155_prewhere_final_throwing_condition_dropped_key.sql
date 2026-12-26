-- FINAL can remove all rows of a key on these engines, so a sorting key condition that can throw
-- must not be moved to PREWHERE, where it runs on the rows FINAL removes (here on the cancelled key 0 or 'abc').

SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;
SET apply_prewhere_after_final = 0;
SET allow_reorder_prewhere_conditions = 1;

DROP TABLE IF EXISTS t_collapsing;
DROP TABLE IF EXISTS t_collapsing_str;
DROP TABLE IF EXISTS t_collapsing_date;
DROP TABLE IF EXISTS t_versioned;
DROP TABLE IF EXISTS t_replacing_deleted;
DROP TABLE IF EXISTS t_replacing;

CREATE TABLE t_collapsing (k UInt64, v UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k;
SYSTEM STOP MERGES t_collapsing;
INSERT INTO t_collapsing VALUES (0, 1, 1), (2, 1, 1);
INSERT INTO t_collapsing VALUES (0, 1, -1);

SELECT k, v FROM t_collapsing FINAL WHERE intDiv(10, k) > 1;
SELECT k, v FROM t_collapsing FINAL WHERE intDiv(10, k) > 1 SETTINGS allow_reorder_prewhere_conditions = 0;
SELECT k, v FROM t_collapsing FINAL WHERE k < 5 AND intDiv(10, k) > 1;

-- the guard is moved, the condition that can throw is not
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k < 5 AND intDiv(10, k) > 1)
WHERE explain ILIKE '%Prewhere filter column:%k < 5%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k < 5 AND intDiv(10, k) > 1)
WHERE explain ILIKE '%Prewhere filter column:%DIV%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE intDiv(10, k) > 1)
WHERE explain ILIKE '%Prewhere filter column%';
-- a condition that cannot throw is still moved
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k > 1)
WHERE explain ILIKE '%Prewhere filter column:%k > 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k > 1 SETTINGS allow_reorder_prewhere_conditions = 0)
WHERE explain ILIKE '%Prewhere filter column:%k > 1%';
-- so is `or`, `and` or `not` of conditions that cannot throw
SELECT k, v FROM t_collapsing FINAL WHERE k < 1 OR k >= 2;
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k < 1 OR k >= 2)
WHERE explain ILIKE '%Prewhere filter column:%k < 1 OR k >= 2%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k < 1 OR k >= 2 SETTINGS allow_reorder_prewhere_conditions = 0)
WHERE explain ILIKE '%Prewhere filter column:%k < 1 OR k >= 2%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE (k > 1 AND k < 5) OR NOT (k < 100))
WHERE explain ILIKE '%Prewhere filter column:%k > 1 AND k < 5 OR NOT k < 100%';
-- but not if one of its operands can throw
SELECT k, v FROM t_collapsing FINAL WHERE k = 4 OR intDiv(10, k) > 1;
SELECT k, v FROM t_collapsing FINAL WHERE k = 4 OR intDiv(10, k) > 1 SETTINGS allow_reorder_prewhere_conditions = 0;
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_collapsing FINAL WHERE k = 4 OR intDiv(10, k) > 1)
WHERE explain ILIKE '%Prewhere filter column%';

CREATE TABLE t_collapsing_str (k String, v UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k;
SYSTEM STOP MERGES t_collapsing_str;
INSERT INTO t_collapsing_str VALUES ('123', 1, 1), ('abc', 1, 1);
INSERT INTO t_collapsing_str VALUES ('abc', 1, -1);

SELECT k, v FROM t_collapsing_str FINAL WHERE toUInt64(k) > 5;

CREATE TABLE t_collapsing_date (k String, v UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k;
SYSTEM STOP MERGES t_collapsing_date;
INSERT INTO t_collapsing_date VALUES ('2020-01-01', 1, 1), ('abc', 1, 1);
INSERT INTO t_collapsing_date VALUES ('abc', 1, -1);

SELECT k, v FROM t_collapsing_date FINAL WHERE toModifiedJulianDay(k) > 0;

CREATE TABLE t_versioned (k UInt64, v UInt64, sign Int8, ver UInt64) ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY k;
SYSTEM STOP MERGES t_versioned;
INSERT INTO t_versioned VALUES (0, 1, 1, 1), (2, 1, 1, 1);
INSERT INTO t_versioned VALUES (0, 1, -1, 1);

SELECT k, v FROM t_versioned FINAL WHERE intDiv(10, k) > 1;

CREATE TABLE t_replacing_deleted (k UInt64, v UInt64, ver UInt64, is_deleted UInt8) ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY k;
SYSTEM STOP MERGES t_replacing_deleted;
INSERT INTO t_replacing_deleted VALUES (0, 1, 1, 0), (2, 1, 1, 0);
INSERT INTO t_replacing_deleted VALUES (0, 1, 2, 1);

SELECT k, v FROM t_replacing_deleted FINAL WHERE intDiv(10, k) > 1;
SELECT k, v FROM t_replacing_deleted FINAL WHERE k < 1 OR k >= 2;
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_replacing_deleted FINAL WHERE k < 1 OR k >= 2)
WHERE explain ILIKE '%Prewhere filter column:%k < 1 OR k >= 2%';

-- FINAL keeps a row of every key here, so the condition is moved
CREATE TABLE t_replacing (k UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_replacing;
INSERT INTO t_replacing VALUES (1, 1), (2, 1);

SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM t_replacing FINAL WHERE intDiv(10, k) > 1)
WHERE explain ILIKE '%Prewhere filter column:%DIV%';

DROP TABLE t_collapsing;
DROP TABLE t_collapsing_str;
DROP TABLE t_collapsing_date;
DROP TABLE t_versioned;
DROP TABLE t_replacing_deleted;
DROP TABLE t_replacing;
