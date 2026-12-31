-- A member of a `Nested` that a child of a `Merge` table lacks has the array sizes of the members that the child stores.

DROP TABLE IF EXISTS t_05328_a, t_05328_b, t_05328_m, t_05328_c0, t_05328_c1, t_05328_c2, t_05328_mc, t_05328_mem, t_05328_mmem;

CREATE TABLE t_05328_a (k UInt8, `n.a` Array(UInt8), `p.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_a VALUES (1, [1, 2], [5]);
-- The part does not store `n.d`: its default has another length than `n.a`.
ALTER TABLE t_05328_a ADD COLUMN `n.d` Array(UInt8) DEFAULT [7] AFTER k;
CREATE TABLE t_05328_b (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8))) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_b VALUES (2, [3], [7]);
CREATE TABLE t_05328_m (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), `p.b` Array(UInt8)) ENGINE = Merge(currentDatabase(), '^t_05328_[ab]$');

SELECT 'members of two groups';
SELECT k, n.b, p.b FROM t_05328_m ORDER BY k;
SELECT 'subcolumns';
SELECT k, length(n.a), length(n.b), n.b.null FROM merge(currentDatabase(), '^t_05328_[ab]$') ORDER BY k SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'ARRAY JOIN';
SELECT k, b FROM t_05328_m ARRAY JOIN n.b AS b ORDER BY k;
SELECT 'WHERE';
SELECT k FROM t_05328_m WHERE length(n.b) = 2;
SELECT 'the other member only in PREWHERE';
SELECT k, n.b FROM t_05328_m PREWHERE NOT has(n.a, 9) ORDER BY k;
SELECT 'the other member only in a row policy';
CREATE ROW POLICY OR REPLACE p_05328 ON t_05328_m USING NOT has(n.a, 9) TO ALL;
SELECT k, n.b FROM t_05328_m ORDER BY k;
DROP ROW POLICY p_05328 ON t_05328_m;

CREATE TABLE t_05328_c0 (k UInt8, `n.a` Array(UInt8), y UInt8 ALIAS k + 1) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO t_05328_c0 VALUES (3, [1, 2]);
CREATE TABLE t_05328_c1 (k UInt8, `n.a` Array(UInt8), y UInt8 ALIAS k + 1) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_c1 VALUES (4, [1, 2]);
CREATE TABLE t_05328_c2 ENGINE = Alias('t_05328_c0');
CREATE TABLE t_05328_mc (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), y UInt8) ENGINE = Merge(currentDatabase(), '^t_05328_c');

SELECT 'share_nested_offsets = 0 for k = 3, also through an Alias';
SELECT k, n.b, y FROM t_05328_mc ORDER BY k;
SELECT k, n.a, n.b FROM t_05328_mc ORDER BY k;

CREATE TABLE t_05328_mem (k UInt8, `n.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_05328_mem VALUES (5, [1, 2]);
CREATE TABLE t_05328_mmem (k UInt8, `n.b` Array(Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t_05328_mem$');

SELECT 'Memory';
SELECT k, n.b FROM t_05328_mmem;

DROP TABLE t_05328_m, t_05328_mc, t_05328_mmem, t_05328_a, t_05328_b, t_05328_c2, t_05328_c0, t_05328_c1, t_05328_mem;
