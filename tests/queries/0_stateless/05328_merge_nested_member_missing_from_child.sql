-- A member of a `Nested` that a child of a `Merge` table lacks has the array sizes of the members that the child stores.

DROP TABLE IF EXISTS t_05328_a, t_05328_b, t_05328_m, t_05328_mn, t_05328_c0, t_05328_c1, t_05328_c2, t_05328_mc, t_05328_mem, t_05328_mmem, t_05328_nf, t_05328_mnf, t_05328_mun, t_05328_conv, t_05328_mconv, t_05328_mtup, t_05328_al, t_05328_mal, t_05328_eph, t_05328_meph;

CREATE TABLE t_05328_a (k UInt8, `n.a` Array(UInt8), `p.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_a VALUES (1, [1, 2], [5]);
-- The part does not store `n.d`: its default has another length than `n.a`.
ALTER TABLE t_05328_a ADD COLUMN `n.d` Array(UInt8) DEFAULT [7] AFTER k, ADD COLUMN `q.a` Array(UInt8) ALIAS `n.a`, ADD COLUMN `q.d` Array(UInt8) DEFAULT [7];
CREATE TABLE t_05328_b (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8))) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_b VALUES (2, [3], [7]);
CREATE TABLE t_05328_m (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), `p.b` Array(UInt8)) ENGINE = Merge(currentDatabase(), '^t_05328_[ab]$');
CREATE TABLE t_05328_mn (k UInt8, `n.a` Array(Nullable(UInt8)), `n.b` Array(Nullable(UInt8)), `q.a` Array(UInt8), `q.b` Array(UInt8), `q.d` Array(UInt8)) ENGINE = Merge(currentDatabase(), '^t_05328_a$');

SELECT 'members of two groups';
SELECT k, n.b, p.b FROM t_05328_m ORDER BY k;
SELECT 'a member with a default is read too';
SELECT k, n.d, n.b FROM merge(currentDatabase(), '^t_05328_[ab]$') ORDER BY k;
SELECT 'a subcolumn that only the type of the Merge table has';
SELECT k, n.a.null, n.b FROM t_05328_mn;
SELECT 'subcolumns';
SELECT k, length(n.a), length(n.b), n.b.null FROM merge(currentDatabase(), '^t_05328_[ab]$') ORDER BY k SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'ARRAY JOIN';
SELECT k, b FROM t_05328_m ARRAY JOIN n.b AS b ORDER BY k;
SELECT 'WHERE';
SELECT k FROM t_05328_m WHERE length(n.b) = 2;
SELECT 'the other member only in PREWHERE';
SELECT k, n.b FROM t_05328_m PREWHERE NOT has(n.a, 9) ORDER BY k;
SELECT 'an ALIAS member is read, and a member with a default only in PREWHERE';
SELECT k, q.a, q.b FROM t_05328_mn PREWHERE NOT has(q.d, 9);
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

SET flatten_nested = 0;
CREATE TABLE t_05328_nf (k UInt8, n Nested(a UInt8, c UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_nf VALUES (6, [(1, 3), (2, 4)]);
CREATE TABLE t_05328_mnf (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t_05328_nf$');

SELECT 'the other member is a subcolumn of n';
SELECT k, n.a, n.b FROM t_05328_mnf;

CREATE TABLE t_05328_mun (k UInt8, n Nested(a UInt8, b Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t_05328_mem$');

SELECT 'both members are subcolumns of n in the Merge table';
SELECT k, n.a, n.b FROM t_05328_mun;

CREATE TABLE t_05328_conv (k UInt8, `n.a` String, `n.d` Array(UInt8) DEFAULT [7], `p.a` Array(UInt8), `p.c` Array(UInt64), `q.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_05328_conv (k, n.a, p.a, p.c, q.a) VALUES (7, '[1, 2]', [3], [4], [5, 6]);
CREATE TABLE t_05328_mconv (k UInt8, `n.a` Array(Nullable(UInt8)), `n.b` Array(Nullable(UInt8)), `p.a` String, `p.b` Array(Nullable(UInt8)), `q.a` String, `q.b` Array(UInt8)) ENGINE = Merge(currentDatabase(), '^t_05328_conv$');

SELECT 'the other member is an array only in the Merge table, or only in the child';
SELECT k, n.a, n.b, p.a, p.b FROM t_05328_mconv;
SELECT 'only a subcolumn of the converted member is read';
SELECT k, n.a.null, n.b FROM t_05328_mconv;
SELECT 'the only other member is not an array in the Merge table';
SELECT k, q.b FROM t_05328_mconv;
CREATE TABLE t_05328_mtup (k UInt8, q Tuple(a String), `q.b` Array(UInt8)) ENGINE = Merge(currentDatabase(), '^t_05328_conv$');
SELECT k, q.b FROM t_05328_mtup;
SELECT 'the child stores only a member with a default';
SELECT k, n.b FROM t_05328_mconv;

CREATE TABLE t_05328_al (k UInt8, a Array(UInt8), `n.a` Array(UInt8) ALIAS a) ENGINE = Memory;
INSERT INTO t_05328_al VALUES (8, [1, 2]);
CREATE TABLE t_05328_mal (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t_05328_al$');

SELECT 'the other member is an ALIAS';
SELECT k, x, y FROM t_05328_mal ARRAY JOIN n.a AS x, n.b AS y ORDER BY x;

CREATE TABLE t_05328_eph (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8) EPHEMERAL) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05328_eph (k, n.a) VALUES (9, [1, 2]);
CREATE TABLE t_05328_meph (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t_05328_eph$');

SELECT 'the child declares the member as EPHEMERAL';
SELECT k, n.b FROM t_05328_meph;
SELECT k, n.b.size0, n.b.null FROM t_05328_meph;
SELECT k, x, y FROM t_05328_meph ARRAY JOIN n.a AS x, n.b AS y ORDER BY x;

DROP TABLE t_05328_m, t_05328_mn, t_05328_mc, t_05328_mmem, t_05328_mnf, t_05328_mun, t_05328_mconv, t_05328_mtup, t_05328_mal, t_05328_meph, t_05328_nf, t_05328_conv, t_05328_a, t_05328_b, t_05328_c2, t_05328_c0, t_05328_c1, t_05328_mem, t_05328_al, t_05328_eph;
