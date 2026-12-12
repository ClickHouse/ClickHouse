-- A DEFAULT evaluated for a part that lacks the column it names (or the column of a subcolumn it names)
-- must see that column's own value: its DEFAULT, else its type's default, with the column's type.

DROP TABLE IF EXISTS t_default_missing;
CREATE TABLE t_default_missing (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS enable_vertical_merge_algorithm = 0;
SYSTEM STOP MERGES t_default_missing;
INSERT INTO t_default_missing VALUES (1);
ALTER TABLE t_default_missing
    ADD COLUMN e Enum8('a' = 1, 'b' = 2), ADD COLUMN d Date, ADD COLUMN fs FixedString(3), ADD COLUMN dt DateTime('UTC'),
    ADD COLUMN lc LowCardinality(String), ADD COLUMN q QBit(Float32, 4), ADD COLUMN x Nullable(UInt64),
    ADD COLUMN tp Tuple(a UInt64), ADD COLUMN j JSON;
ALTER TABLE t_default_missing
    ADD COLUMN s_e String DEFAULT toString(e), ADD COLUMN s_d String DEFAULT toString(d),
    ADD COLUMN s_fs UInt64 DEFAULT length(fs), ADD COLUMN s_dt UInt16 DEFAULT toYear(dt),
    ADD COLUMN s_lc String DEFAULT toTypeName(lc), ADD COLUMN s_q String DEFAULT toTypeName(q),
    ADD COLUMN s_x UInt8 DEFAULT x.null, ADD COLUMN s_tp UInt64 DEFAULT tp.a + 1, ADD COLUMN s_j String DEFAULT toTypeName(j.a);

-- Each one alone, so the column it names is not read.
SELECT s_e FROM t_default_missing;
SELECT s_d FROM t_default_missing;
SELECT s_fs FROM t_default_missing;
SELECT s_dt FROM t_default_missing;
SELECT s_lc FROM t_default_missing;
SELECT s_q FROM t_default_missing;
SELECT s_x FROM t_default_missing;
SELECT s_tp FROM t_default_missing;
SELECT s_j FROM t_default_missing;

-- The column is read, its subcolumn is not.
SELECT x, s_x, tp, s_tp FROM t_default_missing;

SELECT k FROM t_default_missing PREWHERE s_e = 'a' AND s_x = 1;

-- An INSERT that omits the columns the defaults name.
INSERT INTO t_default_missing (k) VALUES (2);

SYSTEM START MERGES t_default_missing;
OPTIMIZE TABLE t_default_missing FINAL;
SELECT k, e, s_e, s_d, s_fs, s_dt, s_lc, s_q, s_x, s_tp, s_j FROM t_default_missing ORDER BY k;
SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 't_default_missing' AND event_type = 'MergeParts'
    AND part_name IN (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_default_missing' AND active);
DROP TABLE t_default_missing;

DROP TABLE IF EXISTS t_default_missing_vertical;
CREATE TABLE t_default_missing_vertical (k UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
             min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP MERGES t_default_missing_vertical;
INSERT INTO t_default_missing_vertical VALUES (1);
INSERT INTO t_default_missing_vertical VALUES (2);
ALTER TABLE t_default_missing_vertical
    ADD COLUMN e Enum8('a' = 1, 'b' = 2), ADD COLUMN s String DEFAULT toString(e),
    ADD COLUMN t Tuple(a UInt64) DEFAULT tuple(k * 10), ADD COLUMN c UInt64 DEFAULT t.a + 1;
SELECT s FROM t_default_missing_vertical ORDER BY k;
SELECT c FROM t_default_missing_vertical ORDER BY k;
SELECT t, c FROM t_default_missing_vertical ORDER BY k;

-- The merge stores the values the parts read.
SYSTEM START MERGES t_default_missing_vertical;
OPTIMIZE TABLE t_default_missing_vertical FINAL;
SELECT k, e, s, t, c FROM t_default_missing_vertical ORDER BY k;
SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 't_default_missing_vertical' AND event_type = 'MergeParts'
    AND part_name IN (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_default_missing_vertical' AND active);
DROP TABLE t_default_missing_vertical;

-- A column with a compound name (a Nested member) that the part lacks.
DROP TABLE IF EXISTS t_default_missing_nested;
CREATE TABLE t_default_missing_nested (k UInt64, n Nested(a UInt64)) ENGINE = MergeTree ORDER BY k
    SETTINGS vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
             min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP MERGES t_default_missing_nested;
INSERT INTO t_default_missing_nested VALUES (1, [10, 20]);
INSERT INTO t_default_missing_nested VALUES (2, [30]);
ALTER TABLE t_default_missing_nested ADD COLUMN n.b Array(UInt64), ADD COLUMN `p.q` UInt64;
ALTER TABLE t_default_missing_nested
    ADD COLUMN c UInt64 DEFAULT length(n.b), ADD COLUMN d UInt64 DEFAULT n.b.size0, ADD COLUMN r UInt64 DEFAULT p.q + 1;
SELECT n.b FROM t_default_missing_nested ORDER BY k;
SELECT c FROM t_default_missing_nested ORDER BY k;
SELECT d FROM t_default_missing_nested ORDER BY k;
SELECT r FROM t_default_missing_nested ORDER BY k;
SELECT n.a, c, d FROM t_default_missing_nested ORDER BY k;
SYSTEM START MERGES t_default_missing_nested;
OPTIMIZE TABLE t_default_missing_nested FINAL;
SELECT k, n.a, n.b, c, d, r FROM t_default_missing_nested ORDER BY k;
SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 't_default_missing_nested' AND event_type = 'MergeParts'
    AND part_name IN (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_default_missing_nested' AND active);
DROP TABLE t_default_missing_nested;

-- The same subcolumn of a Nested member on Compact parts.
DROP TABLE IF EXISTS t_default_missing_nested_compact;
CREATE TABLE t_default_missing_nested_compact (k UInt64, n Nested(a UInt64)) ENGINE = MergeTree ORDER BY k
    SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;
SYSTEM STOP MERGES t_default_missing_nested_compact;
INSERT INTO t_default_missing_nested_compact VALUES (1, [10, 20]);
INSERT INTO t_default_missing_nested_compact VALUES (2, [30]);
ALTER TABLE t_default_missing_nested_compact ADD COLUMN n.b Array(UInt64);
ALTER TABLE t_default_missing_nested_compact ADD COLUMN d UInt64 DEFAULT n.b.size0;
SELECT d FROM t_default_missing_nested_compact ORDER BY k;
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_default_missing_nested_compact' AND active;
SYSTEM START MERGES t_default_missing_nested_compact;
OPTIMIZE TABLE t_default_missing_nested_compact FINAL;
SELECT k, n.a, n.b, d FROM t_default_missing_nested_compact ORDER BY k;
DROP TABLE t_default_missing_nested_compact;

-- A column with a compound name that has a DEFAULT of its own, read by another DEFAULT, on a part that lacks both.
DROP TABLE IF EXISTS t_default_missing_compound;
CREATE TABLE t_default_missing_compound (k UInt64, n Nested(a UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_default_missing_compound VALUES (1, [10, 20]);
ALTER TABLE t_default_missing_compound
    ADD COLUMN n.b Array(UInt64), ADD COLUMN n.e Array(UInt64) DEFAULT arrayMap(x -> x + 1, n.a),
    ADD COLUMN `p.r` UInt64 DEFAULT k * 100;
ALTER TABLE t_default_missing_compound
    ADD COLUMN c UInt64 DEFAULT length(n.b), ADD COLUMN f UInt64 DEFAULT length(n.e), ADD COLUMN g UInt64 DEFAULT n.e.size0,
    ADD COLUMN h UInt64 DEFAULT p.r + 1, ADD COLUMN m UInt64 DEFAULT arraySum(arrayMap(n -> n.e, [CAST(tuple(5), 'Tuple(e UInt64)')]));
SELECT c FROM t_default_missing_compound;
SELECT f FROM t_default_missing_compound;
SELECT g FROM t_default_missing_compound;
SELECT h FROM t_default_missing_compound;
-- `n` in the lambda is its argument, not the Nested column.
SELECT f, m FROM t_default_missing_compound;
SELECT n.e, f, g FROM t_default_missing_compound;
INSERT INTO t_default_missing_compound (k, n.a) VALUES (2, [30]);
SELECT k, n.b, n.e, c, f, g, h, m FROM t_default_missing_compound ORDER BY k;
OPTIMIZE TABLE t_default_missing_compound FINAL;
SELECT k, n.b, n.e, c, f, g, h, m FROM t_default_missing_compound ORDER BY k;
DROP TABLE t_default_missing_compound;

-- An alias that a DEFAULT defines shadows a column with a compound name in that DEFAULT only.
DROP TABLE IF EXISTS t_default_missing_shadow;
CREATE TABLE t_default_missing_shadow (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_default_missing_shadow VALUES (1);
ALTER TABLE t_default_missing_shadow ADD COLUMN `p.r` UInt64 DEFAULT k * 100;
ALTER TABLE t_default_missing_shadow
    ADD COLUMN h UInt64 DEFAULT p.r + 1, ADD COLUMN w UInt64 DEFAULT tupleElement(CAST(tuple(5), 'Tuple(r UInt64)') AS p, 'r') + p.r,
    ADD COLUMN v UInt64 DEFAULT arrayMap(x -> (x AS p), [1])[1] + p.r;
SELECT w FROM t_default_missing_shadow;
-- An alias defined in a lambda is visible in the lambda only.
SELECT v FROM t_default_missing_shadow;
SELECT h, w FROM t_default_missing_shadow;
INSERT INTO t_default_missing_shadow (k) VALUES (2);
OPTIMIZE TABLE t_default_missing_shadow FINAL;
SELECT k, h, w, v FROM t_default_missing_shadow ORDER BY k;
DROP TABLE t_default_missing_shadow;

-- A DEFAULT that reads a subcolumn of an EPHEMERAL column, whose own DEFAULT reads a stored column.
DROP TABLE IF EXISTS t_default_missing_ephemeral;
CREATE TABLE t_default_missing_ephemeral (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_default_missing_ephemeral VALUES (1, 7);
ALTER TABLE t_default_missing_ephemeral ADD COLUMN a Tuple(v UInt64) EPHEMERAL tuple(x), ADD COLUMN d UInt64 DEFAULT a.v;
SELECT d FROM t_default_missing_ephemeral;
INSERT INTO t_default_missing_ephemeral (k, x) VALUES (2, 8);
OPTIMIZE TABLE t_default_missing_ephemeral FINAL;
SELECT k, d FROM t_default_missing_ephemeral ORDER BY k;
DROP TABLE t_default_missing_ephemeral;

-- `j.a.b` is a path of the JSON column `j`, not a subcolumn of the column `j.a`.
DROP TABLE IF EXISTS t_default_missing_json;
CREATE TABLE t_default_missing_json (j JSON, `j.a` JSON DEFAULT '{"b":100}', d UInt64 DEFAULT j.a.b) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_default_missing_json (j) VALUES ('{"a":{"b":5}}');
SELECT d, j.a.b FROM t_default_missing_json;
DROP TABLE t_default_missing_json;
