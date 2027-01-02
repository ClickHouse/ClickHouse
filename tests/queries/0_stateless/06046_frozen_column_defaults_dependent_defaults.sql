-- The default expression of a column can read a column that a part takes from a frozen default (see
-- `freeze_column_defaults_on_alter`). It is evaluated over the frozen values also when the query does not read
-- the frozen column itself.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_dep;

SELECT '-- Wide';

CREATE TABLE t_frozen_dep (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_dep VALUES (1, 10);
ALTER TABLE t_frozen_dep ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z UInt32 DEFAULT y + 1;
ALTER TABLE t_frozen_dep MODIFY COLUMN y DEFAULT 6;
INSERT INTO t_frozen_dep (x, v) VALUES (2, 20);

SELECT x, y, z FROM t_frozen_dep ORDER BY x;
SELECT x, z FROM t_frozen_dep ORDER BY x;
SELECT z FROM t_frozen_dep ORDER BY z;
SELECT 'PREWHERE', x FROM t_frozen_dep PREWHERE z = 6;
SELECT 'PREWHERE', x FROM t_frozen_dep PREWHERE z = 7;
SELECT 'PREWHERE on the frozen column', x, z FROM t_frozen_dep PREWHERE y = 5;
SELECT 'WHERE', x FROM t_frozen_dep WHERE z = 6 SETTINGS optimize_move_to_prewhere = 0;
SELECT 'aggregation', sum(z), min(z), max(z) FROM t_frozen_dep;
SELECT 'lazy materialization', z FROM t_frozen_dep ORDER BY v LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1;

SELECT '-- A mutation reads the dependent column';
ALTER TABLE t_frozen_dep UPDATE v = z WHERE 1;
SELECT x, v, y, z FROM t_frozen_dep ORDER BY x;

SELECT '-- MATERIALIZE COLUMN of the dependent column';
ALTER TABLE t_frozen_dep MATERIALIZE COLUMN z;
SELECT x, z FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;

SELECT '-- Compact, a transitive dependency and a MATERIALIZED column';

CREATE TABLE t_frozen_dep (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_frozen_dep VALUES (1, 10);
ALTER TABLE t_frozen_dep
    ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z UInt32 DEFAULT y + 1, ADD COLUMN w UInt32 DEFAULT z * 10,
    ADD COLUMN m UInt32 MATERIALIZED y + 100;
ALTER TABLE t_frozen_dep MODIFY COLUMN y DEFAULT 6;
INSERT INTO t_frozen_dep (x, v) VALUES (2, 20);

SELECT x, w FROM t_frozen_dep ORDER BY x;
SELECT x, m FROM t_frozen_dep ORDER BY x;
SELECT x, z, w, m FROM t_frozen_dep ORDER BY x;
SELECT *, m FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;

SELECT '-- A subcolumn of the frozen column';

CREATE TABLE t_frozen_dep (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_dep VALUES (1);
ALTER TABLE t_frozen_dep ADD COLUMN t Tuple(a UInt32, b String) DEFAULT (5, 'Hello'), ADD COLUMN z UInt32 DEFAULT t.a + 1;
ALTER TABLE t_frozen_dep MODIFY COLUMN t DEFAULT (6, 'World');
INSERT INTO t_frozen_dep (x) VALUES (2);

SELECT x, z FROM t_frozen_dep ORDER BY x;
SELECT x, t, z FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;

SELECT '-- The frozen default is the default of the type';

CREATE TABLE t_frozen_dep (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_dep VALUES (1, 10);
ALTER TABLE t_frozen_dep ADD COLUMN y UInt32, ADD COLUMN z UInt32 DEFAULT y + 1;
ALTER TABLE t_frozen_dep MODIFY COLUMN y DEFAULT 6;
INSERT INTO t_frozen_dep (x, v) VALUES (2, 20);

SELECT x, z FROM t_frozen_dep ORDER BY x;
SELECT x, y, z FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;

SELECT '-- The mutation that freezes the default is not executed';

CREATE TABLE t_frozen_dep (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_dep VALUES (1, 10);
ALTER TABLE t_frozen_dep ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z UInt32 DEFAULT y + 1;
SYSTEM STOP MERGES t_frozen_dep;
ALTER TABLE t_frozen_dep MODIFY COLUMN y DEFAULT 6 SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT x, z FROM t_frozen_dep ORDER BY x;
SELECT 'PREWHERE', x FROM t_frozen_dep PREWHERE z = 6;

SYSTEM START MERGES t_frozen_dep;
ALTER TABLE t_frozen_dep UPDATE v = z WHERE 1;
SELECT x, v, y, z FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;

SELECT '-- A vertical merge reads the dependent column alone';

CREATE TABLE t_frozen_dep (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0;

INSERT INTO t_frozen_dep VALUES (1, 10);
ALTER TABLE t_frozen_dep ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z UInt32 DEFAULT y + 1;
ALTER TABLE t_frozen_dep MODIFY COLUMN y DEFAULT 6;
INSERT INTO t_frozen_dep (x, v) VALUES (2, 20);
OPTIMIZE TABLE t_frozen_dep FINAL;

SELECT x, z FROM t_frozen_dep ORDER BY x;
SELECT * FROM t_frozen_dep ORDER BY x;

DROP TABLE t_frozen_dep;
