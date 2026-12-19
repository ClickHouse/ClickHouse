-- A frozen default of a column (see `freeze_column_defaults_on_alter`) stands for stored values:
-- `MATERIALIZE COLUMN` keeps the values of a `DEFAULT` column and calculates the values of a `MATERIALIZED` column anew,
-- and a new default expression that reads other columns does not apply to the rows with a frozen default.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_mat;

SELECT '-- DEFAULT: MATERIALIZE COLUMN writes the frozen values';

CREATE TABLE t_frozen_mat (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_mat VALUES (1);
ALTER TABLE t_frozen_mat ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen_mat MODIFY COLUMN y DEFAULT 'World';
INSERT INTO t_frozen_mat (x) VALUES (2);
INSERT INTO t_frozen_mat VALUES (3, 'Explicit');
ALTER TABLE t_frozen_mat MATERIALIZE COLUMN y;
SELECT * FROM t_frozen_mat ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_mat' AND active AND column IN ('x', 'y');
ALTER TABLE t_frozen_mat MODIFY COLUMN y DEFAULT 'Again';
SELECT * FROM t_frozen_mat ORDER BY x;

DROP TABLE t_frozen_mat;

SELECT '-- MATERIALIZED: MATERIALIZE COLUMN calculates the values anew';

CREATE TABLE t_frozen_mat (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_mat VALUES (1);
ALTER TABLE t_frozen_mat ADD COLUMN m String MATERIALIZED 'Hello';
ALTER TABLE t_frozen_mat MODIFY COLUMN m MATERIALIZED concat('World', toString(x));
INSERT INTO t_frozen_mat VALUES (2);
SELECT x, m FROM t_frozen_mat ORDER BY x;
ALTER TABLE t_frozen_mat MATERIALIZE COLUMN m;
SELECT x, m FROM t_frozen_mat ORDER BY x;
ALTER TABLE t_frozen_mat MODIFY COLUMN m MATERIALIZED 'Again';
SELECT x, m FROM t_frozen_mat ORDER BY x;

DROP TABLE t_frozen_mat;

SELECT '-- MATERIALIZED: the same when MATERIALIZE COLUMN is executed together with the mutation that freezes the default';

CREATE TABLE t_frozen_mat (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_mat VALUES (1);
ALTER TABLE t_frozen_mat ADD COLUMN m String MATERIALIZED 'Hello';
SYSTEM STOP MERGES t_frozen_mat;
ALTER TABLE t_frozen_mat MODIFY COLUMN m MATERIALIZED concat('World', toString(x)) SETTINGS alter_sync = 0;
SELECT x, m FROM t_frozen_mat ORDER BY x;
ALTER TABLE t_frozen_mat MATERIALIZE COLUMN m SETTINGS mutations_sync = 0;
SYSTEM START MERGES t_frozen_mat;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_mat DELETE WHERE 0;
SELECT x, m FROM t_frozen_mat ORDER BY x;

DROP TABLE t_frozen_mat;

SELECT '-- A new default that reads other columns';

CREATE TABLE t_frozen_mat (x UInt8, s String) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_mat VALUES (1, 'a');
ALTER TABLE t_frozen_mat ADD COLUMN y String DEFAULT 'Hello', ADD COLUMN arr Array(UInt8) DEFAULT [1, 2];
SYSTEM STOP MERGES t_frozen_mat;
ALTER TABLE t_frozen_mat MODIFY COLUMN y DEFAULT concat(s, '!'), MODIFY COLUMN arr DEFAULT [x] SETTINGS alter_sync = 0;
INSERT INTO t_frozen_mat (x, s) VALUES (2, 'b');

SELECT 'pending';
SELECT y FROM t_frozen_mat ORDER BY y;
SELECT x, y, arr FROM t_frozen_mat WHERE y != '' ORDER BY x;
SELECT x FROM t_frozen_mat PREWHERE y = 'Hello';
SELECT count() FROM t_frozen_mat WHERE y = 'b!';
SELECT arr.size0 FROM t_frozen_mat ORDER BY x;

SYSTEM START MERGES t_frozen_mat;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_mat DELETE WHERE 0;

SELECT 'executed';
SELECT y FROM t_frozen_mat ORDER BY y;
SELECT x, y, arr FROM t_frozen_mat WHERE y != '' ORDER BY x;
SELECT x FROM t_frozen_mat PREWHERE y = 'Hello';
SELECT count() FROM t_frozen_mat WHERE y = 'b!';
SELECT arr.size0 FROM t_frozen_mat ORDER BY x;

DROP TABLE t_frozen_mat;
