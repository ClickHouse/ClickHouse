-- With `share_nested_offsets = 0` a column with a dotted name (`n.a`) is independent of the column `n`, so a drop of `n`
-- does not discard the default frozen for `n.a` (see `freeze_column_defaults_on_alter`).

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_dotted;

SELECT '-- DROP COLUMN n in the ALTER that changes the default of n.a';

CREATE TABLE t_frozen_dotted (x UInt8, n UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_frozen_dotted VALUES (1, 10);
ALTER TABLE t_frozen_dotted ADD COLUMN `n.a` String DEFAULT 'Hello';
ALTER TABLE t_frozen_dotted MODIFY COLUMN `n.a` DEFAULT 'World', DROP COLUMN n;
INSERT INTO t_frozen_dotted (x) VALUES (2);
SELECT x, `n.a` FROM t_frozen_dotted ORDER BY x;
OPTIMIZE TABLE t_frozen_dotted FINAL;
SELECT x, `n.a` FROM t_frozen_dotted ORDER BY x;

DROP TABLE t_frozen_dotted;

SELECT '-- CLEAR COLUMN n in the ALTER that changes the default of n.a';

CREATE TABLE t_frozen_dotted (x UInt8, n UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_frozen_dotted VALUES (1, 10);
ALTER TABLE t_frozen_dotted ADD COLUMN `n.a` String DEFAULT 'Hello';
ALTER TABLE t_frozen_dotted MODIFY COLUMN `n.a` DEFAULT 'World', CLEAR COLUMN n;
INSERT INTO t_frozen_dotted (x) VALUES (2);
SELECT x, n, `n.a` FROM t_frozen_dotted ORDER BY x;

DROP TABLE t_frozen_dotted;

SELECT '-- DROP COLUMN n while the mutation that freezes the default of n.a is pending';

CREATE TABLE t_frozen_dotted (x UInt8, n UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_frozen_dotted VALUES (1, 10);
ALTER TABLE t_frozen_dotted ADD COLUMN `n.a` String DEFAULT 'Hello';
SYSTEM STOP MERGES t_frozen_dotted;
ALTER TABLE t_frozen_dotted MODIFY COLUMN `n.a` DEFAULT 'World' SETTINGS alter_sync = 0;
SELECT 'the default is frozen', x, `n.a` FROM t_frozen_dotted ORDER BY x;
ALTER TABLE t_frozen_dotted DROP COLUMN n SETTINGS alter_sync = 0;
SELECT 'n is dropped', x, `n.a` FROM t_frozen_dotted ORDER BY x;
SELECT 'mutations in progress', count() FROM system.mutations
WHERE database = currentDatabase() AND table = 't_frozen_dotted' AND NOT is_done;
SYSTEM START MERGES t_frozen_dotted;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_dotted DELETE WHERE 0;
INSERT INTO t_frozen_dotted (x) VALUES (2);
SELECT 'executed', x, `n.a` FROM t_frozen_dotted ORDER BY x;

DROP TABLE t_frozen_dotted;

SELECT '-- With share_nested_offsets = 1 a drop of n drops n.a, and the default frozen for it';

CREATE TABLE t_frozen_dotted (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_frozen_dotted VALUES (1);
ALTER TABLE t_frozen_dotted ADD COLUMN `n.a` String DEFAULT 'Hello';
SYSTEM STOP MERGES t_frozen_dotted;
ALTER TABLE t_frozen_dotted MODIFY COLUMN `n.a` DEFAULT 'World' SETTINGS alter_sync = 0;
SELECT 'the default is frozen', x, `n.a` FROM t_frozen_dotted ORDER BY x;
ALTER TABLE t_frozen_dotted DROP COLUMN n SETTINGS alter_sync = 0;
ALTER TABLE t_frozen_dotted ADD COLUMN `n.a` String DEFAULT 'New' SETTINGS alter_sync = 0;
SELECT 'n.a is added again', x, `n.a` FROM t_frozen_dotted ORDER BY x;
SYSTEM START MERGES t_frozen_dotted;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_dotted DELETE WHERE 0;
SELECT 'executed', x, `n.a` FROM t_frozen_dotted ORDER BY x;

DROP TABLE t_frozen_dotted;
