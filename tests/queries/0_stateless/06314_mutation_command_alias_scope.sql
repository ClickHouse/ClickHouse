-- Tags: no-shared-catalog
-- no-shared-catalog: SYSTEM STOP MERGES stops merges only on the current replica, another one would apply the mutation.

-- An alias defined in one command of a mutation is visible only inside that command, as when the commands run in
-- separate stages. Below, the alias `p` is 1 (or 7) on every row, while the column `p` is 1 and 7.

SET mutations_sync = 2;

-- Two DELETE commands share a stage.
DROP TABLE IF EXISTS t_delete_delete;
CREATE TABLE t_delete_delete (n UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_delete_delete VALUES (0, 1), (1, 7);
ALTER TABLE t_delete_delete DELETE WHERE (toUInt32(1) AS p) = 99, DELETE WHERE p = 1;
SELECT 'delete, delete', arraySort(groupArray(n)) FROM t_delete_delete;
DROP TABLE t_delete_delete;

-- The commands run in separate stages, but the part is checked for affected rows with all conditions at once.
DROP TABLE IF EXISTS t_separate_stages;
CREATE TABLE t_separate_stages (n UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_separate_stages VALUES (0, 1), (1, 7);
ALTER TABLE t_separate_stages UPDATE _row_exists = 0 WHERE (toUInt32(7) AS p) = 99, UPDATE _row_exists = 0 WHERE p = 1;
SELECT 'separate stages', arraySort(groupArray(n)) FROM t_separate_stages;
DROP TABLE t_separate_stages;

-- Not only DELETE commands, so the part is not replaced by an empty one.
DROP TABLE IF EXISTS t_update_delete_delete;
CREATE TABLE t_update_delete_delete (n UInt64, v UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_update_delete_delete VALUES (0, 0, 1), (1, 0, 7);
ALTER TABLE t_update_delete_delete UPDATE v = v WHERE 1, DELETE WHERE (toUInt32(1) AS p) = 99, DELETE WHERE p = 1;
SELECT 'update, delete, delete', arraySort(groupArray(n)) FROM t_update_delete_delete;
DROP TABLE t_update_delete_delete;

-- An alias of an UPDATE command and a DELETE command in the same stage.
DROP TABLE IF EXISTS t_update_alias;
CREATE TABLE t_update_alias (n UInt64, v UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_update_alias VALUES (0, 0, 1), (1, 0, 7);
ALTER TABLE t_update_alias UPDATE v = v WHERE 1, DELETE WHERE p = 1, UPDATE v = 5 WHERE (toUInt32(1) AS p) = 99;
SELECT 'update alias', arraySort(groupArray((n, v))) FROM t_update_alias;
DROP TABLE t_update_alias;

-- Row-mask update coalescing is declined when the background max_bytes_in_set is set (as in CI): test_mutation_row_mask_set_limit covers it.
DROP TABLE IF EXISTS t_coalescing_on;
DROP TABLE IF EXISTS t_coalescing_off;
CREATE TABLE t_coalescing_on (n UInt64, v UInt64, p UInt32, k String) ENGINE = MergeTree ORDER BY n
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
             enable_row_mask_update_coalescing = 1;
CREATE TABLE t_coalescing_off AS t_coalescing_on;
ALTER TABLE t_coalescing_off MODIFY SETTING enable_row_mask_update_coalescing = 0;
INSERT INTO t_coalescing_on VALUES (0, 0, 1, 'a'), (1, 0, 1, 'b'), (2, 0, 99, 'a'), (3, 0, 7, 'b');
INSERT INTO t_coalescing_off SELECT * FROM t_coalescing_on;
ALTER TABLE t_coalescing_on UPDATE v = v WHERE 1, DELETE WHERE (toUInt32(_row_exists) AS p) = 99,
    UPDATE _row_exists = 0 WHERE p = 1 AND k IN ('a'), UPDATE _row_exists = 0 WHERE p = 1 AND k IN ('b');
ALTER TABLE t_coalescing_off UPDATE v = v WHERE 1, DELETE WHERE (toUInt32(_row_exists) AS p) = 99,
    UPDATE _row_exists = 0 WHERE p = 1 AND k IN ('a'), UPDATE _row_exists = 0 WHERE p = 1 AND k IN ('b');
SELECT 'coalescing on', arraySort(groupArray(n)) FROM t_coalescing_on;
SELECT 'coalescing off', arraySort(groupArray(n)) FROM t_coalescing_off;
DROP TABLE t_coalescing_on;
DROP TABLE t_coalescing_off;

-- Two different expressions with the same alias in two commands.
DROP TABLE IF EXISTS t_same_alias;
CREATE TABLE t_same_alias (n UInt64, v UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_same_alias VALUES (0, 0, 1), (1, 0, 7);
ALTER TABLE t_same_alias UPDATE v = 1 WHERE (toUInt32(1) AS p) = 99, UPDATE v = 2 WHERE (toUInt32(2) AS p) = 1;
SELECT 'same alias, update', arraySort(groupArray((n, v))) FROM t_same_alias;
ALTER TABLE t_same_alias UPDATE v = 3 WHERE (n + 1 AS p) = 99 AND p > 0, UPDATE v = 4 WHERE (n + 2 AS p) = 3 AND p > 0;
SELECT 'same alias used, update', arraySort(groupArray((n, v))) FROM t_same_alias;
SELECT 'same alias used, mutations', countIf(NOT is_done), countIf(latest_fail_reason != '')
FROM system.mutations WHERE database = currentDatabase() AND table = 't_same_alias';
ALTER TABLE t_same_alias DELETE WHERE (toUInt32(1) AS p) = 99, DELETE WHERE (toUInt32(2) AS p) = 1;
SELECT 'same alias, delete', arraySort(groupArray(n)) FROM t_same_alias;
ALTER TABLE t_same_alias DELETE WHERE (n + 1 AS p) = 99 AND p > 0, DELETE WHERE (n + 2 AS p) = 3 AND p > 0;
SELECT 'same alias used, delete', arraySort(groupArray(n)) FROM t_same_alias;
DROP TABLE t_same_alias;

-- A command cannot read an alias of another command.
DROP TABLE IF EXISTS t_other_alias;
CREATE TABLE t_other_alias (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_other_alias VALUES (0), (4);
ALTER TABLE t_other_alias DELETE WHERE (n + 1 AS q) = 5, DELETE WHERE q = 1; -- { serverError UNKNOWN_IDENTIFIER }
SELECT 'other alias', arraySort(groupArray(n)) FROM t_other_alias;
DROP TABLE t_other_alias;

-- A command reads its own aliases.
DROP TABLE IF EXISTS t_own_alias;
CREATE TABLE t_own_alias (n UInt64, v UInt64, w UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_own_alias VALUES (0, 0, 0), (1, 0, 0), (5, 0, 0), (6, 0, 0);
ALTER TABLE t_own_alias DELETE WHERE (n AS q) = 0 OR q = 5;
ALTER TABLE t_own_alias UPDATE v = (n * 10 AS z), w = z WHERE 1;
SELECT 'own alias', arraySort(groupArray((n, v, w))) FROM t_own_alias;
DROP TABLE t_own_alias;

-- A part that no command touches is not rewritten.
DROP TABLE IF EXISTS t_untouched;
CREATE TABLE t_untouched (k UInt8, n UInt64, p UInt32) ENGINE = MergeTree PARTITION BY k ORDER BY n;
INSERT INTO t_untouched VALUES (1, 0, 1), (1, 1, 7);
INSERT INTO t_untouched VALUES (2, 2, 7), (2, 3, 7);
ALTER TABLE t_untouched DELETE WHERE (toUInt32(7) AS p) = 99, DELETE WHERE p = 1;
SELECT 'untouched rows', arraySort(groupArray(n)) FROM t_untouched;
SYSTEM FLUSH LOGS part_log;
SELECT 'untouched', partition_id, ProfileEvents['MutationUntouchedParts'] FROM system.part_log
WHERE database = currentDatabase() AND table = 't_untouched' AND event_type = 'MutatePart' ORDER BY partition_id;
DROP TABLE t_untouched;

-- A storage that is not MergeTree.
DROP TABLE IF EXISTS t_memory;
CREATE TABLE t_memory (n UInt64, p UInt32) ENGINE = Memory;
INSERT INTO t_memory VALUES (0, 1), (1, 7);
ALTER TABLE t_memory DELETE WHERE (toUInt32(1) AS p) = 99, DELETE WHERE p = 1;
SELECT 'memory', arraySort(groupArray(n)) FROM t_memory;
DROP TABLE t_memory;

-- A mutation applied on the fly.
DROP TABLE IF EXISTS t_on_fly;
CREATE TABLE t_on_fly (n UInt64, p UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_on_fly VALUES (0, 1), (1, 7);
SYSTEM STOP MERGES t_on_fly;
ALTER TABLE t_on_fly DELETE WHERE (toUInt32(1) AS p) = 99, DELETE WHERE p = 1 SETTINGS mutations_sync = 0;
SELECT 'on fly', arraySort(groupArray(n)) FROM t_on_fly SETTINGS apply_mutations_on_fly = 1;
SYSTEM START MERGES t_on_fly;
DROP TABLE t_on_fly;

-- A lightweight update of several commands reads the rows matched by any of them.
DROP TABLE IF EXISTS t_lightweight;
CREATE TABLE t_lightweight (n UInt64, v UInt64, p UInt32) ENGINE = MergeTree ORDER BY n
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_lightweight VALUES (0, 0, 1), (1, 0, 7);
ALTER TABLE t_lightweight UPDATE v = 1 WHERE (toUInt32(7) AS p) = 99, UPDATE v = 2 WHERE p = 1
    SETTINGS enable_lightweight_update = 1, alter_update_mode = 'lightweight_force';
SELECT 'lightweight', arraySort(groupArray((n, v))) FROM t_lightweight;
DROP TABLE t_lightweight;
