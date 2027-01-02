-- A stored column turned into ALIAS or EPHEMERAL must not keep its data in the parts: a column of the same name
-- stored again later (ADD after DROP, REMOVE ALIAS, MODIFY to DEFAULT) must not read the old values.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_ephemeral;
DROP TABLE IF EXISTS t_one_statement;
DROP TABLE IF EXISTS t_remove_alias;
DROP TABLE IF EXISTS t_to_default;
DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_pending;
DROP TABLE IF EXISTS t_created_alias;
DROP TABLE IF EXISTS t_replicated;
DROP TABLE IF EXISTS t_indexed;
DROP TABLE IF EXISTS t_pending_read;
DROP TABLE IF EXISTS t_pending_write;
DROP TABLE IF EXISTS t_only_q;
DROP TABLE IF EXISTS t_only_q_ephemeral;
DROP TABLE IF EXISTS t_only_q_replicated;
DROP TABLE IF EXISTS t_only_q_block_columns;
DROP TABLE IF EXISTS t_only_q_pending;
DROP TABLE IF EXISTS t_only_q_added_again;
DROP TABLE IF EXISTS t_only_two;
DROP TABLE IF EXISTS t_only_q_attached;
DROP TABLE IF EXISTS t_only_q_attached_small;
DROP TABLE IF EXISTS t_only_q_throwing;
DROP TABLE IF EXISTS t_only_q_patch;
DROP TABLE IF EXISTS t_only_q_default_compact;
DROP TABLE IF EXISTS t_only_q_default_wide;
DROP TABLE IF EXISTS t_only_q_materialized;
DROP TABLE IF EXISTS t_only_q_new_materialized;
DROP TABLE IF EXISTS t_queued;
DROP TABLE IF EXISTS t_same_alter;
DROP TABLE IF EXISTS t_cleared_attached;
DROP TABLE IF EXISTS t_renamed_attached;
DROP TABLE IF EXISTS t_drop_index;
DROP TABLE IF EXISTS t_add_index;
DROP TABLE IF EXISTS t_ttl;

CREATE TABLE t_compact (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_compact VALUES (1, 42);
SELECT 'compact', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
ALTER TABLE t_compact MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
ALTER TABLE t_compact DROP COLUMN q;
ALTER TABLE t_compact ADD COLUMN q UInt32;
SELECT 'compact', * FROM t_compact;
OPTIMIZE TABLE t_compact FINAL;
SELECT 'compact after merge', * FROM t_compact;

CREATE TABLE t_wide (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_wide VALUES (1, 42);
SELECT 'wide', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_wide' AND active;
ALTER TABLE t_wide MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
ALTER TABLE t_wide DROP COLUMN q;
ALTER TABLE t_wide ADD COLUMN q UInt32;
SELECT 'wide', * FROM t_wide;
OPTIMIZE TABLE t_wide FINAL;
SELECT 'wide after merge', * FROM t_wide;

CREATE TABLE t_ephemeral (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_ephemeral VALUES (1, 42);
ALTER TABLE t_ephemeral MODIFY COLUMN q UInt32 EPHEMERAL;
ALTER TABLE t_ephemeral DROP COLUMN q;
ALTER TABLE t_ephemeral ADD COLUMN q UInt32;
SELECT 'ephemeral', * FROM t_ephemeral;

CREATE TABLE t_one_statement (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_one_statement VALUES (1, 42);
ALTER TABLE t_one_statement MODIFY COLUMN q UInt32 ALIAS toUInt32(7), DROP COLUMN q, ADD COLUMN q UInt32;
SELECT 'one statement', * FROM t_one_statement;

CREATE TABLE t_remove_alias (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_remove_alias VALUES (1, 42);
ALTER TABLE t_remove_alias MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
ALTER TABLE t_remove_alias MODIFY COLUMN q REMOVE ALIAS;
SELECT 'remove alias', * FROM t_remove_alias;

CREATE TABLE t_to_default (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_to_default VALUES (1, 42);
ALTER TABLE t_to_default MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
ALTER TABLE t_to_default MODIFY COLUMN q UInt32 DEFAULT 5;
SELECT 'to default', * FROM t_to_default;

CREATE TABLE t_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_nested VALUES (1, [11], [42]);
ALTER TABLE t_nested MODIFY COLUMN n.b Array(UInt32) ALIAS [toUInt32(7)];
ALTER TABLE t_nested DROP COLUMN n.b;
ALTER TABLE t_nested ADD COLUMN n.b Array(UInt32);
SELECT 'nested', * FROM t_nested;

-- While the mutation is not done, the parts' data of the column is not read either.
CREATE TABLE t_pending (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_pending VALUES (1, 42);
SYSTEM STOP MERGES t_pending;
ALTER TABLE t_pending MODIFY COLUMN q UInt32 ALIAS toUInt32(7) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_pending MODIFY COLUMN q REMOVE ALIAS;
SELECT 'pending', * FROM t_pending;
SYSTEM START MERGES t_pending;
ALTER TABLE t_pending DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'pending done', * FROM t_pending;
OPTIMIZE TABLE t_pending FINAL;
SELECT 'pending after merge', * FROM t_pending;

-- A column created as ALIAS has no data, so dropping it does not mutate the parts.
CREATE TABLE t_created_alias (id UInt64, q UInt32 ALIAS toUInt32(7)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_created_alias VALUES (1);
ALTER TABLE t_created_alias DROP COLUMN q;
SELECT 'created alias mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_created_alias';

CREATE TABLE t_replicated (id UInt64, q UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05878_t_replicated', 'r1') ORDER BY id;
INSERT INTO t_replicated VALUES (1, 42);
ALTER TABLE t_replicated MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
ALTER TABLE t_replicated DROP COLUMN q;
ALTER TABLE t_replicated ADD COLUMN q UInt32;
SELECT 'replicated', * FROM t_replicated;

-- A column read by a skip index keeps its data.
CREATE TABLE t_indexed (id UInt64, q UInt32, INDEX i q TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_indexed VALUES (1, 42);
ALTER TABLE t_indexed MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 100);
SELECT 'indexed mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_indexed';

-- The conversion is refused while an unfinished mutation reads or writes the column.
CREATE TABLE t_pending_read (id UInt64, q UInt32, z UInt32, a UInt32 ALIAS q) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_pending_read VALUES (1, 42, 0);
SYSTEM STOP MERGES t_pending_read;
ALTER TABLE t_pending_read UPDATE z = a WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_read MODIFY COLUMN q UInt32 ALIAS toUInt32(7); -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_read;
ALTER TABLE t_pending_read DELETE WHERE 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_pending_read MODIFY COLUMN q UInt32 ALIAS toUInt32(7);
SELECT 'pending read', id, q, z FROM t_pending_read;

CREATE TABLE t_pending_write (q UInt32, r UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_pending_write VALUES (42, 0);
SYSTEM STOP MERGES t_pending_write;
ALTER TABLE t_pending_write UPDATE q = 99 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_write DELETE WHERE q = 0 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_write
    MODIFY COLUMN q UInt32 ALIAS 7,
    MODIFY COLUMN q REMOVE ALIAS,
    MODIFY COLUMN r UInt32 ALIAS 8; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_write;
ALTER TABLE t_pending_write DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'pending write', q, r FROM t_pending_write;
SYSTEM STOP MERGES t_pending_write;
ALTER TABLE t_pending_write MODIFY COLUMN q UInt64 SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_pending_write MODIFY COLUMN q UInt64 ALIAS 7 SETTINGS alter_sync = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending_write MODIFY COLUMN q UInt64 EPHEMERAL 7 SETTINGS alter_sync = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_write;
ALTER TABLE t_pending_write DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'pending type change', q, toTypeName(q), r FROM t_pending_write;

-- A part that stores only the converted column gets the default values of another one.
CREATE TABLE t_only_q (q UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q VALUES (42), (43);
ALTER TABLE t_only_q ADD COLUMN s String DEFAULT 'abc', ADD COLUMN id UInt64 DEFAULT 5;
ALTER TABLE t_only_q MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7);
SELECT 'only q', id, s, q FROM t_only_q;
SELECT 'only q stores', groupArray(column) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_only_q' AND active AND column NOT LIKE '\\_%';
ALTER TABLE t_only_q MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q remove alias', id, s, q FROM t_only_q;
OPTIMIZE TABLE t_only_q FINAL;
SELECT 'only q after merge', id, s, q FROM t_only_q;

CREATE TABLE t_only_q_ephemeral (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_only_q_ephemeral VALUES (42);
ALTER TABLE t_only_q_ephemeral ADD COLUMN id UInt64 DEFAULT 5;
ALTER TABLE t_only_q_ephemeral MODIFY COLUMN q UInt32 EPHEMERAL;
ALTER TABLE t_only_q_ephemeral MODIFY COLUMN q UInt32 DEFAULT 6;
SELECT 'only q ephemeral', id, q FROM t_only_q_ephemeral;

CREATE TABLE t_only_q_replicated (q UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05878_t_only_q_replicated', 'r1') ORDER BY tuple();
INSERT INTO t_only_q_replicated VALUES (42);
ALTER TABLE t_only_q_replicated ADD COLUMN id UInt64;
ALTER TABLE t_only_q_replicated MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7);
ALTER TABLE t_only_q_replicated MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q replicated', id, q FROM t_only_q_replicated;

-- The columns `_block_number` and `_block_offset` that the part stores as well can be cleared later.
CREATE TABLE t_only_q_block_columns (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_only_q_block_columns VALUES (42);
OPTIMIZE TABLE t_only_q_block_columns FINAL;
ALTER TABLE t_only_q_block_columns ADD COLUMN id UInt64;
ALTER TABLE t_only_q_block_columns MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7);
ALTER TABLE t_only_q_block_columns MODIFY SETTING enable_block_number_column = 0, enable_block_offset_column = 0;
ALTER TABLE t_only_q_block_columns CLEAR COLUMN _block_number, CLEAR COLUMN _block_offset;
SELECT 'only q block columns', id, q FROM t_only_q_block_columns;
SELECT 'only q block columns stores', groupArray(column) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_only_q_block_columns' AND active;

-- The same when the part's only column is stored again before the mutation is done.
CREATE TABLE t_only_q_pending (q UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q_pending VALUES (42);
ALTER TABLE t_only_q_pending ADD COLUMN id UInt64;
SYSTEM STOP MERGES t_only_q_pending;
ALTER TABLE t_only_q_pending MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_only_q_pending MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q pending', id, q FROM t_only_q_pending;
SYSTEM START MERGES t_only_q_pending;
ALTER TABLE t_only_q_pending DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'only q pending done', id, q FROM t_only_q_pending;

-- The same when no column is left that a pending mutation does not drop. The mutations queued after the drop are applied.
CREATE TABLE t_only_q_added_again (q UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q_added_again VALUES (42);
ALTER TABLE t_only_q_added_again ADD COLUMN id UInt64;
SYSTEM STOP MERGES t_only_q_added_again;
ALTER TABLE t_only_q_added_again MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_only_q_added_again MODIFY COLUMN q REMOVE ALIAS;
ALTER TABLE t_only_q_added_again UPDATE q = 99 WHERE q = 0 SETTINGS mutations_sync = 0;
ALTER TABLE t_only_q_added_again DELETE WHERE q = 0 SETTINGS mutations_sync = 0;
ALTER TABLE t_only_q_added_again MODIFY COLUMN id UInt64 ALIAS toUInt64(q + 5) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'only q added again', id, q FROM t_only_q_added_again;
SYSTEM START MERGES t_only_q_added_again;
ALTER TABLE t_only_q_added_again DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'only q added again done', id, q FROM t_only_q_added_again;

-- The same when the conversion of the part's other column is still pending.
CREATE TABLE t_only_two (q UInt32, r UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_two VALUES (42, 52);
ALTER TABLE t_only_two ADD COLUMN id UInt64;
SYSTEM STOP MERGES t_only_two;
ALTER TABLE t_only_two MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_only_two MODIFY COLUMN r UInt32 ALIAS toUInt32(id + 8) SETTINGS alter_sync = 0, mutations_sync = 0;
SYSTEM START MERGES t_only_two;
ALTER TABLE t_only_two DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'only two', id, q, r FROM t_only_two;
SELECT 'only two stores', groupArray(column) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_only_two' AND active AND column NOT LIKE '\\_%';

-- The same when the part also stores a column that the table does not have any more.
CREATE TABLE t_only_q_attached (q UInt32, r String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q_attached VALUES (42, 'a value longer than the one of q');
ALTER TABLE t_only_q_attached DETACH PARTITION ALL;
ALTER TABLE t_only_q_attached DROP COLUMN r;
ALTER TABLE t_only_q_attached ADD COLUMN id UInt64;
ALTER TABLE t_only_q_attached ATTACH PARTITION ALL;
ALTER TABLE t_only_q_attached MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7);
SELECT 'only q attached', id, q FROM t_only_q_attached;

-- The same when the column that the table does not have any more is the smaller one.
CREATE TABLE t_only_q_attached_small (q UInt32, r UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_only_q_attached_small VALUES (42, 1);
ALTER TABLE t_only_q_attached_small DETACH PARTITION ALL;
ALTER TABLE t_only_q_attached_small DROP COLUMN r;
ALTER TABLE t_only_q_attached_small ADD COLUMN id UInt64;
ALTER TABLE t_only_q_attached_small ATTACH PARTITION ALL;
ALTER TABLE t_only_q_attached_small MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7);
SELECT 'only q attached small', id, q FROM t_only_q_attached_small;

-- The expression is not evaluated when only other columns are read: here it throws on the default value of `s`.
CREATE TABLE t_only_q_throwing (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_only_q_throwing VALUES (42);
ALTER TABLE t_only_q_throwing ADD COLUMN s String;
SYSTEM STOP MERGES t_only_q_throwing;
ALTER TABLE t_only_q_throwing MODIFY COLUMN q UInt32 ALIAS toUInt32(s) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'only q throwing', s FROM t_only_q_throwing;
SYSTEM START MERGES t_only_q_throwing;
ALTER TABLE t_only_q_throwing UPDATE s = '5' WHERE 1;
SELECT 'only q throwing', s, q FROM t_only_q_throwing;

-- The same when the part has a pending lightweight update.
CREATE TABLE t_only_q_patch (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_only_q_patch VALUES (42), (43);
ALTER TABLE t_only_q_patch ADD COLUMN id UInt64 DEFAULT 5;
SYSTEM STOP MERGES t_only_q_patch;
UPDATE t_only_q_patch SET id = 6 WHERE q = 42;
ALTER TABLE t_only_q_patch MODIFY COLUMN q UInt32 EPHEMERAL 0 SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'only q patch', id FROM t_only_q_patch ORDER BY id;
SYSTEM START MERGES t_only_q_patch;
OPTIMIZE TABLE t_only_q_patch FINAL;
SELECT 'only q patch', id FROM t_only_q_patch ORDER BY id;

-- Defaults that throw on the default values of other columns are not calculated to give a part its column.
CREATE TABLE t_only_q_default_compact (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_only_q_default_compact VALUES (42);
ALTER TABLE t_only_q_default_compact ADD COLUMN s UInt32 DEFAULT intDiv(1, q);
ALTER TABLE t_only_q_default_compact MODIFY COLUMN q UInt32 ALIAS 7, MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q default compact', q FROM t_only_q_default_compact;

CREATE TABLE t_only_q_default_wide (q UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_only_q_default_wide VALUES (42);
ALTER TABLE t_only_q_default_wide ADD COLUMN s UInt32 DEFAULT intDiv(1, q);
ALTER TABLE t_only_q_default_wide MODIFY COLUMN q UInt32 ALIAS 7, MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q default wide', q FROM t_only_q_default_wide;

CREATE TABLE t_only_q_materialized (q UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q_materialized VALUES (42);
ALTER TABLE t_only_q_materialized ADD COLUMN s UInt32 MATERIALIZED intDiv(1, q);
ALTER TABLE t_only_q_materialized MODIFY COLUMN q UInt32 ALIAS 7, MODIFY COLUMN q REMOVE ALIAS;
SELECT 'only q materialized', q FROM t_only_q_materialized;

CREATE TABLE t_only_q_new_materialized (q UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_q_new_materialized VALUES (42);
ALTER TABLE t_only_q_new_materialized ADD COLUMN s UInt32, ADD COLUMN m UInt32 MATERIALIZED intDiv(1, s);
ALTER TABLE t_only_q_new_materialized MODIFY COLUMN q UInt32 ALIAS 7;
SELECT 'only q new materialized', s, q FROM t_only_q_new_materialized;

-- The mutation of the first conversion does not read the columns converted after it.
CREATE TABLE t_queued (id UInt64, q UInt32, r UInt32, e UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_queued VALUES (1, 42, 43, 44);
ALTER TABLE t_queued ADD COLUMN s String;
SYSTEM STOP MERGES t_queued;
ALTER TABLE t_queued MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_queued MODIFY COLUMN r UInt32 ALIAS toUInt32(s) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_queued MODIFY COLUMN e UInt32 EPHEMERAL 0 SETTINGS alter_sync = 0, mutations_sync = 0;
SYSTEM START MERGES t_queued;
ALTER TABLE t_queued DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'queued', id, q, s FROM t_queued;

CREATE TABLE t_same_alter (id UInt64, q UInt32, r UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_same_alter VALUES (1, 42, 43);
ALTER TABLE t_same_alter MODIFY COLUMN q UInt32 EPHEMERAL, MODIFY COLUMN r UInt64;
SELECT 'same alter', *, toTypeName(r) FROM t_same_alter;

-- A part keeps a column that was cleared before the part was attached, so it does not get another one.
CREATE TABLE t_cleared_attached (q UInt32, `n.a` Array(UInt32) DEFAULT [5])
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05878_t_cleared_attached', 'r1') ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_cleared_attached VALUES (42, [1, 2]);
ALTER TABLE t_cleared_attached DETACH PARTITION ALL;
ALTER TABLE t_cleared_attached CLEAR COLUMN n.a;
ALTER TABLE t_cleared_attached ADD COLUMN n.b Array(UInt32);
ALTER TABLE t_cleared_attached ATTACH PARTITION ALL;
ALTER TABLE t_cleared_attached MODIFY COLUMN q UInt32 ALIAS 7;
SELECT 'cleared attached', q, n.a, n.b FROM t_cleared_attached;
SELECT 'cleared attached stores', groupArray(column) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_cleared_attached' AND active AND column NOT LIKE '\\_%';

-- The part stores the only column under the name from before the part was attached.
CREATE TABLE t_renamed_attached (q UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05878_t_renamed_attached', 'r1') ORDER BY tuple();
INSERT INTO t_renamed_attached VALUES (42);
ALTER TABLE t_renamed_attached ADD COLUMN id UInt64;
ALTER TABLE t_renamed_attached DETACH PARTITION ALL;
ALTER TABLE t_renamed_attached RENAME COLUMN q TO p;
ALTER TABLE t_renamed_attached ATTACH PARTITION ALL;
ALTER TABLE t_renamed_attached MODIFY COLUMN p UInt32 ALIAS toUInt32(id + 7);
SELECT 'renamed attached', id, p FROM t_renamed_attached;

-- An earlier clause of the ALTER may drop or add the index that reads the column.
CREATE TABLE t_drop_index (id UInt64, q UInt32, INDEX i q TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_drop_index VALUES (1, 42);
ALTER TABLE t_drop_index DROP INDEX i, MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 100);
ALTER TABLE t_drop_index MODIFY COLUMN q REMOVE ALIAS;
SELECT 'drop index', id, q FROM t_drop_index;

CREATE TABLE t_add_index (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_add_index VALUES (1, 42);
ALTER TABLE t_add_index ADD INDEX i q TYPE minmax GRANULARITY 1, MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 100);
SELECT 'add index mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_add_index';

-- A TTL cannot read the converted column, so the ALTER that removes the TTL may convert it in the same statement.
CREATE TABLE t_ttl (id UInt64, q DateTime, r UInt32 TTL q + INTERVAL 100 YEAR) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_ttl VALUES (1, toDateTime(1000000000), 5);
ALTER TABLE t_ttl MODIFY COLUMN q DateTime ALIAS toDateTime(0); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ttl MODIFY COLUMN r REMOVE TTL, MODIFY COLUMN q DateTime ALIAS toDateTime(0);
ALTER TABLE t_ttl DROP COLUMN q;
ALTER TABLE t_ttl ADD COLUMN q DateTime;
SELECT 'ttl', id, toUnixTimestamp(q), r FROM t_ttl;

DROP TABLE t_compact;
DROP TABLE t_wide;
DROP TABLE t_ephemeral;
DROP TABLE t_one_statement;
DROP TABLE t_remove_alias;
DROP TABLE t_to_default;
DROP TABLE t_nested;
DROP TABLE t_pending;
DROP TABLE t_created_alias;
DROP TABLE t_replicated;
DROP TABLE t_indexed;
DROP TABLE t_pending_read;
DROP TABLE t_pending_write;
DROP TABLE t_only_q;
DROP TABLE t_only_q_ephemeral;
DROP TABLE t_only_q_replicated;
DROP TABLE t_only_q_block_columns;
DROP TABLE t_only_q_pending;
DROP TABLE t_only_q_added_again;
DROP TABLE t_only_two;
DROP TABLE t_only_q_attached;
DROP TABLE t_only_q_attached_small;
DROP TABLE t_only_q_throwing;
DROP TABLE t_only_q_patch;
DROP TABLE t_only_q_default_compact;
DROP TABLE t_only_q_default_wide;
DROP TABLE t_only_q_materialized;
DROP TABLE t_only_q_new_materialized;
DROP TABLE t_queued;
DROP TABLE t_same_alter;
DROP TABLE t_cleared_attached;
DROP TABLE t_renamed_attached;
DROP TABLE t_drop_index;
DROP TABLE t_add_index;
DROP TABLE t_ttl;
