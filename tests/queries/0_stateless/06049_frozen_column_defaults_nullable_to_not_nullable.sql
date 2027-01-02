-- A part does not store a `Nullable` column and has a frozen default for it. The column is changed to a type that is
-- not `Nullable`, with a new default that reads another column. The conversion of a `Nullable` column replaces NULL
-- with the current default, so it used to need the columns of that default, which the part was not asked for:
-- the `ALTER` failed with `UNKNOWN_IDENTIFIER`, and so did the reads while its mutation was not finished.
-- https://github.com/ClickHouse/ClickHouse/pull/137663#discussion_r4809417115

SET mutations_sync = 2, alter_sync = 2;

-- The first partition is a `Wide` part, the second one is a `Compact` part.

SELECT '-- A frozen default that is not NULL keeps its value';
DROP TABLE IF EXISTS t_frozen_nullable;
CREATE TABLE t_frozen_nullable (id UInt64, s String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_nullable VALUES (2, 'two'), (4, 'four');
ALTER TABLE t_frozen_nullable MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_nullable VALUES (1, 'one'), (3, 'three');
SELECT partition, part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_frozen_nullable' AND active ORDER BY partition;
ALTER TABLE t_frozen_nullable ADD COLUMN y Nullable(String) DEFAULT 'Hello';
ALTER TABLE t_frozen_nullable MODIFY COLUMN y String DEFAULT concat(s, '!');
INSERT INTO t_frozen_nullable (id, s) VALUES (5, 'five'), (6, 'six');
SELECT * FROM t_frozen_nullable ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_nullable' AND NOT is_done;
SELECT DISTINCT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_frozen_nullable' AND active AND column = 'y';
DROP TABLE t_frozen_nullable;

SELECT '-- The same, read before the mutation is executed';
DROP TABLE IF EXISTS t_frozen_nullable_pending;
CREATE TABLE t_frozen_nullable_pending (id UInt64, s String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_nullable_pending VALUES (2, 'two'), (4, 'four');
ALTER TABLE t_frozen_nullable_pending MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_nullable_pending VALUES (1, 'one'), (3, 'three');
ALTER TABLE t_frozen_nullable_pending ADD COLUMN y Nullable(String) DEFAULT 'Hello';
SYSTEM STOP MERGES t_frozen_nullable_pending;
ALTER TABLE t_frozen_nullable_pending MODIFY COLUMN y String DEFAULT concat(s, '!') SETTINGS alter_sync = 0;
SELECT * FROM t_frozen_nullable_pending ORDER BY id;
SELECT y FROM t_frozen_nullable_pending ORDER BY id;
SELECT id FROM t_frozen_nullable_pending PREWHERE y = 'Hello' ORDER BY id;
SELECT id FROM t_frozen_nullable_pending WHERE y = 'Hello' ORDER BY id;
SELECT id, y.size FROM t_frozen_nullable_pending ORDER BY id;
SYSTEM START MERGES t_frozen_nullable_pending;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_nullable_pending DELETE WHERE 0;
SELECT * FROM t_frozen_nullable_pending ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_nullable_pending' AND NOT is_done;
DROP TABLE t_frozen_nullable_pending;

SELECT '-- A frozen NULL takes the default of the conversion, as a stored NULL does';
DROP TABLE IF EXISTS t_frozen_null;
CREATE TABLE t_frozen_null (id UInt64, s String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_null VALUES (2, 'two'), (4, 'four');
ALTER TABLE t_frozen_null MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_null VALUES (1, 'one'), (3, 'three');
ALTER TABLE t_frozen_null ADD COLUMN y Nullable(String), ADD COLUMN z Nullable(String) DEFAULT NULL;
SYSTEM STOP MERGES t_frozen_null;
ALTER TABLE t_frozen_null MODIFY COLUMN y String DEFAULT concat(s, '!'), MODIFY COLUMN z String DEFAULT concat(s, '?') SETTINGS alter_sync = 0;
SELECT * FROM t_frozen_null ORDER BY id;
SELECT y, z FROM t_frozen_null ORDER BY id;
SELECT id FROM t_frozen_null PREWHERE y = 'two!' OR z = 'three?' ORDER BY id;
SELECT id, y.size FROM t_frozen_null ORDER BY id;
SYSTEM START MERGES t_frozen_null;
ALTER TABLE t_frozen_null DELETE WHERE 0;
SELECT * FROM t_frozen_null ORDER BY id;
-- The values are written by the mutation, so another default does not change them.
ALTER TABLE t_frozen_null MODIFY COLUMN y DEFAULT 'other', MODIFY COLUMN z DEFAULT 'other';
SELECT * FROM t_frozen_null ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_null' AND NOT is_done;
DROP TABLE t_frozen_null;

SELECT '-- Other types';
DROP TABLE IF EXISTS t_frozen_nullable_types;
CREATE TABLE t_frozen_nullable_types (id UInt64, s String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_nullable_types VALUES (2, 'two'), (4, 'four');
ALTER TABLE t_frozen_nullable_types MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_nullable_types VALUES (1, 'one'), (3, 'three');
ALTER TABLE t_frozen_nullable_types
    ADD COLUMN a LowCardinality(Nullable(String)) DEFAULT 'Hello',
    ADD COLUMN b LowCardinality(Nullable(String)),
    ADD COLUMN c Nullable(UInt8) DEFAULT 5,
    ADD COLUMN d Nullable(String) DEFAULT 'World';
SYSTEM STOP MERGES t_frozen_nullable_types;
ALTER TABLE t_frozen_nullable_types
    MODIFY COLUMN a String DEFAULT concat(s, '!'),
    MODIFY COLUMN b LowCardinality(String) DEFAULT concat(s, '?'),
    MODIFY COLUMN c String DEFAULT concat(s, '#'),
    MODIFY COLUMN d LowCardinality(String) DEFAULT concat(s, '$')
    SETTINGS alter_sync = 0;
SELECT * FROM t_frozen_nullable_types ORDER BY id;
SYSTEM START MERGES t_frozen_nullable_types;
ALTER TABLE t_frozen_nullable_types DELETE WHERE 0;
SELECT * FROM t_frozen_nullable_types ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_nullable_types' AND NOT is_done;
DROP TABLE t_frozen_nullable_types;

SELECT '-- A merge before the mutation writes the values';
DROP TABLE IF EXISTS t_frozen_nullable_merge;
CREATE TABLE t_frozen_nullable_merge (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_frozen_nullable_merge VALUES (1, 'one');
INSERT INTO t_frozen_nullable_merge VALUES (2, 'two');
ALTER TABLE t_frozen_nullable_merge ADD COLUMN y Nullable(String) DEFAULT 'Hello', ADD COLUMN z Nullable(String);
SYSTEM STOP MERGES t_frozen_nullable_merge;
ALTER TABLE t_frozen_nullable_merge MODIFY COLUMN y String DEFAULT concat(s, '!'), MODIFY COLUMN z String DEFAULT concat(s, '?') SETTINGS alter_sync = 0;
SYSTEM START MERGES t_frozen_nullable_merge;
OPTIMIZE TABLE t_frozen_nullable_merge FINAL;
ALTER TABLE t_frozen_nullable_merge DELETE WHERE 0;
SELECT * FROM t_frozen_nullable_merge ORDER BY id;
ALTER TABLE t_frozen_nullable_merge MODIFY COLUMN y DEFAULT 'other', MODIFY COLUMN z DEFAULT 'other';
SELECT * FROM t_frozen_nullable_merge ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_nullable_merge' AND NOT is_done;
DROP TABLE t_frozen_nullable_merge;

SELECT '-- The default of the conversion reads a column with a frozen default';
DROP TABLE IF EXISTS t_frozen_nullable_chain;
CREATE TABLE t_frozen_nullable_chain (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_frozen_nullable_chain VALUES (1, 'one');
ALTER TABLE t_frozen_nullable_chain ADD COLUMN a String DEFAULT 'a', ADD COLUMN y Nullable(String);
ALTER TABLE t_frozen_nullable_chain MODIFY COLUMN a DEFAULT 'b';
SYSTEM STOP MERGES t_frozen_nullable_chain;
ALTER TABLE t_frozen_nullable_chain MODIFY COLUMN y String DEFAULT concat(a, '!') SETTINGS alter_sync = 0;
SELECT y FROM t_frozen_nullable_chain ORDER BY id;
SELECT * FROM t_frozen_nullable_chain ORDER BY id;
SYSTEM START MERGES t_frozen_nullable_chain;
ALTER TABLE t_frozen_nullable_chain DELETE WHERE 0;
SELECT * FROM t_frozen_nullable_chain ORDER BY id;
DROP TABLE t_frozen_nullable_chain;

SELECT '-- A column skipped on insert';
DROP TABLE IF EXISTS t_skipped_nullable;
CREATE TABLE t_skipped_nullable (id UInt64, s String, y Nullable(String)) ENGINE = MergeTree ORDER BY id
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_skipped_nullable VALUES (1, 'one', NULL);
INSERT INTO t_skipped_nullable VALUES (2, 'two', NULL);
SYSTEM STOP MERGES t_skipped_nullable;
ALTER TABLE t_skipped_nullable MODIFY COLUMN y String DEFAULT concat(s, '!') SETTINGS alter_sync = 0;
SELECT * FROM t_skipped_nullable ORDER BY id;
SYSTEM START MERGES t_skipped_nullable;
OPTIMIZE TABLE t_skipped_nullable FINAL;
ALTER TABLE t_skipped_nullable DELETE WHERE 0;
SELECT * FROM t_skipped_nullable ORDER BY id;
ALTER TABLE t_skipped_nullable MODIFY COLUMN y DEFAULT 'other';
SELECT * FROM t_skipped_nullable ORDER BY id;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_skipped_nullable' AND NOT is_done;
DROP TABLE t_skipped_nullable;

SELECT '-- A part attached after the change of the type: a merge writes the values';
-- The mutation of the `MODIFY COLUMN` does not process the part, and the column has no default expression when the
-- parts are merged, so the merge could keep the record of the `Nullable` type as it is. The rows of the merged part
-- would then take the default expression that the column gets later.
DROP TABLE IF EXISTS t_skipped_nullable_attach;
CREATE TABLE t_skipped_nullable_attach (id UInt64, s String, y Nullable(String)) ENGINE = MergeTree ORDER BY id
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_skipped_nullable_attach VALUES (1, 'one', NULL);
INSERT INTO t_skipped_nullable_attach VALUES (2, 'two', NULL);
ALTER TABLE t_skipped_nullable_attach DETACH PARTITION tuple();
ALTER TABLE t_skipped_nullable_attach MODIFY COLUMN y String DEFAULT 'x';
ALTER TABLE t_skipped_nullable_attach MODIFY COLUMN y REMOVE DEFAULT;
ALTER TABLE t_skipped_nullable_attach ATTACH PARTITION tuple();
SELECT id, s, concat('[', y, ']') FROM t_skipped_nullable_attach ORDER BY id;
OPTIMIZE TABLE t_skipped_nullable_attach FINAL;
SELECT 'parts that store the column', count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_skipped_nullable_attach' AND active AND column = 'y';
ALTER TABLE t_skipped_nullable_attach MODIFY COLUMN y DEFAULT 'other';
SELECT id, s, concat('[', y, ']') FROM t_skipped_nullable_attach ORDER BY id;
DROP TABLE t_skipped_nullable_attach;
