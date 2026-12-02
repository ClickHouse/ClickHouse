-- Tags: no-replicated-database, no-shared-merge-tree
-- no-replicated-database: `CREATE ... CLONE AS` is rejected outright in a Replicated database.
-- no-shared-merge-tree: the source relies on a plain `MergeTree` part keeping its older metadata
-- version until the unfinished `RENAME COLUMN` mutation is materialized; with the engine replaced
-- the part carries no such pending mutation and there is nothing to refuse.

-- A part can read through a pending metadata mutation (`RENAME COLUMN` / `DROP COLUMN`) as an alter
-- conversion derived from its own table's mutation history. The destination of a cross-table clone
-- records its own metadata version, whose history has no such entry, so the conversion is lost and
-- the affected column reads as default. The clone fill (`ATTACH PARTITION ALL FROM`) rejects such a
-- source, but used to do it only after the destination table was already published, leaving an
-- orphan empty table behind. The preflight must reject before publication.

DROP TABLE IF EXISTS src_clone_pending_rename;
DROP TABLE IF EXISTS dst_clone_pending_rename;

CREATE TABLE src_clone_pending_rename (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id;

INSERT INTO src_clone_pending_rename VALUES (1, 10), (2, 20);

-- Leave the rewrite unfinished: merges are stopped and the mutation is not waited for, which keeps
-- the conversion live for the part.
SYSTEM STOP MERGES src_clone_pending_rename;
ALTER TABLE src_clone_pending_rename RENAME COLUMN a TO b SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 'src reads the renamed column', count(), sum(b) FROM src_clone_pending_rename;

CREATE TABLE dst_clone_pending_rename CLONE AS src_clone_pending_rename; -- { serverError 344 }

-- No orphan table was left behind, so the retry below does not hit `TABLE_ALREADY_EXISTS`.
SELECT 'tables after refused clone', count() FROM system.tables
WHERE database = currentDatabase() AND name = 'dst_clone_pending_rename';

-- Materializing the mutation (`OPTIMIZE ... FINAL`) lifts the rejection, and the clone carries the
-- renamed data.
SYSTEM START MERGES src_clone_pending_rename;
OPTIMIZE TABLE src_clone_pending_rename FINAL;

CREATE TABLE dst_clone_pending_rename CLONE AS src_clone_pending_rename;
SELECT 'after OPTIMIZE FINAL the clone carries the renamed data', count(), sum(b)
FROM dst_clone_pending_rename;

DROP TABLE dst_clone_pending_rename;
DROP TABLE src_clone_pending_rename;
