-- Tags: no-replicated-database
-- ^ `CREATE ... CLONE AS` is rejected outright in a Replicated database, so the rejection of a source
-- with pending patch parts cannot be exercised there.

-- A `CREATE ... CLONE AS` fills the destination with an internal `ATTACH PARTITION ALL FROM`, which
-- carries the base parts only: a source with unapplied patch parts (a lightweight `UPDATE`) is rejected
-- by `StorageMergeTree::replacePartitionFrom` and `StorageReplicatedMergeTree::replacePartitionFromImpl`.
-- That rejection used to fire only after the destination table was already published, so the clone failed
-- leaving an orphan empty table behind and a retry hit `TABLE_ALREADY_EXISTS`. It must run before
-- publication: the clone fails with the same error, no table is left, and the retry after `APPLY PATCHES`
-- succeeds.

SET enable_lightweight_update = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS src_clone_pending_patch;
DROP TABLE IF EXISTS dst_clone_pending_patch;

CREATE TABLE src_clone_pending_patch (id UInt64, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- Pin the part layout so the patch part below stays unapplied and is not merged away.
SYSTEM STOP MERGES src_clone_pending_patch;

INSERT INTO src_clone_pending_patch VALUES (1, 10), (2, 20);

-- `UPDATE` writes a patch part that stays unapplied until `APPLY PATCHES` (or a merge) materializes it.
UPDATE src_clone_pending_patch SET v = 11 WHERE id = 1;
SELECT 'unapplied patch parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 'src_clone_pending_patch' AND active
    AND startsWith(partition_id, 'patch-');

CREATE TABLE dst_clone_pending_patch CLONE AS src_clone_pending_patch; -- { serverError 344 }

-- No orphan table was left behind, so the retry below does not hit `TABLE_ALREADY_EXISTS`.
SELECT 'tables after refused clone', count() FROM system.tables
WHERE database = currentDatabase() AND name = 'dst_clone_pending_patch';

-- Applying the patch lifts the rejection, and the adopted parts carry the updated value.
-- (Re-enable merges first: `APPLY PATCHES` materializes the patch via a mutation.)
SYSTEM START MERGES src_clone_pending_patch;
ALTER TABLE src_clone_pending_patch APPLY PATCHES;
CREATE TABLE dst_clone_pending_patch CLONE AS src_clone_pending_patch;
SELECT id, v FROM dst_clone_pending_patch ORDER BY id;

DROP TABLE dst_clone_pending_patch;
DROP TABLE src_clone_pending_patch;
