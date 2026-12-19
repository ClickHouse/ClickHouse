-- Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree
-- Tag no-fasttest: a UNIQUE KEY INSERT probes the dense index through RocksDB (USE_ROCKSDB), which the fasttest build leaves out.
-- Tag no-ordinary-database: a UNIQUE KEY table commits under its table UUID, which an Ordinary database does not give it.
-- Tag no-replicated-database: TRUNCATE there runs as a replicated DDL, so the parts removed are not the ones this test wrote.
-- Tag no-shared-merge-tree: UNIQUE KEY is supported on plain MergeTree only, and the private CI rewrites MergeTree into SharedMergeTree.
--
-- UNIQUE KEY: TRUNCATE removes the parts that hold the delete bitmaps, so the keys those bitmaps
-- killed are free again. Two shapes of outward link, each unlinked as its part leaves the set:
--   1. `overwrite`: the link points at another part, which TRUNCATE removes before the holder
--   2. `ignore`:    the link points at the holder itself (it kills its own ignored row)
-- Spec: `unique_key_conflict_action` in src/Storages/MergeTree/MergeTreeSettings.cpp -- `overwrite`
-- supersedes the live row, `ignore` keeps the live row and drops the incoming one.
-- docs/reference/statements/truncate.mdx -- TRUNCATE removes all data from the table.
-- Red if TRUNCATE throws, if it leaves rows behind, or if a key it freed is still taken afterwards.

SET enable_unique_key = 1;
SET async_insert = 0;
-- The removal is what this test is about, so make it part of the TRUNCATE instead of a later
-- background round, and keep the count queries off the part-metadata shortcuts.
SET truncate_removes_parts_immediately = 1;
SET optimize_trivial_count_query = 0;
SET optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS uk_trunc_other;
DROP TABLE IF EXISTS uk_trunc_self;

-- 1. `overwrite`: the second INSERT publishes a part whose bitmap kills the row of the first part.
CREATE TABLE uk_trunc_other (id UInt32, v String)
ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
SETTINGS unique_key_conflict_action = 'overwrite', old_parts_lifetime = 0;
-- A merge would absorb the bitmap link that the precondition checks and TRUNCATE has to remove.
SYSTEM STOP MERGES uk_trunc_other;

INSERT INTO uk_trunc_other VALUES (1, 'a');
INSERT INTO uk_trunc_other VALUES (1, 'b');

SELECT 'other_live', id, v FROM uk_trunc_other ORDER BY id;
-- Precondition: one part carries a bitmap, and it names a part that is not itself.
SELECT 'other_links', countIf(notEmpty(unique_key_bitmap_versions)), countIf(has(unique_key_bitmap_versions, 'for_' || name))
FROM system.parts WHERE database = currentDatabase() AND table = 'uk_trunc_other' AND active;

TRUNCATE TABLE uk_trunc_other;
SELECT 'other_after_truncate', count() FROM uk_trunc_other;

-- Key 1 is free again: the row is live, not superseded by a bitmap left over from the holder.
INSERT INTO uk_trunc_other VALUES (1, 'c');
SELECT 'other_reinserted', id, v FROM uk_trunc_other ORDER BY id;

-- 2. `ignore`: the second INSERT keeps row 11 and carries the bitmap that kills its own row 10.
CREATE TABLE uk_trunc_self (id UInt32, v String)
ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
SETTINGS unique_key_conflict_action = 'ignore', old_parts_lifetime = 0;
SYSTEM STOP MERGES uk_trunc_self;

INSERT INTO uk_trunc_self VALUES (10, 'x');
INSERT INTO uk_trunc_self VALUES (10, 'y'), (11, 'z');

SELECT 'self_live', id, v FROM uk_trunc_self ORDER BY id;
-- Precondition: the part that carries a bitmap is the part the bitmap names.
SELECT 'self_links', countIf(notEmpty(unique_key_bitmap_versions)), countIf(has(unique_key_bitmap_versions, 'for_' || name))
FROM system.parts WHERE database = currentDatabase() AND table = 'uk_trunc_self' AND active;

TRUNCATE TABLE uk_trunc_self;
SELECT 'self_after_truncate', count() FROM uk_trunc_self;

-- Both keys are free again: the ignored row is kept this time, and the row it lost to is gone.
INSERT INTO uk_trunc_self VALUES (10, 'w'), (11, 'v');
SELECT 'self_reinserted', id, v FROM uk_trunc_self ORDER BY id;

DROP TABLE uk_trunc_other;
DROP TABLE uk_trunc_self;
