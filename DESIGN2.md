# PR #132162 — follow-up fix (agent task #2)

## Context
The work clone /Volumes/MiniCompanion/tmp/pr132162/work contains the agent #1 changes
(staged in the git index): committing-SELECT lock redesign (early release + per-reader units),
background yield gates (streaming-task cycle gate + commit() gate), loopback-remote wait, two new
tests. Read work/SUMMARY.md and skim the diff in ../fix10+9.patch (758 lines) before starting.

## The remaining hole (why this task exists)
The yield gate in `StorageObjectStorageQueue::commit` only skips the commit while the queue is
LOCKED at the moment `commit()` runs. There is a timing gap:
1. Background (table B, or same table) claims a.csv, reads it, inserts its rows.
2. Its `commit()` runs, the queue is unlocked at that instant -> the gate does not fire.
3. Between the gate check and the Keeper transaction landing, a committing SELECT (table A, same
   keeper path) acquires the lock, claims c.csv, commits it (pointer -> c.csv), releases.
4. The background's versioned pointer SET fails (stale version), the commit is re-prepared,
   the pointer is re-read: c.csv > a.csv -> `is_processed` -> **LOGICAL_ERROR "already processed"**
   -> the streaming task dies -> table B's MV ingestion stops forever. Rows are in the table
   (inserted in step 1) so there is no data loss, but the table is dead.

This hole is reachable with the reviewer's exact MV+SELECT repro (thread 10) and deterministically
with agent #1's own new test test_committing_select_background_yields (the failpoint is disabled
after the SELECT finished, so the background commits after the release).

## Task 1 (core): make the strict commit path tolerant of being strictly overtaken
File: src/Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.cpp
Function: `doPrepareProcessedRequests` (line ~855). Current code (lines 863-883):

    if (state.last_processed_path.has_value())
    {
        if (state.is_processed)          // is_processed == (path <= last_processed_path), ctor line ~600
        {
            LOG_TRACE(log, "File {} is already processed, current max processed file: {}", ...);
            if (ignore_if_exists)
                return;
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "File ({}) is already processed, while expected it not to be (path: {})", ...);
        }
        ...

Change the `is_processed` branch to:
- `path == *state.last_processed_path` (someone committed MY exact file — the double-commit
  canary): KEEP the throw for `!ignore_if_exists` (unchanged behavior).
- `path < *state.last_processed_path` (the pointer moved strictly PAST my file after I claimed it):
  instead of throwing, log a LOG_WARNING (message must name both my path and the pointer path and
  say the data was already inserted and the file is marked processed without moving the pointer),
  then `return;` WITHOUT the pointer request — exactly mirroring the existing `ignore_if_exists`
  early return (which also skips the `created_processing_node` cleanup at lines ~930-931; keep that
  consistency, do not add new cleanup here).
- `path > pointer`: unchanged (normal SET/CREATE below).

Notes:
- This function is the strict (ignore_if_exists=false) path used by the non-bucket ordered commit
  (via prepareProcessedRequestsImpl, line ~934) and by the ignore (true) per-bucket path (line ~846).
  The bucket path is already tolerant; you change only the strict non-bucket behavior for the
  strictly-overtaken case.
- `state` is re-read from Keeper at commit time (line ~861), so the comparison reflects the latest
  pointer. The `ignore_if_exists` parameter stays (it now distinguishes the == throw vs return).
- Check other callers of doPrepareProcessedRequests (there should be only the two sites above;
  verify with grep) so the new branch is semantically correct for all of them.
- Also check whether the same strict throw is duplicated anywhere else in the ordered commit path
  (grep "while expected it not to be") and fix it identically if so.

## Task 2: trace the resulting file status and align the new test
After your Task 1 change, an overtaken background file's commit SUCCEEDS (no exception). Determine
precisely what the in-memory per-file status (the one reported by system.s3queue_metadata_cache,
see src/Storages/System/StorageSystemObjectStorageQueueMetadataCache.cpp and the FileStatus state
machine in ObjectStorageQueueIFileMetadata.h) becomes for that file:
- Find where file statuses transition to Processed after a successful Keeper commit response in
  ObjectStorageQueueSource::commit / its finalize helpers (search for onProcessed /
  finalizeProcessed / FileStatus transitions after multiRequest success).
- If the status becomes "Processed" even when no pointer request was issued: update
  test_committing_select_background_yields in tests/integration/test_storage_s3_queue/test_5.py
  (line ~3097): assert status == "Processed" (replace the `!= "Processed"` assertion), update the
  docstring and the comment above the assertion (the file is treated as consumed, ingestion
  continues), and ADD a continuation check: after the existing assertions, insert one more file
  (d.csv, e.g. 10 rows) into the same bucket via the s3() function and poll
  `SELECT count() FROM {table}` until it equals small_rows + big_rows + 10, proving the streaming
  task kept ingesting.
- If the status stays "Processing" (the processing node is left behind and only expires later):
  keep the `!= "Processed"` assertion, keep the docstring wording about the stale state, and still
  ADD the same d.csv continuation check (it proves the task is alive despite the stale status).
Also update work/SUMMARY.md: append a "## Overtaken-commit tolerance" section (what changed, why,
the two-case rule, the traced status outcome, risks) and fix the stale-Processing risk bullet
according to your trace.

## Deliverables (exact)
Work only in /Volumes/MiniCompanion/tmp/pr132162/work. NEVER touch
/Volumes/MiniCompanion/tmp/pr132162/src (a build runs from it).
1. Make the Task 1 + Task 2 edits in the work clone.
2. Incremental patch (only your changes; the index already holds the agent #1 state):
   cd /Volumes/MiniCompanion/tmp/pr132162/work && git diff > /Volumes/MiniCompanion/tmp/pr132162/fix_subsume.patch
3. Regenerate the full superseding patch (C++ + tests only, exclude the .md files):
   git add -A && git reset DESIGN.md DESIGN2.md SUMMARY.md && git diff --cached > /Volumes/MiniCompanion/tmp/pr132162/fix10+9.patch
4. Verify (the src clone's HEAD is still the base 2ea43d8 — its uncommitted #1 changes are NOT
   part of the clone, so `git clone file://.../src` gives a clean base):
   rm -rf /tmp/c2-$$ && git clone --depth 1 file:///Volumes/MiniCompanion/tmp/pr132162/src /tmp/c2-$$
   git -C /tmp/c2-$$ apply --check /Volumes/MiniCompanion/tmp/pr132162/fix10+9.patch   # full patch on base
   git -C /tmp/c2-$$ apply /Volumes/MiniCompanion/tmp/pr132162/fix10+9.patch
   for f in src/Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.cpp \
            src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.cpp \
            src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.h \
            src/Storages/ObjectStorageQueue/ObjectStorageQueueSource.cpp \
            src/Storages/ObjectStorageQueue/ObjectStorageQueueSource.h \
            tests/integration/test_storage_s3_queue/test_5.py; do
     diff <(git -C /Volumes/MiniCompanion/tmp/pr132162/work show :0 "$f") "/tmp/c2-$$/$f" || echo "MISMATCH $f"
   done
   rm -rf /tmp/c2-$$
   (Note: ObjectStorageQueueOrderedFileMetadata.cpp is untouched by #1, so its index blob equals the
   base blob; the diff check still works.)
5. Update work/SUMMARY.md as described.

HARD CONSTRAINTS (same as before): everything you use must compile on the first pass (grep the
tree for every symbol; ClickHouse style: 4-space indent, LOG_WARNING/LOG_TEST macros, std::
qualified); you cannot build or run a server; surgical changes only — do not reformat or reorganize
code you do not need to touch; the work tree must stay applicable on top of the PR head 2ea43d8.
Final chat reply: AT MOST 10 lines — one line per deliverable path, the traced status outcome
(One sentence: Processed-or-not + why), 2 risk bullets.