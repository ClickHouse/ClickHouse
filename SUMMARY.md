# PR #132162 — fix of the two open review threads

## Background
An unbucketed ordered S3/Azure queue has a single processed pointer. A committing SELECT
(`commit_on_select=1`) holds a `CommittingSelectLocks` unit per queue until its pipeline is
destroyed. Open threads: (9) the background ingestion (streaming task + `commit()`) never
consults the locks — it can commit and move the pointer past a file a committing SELECT still
reads (whose commit then fails as "already processed"); (10) the loopback-remote (secondary)
read of the same queue is suppressed with an unconditional `NullSource`, silently losing files
the local branch's filter did not consume.

## Changes (all in the work clone, PR head `2ea43d8`)
`src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.{h,cpp}`
- `CommittingSelectLockHandle` (new, in the .h): derives from `ICustomResourceHolder` (single
  hierarchy, so one object is both the pipeline resource and the source's early-release
  handle); `finishEarly()` is idempotent (release fallback stays in the holder dtor).
- `locked_queues` changed from a set to a per-queue reader **count** map (name kept); the
  per-lockset `reading` list is gone, replaced by per-queue `readers` lists in `Queue`
  (`unit_live`, `unit_reader`). Units are per-reader: the batch is still taken at once
  (no wait-while-holding, the PR's deadlock guarantee is kept), but each reader takes/releases
  exactly its own queue's share. `Reading` (nested, now extends the handle) releases its unit
  once, from `finishEarly` or its dtor; a failed/timed-out acquisition releases nothing.
- New statics `isLocked` / `waitUnlocked` (100 ms steps, `TABLE_IS_DROPPED` on
  `shutdown_called`); private `isFree` / `decrementLocked` (allocation-free rollback); the
  `DEADLOCK_AVOIDED` throw is removed (a waiting reader holds no unit, so no wait cycle is
  possible) and its extern with it.
- `initializePipeline` passes the handle (cast before moving the holder into resources) to
  `createSource`; `createSource` gained a trailing nullable argument (explicit `nullptr` at
  the streaming call site).
- Streaming task loop: a gate before building each insert pipeline — while any committing
  SELECT holds the queue, the task waits (`TABLE_IS_DROPPED` from the wait ends the cycle).
- `StorageObjectStorageQueue::commit`: if the queue is locked, wait for the release, then
  return without committing anything (the files are committed by the SELECT, or by the next
  background commit); applies to both success and failure commits.

`src/Storages/ObjectStorageQueue/ObjectStorageQueueSource.{h,cpp}`
- Trailing nullable `committing_select_reading` ctor argument + const member (nullptr for
  background reads); `generate()` calls `finishEarly()` right after a successful
  `commit(true)` (only on the committed path; a failed commit keeps the lock until the
  pipeline is destroyed).

`tests/integration/test_storage_s3_queue/test_5.py`
- Updated the local/remote docstring (the remote branch now waits and reads what is left)
  and the break-timeout comment (explicit 1 s sleep before reading the status).
- `test_committing_select_background_yields`: background parks in a.csv (failpoint), the
  SELECT holds the queue while reading c.csv; asserts the SELECT succeeds, all rows land
  exactly once, and a.csv never ends `Processed` (its commit was held back, then stale).
- `test_committing_select_loopback_remote_waits_for_release`: filtered local+loopback
  `remote` UNION; asserts the filtered rows, no duplication, queue consumed.

## Known risks
- A background file whose commit was held back and then overtaken by the SELECT's commit
  (pointer strictly past it) is committed as a no-op (see "Overtaken-commit tolerance" below):
  with a single-file batch (nothing to commit) it ends `Failed` ("Unprocessed exception") when
  the metadata destructor runs, in a multi-file batch it ends `Processed` while its processing
  node lingers until the TTL cleanup. Either way the pointer is past the file, so it is never
  reprocessed and there is no data loss or duplication.
- A table restarted between planning and pipeline construction is read without the locks in
  that pipeline (the old code locked the stale metadata; no new failure mode, but unguarded).
- A SYSTEM CANCEL issued while a task waits is observed only after the SELECT releases.

## Overtaken-commit tolerance
The strict ordered commit path (`ObjectStorageQueueOrderedFileMetadata::doPrepareProcessedRequests`,
reached via `prepareProcessedRequestsImpl` with `ignore_if_exists=false`) used to throw
`LOGICAL_ERROR` whenever its file was already processed at commit time (`path <= pointer`,
pointer re-read from Keeper there). That also fired when the pointer moved strictly PAST the
file between claim and commit (the timing gap after the lock gate: the queue unlocked just in
time for the gate, then a committing SELECT committed over the file), killing the streaming
task although its rows were already inserted. The `is_processed` branch is now a two-case
rule: `path < pointer` (strictly overtaken) logs a `LOG_WARNING` naming both paths and returns
without the pointer request — mirroring the `ignore_if_exists` early return, including skipping
the `created_processing_node` removal; `path == pointer` (someone committed this exact file,
the double-commit canary) keeps the `LOGICAL_ERROR` throw for `!ignore_if_exists`;
`path > pointer` is unchanged. The only other callers of `doPrepareProcessedRequests` are the
`ignore_if_exists=true` startup/bucket paths, which already returned early (for them the new
branch only changes the log level; the throw was not duplicated anywhere else in the tree).
Traced in-memory status (system.s3queue_metadata_cache) of an overtaken file: it depends on the
batch. Single-file batch (the usual case, e.g. `s3queue_processing_threads_num=1`): the whole
Keeper pack is empty, `commit()` returns at "Nothing to commit" before `finalizeCommit`, so the
file is never finalized; when the streaming task ends the iteration, the
`~ObjectStorageQueueIFileMetadata` safety net marks it `Failed` ("Unprocessed exception") and
removes the abandoned processing node (ownership check passes — it is still ours). Multi-file
batch: the pack is non-empty, the commit succeeds, `finalizeCommit` finalizes the file
`Processed` (no pointer request was issued for it) while its processing node lingers until the
TTL cleanup — in DEBUG_OR_SANITIZER builds the `debugFinalizeProcessed` chassert on the missing
node can fire in that corner. `test_committing_select_background_yields` now polls for the
traced `Failed` status (the old `!= "Processed"` assertion stayed true but did not pin the
outcome) and inserts a fourth file (d.csv, 10 rows) afterwards, asserting the full count to
prove the streaming task kept ingesting.