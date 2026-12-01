# Fix spec: PR #132162 (ClickHouse) — address the two open review threads

You are implementing fixes for a ClickHouse PR. Work ONLY in the clone at
`/Volumes/MiniCompanion/tmp/pr132162/work` (a file:// clone of the PR head `2ea43d8`).
The build tree at `/Volumes/MiniCompanion/tmp/pr132162/src` is being compiled right
now — DO NOT modify anything under `.../src` (no git commands there either).

## Deliverable (the only thing that matters)
1. A unified git diff: `cd /Volumes/MiniCompanion/tmp/pr132162/work && git add -A && git diff --cached > /Volumes/MiniCompanion/tmp/pr132162/fix10+9.patch`
   (must be `git apply`-clean against the PR head; verify with `git apply --check` in a
   throwaway clone).
2. A summary file `/Volumes/MiniCompanion/tmp/pr132162/work/SUMMARY.md` (<= 60 lines):
   what changed where, the reasoning for each hunk, known risks.
Keep your final chat reply under 10 lines: patch path + 3-bullet status. Everything
substantive goes into the files above.

You CANNOT build or run a server (no build access). Write compile-correct C++17/C++23
(Clang, as in the codebase) on the first pass: check every symbol you use exists
(grep the tree), match the codebase style (4-space indent, `std::`-qualified, ClickHouse
logging macros LOG_DEBUG/LOG_TEST, `chassert`, `TSA_` annotations where the class uses them).

## Background (read carefully)

The PR serializes "committing SELECTs" (SELECT with `commit_on_select=1`) on an
ORDERED, UNBUCKETED S3/Azure queue: such a query has its own `FileIterator` and commits
the single processed pointer on its own, so two of them running at once race (one commits
a later file first, the other fails its commit with LOGICAL_ERROR and loses rows).

Current mechanism (all in `src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.cpp`
unless noted; line numbers are for the PR head):

- `class StorageObjectStorageQueue::CommittingSelectLocks` (line 744): per-initial-query
  lock set, registered in a static map `queries` keyed by
  `{initial_query_id|current_query_id}/{initial_address}/{initial_query_start_time_us}`.
  Members: `queues` (vector of `{storage, metadata}`; metadata pointer identifies the
  queue — tables sharing a keeper path share one `ObjectStorageQueueMetadata` and thus
  the pointer), `num_locked` (first N queues locked by this query), `reading`
  (queues currently read by pipelines of this query).
  Statics (lines 2209+): `mutex`, `cv`, `queries`, and `locked_queues`
  (`UnorderedSetWithMemoryTracking<const ObjectStorageQueueMetadata*>` — queues locked
  by committing SELECTs on this server).
- `read()` (line 860): when `do_commit_on_select` and ORDERED and
  `!useBucketsForProcessing` → `CommittingSelectLocks::add(...)` (line 2230) registers
  the queue for the initial query's lock set (dedup by metadata pointer).
- `ReadFromObjectStorageQueue::initializePipeline` (line 926): calls
  `startReading` (line 2289). `startReading` rejects a second read of the same queue by
  the same initial query: non-secondary → `QUERY_NOT_ALLOWED` ("...more than once in one
  query with commit_on_select=1"); secondary (loopback `remote`) → `nullptr`
  → `initializePipeline` installs a `NullSource` (read nothing). Then `lock()` (line 2316)
  waits (100 ms cv steps; checks `isCurrentQueryKilled`, `checkTimeLimit` for break mode,
  `shutdown_called`/TABLE_IS_DROPPED) until ALL of the query's not-yet-locked queues are
  free in `locked_queues`; waiting while holding → non-secondary throws `DEADLOCK_AVOIDED`,
  secondary returns false (read nothing). Then it locks all remaining queues at once
  (inserts into `locked_queues`, bumps `num_locked`). On success a `Reading`
  holder (line 2255, an `ICustomResourceHolder` attached to the pipeline resources)
  is returned; `initializePipeline` forces `processing_threads_num = 1` for committing
  reads. The `Reading` destructor erases the queue from `locks->reading` and, when the
  last reader of the query is gone, releases all locked queues.
- File listing/claiming: `ObjectStorageQueueSource::FileIterator::next()`
  (`src/Storages/ObjectStorageQueue/ObjectStorageQueueSource.cpp` line ~202): refills a
  batch by listing the S3 endpoint, filtering (glob, `filter_expr` from the `_file`
  predicate, `filterProcessableFiles` = hash-ring/processed/failed filters), then claims
  the batch in one Keeper `tryMulti` (setProcessing). A file already claimed/processed by
  anyone is skipped. Note: a `WHERE _file = 'x'` predicate filters files OUT at listing
  time (`VirtualColumnUtils::filterByPathOrFile`), so a filtered SELECT can take ZERO
  files and commit nothing.
- Commit, SELECT path: `ObjectStorageQueueSource::generate()` (line 1117) calls
  `commit(true)` (line 1137) exactly when the source returns its last (empty) chunk.
  `commit` (line 1854) → `prepareCommitRequests` (line ~1530): in ORDERED mode the MAX
  processed file per batch gets `prepareProcessedRequests` (strict) — see
  `ObjectStorageQueueOrderedFileMetadata::doPrepareProcessedRequests`
  (`ObjectStorageQueueOrderedFileMetadata.cpp` line 853): it reads the processed-pointer
  node from Keeper; if the pointer exists and `is_processed` (this file's path <=
  pointer's path) → throws `LOGICAL_ERROR "File ({}) is already processed, while expected
  it not to be"`. That is the failure both open threads hit.
- Commit, INSERT/background path: the streaming task (the lambda in
  `StorageObjectStorageQueue.cpp` around lines 1200-1415, `streamToViews` machinery):
  persistent `streaming_file_iterator` (line 1218); task loop line 1231
  `while (!shutdown_called && !file_iterator->isFinished() && !stream_control.isCancelRequested(cycle_epoch))`
  — each iteration: create sources (line 1279, `commit_once_processed=false`,
  `is_direct_select=false`), execute the insert pipeline, then
  `StorageObjectStorageQueue::commit(...)` (defined line 1443) which does the Keeper
  `tryMulti` of the commit requests. This background path (e.g. a materialized view
  streaming from the table) commits the processed pointer but does NOT take
  `CommittingSelectLocks`.
- Tables sharing a keeper path share ONE `ObjectStorageQueueMetadata` instance
  (`ObjectStorageQueueMetadataFactory::getOrCreate` caches by keeper name+path), so they
  share the processed pointer and the per-file Keeper state.

## The two open review threads (both [Blocker]; full text in
/Volumes/MiniCompanion/tmp/pr132162/threads.json — read them)

THREAD 9 (outdated but open): a committing query can silently return 0 rows from a
populated queue when its LOCAL branch selects no files and its REMOTE branch should
consume them. Repro: ordered unbucketed `default.q`, `commit_on_select=1`, 10 rows in
a.csv;
  SELECT count() FROM (SELECT * FROM default.q WHERE _file = 'absent.csv'
                      UNION ALL SELECT * FROM remote('127.0.0.1','default','q'))
  SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0;
Expected 10, returns 0. Cause: the local read registers `q` during planning; the
loopback-remote secondary read then hits the unconditional `nullptr` in `startReading`
(secondary + queue already in `locks->reading` → `NullSource`). Registration does not
guarantee the local branch consumes any file (file predicate / always-false filter /
early limit). Later `SELECT count() FROM default.q` still returns 10 (nothing committed).
Reviewer: "coordinate registration/rejection with the commit boundary ... or safely
coordinate the two reads. Cover a populated queue and verify the outcome."

THREAD 10 (new, current): a committing SELECT fails with LOGICAL_ERROR and permanently
skips earlier files when ANOTHER TABLE for the same queue ingests through a materialized
view on the same server. Repro: `qa` (S3Queue ordered, buckets=1,
processing_threads_num=1, commit_on_select=1, keeper_path='/repro/background_alias'),
`CREATE TABLE qb AS qa` (same S3 path + same keeper path → shared metadata),
`CREATE TABLE dst ... ENGINE=Memory`; 500000 rows in a.csv, 10 in b.csv;
`SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate`;
session A: `SELECT count() FROM qa SETTINGS stream_like_engine_allow_direct_select=1`;
once a.csv is Processing (rows_processed>0): session B: `CREATE MATERIALIZED VIEW mv TO dst AS SELECT * FROM qb`;
after A finishes: disable failpoint; `SELECT count() FROM dst`; `SELECT count() FROM qa ...`.
Expected: no pointer race; all 500010 rows consumable by A. Observed: A raises
LOGICAL_ERROR, dst=10, final read 0. Cause: qb's background ingestion (streaming task,
no committing-select lock) claims b.csv and commits the shared pointer past a.csv while
A is still reading it; A's strict commit then fails.

## Design (implement exactly this)

### Part 1 — background ingestion must yield to a committing SELECT (THREAD 10)

The lock is keyed by metadata pointer (`locked_queues`), so it already identifies the
shared queue. The background (insert/streaming) path just never consults it. Add two
gates (both only for ORDERED && !useBucketsForProcessing; do NOT touch bucketed/unordered
behavior):

1. Task-level gate (claim pause): in the streaming task loop (line 1231), also stop the
   cycle while the queue's metadata is locked by a committing SELECT:
   extend the while condition (or early-return the cycle) on
   `CommittingSelectLocks::isLocked(metadata.get())` — a NEW static accessor on
   CommittingSelectLocks: true iff the queue's lock is currently held (see bookkeeping
   below). Effect: while a committing SELECT is active, background ingestion of any table
   sharing the metadata takes NO new files (no claims, no inserts, no commits); it
   resumes on the next polling cycle. This is intentional: the interactive committing
   read gets the queue to itself, so its result is complete (it can take files the
   background would have claimed).
2. Commit gate (in-flight pause): at the top of `StorageObjectStorageQueue::commit`
   (line 1443), before building/sending Keeper requests: if the queue's metadata is
   locked by a committing SELECT → wait in a cv loop (e.g. `CommittingSelectLocks::waitUnlocked(metadata.get())`
   — wait on the same static `cv` with `wait_for` 100-500 ms steps, rechecking the lock,
   also bailing out with TABLE_IS_DROPPED when `shutdown_called`) until it is released,
   then proceed. This covers files claimed BEFORE the SELECT started (the task gate only
   gates between iterations). After the wait, the normal commit runs; if the SELECT
   happened to advance the pointer past one of our files, the existing strict check
   handles it (that file ends up Failed and, being below the pointer, is never
   re-listed — acceptable; note it in SUMMARY.md).

Do NOT gate non-committing direct SELECTs (`is_direct_select && !commit_once_processed`):
they never commit the pointer, so they can keep reading concurrently (their iterators
already skip claimed/processed files). The task gate lives in the streaming task only;
no FileIterator changes.

### Part 2 — early release + secondary coordination (THREAD 9)

Problem: the secondary (loopback remote) read is suppressed unconditionally, but the
local branch may have committed nothing. Fix: (a) release the queue lock as soon as the
SELECT's source finishes reading+committing (not only at pipeline destruction), and
(b) make the secondary WAIT for that release, then read what is left — sequentially, so
the two reads can never commit concurrently. No deadlock: the secondary waits only while
holding nothing; its holder (the initial query) has already passed its wait phase and
will release when its source finishes (or on kill/drop).

Bookkeeping change in `CommittingSelectLocks` (replace the `locked_queues` SET with
holder counts — keep the name, change the type to
`std::unordered_map<const ObjectStorageQueueMetadata*, size_t>`; "locked" == count>0):
- Batch acquisition (initial `lock()`): for each newly locked queue, count++ (0→1).
- NEW `Reading::finishEarly()` (idempotent, guarded by a `released` flag): count--,
  erase the queue from `locks->reading`, `cv.notify_all()`. The `Reading` destructor
  performs the same release if it hasn't happened yet (pipeline destruction = fallback).
  NOTE: because two readers of one queue can be in flight (initial + a secondary that
  started after the early release), counts and `locks->reading` must handle
  per-reader entries; make `locks->reading` count-aware or keep one Reading entry per
  reader and release exactly its own (simplest: `locks->reading` becomes a
  `VectorWithMemoryTracking` of `Reading*`-backed entries, or a map
  metadata*→count mirroring the global count; pick the cleanest that keeps the
  duplicate-check semantics below).
- `Reading` is owned by the pipeline (as today) AND the source gets a shared_ptr to it
  (new `ObjectStorageQueueSource` constructor arg, nullable; only set on the
  committing-SELECT path). In `ObjectStorageQueueSource::generate()` (line 1117), right
  after the successful `commit(true)` in the `if (!chunk && commit_once_processed)`
  block, call `reading->finishEarly()` (null-check). On the `commit(false)`/throw path
  do NOT early-release (destructor will; the pointer didn't move, so others may proceed).

`startReading` change (line 2289) — the secondary branch:
- If the queue is already being read by this initial query's pipeline(s) (it is in
  `locks->reading`, i.e. an active holder exists):
  - non-secondary: UNCHANGED → `QUERY_NOT_ALLOWED` (keep; the resolved double-read
    rejection stays).
  - secondary: register a new `Reading` for this reader, then WAIT (cv loop, same
    checks as `lock()`: killed → QUERY_WAS_CANCELLED; `checkTimeLimit()` false → return
    nullptr/read-nothing as today; `shutdown_called` → TABLE_IS_DROPPED) until the
    global count for the queue drops to 0, THEN count++ (atomically under `mutex` —
    loop { if (count==0) { count++; register reading; break; } wait 100ms }).
    If it exits via killed/timeout WITHOUT acquiring, it must release its registration
    and return nullptr (read nothing) — the files remain for a later read.
- If the queue is not in `locks->reading` (initial already early-released, or never
  read it): the secondary takes the normal path (register + `lock()`; with the shared
  object `num_locked` already covers this queue, so `lock()`'s wait loop must NOT
  re-wait on queues [0, num_locked) — extend `lock()` to accept the set of queues THIS
  call actually needs to acquire, and for a secondary that is exactly the queues whose
  count went 0→1 in this call; the initial keeps today's all-remaining-queues batch).
  Careful with `num_locked` semantics: it counts how many of `queues` this locks object
  locked in its batch. After an early release, the queue is unlocked again but still
  < num_locked; a secondary re-acquiring it must increment the global count WITHOUT
  bumping `num_locked` (it re-locks a queue that was already batch-locked). Encode this
  explicitly (e.g. per-queue `locked` flag separate from `num_locked`, or track the
  secondary's own acquisitions in the Reading holders and let the destructor/early
  release manage counts).

`lock()` (initial, line 2316): change the wait condition from set membership to
`count[q] > 0` (the map). Everything else (batch all-or-nothing, DEADLOCK_AVOIDED throw
while holding, killed/time-limit checks, one-by-one acquisition) stays.

Keep the failpoint `object_storage_queue_fail_after_committing_select_lock` behavior
(its test `test_committing_select_lock_released_after_failure` must still pass: a failed
acquisition is followed by a successful read with another query id — the destructor
release covers it).

### Part 3 — integration tests (tests/integration/test_storage_s3_queue/test_5.py)

Follow the style of the existing tests in that file (they use
`started_cluster.instances["instance_without_keeper_fault_injection"]`, `create_table`
with additional_settings, `generate_random_files`, the minio `s3(...)` function helper,
and `SYSTEM ENABLE/DISABLE FAILPOINT` patterns). Add:

1. `test_committing_select_filtered_local_plus_remote_populated` (THREAD 9):
   table, ordered, processing_threads_num=1, commit_on_select=1,
   enable_hash_ring_filtering=0; one file with 10 rows (e.g.
   `generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=10)` —
   note it creates `0.csv`; the `_file` filter must reference a file name that matches
   NOTHING, e.g. `_file = 'absent.csv'`). Query:
   `SELECT count() FROM (SELECT * FROM {t} WHERE _file = 'absent.csv' UNION ALL SELECT * FROM {remote}) SETTINGS prefer_localhost_replica = 0, max_execution_time = 60`
   → assert exactly 10, no error; then `SELECT count() FROM {t}` → 0 (the remote branch
   consumed the file). Also assert the plain `SELECT count() FROM {t}` right after the
   compound query returns 0 (no leftover). Use `remote('127.0.0.1', 'default', '{t}')`
   like `test_committing_select_reading_ordered_queue_locally_and_remotely`.
   Update that existing test's docstring to reflect the new semantics (the secondary
   waits for the local read to finish and then reads what is left; with an
   unfiltered local scan it finds nothing left, as before).
2. `test_committing_select_vs_background_ingestion_of_shared_queue` (THREAD 10):
   two tables with ONE keeper path (`keeper_path` setting, e.g.
   `/clickhouse/test_{first}` like `test_committing_selects_on_two_tables_with_one_keeper_path`),
   ordered, buckets=1, processing_threads_num=1, commit_on_select=1,
   enable_hash_ring_filtering=0, NO deduplication_v2; big a.csv (500000) + small b.csv
   (10) in the shared files_path; `dst` Memory table;
   enable `object_storage_queue_sleep_in_generate`; start session-A thread
   (`SELECT count() FROM {first} SETTINGS stream_like_engine_allow_direct_select = 1`);
   wait until a.csv is Processing with rows_processed>0 (poll
   `system.s3queue_metadata_cache` like the other tests); THEN create
   `CREATE MATERIALIZED VIEW {mv} TO {dst} AS SELECT * FROM {second}`; join the A thread
   (120 s); disable failpoint; assertions: A's query succeeded (no error) and returned
   500010 (the background ingestion yielded, so A took both files);
   `SELECT count() FROM {dst}` → 0; `SELECT count() FROM {first}` → 0.
   (If the choreography proves that the MV claims b.csv before A starts in CI, adjust
   the assertions to the invariant form: A returns no error, A+dst total == 500010,
   final read of both tables == 0, and NO LOGICAL_ERROR in the A error text — and
   document which interleaving you rely on in SUMMARY.md.)
   Clean up: drop MV + tables SYNC, disable failpoint in finally.

## Invariants you MUST preserve (the 9 already-resolved threads; do not regress)
- Opposite-order double-queue reads never deadlock (batch lock, no hold-and-wait).
- Two direct reads of one queue in one query → QUERY_NOT_ALLOWED "more than once".
- A failed lock acquisition (failpoint) releases everything; next query id proceeds.
- `timeout_overflow_mode='break'` waiter stops waiting on its own, reads nothing, files
  remain for a later read (checkTimeLimit path).
- Two tables sharing a keeper path: committing SELECTs through them serialize (the
  metadata-pointer keying), double-read through both rejected.
- `GLOBAL IN` planned twice but read once is allowed (analysis re-plans); a real double
  read is rejected.
- Loopback remote reads of a queue the initial query reads: no failure, every row
  returned exactly once (30 in the existing test).
- `buckets=1, processing_threads_num=4, commit_on_select=1` reads with ONE source
  (the forced `processing_threads_num = 1` in initializePipeline stays).
- Unordered/bucketed modes: completely untouched.

## Files you will change (expected)
- src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.cpp (bulk of it)
- src/Storages/ObjectStorageQueue/StorageObjectStorageQueue.h (small: forward decls are
  already there; keep header changes minimal — a forward declaration is enough if the
  new API lives in the .cpp)
- src/Storages/ObjectStorageQueue/ObjectStorageQueueSource.h/.cpp (the
  `Reading`-holder arg on the source + the `finishEarly` call in `generate()`)
- tests/integration/test_storage_s3_queue/test_5.py (the two tests above)
Do NOT touch FailPoint.cpp (no new failpoint is needed; reuse
`object_storage_queue_sleep_in_generate`).

## Method
1. Read the actual current code in the work clone (the regions above; plus
   `ObjectStorageQueueOrderedFileMetadata.cpp` around lines 830-940 for the strict
   commit check, and the `system.s3queue_metadata_cache` usages in test_5.py).
2. Implement Part 1, then Part 2, then the tests, as focused edits.
3. Re-read every hunk for: exception safety (allocations between a mutation and the
   ownership guard — the class comments call this out), lock annotation correctness
   (the statics are `TSA_GUARDED_BY(mutex)`), and that `git apply --check` passes in a
   fresh throwaway clone (`git clone --depth 1 file:///Volumes/MiniCompanion/tmp/pr132162/src /tmp/applycheck && cd /tmp/applycheck && git apply --check <patch>` —
   /tmp is fine for this small check; delete it after).
4. Write SUMMARY.md and produce the patch (exact command above).