#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageParallelListingIterator.h>

#include <Common/CurrentMetrics.h>
#include <Common/StringUtils.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/setThreadName.h>

#include <algorithm>
#include <array>
#include <chrono>


namespace CurrentMetrics
{
    extern const Metric ObjectStorageParallelListingThreads;
    extern const Metric ObjectStorageParallelListingThreadsActive;
    extern const Metric ObjectStorageParallelListingThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{
    /// A flat directory is split a single level: its keyspace is fanned out by the byte alphabet
    /// observed in the first page (typically ~16 for hex/UUID names), and each resulting sub-range is
    /// paginated serially in parallel with the others. Recursive (multi-level) splitting is deliberately
    /// avoided: for keys that share a long common prefix (e.g. `pageviews-YYYYMMDD-HH`) the alphabet does
    /// not divide them, so deeper levels only issue empty boundary probes (pure overhead) while one
    /// sub-range still holds all the keys. A single level captures the win for uniformly distributed keys
    /// without ever being slower than serial for clustered keys.
    constexpr size_t FLAT_SPLIT_BUDGET = 1;

    /// Query cancellation does not notify our condition variables, so the consumer waits in bounded
    /// slices and re-checks `check_cancellation` on each timeout instead of blocking indefinitely.
    constexpr std::chrono::milliseconds CANCELLATION_POLL_INTERVAL{100};

    /// A fresh hierarchical range whose first page descends into at least this many sub-"directories"
    /// (none of them pruned) is a candidate for recursive listing; see `probeRecursiveListing`. The threshold
    /// is deliberately low: partitioned layouts often have only a few values per level (e.g.
    /// `year=*/month=*/` or `type=*/year=*/quarter=*/`) and small leaf directories, so a whole subtree fits
    /// in one or a few recursive pages, while the delimited walk pays one request per leaf directory (on
    /// real S3 this made such listings up to several times slower than the serial one). The price is one
    /// extra request for a range where the probe does not pay off. A range with a single sub-"directory"
    /// is not probed: the walk just descends into it.
    constexpr size_t MIN_CHILDREN_FOR_RECURSIVE_PROBE = 2;

    /// The recursive probe page of such a range must span at least this many sub-"directories" for the
    /// range to be listed recursively: the delimited walk costs at least one request per descended
    /// sub-"directory", while the recursive listing covers this many of them per request. Requiring a
    /// clear margin keeps dense layouts (a few big directories) on the parallel delimited walk.
    constexpr size_t MIN_DIRECTORIES_PER_RECURSIVE_PAGE = 8;

    /// How many pages a listing that starts as the serial one (`start_as_serial_listing`) lists the way the
    /// serial listing does, before it considers the walk. The walk begins with one request per "directory"
    /// level of the last listed key, most of which find nothing in a small listing, so a listing that the
    /// serial one finishes in this many requests is left to it entirely. Every page here is one more
    /// sequential request before a big listing is parallelized, so the number is kept small.
    constexpr size_t SERIAL_PAGES_BEFORE_WALK = 2;
}

ObjectStorageParallelListingIterator::ObjectStorageParallelListingIterator(
    std::string root_prefix_,
    size_t num_threads_,
    size_t max_buffered_keys_,
    ListLevelFunction list_level_,
    ProbeLevelFunction probe_level_,
    std::function<bool(const std::string & common_prefix)> should_descend_,
    bool allow_keyspace_split_,
    std::function<void()> check_cancellation_,
    size_t max_pending_range_bytes_,
    size_t max_buffered_object_bytes_,
    bool allow_start_after_,
    std::string root_range_end_,
    std::function<bool(const std::string & common_prefix)> is_marker_only_prefix_,
    size_t max_page_bytes_bound_,
    bool listing_is_ordered_,
    bool allow_recursive_listing_,
    bool start_as_serial_listing_)
    : num_threads(std::max<size_t>(num_threads_, 1))
    , max_buffered_objects(std::max<size_t>(max_buffered_keys_, 1))
    , max_buffered_object_bytes(std::max<size_t>(max_buffered_object_bytes_, 1))
    , max_page_bytes_bound(max_page_bytes_bound_)
    /// Keep the shared queue big enough to feed every worker with stealable work, but bounded (independent
    /// of the listing size): the bulk of a wide walk lives on the workers' private depth-first frontiers.
    , max_pending_ranges(std::max<size_t>(num_threads * 4, 64))
    , max_pending_range_bytes(std::max<size_t>(max_pending_range_bytes_, 1))
    , allow_start_after(allow_start_after_)
    , listing_is_ordered(listing_is_ordered_)
    , allow_recursive_listing(allow_recursive_listing_)
    , list_level(std::move(list_level_))
    , probe_level(std::move(probe_level_))
    , should_descend(std::move(should_descend_))
    , is_marker_only_prefix(std::move(is_marker_only_prefix_))
    , check_cancellation(std::move(check_cancellation_))
    , thread_group(getCurrentThreadGroup())
    , pool(
          CurrentMetrics::ObjectStorageParallelListingThreads,
          CurrentMetrics::ObjectStorageParallelListingThreadsActive,
          CurrentMetrics::ObjectStorageParallelListingThreadsScheduled,
          /* max_threads */ num_threads,
          /* max_free_threads */ 0,
          /* queue_size */ num_threads)
{
    /// Both stop a range early on the assumption that the entries after a given one sort after it.
    if (!listing_is_ordered && (!root_range_end_.empty() || is_marker_only_prefix))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The parallel listing of an unordered storage cannot stop a range early (root range end: '{}', marker-only prefixes: {})",
            root_range_end_,
            static_cast<bool>(is_marker_only_prefix));

    ListRange root;
    root.prefix = std::move(root_prefix_);
    /// Bounds only this root range (`listRange` stops paginating once past `end`); the ranges created for
    /// the sub-"directories" discovered within the bound carry no bound of their own — their keys sort
    /// within it already. See the constructor comment.
    root.end = std::move(root_range_end_);
    /// The caller's bound is the least key *outside* the region of interest (`leastKeyAfterPrefixRegion`),
    /// so it is exclusive: the key equal to it must neither be emitted nor keep the root paginating.
    root.end_exclusive = true;
    root.split_pos = root.prefix.size();
    /// A zero budget disables flat keyspace splitting (and the `StartAfter` requests it issues), so a flat
    /// directory is paginated serially; the hierarchical delimiter walk is unaffected.
    /// A storage that rejects `start_after` cannot be keyspace-split either, whatever the caller passed, and
    /// neither can an unordered one: the split derives its boundaries from the last listed key and stops each
    /// slice once its keys pass the slice's upper bound.
    root.split_budget = allow_keyspace_split_ && allow_start_after_ && listing_is_ordered_ ? FLAT_SPLIT_BUDGET : 0;
    root.use_delimiter = true;
    /// A bounded root range starts from a prefix wider than the keys of interest, so a recursive page of it
    /// could be filled with keys the walk never lists. The walk goes on from the last key of the serial
    /// pages, which takes `StartAfter` and the order of the keys.
    root.start_as_serial_listing
        = start_as_serial_listing_ && allow_recursive_listing_ && listing_is_ordered_ && allow_start_after_ && root.end.empty();
    pending_range_bytes = rangeBytes(root);
    peak_pending_range_bytes = pending_range_bytes;
    ranges_to_list.push_back(std::move(root));
    outstanding_ranges = 1;
    peak_outstanding_ranges = 1;
}

size_t ObjectStorageParallelListingIterator::rangeBytes(const ListRange & range)
{
    return sizeof(ListRange) + range.prefix.size() + range.start_after.size() + range.end.size() + range.continuation_token.size();
}

size_t ObjectStorageParallelListingIterator::batchBytes(const RelativePathsWithMetadata & batch)
{
    /// std::map allocates one node per entry; approximate the node overhead by the element type.
    auto attributes_bytes = [](const ObjectAttributes & attributes)
    {
        size_t bytes = 0;
        for (const auto & [key, value] : attributes)
            bytes += sizeof(ObjectAttributes::value_type) + key.size() + value.size();
        return bytes;
    };

    size_t bytes = sizeof(RelativePathsWithMetadata) + batch.capacity() * sizeof(RelativePathWithMetadataPtr);
    for (const auto & object : batch)
    {
        bytes += sizeof(RelativePathWithMetadata) + object->relative_path.size();
        if (object->path_for_glob_matching)
            bytes += object->path_for_glob_matching->size();
        if (object->path_for_deduplication)
            bytes += object->path_for_deduplication->size();
        /// The metadata payload matters: S3 listings buffer an `etag` for every object, and `tags`
        /// (the `_tags` virtual column) or `attributes` can dwarf the path itself.
        if (object->metadata)
        {
            bytes += object->metadata->etag.size();
            bytes += attributes_bytes(object->metadata->tags);
            bytes += attributes_bytes(object->metadata->attributes);
        }
    }
    return bytes;
}

size_t ObjectStorageParallelListingIterator::pageBytesUpperBound(size_t max_keys, size_t max_object_payload_bytes)
{
    /// Mirrors `batchBytes`. A batch is built by `push_back`, so its capacity is below twice its size.
    return sizeof(RelativePathsWithMetadata)
        + max_keys * (2 * sizeof(RelativePathWithMetadataPtr) + sizeof(RelativePathWithMetadata) + max_object_payload_bytes);
}

ObjectStorageParallelListingIterator::~ObjectStorageParallelListingIterator()
{
    {
        std::lock_guard lock(mutex);
        stop = true;
    }
    work_available.notify_all();
    result_available.notify_all();
    space_available.notify_all();
    pool.wait();
}

void ObjectStorageParallelListingIterator::ensureStarted(std::unique_lock<std::mutex> & lock)
{
    if (started)
        return;
    started = true;
    /// Start only as many workers as the initially queued range(s) need (one for the root); the pool
    /// grows later, on demand, as sub-directories and keyspace-split slices are discovered.
    maybeSpawnWorkers(lock);
}

void ObjectStorageParallelListingIterator::maybeSpawnWorkers(std::unique_lock<std::mutex> &)
{
    if (stop || finished)
        return;

    /// Every idle worker will pick up one queued range, and so will every worker we start here; start
    /// just enough (capped at `num_threads`) to cover the ranges that no idle worker is waiting for.
    /// This bounds the pool to the actual fan-out instead of eagerly grabbing `num_threads` global-pool
    /// threads up front: a flat directory that never fans out runs on a single worker.
    size_t covered = idle_workers;
    while (covered < ranges_to_list.size() && scheduled_workers < num_threads)
    {
        pool.scheduleOrThrowOnError(NamedJob{ThreadName::S3_LIST_POOL, [this] { worker(); }});
        ++scheduled_workers;
        ++covered;
    }
}

void ObjectStorageParallelListingIterator::donateLocked(
    std::deque<ListRange> & local_frontier, std::unique_lock<std::mutex> & lock)
{
    /// Hand the shallowest ranges of this worker's private frontier to the shared queue so idle workers can
    /// steal them, keeping the shared queue populated up to (but never past) its cap. The worker keeps the
    /// deepest ranges for itself, so the overall walk stays depth-first and the pending-range frontier stays
    /// bounded by the active parallelism and the tree depth rather than the total directory count.
    bool donated = false;
    while (!local_frontier.empty() && ranges_to_list.size() < max_pending_ranges)
    {
        ranges_to_list.push_back(std::move(local_frontier.front()));
        local_frontier.pop_front();
        donated = true;
    }
    if (donated)
    {
        /// Grow the pool to match the shared fan-out (bounded by `num_threads`) before waking workers.
        maybeSpawnWorkers(lock);
        work_available.notify_all();
    }
}

void ObjectStorageParallelListingIterator::trimToBudgetLocked(
    const ListRange & range,
    bool hierarchical,
    std::vector<ListRange> & follow_up,
    RelativePathsWithMetadata & batch,
    std::unique_lock<std::mutex> &) const
{
    /// A single follow-up range at most replaces the range just consumed, so it cannot grow the frontier;
    /// trimming below also always keeps at least one range plus its one-range replacement for the rest.
    if (follow_up.size() <= 2)
        return;

    size_t total_bytes = 0;
    for (const auto & r : follow_up)
        total_bytes += rangeBytes(r);
    if (pending_range_bytes + total_bytes <= max_pending_range_bytes)
        return;

    const size_t allowance = max_pending_range_bytes > pending_range_bytes ? max_pending_range_bytes - pending_range_bytes : 0;

    if (hierarchical)
    {
        /// The resume range below re-lists the parent strictly after the last kept child, which drops the
        /// unkept children only if they sort after it, and drops the continuation-token range only if the
        /// parent's later pages do too. Neither holds for an unordered listing: keep the whole fan-out.
        if (!listing_is_ordered)
            return;

        /// `follow_up` is the parent's pending continuation (if the page was truncated) followed by the
        /// child ranges of this page in ascending order. Keep the leading children that fit the budget (at
        /// least one, so the walk progresses) and replace everything else with a single "resume" range that
        /// re-lists the parent strictly after the last kept child: the storage then re-discovers the unkept
        /// siblings of this page and, past them, the parent's later pages — so the resume also subsumes the
        /// continuation-token range, which is dropped.
        const size_t first_child = follow_up.front().is_continuation ? 1 : 0;
        chassert(follow_up.size() > first_child);

        std::vector<ListRange> kept;
        kept.reserve(follow_up.size());
        size_t kept_bytes = 0;
        size_t index = first_child;
        for (; index < follow_up.size(); ++index)
        {
            const size_t bytes = rangeBytes(follow_up[index]);
            if (!kept.empty() && kept_bytes + bytes > allowance)
                break;
            kept_bytes += bytes;
            kept.push_back(std::move(follow_up[index]));
        }

        ListRange resume;
        resume.prefix = range.prefix;
        resume.start_after = kept.back().prefix;
        resume.end = range.end;
    resume.end_exclusive = range.end_exclusive;
        resume.split_pos = range.split_pos;
        resume.split_budget = range.split_budget;
        resume.use_delimiter = true;
        /// `start_after` is exactly the last kept child's common prefix. Real S3 returns only
        /// `CommonPrefixes` lexicographically greater than `StartAfter`, so it skips that group whole —
        /// which is exactly right, since the kept child range already covers it. Lenient S3-compatible
        /// implementations instead treat `StartAfter` as a plain key filter and re-emit the group (its keys
        /// are all greater than `start_after`); the flag skips it there, so the subtree is not listed twice.
        resume.skip_prefixes_not_after = true;
        /// A storage that rejects `StartAfter` altogether (S3 Express / directory buckets) would fail the
        /// resume request: express the same range with the '/' delimiter only, by re-listing the parent from
        /// its beginning and discarding locally what the kept children already cover.
        resume.resume_by_relisting = !allow_start_after;

        /// Objects of this page sorting after the resume point will be re-listed by the resume range; emit
        /// them only once, from there. (Objects before it are excluded by `StartAfter` on the resume.)
        std::erase_if(batch, [&](const RelativePathWithMetadataPtr & object) { return object->getPath() > resume.start_after; });

        /// The resume is the shallowest of the new work: put it first so the depth-first walk (which pops
        /// the newest range) descends into the kept children before re-listing the parent, and donation
        /// (which takes from the front) offers it to idle workers first, like the continuation it replaces.
        follow_up.clear();
        follow_up.push_back(std::move(resume));
        for (auto & r : kept)
            follow_up.push_back(std::move(r));
    }
    else
    {
        /// `follow_up` is the contiguous, ascending keyspace slices of a flat split. Keep the leading slices
        /// that fit (at least one) and merge the tail into a single slice — the slices tile the interval
        /// exactly, so the merge is `(first unkept start, last end)` with no gap or overlap.
        std::vector<ListRange> kept;
        kept.reserve(follow_up.size());
        size_t kept_bytes = 0;
        size_t index = 0;
        for (; index < follow_up.size(); ++index)
        {
            const size_t bytes = rangeBytes(follow_up[index]);
            if (!kept.empty() && kept_bytes + bytes > allowance)
                break;
            kept_bytes += bytes;
            kept.push_back(std::move(follow_up[index]));
        }
        if (index < follow_up.size())
        {
            std::string tail_end = follow_up.back().end;
            const bool tail_end_exclusive = follow_up.back().end_exclusive;
            ListRange merged = std::move(follow_up[index]);
            merged.end = std::move(tail_end);
            merged.end_exclusive = tail_end_exclusive;
            kept.push_back(std::move(merged));
        }
        follow_up = std::move(kept);
    }
}

void ObjectStorageParallelListingIterator::enqueueLocked(
    std::vector<ListRange> & new_ranges,
    RelativePathsWithMetadata & batch,
    std::deque<ListRange> & local_frontier,
    std::unique_lock<std::mutex> & lock)
{
    if (!new_ranges.empty())
    {
        outstanding_ranges += new_ranges.size();
        peak_outstanding_ranges = std::max(peak_outstanding_ranges, outstanding_ranges);
        /// Keep new work on this worker's private frontier by default and only donate the shallowest of it
        /// to the shared queue: this is what bounds the shared queue and keeps the walk depth-first.
        for (auto & r : new_ranges)
        {
            pending_range_bytes += rangeBytes(r);
            local_frontier.push_back(std::move(r));
        }
        peak_pending_range_bytes = std::max(peak_pending_range_bytes, pending_range_bytes);
        donateLocked(local_frontier, lock);
    }
    if (!batch.empty())
    {
        buffered_objects += batch.size();
        buffered_object_bytes += batchBytes(batch);
        peak_buffered_object_bytes = std::max(peak_buffered_object_bytes, buffered_object_bytes);
        ready_batches.push_back(std::move(batch));
        result_available.notify_one();
    }
}

void ObjectStorageParallelListingIterator::worker()
{
    /// Inherit the owning query's thread group (if any) so listing memory is accounted to the query and
    /// in-flight listing requests observe its cancellation, like the serial listing path.
    ThreadGroupSwitcher thread_group_switcher(thread_group, ThreadName::S3_LIST_POOL);

    /// This worker's private depth-first frontier. Ranges it discovers are pushed here and walked deepest
    /// first; only the shallowest are donated to the shared queue (see `donateLocked`). This is what keeps
    /// the pending-range frontier bounded instead of breadth-first `O(total_directories)`.
    std::deque<ListRange> local_frontier;

    /// The whole loop shares the shutdown path of `listRange`: any exception outside `listRange` itself
    /// (e.g. `donateLocked` -> `maybeSpawnWorkers` -> `scheduleOrThrowOnError` when the global thread pool
    /// is exhausted) must also store the exception and mark the iterator finished. Otherwise the ranges
    /// still counted by `outstanding_ranges` (in `local_frontier`) would be dropped by stack unwinding and
    /// the consumer would block forever waiting for batches that no worker will produce.
    try
    {
        workerLoop(local_frontier);
    }
    catch (...)
    {
        {
            std::lock_guard lock(mutex);
            if (!first_exception)
                first_exception = std::current_exception();
            finished = true;
        }
        work_available.notify_all();
        result_available.notify_all();
        space_available.notify_all();
    }
}

void ObjectStorageParallelListingIterator::workerLoop(std::deque<ListRange> & local_frontier)
{
    while (true)
    {
        ListRange range;
        {
            std::unique_lock lock(mutex);
            if (stop || finished)
                return;
            if (local_frontier.empty())
            {
                /// Nothing of our own left: wait for (and steal) a range from the shared queue.
                ++idle_workers;
                work_available.wait(lock, [this] { return !ranges_to_list.empty() || finished || stop; });
                --idle_workers;
                if (stop || finished)
                    return;
                local_frontier.push_back(std::move(ranges_to_list.back()));
                ranges_to_list.pop_back();
            }
            /// Depth-first: take the deepest range we are carrying, so we descend into a subtree before
            /// fanning out its siblings (the siblings, if any, were donated to the shared queue).
            range = std::move(local_frontier.back());
            local_frontier.pop_back();
            /// The range is being listed now, no longer pending; free its share of the byte budget.
            const size_t bytes = rangeBytes(range);
            chassert(pending_range_bytes >= bytes);
            pending_range_bytes -= bytes;
        }

        if (!listRange(range, local_frontier))
            return; /// An exception was stored and `finished` was set; stop the walk.

        std::unique_lock lock(mutex);
        chassert(outstanding_ranges > 0);
        if (--outstanding_ranges == 0)
        {
            finished = true;
            lock.unlock();
            work_available.notify_all();
            result_available.notify_all();
            space_available.notify_all();
            return;
        }
        /// A range finished, so the shared queue may have room now: top it back up from our private
        /// frontier so idle workers keep finding work to steal.
        donateLocked(local_frontier, lock);
    }
}

std::vector<ObjectStorageParallelListingIterator::ListRange> ObjectStorageParallelListingIterator::splitFlatRange(
    const ListRange & range, const std::string & last_key, const RelativePathsWithMetadata & sample, bool use_delimiter) const
{
    std::vector<ListRange> result;

    const size_t pos = range.split_pos;
    if (pos >= last_key.size())
        return result; /// Cannot form a boundary at this position; caller paginates instead.
    /// The boundaries become `StartAfter` values of the sub-ranges, and S3-compatible storages may reject a
    /// `StartAfter` that is not valid UTF-8. A boundary is the prefix of `last_key` up to the split position
    /// followed by one byte, so it is valid UTF-8 only if that prefix ends on a character boundary (the byte
    /// at the split position is ASCII) and the appended byte is ASCII itself.
    if (!isASCII(last_key[pos]))
        return result;

    /// Bytes shared by all keys up to the split position (taken from the last listed key).
    const std::string base = last_key.substr(0, pos);

    /// The byte alphabet observed in the sampled keys, from the split position onwards. We split the
    /// keyspace at the bytes of this alphabet; because the resulting sub-ranges are contiguous they
    /// cover the whole interval regardless of which bytes actually occur (no gaps).
    std::array<bool, 256> seen{};
    for (const auto & object : sample)
    {
        const std::string & key = object->getPath();
        for (size_t i = pos; i < key.size(); ++i)
            seen[static_cast<unsigned char>(key[i])] = true;
    }

    std::vector<std::string> boundaries;
    /// Only ASCII bytes form valid UTF-8 boundaries (see above). Keys whose byte at the split position is
    /// not ASCII are still covered: they sort after every ASCII boundary and fall into the last slice.
    for (int v = 0; v < 0x80; ++v)
    {
        if (!seen[v])
            continue;
        std::string boundary = base;
        boundary.push_back(static_cast<char>(static_cast<unsigned char>(v)));
        /// Keep only boundaries strictly inside the remaining interval, whose upper end is `range.end`
        /// (inclusive, or exclusive when `range.end_exclusive`).
        if (boundary > last_key && (range.end.empty() || boundary < range.end))
            boundaries.push_back(std::move(boundary));
    }
    /// `boundaries` are distinct (distinct bytes appended to a fixed base) and built in byte order.

    /// Bound the number of sub-ranges (hence the number of possibly-empty boundary probes) to a small
    /// multiple of the worker count; sample evenly across the sorted boundaries if the alphabet is large.
    const size_t max_boundaries = std::max<size_t>(num_threads * 4, 32);
    if (boundaries.size() > max_boundaries)
    {
        std::vector<std::string> sampled;
        sampled.reserve(max_boundaries);
        for (size_t i = 0; i < max_boundaries; ++i)
            sampled.push_back(boundaries[i * boundaries.size() / max_boundaries]);
        sampled.erase(std::unique(sampled.begin(), sampled.end()), sampled.end());
        boundaries = std::move(sampled);
    }

    if (boundaries.empty())
        return result; /// Nothing to split into; caller paginates the remainder.

    /// Tile the interval after `last_key` up to `range.end` into contiguous half-open-then-closed
    /// sub-ranges. A sub-range's `end` boundary is inclusive and `start_after` is exclusive, so a key equal
    /// to a boundary lands in exactly one sub-range. The last slice instead inherits `range.end` itself,
    /// keeping whatever `range.end_exclusive` says about it.
    ///
    /// The sub-ranges keep the '/' delimiter (`use_delimiter = true`): the keyspace split only decides
    /// *where* to fan the listing out, not *how* to list each slice. Listing each slice with the delimiter
    /// means a sub-directory that the first (flat-looking) page did not reveal — a mixed prefix whose
    /// truncated first page held only files — still surfaces as a common prefix inside its slice and is
    /// pruned by `should_descend`, instead of being scanned recursively as it would be with a raw
    /// (delimiter-free) keyspace range. This keeps `s3_list_object_parallelism` a pure speedup rather than
    /// a potential much-larger scan of unrelated subtrees, at no cost for a genuinely flat directory (whose
    /// keys contain no '/', so the delimiter produces no common prefixes anyway). The only exception is a
    /// range that `probeRecursiveListing` already switched to recursive listing (`use_delimiter = false`):
    /// its slices stay recursive, since re-adding the delimiter would bring back the per-directory requests
    /// that the switch avoided.
    std::string prev = last_key;
    result.reserve(boundaries.size() + 1);
    for (auto & boundary : boundaries)
    {
        ListRange sub{
            .prefix = range.prefix,
            .start_after = prev,
            .end = boundary,
            .split_pos = pos + 1,
            .split_budget = range.split_budget - 1,
            .use_delimiter = use_delimiter,
            .continuation_token = {}};
        result.push_back(std::move(sub));
        prev = std::move(boundary);
    }
    ListRange tail{
        .prefix = range.prefix,
        .start_after = prev,
        .end = range.end,
        .split_pos = pos + 1,
        .split_budget = range.split_budget - 1,
        .use_delimiter = use_delimiter,
        .continuation_token = {}};
    /// Only the last slice inherits the range's own upper bound, and with it whether that bound is
    /// exclusive; the boundaries above are keys inside the interval and are always inclusive.
    tail.end_exclusive = range.end_exclusive;
    result.push_back(std::move(tail));
    return result;
}

bool ObjectStorageParallelListingIterator::splitWouldHelp(
    const ListRange & range, const std::string & delimiter, const std::string & last_key) const
{
    if (range.split_pos >= last_key.size())
        return false;
    const auto bucket_byte = static_cast<unsigned char>(last_key[range.split_pos]);
    /// The probe below is sent as `StartAfter`, which S3-compatible storages may reject unless it is valid
    /// UTF-8. It is valid only if the byte at the split position is ASCII (so the prefix before it ends on a
    /// character boundary) and its successor is ASCII too; otherwise do not split (paginate serially).
    if (bucket_byte >= 0x7f)
        return false;

    /// The smallest key of the *next* bucket; listing after it returns keys whose byte at the split
    /// position is greater than the current one (i.e. any data beyond the current bucket).
    std::string probe = last_key.substr(0, range.split_pos);
    probe.push_back(static_cast<char>(static_cast<unsigned char>(bucket_byte + 1)));

    /// Existence-only: use the lightweight probe callback (tags-free, single key) rather than `list_level`,
    /// so that on `S3` a `_tags` scan does not eagerly fetch `GetObjectTagging` for a page we discard.
    auto result = probe_level(range.prefix, delimiter, probe, std::string{});
    if (!result.objects.empty() && !range.isPastEnd(result.objects.front()->getPath()))
        return true;
    if (!result.common_prefixes.empty() && !range.isPastEnd(result.common_prefixes.front()))
        return true;
    return false;
}

bool ObjectStorageParallelListingIterator::recursivePageIsSparse(const ListRange & range, const RelativePathsWithMetadata & objects) const
{
    /// The criterion of `probeRecursiveListing`, with the sub-"directories" taken from the recursive page
    /// itself, since there is no delimited page to take them from: the page spans many of them, so the
    /// walk would pay at least that many requests for the keys of one, and none of them is pruned, so the
    /// recursive listing does not scan what the walk would skip.
    size_t directories = 0;
    std::string last_directory;
    for (const auto & object : objects)
    {
        /// `getPath` returns by value: keep the key (and the directory taken from it) owned.
        const std::string key = object->getPath();
        const size_t slash = key.find('/', range.prefix.size());
        if (slash == std::string::npos)
            continue; /// A loose object of the range itself, listed by the delimited walk too.
        const std::string_view directory(key.data(), slash + 1);
        if (directory != last_directory)
        {
            last_directory.assign(directory);
            if (!should_descend(last_directory))
                return false;
            ++directories;
        }
    }
    return directories >= MIN_DIRECTORIES_PER_RECURSIVE_PAGE;
}

std::vector<ObjectStorageParallelListingIterator::ListRange> ObjectStorageParallelListingIterator::rangesAfterKey(
    const ListRange & range, const std::string & last_key) const
{
    /// The "directories" on the path of `last_key` below `range.prefix`, from the shallowest one. The walk
    /// would have reached each of them through its parent, so they are checked in the same order.
    std::vector<std::string> directories;
    /// How many of them, from the shallowest one, the walk goes into.
    size_t descended = 0;
    bool pruned = false;
    for (size_t slash = last_key.find('/', range.prefix.size()); slash != std::string::npos; slash = last_key.find('/', slash + 1))
    {
        directories.push_back(last_key.substr(0, slash + 1));
        /// Nothing below a "directory" that the walk does not go into is of interest. The same holds for
        /// one it goes into only for its marker: the marker sorts before every key under it, so it is not
        /// after `last_key`.
        pruned = pruned || !should_descend(directories.back()) || (is_marker_only_prefix && is_marker_only_prefix(directories.back()));
        if (!pruned)
            ++descended;
    }

    /// One range per level: the "directory" of that level, after the entry that leads to `last_key`. The
    /// keys after `last_key` are the ones in the "directory" of `last_key` after it, and on every level
    /// above, the ones after the "directory" that `last_key` is under: these ranges do not overlap, and
    /// nothing else is after `last_key`. The shallowest range goes first, as `listRange` expects it.
    std::vector<ListRange> ranges;
    ranges.reserve(descended + 1);
    for (size_t level = 0; level <= descended; ++level)
    {
        ListRange after;
        after.prefix = level == 0 ? range.prefix : directories[level - 1];
        after.split_pos = level == 0 ? range.split_pos : after.prefix.size();
        after.split_budget = range.split_budget;
        after.use_delimiter = true;
        if (level < directories.size())
        {
            /// The same as the resume range of `trimToBudgetLocked`: `start_after` is a common prefix
            /// whose subtree is covered already (by the page, and by the deeper ranges). Real S3 skips
            /// that group by itself, and the flag skips it on a storage that returns it again.
            after.start_after = directories[level];
            after.skip_prefixes_not_after = true;
        }
        else
        {
            /// The "directory" of `last_key` itself: a plain key boundary, as the one of a keyspace split.
            after.start_after = last_key;
        }
        ranges.push_back(std::move(after));
    }
    return ranges;
}

std::optional<ObjectStorageListResult> ObjectStorageParallelListingIterator::probeRecursiveListing(
    const ListRange & range, const ObjectStorageListResult & delimited_page) const
{
    /// The delimited walk issues at least one request per descended sub-"directory". When the directories
    /// are sparse (e.g. `root/p=*/data.csv` with one file per `p=...`) and the glob prunes none of them, that
    /// is up to `page_size` times more requests than listing the range recursively, which no parallelism can
    /// compensate. Only a page on which nothing was pruned qualifies: a recursive listing would scan the
    /// pruned subtrees in full.
    size_t children = 0;
    for (const auto & common_prefix : delimited_page.common_prefixes)
    {
        if (range.isPastEnd(common_prefix))
            break;
        /// The common prefix that a resume range goes on after, returned again by a storage that takes
        /// `StartAfter` for a plain key filter: not a child of this range (see `listRange`).
        if (range.skip_prefixes_not_after && common_prefix <= range.start_after)
            continue;
        if (!should_descend(common_prefix))
            return {};
        ++children;
    }
    if (children < MIN_CHILDREN_FOR_RECURSIVE_PROBE)
        return {};

    std::string start_after = range.start_after;
    RelativePathWithMetadataPtr successor;
    if (range.skip_prefixes_not_after)
    {
        /// `start_after` is a common prefix whose subtree is not a part of this range, while a recursive
        /// listing after it would begin with the keys of that subtree. The keys after the subtree are
        /// the ones not less than the common prefix with its last byte, the delimiter, replaced by the
        /// next byte. `StartAfter` is exclusive, so the key equal to that bound is taken from the delimited
        /// page: it is the first object of this level after the subtree, if there is such a key at all.
        chassert(start_after.ends_with('/'));
        start_after.back() = static_cast<char>('/' + 1);
        if (!delimited_page.objects.empty() && delimited_page.objects.front()->getPath() == start_after)
            successor = delimited_page.objects.front();
    }

    /// Measure the density with one recursive page over the same interval as the delimited page.
    auto page = list_level(range.prefix, /* delimiter */ "", start_after, /* continuation_token */ {});
    if (successor)
        page.objects.insert(page.objects.begin(), std::move(successor));
    /// The whole range fits in one recursive page: nothing can be cheaper.
    if (!page.is_truncated)
        return page;

    size_t directories = 0;
    std::string last_directory;
    for (const auto & object : page.objects)
    {
        /// `getPath` returns by value: keep the key (and the directory taken from it) owned.
        const std::string key = object->getPath();
        /// The range ends within this page: likewise, nothing can be cheaper.
        if (range.isPastEnd(key))
            return page;
        const size_t slash = key.find('/', range.prefix.size());
        if (slash == std::string::npos)
            continue; /// A loose object of the range itself, listed by the delimited walk too.
        const std::string_view directory(key.data(), slash + 1);
        if (directory != last_directory)
        {
            ++directories;
            last_directory.assign(directory);
        }
    }

    /// Every directory this page spans is one the delimited page descended into (the delimited page lists
    /// at least as many of them, in the same order), so the recursive listing pays one request for
    /// `directories` sub-"directories" the delimited walk would pay one request each for.
    if (directories >= MIN_DIRECTORIES_PER_RECURSIVE_PAGE)
        return page;
    return {};
}

bool ObjectStorageParallelListingIterator::listRange(const ListRange & range, std::deque<ListRange> & local_frontier)
{
    /// Cleared if `probeRecursiveListing` switches this range to recursive listing.
    std::string delimiter = range.use_delimiter ? "/" : "";
    /// A re-enqueued hierarchical parent carries a continuation token that resumes its pagination; a fresh
    /// range has an empty token and (on its first page) resumes strictly after `range.start_after` instead.
    std::string continuation_token = range.continuation_token;
    std::string last_key = range.start_after;
    bool first = continuation_token.empty();
    /// A range that starts after a key goes on after the last entry it has listed (with `StartAfter` again),
    /// not by the continuation tokens of its pages. The `StartAfter` of its first request often names no key
    /// (a boundary of a keyspace split, a common prefix, the successor of one), and a storage may answer
    /// such a request with a wrong continuation token: MinIO skipped one key that way
    /// (https://github.com/minio/minio/issues/21463), which would silently lose a file. The last entry of a
    /// page is a key that exists or a common prefix that the page ended with, and no token is followed.
    const bool resumes_by_key = allow_start_after && !range.start_after.empty() && !range.resume_by_relisting;
    /// The entry that the next request of such a range starts after, and whether it is a common prefix: a
    /// storage that takes `StartAfter` for a plain key filter returns that common prefix again.
    std::string resume_after = range.start_after;
    bool resume_after_is_prefix = range.skip_prefixes_not_after;
    /// Whether a flat keyspace split may still be attempted. We attempt it at most once per range:
    /// once we decide a flat range cannot be usefully split, we paginate it serially without probing
    /// again on every page (which would otherwise issue one wasted probe request per page).
    bool may_split = range.split_budget > 0;
    /// Whether the first page may switch this range to recursive listing (see `probeRecursiveListing`).
    /// Only a fresh range qualifies, so that the recursive listing covers exactly the interval of the
    /// delimited page it replaces: `start_after` of such a range is empty, a plain key boundary of a
    /// keyspace split, or, for a resume range, a common prefix whose subtree is covered by another range
    /// (the recursive listing then starts after that subtree). A range that resumes by re-listing does not
    /// qualify (its storage has no `StartAfter`), and neither does a marker-only range (which lists one
    /// page only). The recursive listing relies on the order of the keys to stop at `range.end`.
    bool may_list_recursively = allow_recursive_listing && listing_is_ordered && range.use_delimiter && first && !range.marker_only
        && !range.resume_by_relisting && !range.is_continuation;
    /// How many more pages of this range are listed as the serial listing lists them; see
    /// `start_as_serial_listing` in the constructor comment. Only the fresh root range has any: its
    /// continuation carries a token, and the ranges derived from it do not carry the flag.
    size_t serial_pages_left = range.start_as_serial_listing && first && range.start_after.empty() ? SERIAL_PAGES_BEFORE_WALK : 0;
    /// Whether this worker holds a `listings_in_flight` reservation that must be released.
    bool reserved = false;

    try
    {
        while (true)
        {
            {
                std::unique_lock lock(mutex);
                space_available.wait(lock, [this] { return canStartListingLocked() || finished || stop; });
                if (stop || finished)
                    return true;
                ++listings_in_flight;
                reserved = true;
            }

            /// A `resume_by_relisting` range must not send `start_after` at all (the storage rejects it): it
            /// re-lists `prefix` from the beginning and filters everything not after `start_after` below.
            const bool send_start_after = first && !range.resume_by_relisting;
            ObjectStorageListResult result;
            /// Whether `result` is one of the pages that the range starts with as the serial listing does.
            const bool is_serial_page = serial_pages_left > 0;
            if (is_serial_page)
            {
                --serial_pages_left;
                /// The request of the serial listing: recursive, and continued by the token alone.
                result = list_level(range.prefix, /* delimiter */ "", /* start_after */ {}, continuation_token);
                /// Every key of the page is an object of this range, as in any recursive page.
                may_list_recursively = false;
            }
            else if (resumes_by_key && continuation_token.empty())
            {
                result = list_level(range.prefix, delimiter, resume_after, /* continuation_token */ {});
            }
            else
            {
                result = list_level(range.prefix, delimiter, send_start_after ? range.start_after : std::string{}, continuation_token);
            }
            first = false;

            if (may_list_recursively)
            {
                may_list_recursively = false;
                /// Replace the delimited page with the recursive one covering the same interval: the rest of
                /// the range is then paginated (or keyspace-split) without the delimiter.
                if (auto recursive_page = probeRecursiveListing(range, result))
                {
                    result = std::move(*recursive_page);
                    delimiter.clear();
                }
            }

            /// The last entry of the page among its objects and common prefixes: a range that resumes by key
            /// goes on after it. Taken now, because the loops below move the entries out of the page.
            std::string page_last_entry;
            bool page_last_entry_is_prefix = false;
            if (resumes_by_key)
            {
                if (!result.objects.empty())
                    page_last_entry = result.objects.back()->getPath();
                if (!result.common_prefixes.empty() && result.common_prefixes.back() > page_last_entry)
                {
                    page_last_entry = result.common_prefixes.back();
                    page_last_entry_is_prefix = true;
                }
            }

            /// Whether the storage returned no entries at all. `ListObjectsV2` may return an empty page with
            /// `IsTruncated` set and a continuation token, so an empty page proves nothing by itself.
            const bool page_empty = result.objects.empty() && result.common_prefixes.empty();

            /// Common prefixes and objects are each returned in ascending order, so once one is past
            /// `range.end` every following key is too: stop this range (a bounded keyspace-split slice
            /// that runs into a sibling sub-directory of the next slice must not keep paginating it).
            bool reached_end = false;
            std::vector<ListRange> new_ranges;
            for (auto & common_prefix : result.common_prefixes)
            {
                if (range.isPastEnd(common_prefix))
                {
                    reached_end = true;
                    break;
                }
                /// On a resume after a common prefix (a budget-trim resume, a range after the serial pages,
                /// or a page of a range that resumes by key and ended with a common prefix), `StartAfter` is
                /// a common prefix whose subtree is covered already. Real S3 already omits `CommonPrefixes`
                /// not greater than `StartAfter` (this filter is then a no-op), but an S3-compatible storage
                /// treating `StartAfter` as a plain key filter re-emits the equal group (its keys are all
                /// greater than it), and it must be skipped to not list that subtree twice.
                if (resumes_by_key ? (resume_after_is_prefix && common_prefix <= resume_after)
                                   : (range.skip_prefixes_not_after && common_prefix <= range.start_after))
                    continue;
                if (should_descend(common_prefix))
                {
                    ListRange child;
                    child.split_pos = common_prefix.size();
                    child.split_budget = range.split_budget;
                    child.use_delimiter = true;
                    /// A terminal "directory" is descended into only to surface its own directory marker,
                    /// so its range must not paginate or split past the first page; see `ListRange`.
                    child.marker_only = is_marker_only_prefix && is_marker_only_prefix(common_prefix);
                    child.prefix = std::move(common_prefix);
                    new_ranges.push_back(std::move(child));
                }
            }

            RelativePathsWithMetadata batch;
            for (auto & object : result.objects)
            {
                if (range.isPastEnd(object->getPath()))
                {
                    reached_end = true;
                    break;
                }
                /// Only the directory marker of this prefix can match; everything else the page returned
                /// lives below it and is filtered out by the caller's per-key match anyway, so do not
                /// carry it through the buffered-object budget.
                if (range.marker_only && object->getPath() != range.prefix)
                    continue;
                /// The lower bound that `StartAfter` would have enforced, applied locally on a re-listing
                /// resume: these objects were already emitted by the page that the trim replaced.
                if (range.resume_by_relisting && object->getPath() <= range.start_after)
                    continue;
                last_key = object->getPath();
                batch.push_back(std::move(object));
            }

            const bool had_common_prefixes = !result.common_prefixes.empty();

            /// Decide what to do next before publishing (so the outstanding-range count stays consistent).
            std::vector<ListRange> follow_up = std::move(new_ranges);
            bool keep_paginating = false;

            if (is_serial_page)
            {
                /// A page that is not truncated ends the listing, which was the serial one then. A
                /// truncated one is its beginning, in the order of the serial listing.
                if (result.is_truncated)
                {
                    continuation_token = result.next_continuation_token;
                    if (serial_pages_left > 0)
                    {
                        /// The next page of the serial listing.
                        keep_paginating = true;
                    }
                    else if (last_key.empty() || recursivePageIsSparse(range, batch))
                    {
                        /// The last serial page spans many sub-"directories", none of them pruned: the walk
                        /// would pay a request for each of them, so the listing goes on recursively, as the
                        /// serial one does, and may be keyspace-split from the next page on. (The objects
                        /// of the page are in `batch` by now: all of them, since the root range has neither
                        /// an end nor a lower bound.) The same if the pages had no keys at all
                        /// (`ListObjectsV2` may return such truncated pages): there is no key to go on from.
                        delimiter.clear();
                        keep_paginating = true;
                    }
                    else
                    {
                        /// The walk lists only what follows the last key of the serial pages.
                        follow_up = rangesAfterKey(range, last_key);
                    }
                }
            }
            else if (!reached_end && result.is_truncated && range.marker_only)
            {
                /// A marker-only range is done after its first non-empty page: the marker sorts before every
                /// other key under the prefix, so the first entry either is the marker or proves it absent, and
                /// no later page can hold a matching key. Neither paginate past that nor keyspace-split (which is
                /// why the flag is checked before the split decision below): doing so would scan the whole
                /// subtree of every matching directory just to prove the marker is absent. Only empty truncated
                /// pages, which establish nothing, are followed.
                if (page_empty)
                {
                    continuation_token = result.next_continuation_token;
                    keep_paginating = true;
                }
            }
            else if (!reached_end && result.is_truncated)
            {
                continuation_token = result.next_continuation_token;
                /// A range that resumes by key goes on after the last entry of the page. The token is kept
                /// only for a page that gives no entry to go on from: an empty one, or one with nothing but
                /// the common prefix that the request started after, returned again.
                if (resumes_by_key && page_last_entry > resume_after)
                {
                    resume_after = std::move(page_last_entry);
                    resume_after_is_prefix = page_last_entry_is_prefix;
                    continuation_token.clear();
                }
                if (had_common_prefixes)
                {
                    /// Do not paginate a hierarchical parent in place: that would append one child range per
                    /// sub-directory to the frontier before we descend into any of them, so a directory with
                    /// more immediate sub-directories than fit in one page would grow the pending-range
                    /// frontier to `O(total sub-directories)`. Instead, re-enqueue the parent's continuation
                    /// as its own range (walked depth-first / stealable like any other) and descend now. The
                    /// continuation is placed *before* this page's children so the depth-first walk (which
                    /// pops the newest range first) descends into a child before fetching the next page of
                    /// siblings; the frontier then holds at most one page of siblings per active parent.
                    ListRange continuation = range;
                    continuation.continuation_token = continuation_token;
                    if (resumes_by_key && continuation_token.empty())
                    {
                        continuation.start_after = resume_after;
                        continuation.skip_prefixes_not_after = resume_after_is_prefix;
                    }
                    continuation.is_continuation = true;
                    follow_up.insert(follow_up.begin(), std::move(continuation));
                }
                else if (!may_split)
                {
                    keep_paginating = true;
                }
                else if (splitWouldHelp(range, delimiter, last_key))
                {
                    auto split = splitFlatRange(range, last_key, batch.empty() ? result.objects : batch, !delimiter.empty());
                    if (split.empty())
                    {
                        keep_paginating = true; /// Could not split; fall back to serial pagination.
                        may_split = false;
                    }
                    else
                        for (auto & s : split)
                            follow_up.push_back(std::move(s));
                }
                else
                {
                    /// Keys share a common prefix; splitting would only waste requests. Paginate serially
                    /// and do not probe again on subsequent pages of this range.
                    keep_paginating = true;
                    may_split = false;
                }
            }

            {
                std::unique_lock lock(mutex);
                /// Release the reservation: from now on this page is accounted in `buffered_object_bytes`.
                --listings_in_flight;
                reserved = false;
                /// A page of only common prefixes buffers nothing, and must not seed a tiny estimate.
                if (!batch.empty())
                    max_page_bytes = std::max(max_page_bytes, batchBytes(batch));
                space_available.notify_all();
                if (stop || finished)
                    return true;
                /// Enforce the hard pending-range byte budget before materializing this page's fan-out.
                /// Not for the ranges after the serial pages of the root: they are neither the children
                /// of one page nor the slices of one split, and there is one of them per level of a key.
                if (!is_serial_page)
                    trimToBudgetLocked(range, had_common_prefixes, follow_up, batch, lock);
                enqueueLocked(follow_up, batch, local_frontier, lock);
            }

            if (reached_end || !result.is_truncated || !keep_paginating)
                return true;
        }
    }
    catch (...)
    {
        {
            std::lock_guard lock(mutex);
            if (reserved)
                --listings_in_flight;
            if (!first_exception)
                first_exception = std::current_exception();
            finished = true;
        }
        work_available.notify_all();
        result_available.notify_all();
        space_available.notify_all();
        return false;
    }
}

bool ObjectStorageParallelListingIterator::canStartListingLocked() const
{
    if (buffered_objects >= max_buffered_objects || buffered_object_bytes >= max_buffered_object_bytes)
        return false;
    if (listings_in_flight == 0)
        return true;
    const size_t reservation = pageReservationLocked();
    if (reservation == 0)
        return false;
    return buffered_object_bytes + (listings_in_flight + 1) * reservation <= max_buffered_object_bytes;
}

size_t ObjectStorageParallelListingIterator::pageReservationLocked() const
{
    return std::max(max_page_bytes_bound, max_page_bytes);
}

std::optional<RelativePathsWithMetadata> ObjectStorageParallelListingIterator::popBatch(std::unique_lock<std::mutex> & lock)
{
    /// Wait in bounded slices rather than indefinitely: query cancellation (a `KILL` or a timeout) does
    /// not notify our condition variables, so on each timeout `check_cancellation` throws the proper
    /// exception if the query was cancelled. Without this the consumer (e.g. the query's main thread in
    /// `getPathSample`) could block forever when the producers stall, ignoring cancellation entirely.
    while (!result_available.wait_for(lock, CANCELLATION_POLL_INTERVAL, [this] { return !ready_batches.empty() || finished || stop; }))
    {
        if (!check_cancellation)
            continue;
        try
        {
            check_cancellation();
        }
        catch (...)
        {
            /// Stop the workers right away so the destructor's `pool.wait()` does not have to wait for a
            /// worker that is about to issue another listing request.
            stop = true;
            lock.unlock();
            work_available.notify_all();
            space_available.notify_all();
            throw;
        }
    }

    if (first_exception)
        std::rethrow_exception(first_exception);

    if (ready_batches.empty())
        return std::nullopt;

    auto batch = std::move(ready_batches.front());
    ready_batches.pop_front();
    buffered_objects -= batch.size();
    const size_t bytes = batchBytes(batch);
    chassert(buffered_object_bytes >= bytes);
    buffered_object_bytes -= bytes;
    accumulated_size.fetch_add(batch.size(), std::memory_order_relaxed);
    space_available.notify_all();
    return batch;
}

void ObjectStorageParallelListingIterator::advanceLocked(std::unique_lock<std::mutex> & lock)
{
    ensureStarted(lock);
    /// We are (re)filling `current_batch` now, so the lazy refill scheduled by
    /// `getCurrentBatchAndScheduleNext` is being satisfied here.
    advance_pending = false;
    auto batch = popBatch(lock);
    if (batch)
    {
        current_batch = std::move(*batch);
        current_batch_iterator = current_batch.begin();
    }
    else
    {
        current_batch.clear();
        current_batch_iterator = current_batch.begin();
        consumer_finished = true;
    }
    is_initialized = true;
}

void ObjectStorageParallelListingIterator::next()
{
    std::unique_lock lock(mutex);
    if (!is_initialized || advance_pending)
    {
        advanceLocked(lock);
        return;
    }
    if (consumer_finished)
        return;
    ++current_batch_iterator;
    if (current_batch_iterator == current_batch.end())
        advanceLocked(lock);
}

void ObjectStorageParallelListingIterator::nextBatch()
{
    std::unique_lock lock(mutex);
    advanceLocked(lock);
}

bool ObjectStorageParallelListingIterator::isKnownToBeFinished()
{
    std::lock_guard lock(mutex);
    if (consumer_finished)
        return true;
    return is_initialized && finished && !first_exception && ready_batches.empty() && current_batch_iterator == current_batch.end();
}

bool ObjectStorageParallelListingIterator::isValid()
{
    std::unique_lock lock(mutex);
    if (!is_initialized || advance_pending)
        advanceLocked(lock);
    return !consumer_finished;
}

RelativePathWithMetadataPtr ObjectStorageParallelListingIterator::current()
{
    std::unique_lock lock(mutex);
    if (!is_initialized || advance_pending)
        advanceLocked(lock);
    if (consumer_finished || current_batch_iterator == current_batch.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to access invalid iterator");
    return *current_batch_iterator;
}

RelativePathsWithMetadata ObjectStorageParallelListingIterator::currentBatch()
{
    std::unique_lock lock(mutex);
    if (!is_initialized || advance_pending)
        advanceLocked(lock);
    return current_batch;
}

std::optional<RelativePathsWithMetadata> ObjectStorageParallelListingIterator::getCurrentBatchAndScheduleNext()
{
    std::unique_lock lock(mutex);
    if (!is_initialized || advance_pending)
        advanceLocked(lock);

    if (current_batch_iterator == current_batch.end())
        return std::nullopt;

    auto batch = std::move(current_batch);
    /// Return the current batch immediately and let the worker pool keep filling `ready_batches` in the
    /// background — the workers are the "schedule next" of this API, they run continuously. Do NOT block on
    /// the next batch here (the old behaviour): that would make the consumer wait for the *next* batch —
    /// which may require walking a whole pruned subtree that produces no keys for a long time — before it
    /// could start reading the files of the batch we just produced, re-serializing listing with reading and
    /// erasing the parallel-listing speedup. Instead, defer fetching the next batch until the consumer
    /// actually asks for it.
    current_batch.clear();
    current_batch_iterator = current_batch.begin();
    advance_pending = true;
    return batch;
}

size_t ObjectStorageParallelListingIterator::getAccumulatedSize() const
{
    return accumulated_size.load(std::memory_order_relaxed);
}

size_t ObjectStorageParallelListingIterator::getPeakOutstandingRanges() const
{
    std::lock_guard lock(mutex);
    return peak_outstanding_ranges;
}

size_t ObjectStorageParallelListingIterator::getPeakPendingRangeBytes() const
{
    std::lock_guard lock(mutex);
    return peak_pending_range_bytes;
}

size_t ObjectStorageParallelListingIterator::getPeakBufferedObjectBytes() const
{
    std::lock_guard lock(mutex);
    return peak_buffered_object_bytes;
}

}
