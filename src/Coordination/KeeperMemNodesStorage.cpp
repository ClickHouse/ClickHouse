#include <Coordination/KeeperMemNodesStorage.h>

#include <Coordination/KeeperStorage.h>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/ParallelScatter.h>
#include <Common/CurrentMetrics.h>
#include <Common/Stopwatch.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfiledLocks.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <base/scope_guard.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <atomic>
#include <exception>
#include <filesystem>
#include <optional>
#include <queue>
#include <set>
#include <unordered_set>
#include <mutex>

namespace CurrentMetrics
{
    extern const Metric KeeperSnapshotLoadThreads;
    extern const Metric KeeperSnapshotLoadThreadsActive;
    extern const Metric KeeperSnapshotLoadThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event KeeperNodesStoragePreprocessLockWaitMicroseconds;
    extern const Event KeeperPreprocessPrefetchLookups;
    extern const Event KeeperPreprocessPrefetchAbsent;
    extern const Event KeeperNodesIndexLookupLockWaitMicroseconds;
    extern const Event KeeperNodesIndexWriteLockWaitMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 snapshot_load_threads;
}

namespace
{

/// A snapshot read by one stream is parsed into batches of this many nodes.
constexpr size_t SNAPSHOT_LOAD_BATCH_NODES = 65536;
constexpr size_t MAX_AUTO_SNAPSHOT_LOAD_THREADS = 16;
/// The configuration rejects more, see `CoordinationSettings`. This also bounds the settings set
/// in code, because the numbers of jobs are proportional to the number of threads.
constexpr size_t MAX_SNAPSHOT_LOAD_THREADS = 256;
/// Nodes per group of parents in the children connect, at least.
constexpr size_t SNAPSHOT_LOAD_MIN_NODES_PER_PARENT_GROUP = 1024;
/// Jobs per thread in the scatter of the children connect, so that one slow job does not leave the
/// other threads idle.
constexpr size_t SNAPSHOT_LOAD_JOBS_PER_THREAD = 4;

size_t getSnapshotLoadThreads(const KeeperContext & keeper_context)
{
    if (const size_t threads = keeper_context.getCoordinationSettings()[CoordinationSetting::snapshot_load_threads])
        return std::min(threads, MAX_SNAPSHOT_LOAD_THREADS);
    return std::min<size_t>(getNumberOfCPUCoresToUse(), MAX_AUTO_SNAPSHOT_LOAD_THREADS);
}

/// Calls `job(i)` for each i in [0, num_jobs) on at most `threads` threads, and rethrows the first
/// exception. The pool is local, so it joins all jobs before it returns, also when a scheduling
/// throws: the state that the jobs use must be declared before the call.
template <typename Job>
void runParallel(size_t threads, size_t num_jobs, Job && job)
{
    if (threads <= 1 || num_jobs <= 1)
    {
        for (size_t i = 0; i < num_jobs; ++i)
            job(i);
        return;
    }

    /// The jobs keep the block of memory exceptions of the caller, e.g. a follower applies a snapshot
    /// on a NuRaft thread that must not throw them.
    const bool block_memory_exceptions = LockMemoryExceptionInThread::isBlocked(VariableContext::Global, /*fault_injection=*/ false);
    const bool block_fault_injections = LockMemoryExceptionInThread::isBlocked(VariableContext::Global, /*fault_injection=*/ true);

    ThreadPool pool(
        CurrentMetrics::KeeperSnapshotLoadThreads,
        CurrentMetrics::KeeperSnapshotLoadThreadsActive,
        CurrentMetrics::KeeperSnapshotLoadThreadsScheduled,
        std::min(threads, num_jobs),
        /*max_free_threads_*/ 0,
        /*queue_size_*/ 0);
    for (size_t i = 0; i < num_jobs; ++i)
        pool.scheduleOrThrowOnError(NamedJob{ThreadName::KEEPER_SNAPSHOT_LOAD, [&job, i, block_memory_exceptions, block_fault_injections]
        {
            setThreadName(ThreadName::KEEPER_SNAPSHOT_LOAD);
            std::optional<LockMemoryExceptionInThread> lock;
            if (block_memory_exceptions)
                lock.emplace(VariableContext::Global, block_fault_injections);
            job(i);
        }});
    pool.wait();
}

}

KeeperMemNode & KeeperMemNode::operator=(const KeeperMemNode & other)
{
    if (this == &other)
        return *this;

    stats = other.stats;
    cached_digest = other.cached_digest;

    if (stats.data_size != 0)
    {
        data = std::unique_ptr<char[]>(new char[stats.data_size]);
        memcpy(data.get(), other.data.get(), stats.data_size);
    }
    else
    {
        data.reset();
    }

    children = other.children;
    return *this;
}

KeeperMemNode::KeeperMemNode(const KeeperMemNode & other)
{
    *this = other;
}

KeeperMemNode & KeeperMemNode::operator=(KeeperMemNode && other) noexcept
{
    if (this == &other)
        return *this;

    stats = other.stats;
    cached_digest = other.cached_digest;

    data = std::move(other.data);

    other.stats.data_size = 0;

    static_assert(std::is_nothrow_move_assignable_v<CompactChildrenSet>);
    children = std::move(other.children);

    return *this;
}

KeeperMemNode::KeeperMemNode(KeeperMemNode && other) noexcept
{
    *this = std::move(other);
}

bool KeeperMemNode::empty() const
{
    return stats.data_size == 0 && stats.mzxid == 0;
}

uint64_t KeeperMemNode::sizeInBytes() const
{
    return sizeof(KeeperMemNode) + children.heapSizeInBytes() + stats.data_size;
}

void KeeperMemNode::setData(std::string_view new_data)
{
    stats.data_size = static_cast<uint32_t>(new_data.size());
    if (stats.data_size != 0)
    {
        data = std::unique_ptr<char[]>(new char[stats.data_size]);
        memcpy(data.get(), new_data.data(), stats.data_size);
    }
    else
    {
        data.reset();
    }
}

void KeeperMemNode::addChild(std::string_view child_path)
{
    children.insert(child_path);
}

void KeeperMemNode::removeChild(std::string_view child_path)
{
    children.erase(child_path);
}

void KeeperMemNode::invalidateDigestCache() const
{
    cached_digest = 0;
}

uint64_t KeeperMemNode::getDigest(const std::string_view path) const
{
    if (cached_digest == 0)
        cached_digest = stats.calculateDigest(path, getData());

    return cached_digest;
};

void KeeperMemNode::shallowCopy(const KeeperMemNode & other)
{
    stats = other.stats;
    if (stats.data_size != 0)
    {
        data = std::unique_ptr<char[]>(new char[stats.data_size]);
        memcpy(data.get(), other.data.get(), stats.data_size);
    }
    else
    {
        data.reset();
    }

    cached_digest = other.cached_digest;
}

KeeperMemNode KeeperMemNode::copyFromSnapshotNode()
{
    KeeperMemNode node_copy;
    node_copy.shallowCopy(*this);
    node_copy.children = std::move(children);
    children.clear();
    return node_copy;
}

KeeperMemNodesStorage::NodeHolder KeeperMemNodesStorage::getCommittedNode(std::string_view path)
{
    auto node_it = container.find(path);
    if (node_it == container.end())
        return {};
    return {&node_it->value};
}

const KeeperMemNode * KeeperMemNodesStorage::findCommittedNodeForPreprocessing(std::string_view path)
{
    ProfiledSharedLock lock(index_mutex, ProfileEvents::KeeperNodesIndexLookupLockWaitMicroseconds);
    auto node_it = container.find(path);
    return node_it == container.end() ? nullptr : &node_it->value;
}

std::pair<KeeperMemNodesStorage::UncommittedNodesIterator, bool> KeeperMemNodesStorage::addUncommittedNode(std::string path, UncommittedNode node)
{
    auto [it, added] = uncommitted_nodes.emplace(std::move(path), std::move(node));
    /// The root has no parent, and a node already present is already indexed.
    if (added && it->first != "/")
        uncommitted_children_by_parent[std::string{Coordination::parentNodePath(it->first)}].insert(it);
    return {it, added};
}

void KeeperMemNodesStorage::eraseUncommittedNode(UncommittedNodesIterator it)
{
    if (it->first != "/")
    {
        auto parent_it = uncommitted_children_by_parent.find(Coordination::parentNodePath(it->first));
        chassert(parent_it != uncommitted_children_by_parent.end());
        parent_it->second.erase(it);
        if (parent_it->second.empty())
            uncommitted_children_by_parent.erase(parent_it);
    }
    uncommitted_nodes.erase(it);
}

KeeperMemNodesStorage::UncommittedNodeRef KeeperMemNodesStorage::getUncommittedNode(std::string_view path)
{
    if (auto node_it = uncommitted_nodes.find(path); node_it != uncommitted_nodes.end())
        return {node_it};

    if (!prefetched_absent.empty() && prefetched_absent.contains(path))
        return {};

    const Node * committed_node = findCommittedNodeForPreprocessing(path);
    if (!committed_node)
        return {};

    auto node = std::make_shared<Node>();
    node->shallowCopy(*committed_node);

    auto [node_it, _] = addUncommittedNode(std::string{path}, UncommittedNode{.node = std::move(node)});
    uncommitted_zxid_to_nodes[0].insert(node_it);
    return {node_it};
}

bool KeeperMemNodesStorage::getCommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data)
{
    auto node_it = container.find(path);
    if (node_it == container.end())
        return false;

    if (out_stats)
        *out_stats = node_it->value.stats;
    if (out_data)
        *out_data = std::string{node_it->value.getData()};
    return true;
}

bool KeeperMemNodesStorage::getUncommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data)
{
    if (auto node_it = uncommitted_nodes.find(path); node_it != uncommitted_nodes.end())
    {
        if (!node_it->second.node)
            return false;
        if (out_stats)
            *out_stats = node_it->second.node->stats;
        if (out_data)
            *out_data = std::string{node_it->second.node->getData()};
        return true;
    }

    if (!prefetched_absent.empty() && prefetched_absent.contains(path))
        return false;

    const Node * committed_node = findCommittedNodeForPreprocessing(path);
    if (!committed_node)
        return false;

    if (out_stats)
        *out_stats = committed_node->stats;
    if (out_data)
        *out_data = std::string{committed_node->getData()};
    return true;
}

void KeeperMemNodesStorage::prefetchCommittedNodes()
{
    /// `uncommitted_nodes` is used only by the preprocessing thread, this one, so it is read without a lock.
    std::sort(prefetch_paths.begin(), prefetch_paths.end());
    prefetch_paths.erase(std::unique(prefetch_paths.begin(), prefetch_paths.end()), prefetch_paths.end());
    std::erase_if(prefetch_paths, [&](std::string_view path) { return uncommitted_nodes.contains(path); });
    const size_t todo = prefetch_paths.size();
    if (todo == 0)
        return;

    /// The nodes are copied after the lock is released: see `index_mutex`.
    std::vector<const Node *> committed(todo, nullptr);
    {
        ProfiledSharedLock lock(index_mutex, ProfileEvents::KeeperNodesIndexLookupLockWaitMicroseconds);
        for (size_t i = 0; i < todo; ++i)
            if (auto node_it = container.find(prefetch_paths[i]); node_it != container.end())
                committed[i] = &node_it->value;
    }

    size_t absent = 0;
    for (size_t i = 0; i < todo; ++i)
    {
        if (!committed[i])
        {
            prefetched_absent.insert(prefetch_paths[i]);
            ++absent;
            continue;
        }
        auto node = std::make_shared<Node>();
        node->shallowCopy(*committed[i]);
        auto [node_it, added] = addUncommittedNode(std::string{prefetch_paths[i]}, UncommittedNode{.node = std::move(node)});
        if (added)
            uncommitted_zxid_to_nodes[0].insert(node_it);
    }

    ProfileEvents::increment(ProfileEvents::KeeperPreprocessPrefetchLookups, todo);
    ProfileEvents::increment(ProfileEvents::KeeperPreprocessPrefetchAbsent, absent);
}

std::vector<std::string> KeeperMemNodesStorage::listCommittedChildrenNames(std::string_view path) const
{
    auto node_it = container.find(path);
    if (node_it == container.end())
        return {};
    return listCommittedChildrenNames(path, &node_it->value);
}

std::vector<std::string> KeeperMemNodesStorage::listCommittedChildrenNames(std::string_view /*path*/, const Node * node) const
{
    const CompactChildrenSet & set = node->getChildren();
    std::vector<std::string> res;
    res.reserve(set.size());
    res.insert(res.end(), set.begin(), set.end());
    return res;
}

void KeeperMemNodesStorage::listCommittedDirectChildrenPaginated(
    std::string_view path,
    std::string_view start_after,
    uint32_t max_results,
    std::vector<std::string> & out,
    bool & truncated) const
{
    out.clear();
    truncated = false;

    auto node_it = container.find(path);
    if (node_it == container.end())
        return;

    /// The child set is unordered and stores `string_view`s into node keys.
    /// A page only needs the next `max_results` names after the cursor, so
    /// keep views until that page is known and copy only those strings.
    const CompactChildrenSet & children = node_it->value.getChildren();
    std::vector<std::string_view> after_cursor;
    after_cursor.reserve(children.size());
    for (const std::string_view name : children)
    {
        if (start_after.empty() || name > start_after)
            after_cursor.push_back(name);
    }

    /// `max_results == 0` means the rest of the listing, same as a full sort.
    const size_t limit = max_results == 0 ? after_cursor.size() : std::min(after_cursor.size(), static_cast<size_t>(max_results));
    truncated = max_results != 0 && after_cursor.size() > limit;
    if (limit == 0)
        return;

    const auto page_end = std::next(after_cursor.begin(), static_cast<std::ptrdiff_t>(limit));
    if (limit < after_cursor.size())
        std::nth_element(after_cursor.begin(), page_end, after_cursor.end());
    std::sort(after_cursor.begin(), page_end);

    out.reserve(limit);
    for (auto it = after_cursor.begin(); it != page_end; ++it)
        out.emplace_back(*it);
}

void KeeperMemNodesStorage::visitCommittedDirectChildrenAfter(
    std::string_view path,
    std::string_view start_after,
    absl::FunctionRef<bool(std::string_view name)> on_name) const
{
    auto node_it = container.find(path);
    if (node_it == container.end())
        return;

    /// Unordered views. A heap yields the next name after the cursor without sorting the tail
    /// the caller never asks for.
    const CompactChildrenSet & children = node_it->value.getChildren();
    std::vector<std::string_view> after_cursor;
    after_cursor.reserve(children.size());
    for (const std::string_view name : children)
    {
        if (start_after.empty() || name > start_after)
            after_cursor.push_back(name);
    }

    std::priority_queue<std::string_view, std::vector<std::string_view>, std::greater<>> heap(
        std::greater<>{}, std::move(after_cursor));
    while (!heap.empty())
    {
        const std::string_view name = heap.top();
        heap.pop();
        if (!on_name(name))
            return;
    }
}

bool KeeperMemNodesStorage::addCommittedNodeIfNotExists(std::string_view path, const KeeperNodeStats & stats, std::string_view data, bool update_parent_num_children, uint64_t * out_digest)
{
    auto it = container.find(path);
    if (it != container.end())
        return false;

    Node node;
    node.stats = stats;
    node.setData(data);
    if (out_digest)
        addToDigest(*out_digest, node.getDigest(path));
    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
    auto [map_key, _] = container.insert(std::string{path}, std::move(node));
    /// Take child path from key owned by map.
    auto child_name = Coordination::getBaseNodeName(map_key->getKey());

    if (path != "/")
    {
        auto parent_path = Coordination::parentNodePath(path);
        container.updateValue(
            parent_path,
            [&](Node & parent_node)
            {
                parent_node.addChild(child_name);

                if (update_parent_num_children)
                {
                    if (out_digest)
                        removeFromDigest(*out_digest, parent_node.getDigest(parent_path));

                    parent_node.stats.increaseNumChildren();
                    parent_node.invalidateDigestCache();

                    if (out_digest)
                        addToDigest(*out_digest, parent_node.getDigest(parent_path));
                }
            }
        );
    }

    return true;
}

void KeeperMemNodesStorage::updateCommittedNode(std::string_view path, std::optional<const KeeperNodeStats *> new_stats, std::optional<std::string_view> new_data, uint64_t * out_digest)
{
    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
    container.updateValue(
        path,
        [&](Node & node)
        {
            if (out_digest)
                removeFromDigest(*out_digest, node.getDigest(path));

            if (new_stats)
                node.stats = **new_stats;
            if (new_data)
                node.setData(*new_data);
            node.invalidateDigestCache();

            if (out_digest)
                addToDigest(*out_digest, node.getDigest(path));
        });
}

void KeeperMemNodesStorage::removeCommittedNode(std::string_view path)
{
    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);

    /// Remove the name from the children of the parent before the node is erased: the set of children holds a view
    /// of the key of the node, and `erase` frees the key when no read view is outstanding (as `removeNode` does).
    if (path != "/")
    {
        auto parent_path = Coordination::parentNodePath(path);
        container.updateValue(
            parent_path,
            [&](Node & parent_node)
            {
                parent_node.removeChild(Coordination::getBaseNodeName(path));
            }
        );
    }
    container.erase(path);
}

void KeeperMemNodesStorage::loadNodesFromSnapshot(KeeperSnapshotReader & reader, KeeperStorage * storage, uint64_t * out_digest)
{
    /// The caller doesn't hold storage_mutex; there's no throttling here, so just hold it for the
    /// whole load.
    std::lock_guard lock(*storage_mutex);
    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);

    Stopwatch watch;
    const size_t threads = getSnapshotLoadThreads(*keeper_context);

    container.reserve(reader.node_count);
    auto streams = reader.createStreams(threads);

    /// Parse the nodes into batches of consecutive nodes: one batch per chunk of a chunked snapshot,
    /// one per `SNAPSHOT_LOAD_BATCH_NODES` nodes if the snapshot is read by one stream.
    const size_t num_chunks = reader.numStreamChunks();
    const size_t num_batches = num_chunks ? num_chunks : std::max<size_t>(1, (reader.node_count + SNAPSHOT_LOAD_BATCH_NODES - 1) / SNAPSHOT_LOAD_BATCH_NODES);
    VectorWithMemoryTracking<Container::Batch> batches(num_batches);
    /// The ephemeral, TTL and container nodes of each batch, for `KeeperStorage::nodeLoadedFromSnapshot`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<Container::Element *>> special_nodes(num_batches);
    VectorWithMemoryTracking<uint64_t> stream_digests(streams.size());
    runParallel(threads, streams.size(), [&](size_t stream_idx)
    {
        auto & stream = *streams[stream_idx];
        uint64_t digest = 0;
        size_t nodes_read = 0;
        size_t path_size = 0;
        const int exceptions_at_start = std::uncaught_exceptions();
        SCOPE_EXIT({
            if (std::uncaught_exceptions() > exceptions_at_start)
                reader.stopTakingChunks();
        });
        while (stream.readNodePathSize(path_size))
        {
            const size_t batch_idx = num_chunks ? stream.currentChunk() : nodes_read / SNAPSHOT_LOAD_BATCH_NODES;
            ++nodes_read;

            auto path_data = container.allocateKey(path_size);
            size_t data_size = 0;
            stream.readNodePathAndDataSize(path_data.get(), path_size, data_size);
            std::string_view path{path_data.get(), path_size};

            Node node;
            node.stats.data_size = static_cast<uint32_t>(data_size);
            if (data_size != 0)
                node.data = std::unique_ptr<char[]>(new char[node.stats.data_size]);
            stream.readNodeDataAndStats(path, node.data.get(), data_size, node.stats);

            if (node.stats.getNumChildren() > 0)
                node.getChildren().reserve(node.stats.getNumChildren());

            if (out_digest)
                addToDigest(digest, node.getDigest(path));

            const bool is_special = KeeperStorage::isRecordedOnLoad(node.stats);
            auto & element = container.addToBatch(batches[batch_idx], std::move(path_data), path_size, std::move(node), container.hashKey(path));
            if (is_special)
                special_nodes[batch_idx].push_back(&element);
        }
        stream_digests[stream_idx] = digest;
    });

    reader.finishStreams(std::move(streams));
    const UInt64 parse_ms = watch.elapsedMilliseconds();

    if (out_digest)
        for (uint64_t digest : stream_digests)
            addToDigest(*out_digest, digest);

    /// In the order of the snapshot, as when the nodes were inserted one by one.
    if (storage)
        for (const auto & batch_special_nodes : special_nodes)
            for (const auto * element : batch_special_nodes)
                storage->nodeLoadedFromSnapshot(element->key, element->value.stats);
    special_nodes = {};

    /// The elements of each batch stay consecutive in `container` if there are no duplicate keys.
    VectorWithMemoryTracking<std::pair<Container::iterator, size_t>> batch_ranges;
    batch_ranges.reserve(num_batches);
    size_t loaded_nodes = 0;
    for (auto & batch : batches)
    {
        batch_ranges.emplace_back(batch.list.empty() ? container.end() : batch.list.begin(), batch.list.size());
        loaded_nodes += batch.list.size();
    }

    const size_t duplicates = container.insertBatchesParallel(
        batches, threads, [&](size_t num_jobs, auto && job) { runParallel(threads, num_jobs, job); });
    batches.clear();
    /// Then `container` is exactly the batches, in order.
    const bool batches_are_container = duplicates == 0 && container.size() == loaded_nodes;
    const UInt64 index_ms = watch.elapsedMilliseconds() - parse_ms;

    /// A snapshot that lost the root node `"/"` is catastrophically corrupted: every remaining node
    /// looks like an orphan, so orphan cleanup would delete the entire data tree, and
    /// `KeeperStorage::initializeSystemNodes` would then silently recreate `"/"` and `"/keeper"` —
    /// Keeper would start with an empty database. This also covers a snapshot with no nodes at all,
    /// which is corrupted for the same reason: every valid Keeper snapshot contains `"/"`. Refuse to
    /// load such a snapshot regardless of `remove_orphaned_nodes_on_startup`.
    if (!container.contains("/"))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Snapshot is missing the root node '/' ({} nodes loaded). Refusing to load it: the whole data tree would be treated as "
            "orphaned and Keeper would start with an empty database. Restore Keeper from a valid snapshot or from the changelog",
            container.size());

    /// Connect the children on several threads. The nodes are grouped by a hash of their parent path,
    /// and a small snapshot has few groups, so it needs few threads.
    const size_t num_parent_groups = std::clamp<size_t>(loaded_nodes / SNAPSHOT_LOAD_MIN_NODES_PER_PARENT_GROUP, 1, threads * 8);
    bool can_connect_in_parallel = batches_are_container;
    if (can_connect_in_parallel)
    {
        /// The scatter works on units of consecutive batches, so that its table does not grow with the
        /// number of batches.
        const size_t num_units = std::min(num_batches, threads * SNAPSHOT_LOAD_JOBS_PER_THREAD);
        /// Calls `visit(node)` for each node of the batches of `unit`, in order.
        const auto for_each_node = [&](size_t unit, auto && visit)
        {
            const auto [batch_first, batch_last] = ParallelScatter::slice(unit, num_units, num_batches);
            for (size_t batch_idx = batch_first; batch_idx < batch_last; ++batch_idx)
            {
                auto it = batch_ranges[batch_idx].first;
                for (size_t i = 0; i < batch_ranges[batch_idx].second; ++i, ++it)
                    visit(*it);
            }
        };
        ParallelScatter scatter(num_units, num_parent_groups);

        /// Count the nodes of each unit per group of parents.
        runParallel(threads, num_units, [&](size_t unit)
        {
            size_t * group_sizes = scatter.counts(unit);
            for_each_node(unit, [&](const Container::Element & node)
            {
                if (node.key != "/")
                    ++group_sizes[container.hashKey(Coordination::parentNodePath(node.key)) % num_parent_groups];
            });
        });

        /// Turn the counts into positions in `children`: group by group, so that each group keeps the
        /// order of the snapshot.
        const VectorWithMemoryTracking<size_t> group_begin = scatter.finishCounts();
        VectorWithMemoryTracking<std::pair<const Container::Element *, Container::Element *>> children(group_begin[num_parent_groups]);

        /// Find the parent of each node, and write each (child, parent) pair to the next position of its
        /// unit in its group. A node without a parent (an orphan) sends the load to the serial code below;
        /// up to here only `children` is written, so the container is unchanged.
        std::atomic<bool> found_orphans = false;
        runParallel(threads, num_units, [&](size_t unit)
        {
            size_t * next_position = scatter.nextPositions(unit);
            for_each_node(unit, [&](const Container::Element & node)
            {
                if (node.key == "/")
                    return;
                const auto parent_path = Coordination::parentNodePath(node.key);
                const size_t parent_hash = container.hashKey(parent_path);
                Container::Element * parent = container.findMutableForLoad(parent_path, parent_hash);
                if (!parent)
                    found_orphans.store(true, std::memory_order_relaxed);
                children[next_position[parent_hash % num_parent_groups]++] = {&node, parent};
            });
        });
        can_connect_in_parallel = !found_orphans;

        if (can_connect_in_parallel)
        {
            /// Connect the children: one job per group, so that each parent is changed by one thread only,
            /// and gets its children in the order of the snapshot.
            LOG_TRACE(getLogger("KeeperMemNodeStorage"), "Building structure for children nodes");
            VectorWithMemoryTracking<int64_t> data_size_deltas(num_parent_groups);
            runParallel(threads, num_parent_groups, [&](size_t group)
            {
                int64_t delta = 0;
                for (size_t i = group_begin[group]; i < group_begin[group + 1]; ++i)
                {
                    auto & [child, parent] = children[i];
                    const auto size_before = static_cast<int64_t>(parent->value.sizeInBytes());
                    parent->value.addChild(Coordination::getBaseNodeName(child->key));
                    delta += static_cast<int64_t>(parent->value.sizeInBytes()) - size_before;
                }
                data_size_deltas[group] = delta;
            });
            for (int64_t delta : data_size_deltas)
                container.addApproximateDataSize(delta);
        }
    }

    /// Detect orphaned nodes — nodes whose parent is absent from the snapshot. Without special
    /// handling, populating children sets below would fail with an opaque "Could not find key"
    /// error when trying to update the missing parent.
    std::unordered_set<std::string> orphan_paths;
    if (!can_connect_in_parallel)
    {
        for (const auto & itr : container)
        {
            if (itr.key != "/")
            {
                auto parent_path = Coordination::parentNodePath(itr.key);
                if (!container.contains(parent_path))
                    orphan_paths.insert(std::string(itr.key));
            }
        }
    }

    bool orphans_removed = false;
    if (!orphan_paths.empty())
    {
        /// Expand the orphan set to include all descendants of orphan roots.
        /// A node whose ancestor is an orphan is itself an orphan.
        for (const auto & itr : container)
        {
            if (itr.key == "/" || orphan_paths.contains(std::string(itr.key)))
                continue;

            auto path = Coordination::parentNodePath(itr.key);
            while (path != "/")
            {
                if (orphan_paths.contains(std::string(path)))
                {
                    orphan_paths.insert(std::string(itr.key));
                    break;
                }
                path = Coordination::parentNodePath(path);
            }
        }

        /// Removing orphaned nodes requires all of:
        /// 1. `remove_orphaned_nodes_on_startup` config option enabled (opt-in)
        /// 2. digest disabled (to avoid digest mismatch during rolling upgrades)
        /// 3. the snapshot is the latest local snapshot loaded from disk during server startup
        ///    (`reader.allow_orphaned_nodes_removal`) and the server is still starting up
        ///    (`Phase::INIT`). A snapshot received from another node — e.g. a follower applying
        ///    a leader snapshot in `KeeperStateMachine::apply_snapshot`, which can happen even
        ///    before the server phase flips to `RUNNING` — must be applied faithfully; silently
        ///    cleaning orphans there would make the follower diverge from the rest of the cluster.
        const bool remove_enabled = keeper_context->removeOrphanedNodesOnStartup();
        const bool is_startup_load
            = reader.allow_orphaned_nodes_removal && keeper_context->getServerState() == KeeperContext::Phase::INIT;
        const bool can_remove = remove_enabled && !keeper_context->digestEnabled() && is_startup_load;

        if (!can_remove)
        {
            const char * reason = !remove_enabled
                ? "remove_orphaned_nodes_on_startup is disabled"
                : keeper_context->digestEnabled()
                    ? "digest_enabled is true; set keeper_server.digest_enabled=false to allow removal"
                    : "removal is only allowed when loading the latest local snapshot during server startup, "
                      "not when applying a snapshot received from another node";

            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Found {} orphaned nodes in snapshot but cannot remove them: {}. "
                "Set 'keeper_server.remove_orphaned_nodes_on_startup' to true and "
                "'keeper_server.digest_enabled' to false, then restart, to allow removal",
                orphan_paths.size(),
                reason);
        }

        /// Digest is disabled here (see `can_remove`), so nodes' digests are not being
        /// accumulated and removal cannot corrupt an already-computed digest.
        chassert(out_digest == nullptr);

        /// Identify orphan roots for concise logging
        std::vector<std::string> orphan_roots;
        for (const auto & path : orphan_paths)
        {
            auto parent = std::string(Coordination::parentNodePath(path));
            if (!orphan_paths.contains(parent))
                orphan_roots.push_back(path);
        }
        std::sort(orphan_roots.begin(), orphan_roots.end());

        LOG_WARNING(
            getLogger("KeeperMemNodeStorage"),
            "Removing {} orphaned nodes ({} orphan roots) from snapshot. Roots: [{}]. "
            "Note: this changes the local state only — enable 'remove_orphaned_nodes_on_startup' on all Keeper replicas and "
            "restart them, otherwise this replica's state will diverge from its peers",
            orphan_paths.size(),
            orphan_roots.size(),
            fmt::join(orphan_roots, ", "));

        /// Sessions whose ephemeral nodes are pruned here. Their `Close` cannot be replayed from the
        /// local log tail: on every other replica it still removes those nodes and updates their
        /// parents' stats, so `KeeperStateMachine::findOrphanConflictInLogTail` must refuse it.
        std::set<int64_t> removed_ephemeral_sessions;

        for (const auto & orphan : orphan_paths)
        {
            auto node_it = container.find(orphan);
            if (node_it == container.end())
                continue;

            if (node_it->value.stats.isEphemeral())
                removed_ephemeral_sessions.insert(node_it->value.stats.getEphemeralOwner());

            /// Decrement ACL usage count
            reader.acl_map.removeUsage(node_it->value.stats.acl_id);

            /// Clean up ephemeral, TTL and container-node bookkeeping
            if (storage)
                storage->nodeRemovedFromSnapshot(orphan, node_it->value.stats);

            container.erase(orphan);
        }
        reader.acl_map.removeUnusedACLs();

        /// The nodes we just removed are only part of the damage: their *missing* ancestors mark the
        /// boundary between the tree we loaded and the tree that the raft log above this snapshot was
        /// produced against. Record the topmost absent path of every pruned subtree so that
        /// `KeeperStateMachine::findOrphanConflictInLogTail` can refuse to start if a local log entry
        /// above the snapshot still references the damaged region.
        ///
        /// Computed after the erase loop on purpose: erasing makes strictly more paths absent, so
        /// computing this earlier could stop at a path that is too deep and under-report the damage.
        /// Walks the copied strings in `orphan_roots` rather than container keys, so no `string_view`
        /// dangles across the erase above.
        std::set<std::string> damage_roots;
        for (const auto & orphan_root : orphan_roots)
        {
            /// The parent of an orphan root is absent by construction, and `"/"` is always present
            /// (checked above), so this terminates without ever yielding `"/"`.
            std::string_view damaged = Coordination::parentNodePath(orphan_root);
            while (true)
            {
                auto parent = Coordination::parentNodePath(damaged);
                if (container.contains(parent))
                    break;
                damaged = parent;
            }
            damage_roots.emplace(damaged);
        }
        reader.removed_orphan_subtree_roots.assign(damage_roots.begin(), damage_roots.end());
        reader.removed_orphan_ephemeral_sessions.assign(removed_ephemeral_sessions.begin(), removed_ephemeral_sessions.end());

        LOG_WARNING(
            getLogger("KeeperMemNodeStorage"),
            "Paths missing from the snapshot that root the removed subtrees: [{}]. Keeper will refuse to start if a local log entry "
            "above this snapshot references any of them",
            fmt::join(reader.removed_orphan_subtree_roots, ", "));

        orphans_removed = true;
    }

    /// Populate children sets.
    if (!can_connect_in_parallel)
    {
        LOG_TRACE(getLogger("KeeperMemNodeStorage"), "Building structure for children nodes");
        for (const auto & itr : container)
        {
            if (itr.key != "/")
            {
                auto parent_path = Coordination::parentNodePath(itr.key);
                container.updateValue(
                    parent_path, [path = itr.key](Node & value) { value.addChild(Coordination::getBaseNodeName(path)); });
            }
        }
    }
    const UInt64 children_ms = watch.elapsedMilliseconds() - parse_ms - index_ms;

    if (orphans_removed)
    {
        /// A snapshot with orphaned nodes lost some nodes, so surviving ancestors can carry a stale
        /// `numChildren` counter. Fix the counters to match the actual rebuilt children sets so that
        /// the consistency check below passes.
        for (const auto & itr : container)
        {
            auto actual_num_children = static_cast<int32_t>(itr.value.getChildren().size());
            if (itr.value.stats.getNumChildren() != actual_num_children)
            {
                LOG_WARNING(
                    getLogger("KeeperMemNodeStorage"),
                    "Fixing stale numChildren counter for node {} after orphan removal: {} -> {}",
                    itr.key,
                    itr.value.stats.getNumChildren(),
                    actual_num_children);

                container.updateValue(
                    itr.key,
                    [actual_num_children](Node & value)
                    {
                        value.stats.setNumChildren(actual_num_children);
                        value.invalidateDigestCache();
                    });
            }
        }
    }

    /// If the batches are still the whole container, a parallel scan finds whether the serial check
    /// below has anything to report.
    bool check_children_counters = true;
    if (batches_are_container && !orphans_removed)
    {
        std::atomic<bool> found_mismatch = false;
        runParallel(threads, num_batches, [&](size_t batch_idx)
        {
            auto it = batch_ranges[batch_idx].first;
            for (size_t i = 0; i < batch_ranges[batch_idx].second; ++i, ++it)
                if (it->key != "/" && it->value.stats.getNumChildren() != static_cast<int32_t>(it->value.getChildren().size()))
                    found_mismatch.store(true, std::memory_order_relaxed);
        });
        check_children_counters = found_mismatch;
    }

    if (check_children_counters)
    {
        for (const auto & itr : container)
        {
            if (itr.key != "/")
            {
                if (itr.value.stats.getNumChildren() != static_cast<int32_t>(itr.value.getChildren().size()))
                {
#ifdef NDEBUG
                    /// TODO (alesapin) remove this, it should be always CORRUPTED_DATA.
                    LOG_ERROR(
                        getLogger("KeeperStorage"),
                        "Children counter in stat.numChildren {}"
                        " is different from actual children size {} for node {}",
                        itr.value.stats.getNumChildren(),
                        itr.value.getChildren().size(),
                        itr.key);
#else
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Children counter in stat.numChildren {}"
                        " is different from actual children size {} for node {}",
                        itr.value.stats.getNumChildren(),
                        itr.value.getChildren().size(),
                        itr.key);
#endif
                }
            }
        }
    }

    LOG_INFO(
        getLogger("KeeperMemNodeStorage"),
        "Loaded {} nodes from the snapshot in {} ms on {} threads ({} chunks, {} duplicate keys): "
        "parse {} ms, index {} ms, children {} ms, check {} ms",
        container.size(),
        watch.elapsedMilliseconds(),
        threads,
        num_chunks,
        duplicates,
        parse_ms,
        index_ms,
        children_ms,
        watch.elapsedMilliseconds() - parse_ms - index_ms - children_ms);
}

class KeeperMemNodesStorage::NodesReadView final : public KeeperNodesReadView
{
public:
    NodesReadView(KeeperMemNodesStorage * nodes_storage_, std::unique_ptr<Container::ReadView> view_)
        : nodes_storage(nodes_storage_)
        , view(std::move(view_))
        , it(view->begin())
    {
    }

    ~NodesReadView() override
    {
        nodes_storage->retireReadView(std::move(view));
    }

    [[nodiscard]] size_t getNodeCount() const override { return view->nodeCount(); }

    bool next(std::string_view & out_path, std::string_view & out_data, KeeperNodeStats & out_stats) override;

private:
    KeeperMemNodesStorage * nodes_storage;
    std::unique_ptr<Container::ReadView> view;
    Container::ReadView::Iterator it;
};

std::unique_ptr<KeeperNodesReadView> KeeperMemNodesStorage::issueReadView()
{
    std::lock_guard lock(*storage_mutex);
    return std::make_unique<NodesReadView>(this, container.issueReadView());
}

void KeeperMemNodesStorage::retireReadView(std::unique_ptr<Container::ReadView> view) noexcept
{
    std::lock_guard lock(*storage_mutex);
    /// The last retired view frees the stale list elements.
    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
    container.retireReadView(std::move(view));
}

bool KeeperMemNodesStorage::NodesReadView::next(std::string_view & out_path, std::string_view & out_data, KeeperNodeStats & out_stats)
{
    if (it == view->end())
        return false;

    const auto & elem = *it;
    out_path = elem.key;
    out_data = elem.value.getData();
    out_stats = elem.value.stats;

    ++it;
    return true;
}

void KeeperMemNodesStorage::getNodeStorageStats(KeeperStorageStats & out)
{
    out.nodes_count = container.size();
    out.approximate_data_size = container.getApproximateDataSize();
}

void KeeperMemNodesStorage::recalculateStats()
{
    container.recalculateDataSize();
}

void KeeperMemNodesStorage::commitDelta(Delta & delta, uint64_t * digest)
{
    std::visit(
        [&, &path = delta.path]<typename DeltaType>(const DeltaType & operation) -> Coordination::Error
        {
            if constexpr (std::same_as<DeltaType, CreateNodeDelta>)
            {
                if (!createNode(path, operation.data, operation.stat, digest))
                    onStorageInconsistency("Failed to create a node");

                return Coordination::Error::ZOK;
            }
            else if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta> || std::same_as<DeltaType, UpdateNodeDataDelta>)
            {
                auto node_it = container.find(path);
                if (node_it == container.end())
                    onStorageInconsistency("Node to be updated is missing");

                if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta>)
                {
                    chassert(operation.old_stats.version == node_it->value.stats.version);
                }
                else
                {
                    chassert(operation.old_data == node_it->value.getData());
                }

                if (digest)
                    removeFromDigest(*digest, node_it->value.getDigest(path));

                Container::const_iterator updated_node;
                {
                    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
                    updated_node = container.updateValue(path, [&](auto & node)
                    {
                        if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta>)
                            node.stats = operation.new_stats;
                        else
                            node.setData(operation.new_data);

                        node.invalidateDigestCache();
                    });
                }

                if (digest)
                    addToDigest(*digest, updated_node->value.getDigest(path));

                return Coordination::Error::ZOK;
            }
            else if constexpr (std::same_as<DeltaType, RemoveNodeDelta>)
            {
                if (!removeNode(path, operation.stat.version, digest))
                    onStorageInconsistency("Failed to remove node");

                return Coordination::Error::ZOK;
            }
            else
            {
                // shouldn't be called in any process functions
                onStorageInconsistency("Invalid delta operation");
            }
        },
        delta.operation);
}

void KeeperMemNodesStorage::cleanupUncommittedState(int64_t commit_zxid)
{
    for (auto it = uncommitted_zxid_to_nodes.begin(); it != uncommitted_zxid_to_nodes.end(); it = uncommitted_zxid_to_nodes.erase(it))
    {
        const auto & [transaction_zxid, transaction_nodes] = *it;

        if (transaction_zxid > commit_zxid)
            break;

        for (const auto node_it : transaction_nodes)
        {
            std::erase(node_it->second.applied_zxids, transaction_zxid);
            if (node_it->second.applied_zxids.empty())
                eraseUncommittedNode(node_it);
        }
    }
}

void KeeperMemNodesStorage::rollbackUncommittedDelta(const Delta & delta)
{
    auto & [node, applied_zxids] = uncommitted_nodes.at(delta.path);

    std::visit(
        [&]<typename DeltaType>(const DeltaType & operation)
        {
            if constexpr (std::same_as<DeltaType, CreateNodeDelta>)
            {
                chassert(node);
                node = nullptr;
            }
            else if constexpr (std::same_as<DeltaType, RemoveNodeDelta>)
            {
                chassert(!node);
                node = std::make_shared<Node>();
                node->stats = operation.stat;
                node->setData(operation.data);
            }
            else if constexpr (std::same_as<DeltaType, UpdateNodeStatDelta>)
            {
                chassert(node);
                node->invalidateDigestCache();
                node->stats = operation.old_stats;
            }
            else if constexpr (std::same_as<DeltaType, UpdateNodeDataDelta>)
            {
                chassert(node);
                node->invalidateDigestCache();
                node->setData(operation.old_data);
            }
            else
            {
                onStorageInconsistency("Unexpected delta type in rollbackUncommittedDelta");
            }
        },
        delta.operation);
}

void KeeperMemNodesStorage::cleanupAfterRollback(std::vector<uint64_t> rollbacked_zxids)
{
    /// once we have rollbacked all operations, we can cleanup nodes that were
    /// created just for these transactions
    const auto cleanup_uncommitted_nodes = [&](const auto for_zxid)
    {
        auto it = uncommitted_zxid_to_nodes.find(for_zxid);

        if (it == uncommitted_zxid_to_nodes.end())
            return;

        const auto & [transaction_zxid, transaction_nodes] = *it;

        for (const auto node_it : transaction_nodes)
        {
            std::erase(node_it->second.applied_zxids, transaction_zxid);
            if (node_it->second.applied_zxids.empty())
                eraseUncommittedNode(node_it);
        }

        uncommitted_zxid_to_nodes.erase(it);
    };

    /// first cleanup nodes that were not modified by those transactions
    cleanup_uncommitted_nodes(0);
    std::ranges::for_each(rollbacked_zxids, cleanup_uncommitted_nodes);
}

void KeeperMemNodesStorage::updateNodesDigest(uint64_t & current_digest, uint64_t for_zxid) const
{
    if (!keeper_context->digestEnabled())
        return;

    auto nodes_it = uncommitted_zxid_to_nodes.find(for_zxid);
    if (nodes_it == uncommitted_zxid_to_nodes.end())
        return;

    for (const auto node_it : nodes_it->second)
    {
        const auto & [path, uncommitted_node] = *node_it;
        if (uncommitted_node.node)
        {
            uncommitted_node.node->invalidateDigestCache();
            addToDigest(current_digest, uncommitted_node.node->getDigest(path));
        }
    }
}

bool KeeperMemNodesStorage::visitUncommittedRecursive(std::string_view root_path, size_t limit, std::function<bool(std::string_view /*path*/, UncommittedNodeRef &&)> check_node)
{
    struct QueueEntry
    {
        std::string path;
        UncommittedNodeRef uncommitted_ref{}; // empty if not in uncommitted_nodes
    };
    std::deque<QueueEntry> queue;

    {
        UncommittedNodeRef root_node = getUncommittedNode(root_path);
        if (!root_node.get())
            return true;

        queue.push_back(QueueEntry{std::string{root_path}, std::move(root_node)});
    }

    size_t nodes_visited = 0;
    auto limit_reached = [&]
    {
        return nodes_visited + queue.size() > limit;
    };

    /// The root node (already queued above) counts toward `limit`, same as in `TestKeeper`.
    if (limit_reached())
        return false;

    while (!queue.empty())
    {
        std::string path = std::move(queue.front().path);
        chassert(!path.empty());
        UncommittedNodeRef uncommitted_ref = std::move(queue.front().uncommitted_ref);
        queue.pop_front();
        ++nodes_visited;

        std::unordered_set<std::string_view, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal> processed_uncommitted_children;

        /// Add uncommitted children to queue. Nothing in this loop changes uncommitted_children_by_parent.
        if (auto children_it = uncommitted_children_by_parent.find(path); children_it != uncommitted_children_by_parent.end())
        {
            for (auto uncommitted_node_it : children_it->second)
            {
                std::string_view node_path = uncommitted_node_it->first;
                processed_uncommitted_children.insert(node_path);

                if (uncommitted_node_it->second.node == nullptr)
                    /// Node was deleted in uncommitted state. Don't visit it, but it's important that
                    /// we added it to processed_uncommitted_children; otherwise it could be incorrectly
                    /// visited by the committed children iteration below.
                    continue;

                queue.push_back(QueueEntry{std::string{node_path}, UncommittedNodeRef{uncommitted_node_it}});
                if (limit_reached())
                    return false;
            }
        }

        /// Add committed children to queue, except the ones already processed as uncommitted above.
        /// Also add to uncommitted_nodes and assign uncommitted_ref if needed.
        {
            ProfiledSharedLock lock(*storage_mutex, ProfileEvents::KeeperNodesStoragePreprocessLockWaitMicroseconds);

            /// Committed node lookup is needed for two separate reasons:
            ///  * To get committed children list.
            ///  * To add it to uncommitted_nodes, if not present yet.
            if (auto node_it = container.find(path); node_it != container.end())
            {
                const auto & committed_node = node_it->value;

                if (!uncommitted_ref.get())
                {
                    auto node = std::make_shared<Node>();
                    node->shallowCopy(committed_node);
                    auto [uncommitted_node_it, added] = addUncommittedNode(path, UncommittedNode{.node = node});
                    chassert(added);
                    uncommitted_zxid_to_nodes[0].insert(uncommitted_node_it);
                    uncommitted_ref = {uncommitted_node_it};
                }

                std::filesystem::path current_path_fs(path);
                const auto & children = node_it->value.getChildren();

                for (const auto & child_name : children)
                {
                    auto child_path = (current_path_fs / child_name).generic_string();

                    if (processed_uncommitted_children.contains(child_path))
                        continue;

                    queue.push_back(QueueEntry{child_path});
                    if (limit_reached())
                        return false;
                }
            }
        }

        /// Finally report the node to the caller.
        chassert(uncommitted_ref.get() != nullptr);
        if (!check_node(path, std::move(uncommitted_ref)))
            return false;
    }

    return true;
}

void KeeperMemNodesStorage::prepareWriteCommon(std::string_view path, UncommittedNodeRef & node, KeeperStagingTransaction & staging)
{
    chassert(node.it.has_value());

    auto node_it = *node.it;
    auto & zxid_nodes = uncommitted_zxid_to_nodes[staging.zxid];
    const bool node_was_not_yet_in_zxid = zxid_nodes.insert(node_it).second;

    /// if it's the first time we see that node in the transaction
    /// we need to subtract it's digest from the point before
    /// we started the transaction
    /// at the end of transaction, we add new node digests in updateNodesDigest
    if (node_was_not_yet_in_zxid && staging.digest.version != KeeperDigestVersion::NO_DIGEST &&
        node_it->second.node)
        removeFromDigest(staging.digest.value, node_it->second.node->getDigest(path));

    node_it->second.applied_zxids.push_back(staging.zxid);
}

void KeeperMemNodesStorage::prepareUpdateNodeStat(std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats, KeeperStagingTransaction & staging)
{
    prepareWriteCommon(path, node, staging);

    Node * node_ptr = node.getMut();
    UpdateNodeStatDelta delta(node_ptr->stats);
    delta.new_stats = new_stats;
    staging.deltas.emplace_back(std::string{path}, staging.zxid, std::move(delta));

    node_ptr->invalidateDigestCache();
    node_ptr->stats = new_stats;
}

void KeeperMemNodesStorage::prepareUpdateNodeDataAndStat(std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats, std::string_view new_data, KeeperStagingTransaction & staging)
{
    prepareWriteCommon(path, node, staging);

    Node * node_ptr = node.getMut();

    /// The data delta must be ordered before the stat delta: at commit time the stat delta
    /// overwrites `stats.data_size` (to the new size), after which `getData` would read the old
    /// buffer with the new size. Committing the data delta first keeps the node consistent.
    staging.deltas.emplace_back(
        std::string{path}, staging.zxid,
        UpdateNodeDataDelta{.old_data = std::string{node_ptr->getData()}, .new_data = std::string{new_data}});

    node_ptr->invalidateDigestCache();
    node_ptr->setData(new_data);

    prepareUpdateNodeStat(path, std::move(node), new_stats, staging);
}

void KeeperMemNodesStorage::prepareCreateNodeWithoutUpdatingParent(
    std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & stats,
    std::string_view data, KeeperStagingTransaction & staging)
{
    if (!node.it.has_value())
        node.it = addUncommittedNode(std::string{path}, UncommittedNode{}).first;
    prepareWriteCommon(path, node, staging);

    staging.deltas.emplace_back(
        std::string{path},
        staging.zxid,
        CreateNodeDelta{stats, std::string{data}});

    auto node_it = *node.it;
    chassert(!node_it->second.node);
    node_it->second.node = std::make_shared<Node>();
    Node * node_ptr = node_it->second.node.get();
    node_ptr->stats = stats;
    node_ptr->setData(data);
}

void KeeperMemNodesStorage::prepareRemoveNodeWithoutUpdatingParent(
    std::string_view path, UncommittedNodeRef && node, KeeperStagingTransaction & staging)
{
    prepareWriteCommon(path, node, staging);
    const Node * node_ptr = node.get();
    staging.deltas.emplace_back(
        std::string{path}, staging.zxid,
        RemoveNodeDelta{node_ptr->stats, std::string{node_ptr->getData()}});

    (*node.it)->second.node = nullptr;
}

bool KeeperMemNodesStorage::createNode(
    const std::string & path, const String & data, const KeeperNodeStats & stat, uint64_t * digest) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    auto parent_path = Coordination::parentNodePath(path);
    auto node_it = container.find(parent_path);

    if (node_it == container.end())
        return false;

    if (node_it->value.stats.isEphemeral())
        return false;

    if (container.contains(path))
        return false;

    Node created_node;

    created_node.stats = stat;
    created_node.setData(data);

    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
    auto [map_key, _] = container.insert(path, std::move(created_node));
    /// Take child path from key owned by map.
    auto child_path = Coordination::getBaseNodeName(map_key->getKey());
    container.updateValue(
            parent_path,
            [child_path](KeeperMemNode & parent)
            {
                parent.addChild(child_path);
                chassert(parent.stats.getNumChildren() == static_cast<int32_t>(parent.getChildren().size()));
            }
    );
    index_lock.unlock();

    if (digest)
        addToDigest(*digest, map_key->getMapped()->value.getDigest(map_key->getKey()));

    return true;
};

bool KeeperMemNodesStorage::removeNode(const std::string & path, int32_t version, uint64_t * digest) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    auto node_it = container.find(path);
    if (node_it == container.end())
        return false;

    chassert(version == node_it->value.stats.version);

    if (digest)
        removeFromDigest(*digest, node_it->value.getDigest(path));

    ProfiledExclusiveLock index_lock(index_mutex, ProfileEvents::KeeperNodesIndexWriteLockWaitMicroseconds);
    container.updateValue(
        Coordination::parentNodePath(path),
        [child_basename = Coordination::getBaseNodeName(node_it->key)](KeeperMemNode & parent)
        {
            parent.removeChild(child_basename);
        }
    );

    container.erase(path);

    return true;
}

}
