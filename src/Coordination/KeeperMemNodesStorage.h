#pragma once

#include <Coordination/KeeperNodesStorage.h>
#include <Coordination/CompactChildrenSet.h>
#include <Coordination/SnapshotableHashTable.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/StringHashForHeterogeneousLookup.h>

#include <algorithm>
#include <array>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

/// KeeperMemNode should have as minimal size as possible to reduce memory footprint
/// of stored nodes
/// New fields should be added to the struct only if it's really necessary
struct KeeperMemNode
{
    KeeperNodeStats stats;
    std::unique_ptr<char[]> data{nullptr};
    mutable uint64_t cached_digest = 0;

    KeeperMemNode() = default;

    KeeperMemNode & operator=(const KeeperMemNode & other);
    KeeperMemNode(const KeeperMemNode & other);

    KeeperMemNode & operator=(KeeperMemNode && other) noexcept;
    KeeperMemNode(KeeperMemNode && other) noexcept;

    bool empty() const;

    /// Object memory size
    uint64_t sizeInBytes() const;

    void setData(std::string_view new_data);

    std::string_view getData() const noexcept { return {data.get(), stats.data_size}; }

    void addChild(std::string_view child_path);

    void removeChild(std::string_view child_path);

    template <typename Self>
    auto & getChildren(this Self & self)
    {
        return self.children;
    }

    // Invalidate the calculated digest so it's recalculated again on the next
    // getDigest call
    void invalidateDigestCache() const;

    // get the calculated digest of the node
    uint64_t getDigest(std::string_view path) const;

    // copy only necessary information for preprocessing and digest calculation
    // (e.g. we don't need to copy list of children)
    void shallowCopy(const KeeperMemNode & other);

    // copy data from node that is left only for snapshot write
    // e.g. we don't need list of children when writing snapshots so we can
    // move it to the new copy of node
    KeeperMemNode copyFromSnapshotNode();
private:
    CompactChildrenSet children{};
};

#if !defined(ADDRESS_SANITIZER) && !defined(MEMORY_SANITIZER)
    static_assert(sizeof(CompactChildrenSet) == 16);
    static_assert(sizeof(KeeperMemNode) == 104);
    static_assert(
        sizeof(ListNode<KeeperMemNode>) <= 128,
        "std::list node containing ListNode<Node> is > 144 bytes (sizeof(ListNode<Node>) + 16 bytes for pointers) which will increase "
        "memory consumption");
    static_assert(std::is_nothrow_move_assignable_v<CompactChildrenSet>);
    static_assert(std::is_nothrow_move_constructible_v<CompactChildrenSet>);
#endif

struct KeeperMemNodesStorage final : public KeeperNodesStorage
{
    /// ========== KeeperNodesStorage virtual methods ==========

    bool getCommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data) override;
    bool getUncommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data) override;

    std::vector<std::string> listCommittedChildrenNames(std::string_view path) const override;

    bool addCommittedNodeIfNotExists(std::string_view path, const KeeperNodeStats & stats, std::string_view data, bool update_parent_num_children, uint64_t * out_digest) override;
    void updateCommittedNode(std::string_view path, std::optional<const KeeperNodeStats *> new_stats, std::optional<std::string_view> new_data, uint64_t * out_digest) override;
    void removeCommittedNode(std::string_view path) override;

    void loadNodesFromSnapshot(KeeperSnapshotReader & reader, KeeperStorage * storage, uint64_t * out_digest) override;

    std::unique_ptr<KeeperNodesReadView> issueReadView() override;

    void getNodeStorageStats(KeeperStorageStats & out) override;

    void recalculateStats() override;

    void commitDelta(Delta & delta, uint64_t * digest) override;
    void cleanupUncommittedState(int64_t commit_zxid) override;
    void rollbackUncommittedDelta(const Delta & delta) override;
    void cleanupAfterRollback(std::vector<uint64_t> rollbacked_zxids) override;
    void updateNodesDigest(uint64_t & current_digest, uint64_t zxid) const override;

    /// ========== Duck-typed interface used by KeeperStorageImpl ==========

    using Node = KeeperMemNode;
    struct NodeHolder;
    struct UncommittedNodeRef;

    using KeeperNodesStorage::KeeperNodesStorage;

    NodeHolder getCommittedNode(std::string_view path);
    UncommittedNodeRef getUncommittedNode(std::string_view path);

    std::vector<std::string> listCommittedChildrenNames(std::string_view path, const Node * node) const;

    /// Prefetching of committed nodes. A lookup of a committed node is a chain of cache misses: the hash
    /// table cell, the key that the cell points to, the node, then its data. These functions let a caller start
    /// the misses of a group of lookups before it does any of them, in stages: `hashCommittedPath` and
    /// `prefetchCommittedCell` for every lookup of the group, then `prefetchCommittedNode` for every lookup,
    /// then, where the data is needed, `prefetchCommittedData`. They are hints only: they change nothing, and
    /// the caller then looks the nodes up as usual. The caller must hold `storage_mutex`, as for every read.
    size_t hashCommittedPath(std::string_view path) const { return container.hash(path); }
    void prefetchCommittedCell(size_t path_hash) const { container.prefetchCell(path_hash); }
    void prefetchCommittedNode(size_t path_hash) const { container.prefetchCellTargets(path_hash); }
    void prefetchCommittedData(std::string_view path, size_t path_hash) const
    {
        auto it = container.find(path, path_hash);
        if (it != container.end() && it->value.stats.data_size > 0)
            prefetchAddress(it->value.data.get());
    }

    /// The largest group of read requests whose nodes `KeeperStorageImpl::processLocalRequests` prefetches together,
    /// and the largest batch of children of a list that `forEachCommittedNode` looks up together.
    static constexpr size_t max_read_prefetch_batch_size = 64;

    /// The `read_prefetch_batch_size` setting, at most `max_read_prefetch_batch_size`. It is the size of a group of
    /// read requests and of a batch of children of a list. 0 and 1 mean no prefetching.
    size_t getReadPrefetchBatchSize() const;

    /// Calls `callback(suffix, path, node)` for each `suffix` in `suffixes`, in order, where `path` is
    /// `prefix` + "/" + `suffix` (without a double slash when `prefix` is "/") and `node` is the
    /// committed node with this path (`const Node *`, never null). `suffix` and `path` are valid only
    /// during the call of `callback`: they are views into a buffer that the next batch reuses.
    /// Stops and returns false when `callback` returns false, otherwise returns true.
    /// Throws `LOGICAL_ERROR` if a node does not exist.
    ///
    /// Looks the nodes up in batches of `batch_size` (the `read_prefetch_batch_size` setting, see
    /// `getReadPrefetchBatchSize`; a value outside of `[1, max_read_prefetch_batch_size]` is clamped): first
    /// computes and prefetches the hashes of the whole batch, then finds the nodes and prefetches them (and
    /// their data if `prefetch_data`), and only then calls the callbacks. This lets the CPU overlap the cache
    /// misses of consecutive nodes. (The pointers to the nodes are kept for the whole batch, which is safe
    /// because the caller holds `storage_mutex`.)
    ///
    /// `Suffixes` is a forward range of elements convertible to `std::string_view`. The suffixes of a batch are
    /// copied into the buffer of paths before any callback of this batch, so the elements can be temporaries.
    /// Requirements:
    ///  * The callback must not modify `suffixes` or the strings that they point to (the range is read again
    ///    for the next batch).
    ///  * `prefix` is read again for each batch, so it must not point into a container that the callback
    ///    can reallocate.
    template <typename Suffixes, typename Callback>
    bool forEachCommittedNode(
        std::string_view prefix, const Suffixes & suffixes, size_t batch_size, bool prefetch_data, Callback && callback) const
    {
        auto it = std::begin(suffixes);
        const auto end = std::end(suffixes);
        if (it == end)
            return true;

        batch_size = std::clamp<size_t>(batch_size, 1, max_read_prefetch_batch_size);

        /// A list call can be short, so these arrays are not zeroed: only the first `batch_count` entries are
        /// written, and then read. (Arrays of `std::string_view` would be zeroed by their constructors, so the
        /// views of the paths are made from `offsets` when they are needed.)
        std::array<size_t, max_read_prefetch_batch_size + 1> offsets; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `batch_count` + 1 entries are read. Start of each path in `buffer`, and the end of the last one
        std::array<size_t, max_read_prefetch_batch_size> hashes; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `batch_count` entries are read
        std::array<const Node *, max_read_prefetch_batch_size> nodes; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `batch_count` entries are read

        const std::string_view separator = prefix == "/" ? "" : "/";
        const size_t suffix_offset = prefix.size() + separator.size();

        /// The paths of a batch are built one after another in one buffer. The buffer is reused by every batch,
        /// so only the first batch can grow it. The sizes of the other suffixes are not known before they are
        /// appended, so the first suffix gives the estimate (it is a hint: appending grows the buffer as needed).
        std::string buffer;
        buffer.reserve((suffix_offset + std::string_view{*it}.size()) * batch_size);

        while (it != end)
        {
            buffer.clear();
            size_t batch_count = 0;
            for (; it != end && batch_count < batch_size; ++it, ++batch_count)
            {
                offsets[batch_count] = buffer.size();
                buffer.append(prefix);
                buffer.append(separator);
                buffer.append(std::string_view{*it});
            }
            offsets[batch_count] = buffer.size();

            /// `buffer` must not change from here until the end of the batch: the paths point into it.
            const std::string_view buffer_view{buffer};
            const auto path_of = [&](size_t i) { return buffer_view.substr(offsets[i], offsets[i + 1] - offsets[i]); };

            for (size_t i = 0; i < batch_count; ++i)
            {
                hashes[i] = container.hash(path_of(i));
                container.prefetchCell(hashes[i]);
            }

            for (size_t i = 0; i < batch_count; ++i)
            {
                auto node_it = container.find(path_of(i), hashes[i]);
                if (node_it == container.end())
                    throwNodeDoesNotExist(path_of(i));
                nodes[i] = &node_it->value;
                prefetchAddress(nodes[i]);
                /// The node spans more than one cache line: `stats` is at the start, and the `data` pointer follows it.
                prefetchAddress(&nodes[i]->data);
            }

            if (prefetch_data)
            {
                for (size_t i = 0; i < batch_count; ++i)
                {
                    if (nodes[i]->stats.data_size > 0)
                        prefetchAddress(nodes[i]->data.get());
                }
            }

            for (size_t i = 0; i < batch_count; ++i)
            {
                const std::string_view path = path_of(i);
                if (!callback(path.substr(suffix_offset), path, nodes[i]))
                    return false;
            }
        }

        return true;
    }

    /// Traverses subtree in pre-order (parent before children). Stops early and returns false
    /// if callback returns false or if more than `limit` nodes are found.
    /// Returns true if the whole subtree was visited (reported to check_node).
    /// If the root node doesn't exist, returns true.
    bool visitUncommittedRecursive(std::string_view root_path, size_t limit, std::function<bool(std::string_view /*path*/, UncommittedNodeRef &&)> check_node);

    void prepareUpdateNodeStat(
        std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
        KeeperStagingTransaction & staging);
    void prepareUpdateNodeDataAndStat(
        std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
        std::string_view new_data, KeeperStagingTransaction & staging);
    void prepareCreateNodeWithoutUpdatingParent(
        std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & stats,
        std::string_view data, KeeperStagingTransaction & staging);
    void prepareRemoveNodeWithoutUpdatingParent(
        std::string_view path, UncommittedNodeRef && node, KeeperStagingTransaction & staging);

    /// ========== Implementations ==========

    struct NodeHolder
    {
        const Node * node = nullptr;

        [[nodiscard]] const Node * get() const { return node; }
    };

    using Container = SnapshotableHashTable<KeeperMemNode>;

    struct UncommittedNode
    {
        std::shared_ptr<Node> node{nullptr};
        /// Tracks which zxids have been applied to this uncommitted node.
        /// Typically 1-3 entries; vector is faster than unordered_set at this size.
        /// May contain duplicates when a Multi operation applies multiple deltas
        /// with the same zxid to the same node — this is harmless because erasure
        /// uses std::erase (removes all matches) and only emptiness is checked.
        /// 0 means the node was read by the currently prepared transaction but not necessarily mutated.
        std::vector<uint64_t> applied_zxids{};
    };

    /// zxid_to_nodes stores iterators of nodes map
    /// so we should be careful when removing nodes from it
    /// Note: we rely on unordered_map iterators staying valid even after rehash. The standard
    ///       doesn't guarantee it, but apparently the libc++ we're using has this property.
    using UncommittedNodesMap = std::unordered_map<
        std::string,
        UncommittedNode,
        StringHashForHeterogeneousLookup,
        StringHashForHeterogeneousLookup::transparent_key_equal>;

    using UncommittedNodesIterator = UncommittedNodesMap::iterator;
    struct UncommittedNodesIteratorHash
    {
        auto operator()(UncommittedNodesIterator it) const
        {
            return std::hash<std::string_view>{}(it->first);
        }
    };

    struct UncommittedNodeRef
    {
        std::optional<UncommittedNodesIterator> it{};

        [[nodiscard]] const Node * get() const { return it ? (*it)->second.node.get() : nullptr; }

        /// Mutable access to the node. Should only be used from `prepare*` functions, together
        /// with producing deltas matching the changes made to the Node.
        [[nodiscard]] Node * getMut() const
        {
            chassert(it.has_value());
            chassert((*it)->second.node != nullptr);
            return (*it)->second.node.get();
        }
    };

    UncommittedNodesMap uncommitted_nodes;

    /// Uncommitted nodes grouped by parent path. Lets RemoveRecursive find the uncommitted
    /// children of a node without scanning all uncommitted nodes. Kept in sync with
    /// `uncommitted_nodes` by addUncommittedNode() and eraseUncommittedNode(), which are the
    /// only functions that insert into or erase from `uncommitted_nodes`.
    using UncommittedChildrenByParent = std::unordered_map<
        std::string,
        std::unordered_set<UncommittedNodesIterator, UncommittedNodesIteratorHash>,
        StringHashForHeterogeneousLookup,
        StringHashForHeterogeneousLookup::transparent_key_equal>;
    UncommittedChildrenByParent uncommitted_children_by_parent;

    std::pair<UncommittedNodesIterator, bool> addUncommittedNode(std::string path, UncommittedNode node);
    void eraseUncommittedNode(UncommittedNodesIterator it);

    /// Mapping of uncommitted transaction to all it's modified nodes for a faster cleanup.
    /// zxid_to_nodes[0] contains nodes that were duplicated from committed container to
    /// UncommittedState::nodes, but weren't necessarily updated.
    using ZxidToNodes = std::map<int64_t, std::unordered_set<UncommittedNodesIterator, UncommittedNodesIteratorHash>>;
    mutable ZxidToNodes uncommitted_zxid_to_nodes;

    /// Main hashtable with nodes. Contain all information about data.
    /// Most other structures can be restored from container.
    Container container;

    /// Must be called before mutating any node in other prepare* functions.
    void prepareWriteCommon(std::string_view path, UncommittedNodeRef & node, KeeperStagingTransaction & staging);

    // Create node in the storage
    // Returns false if it failed to create the node, true otherwise
    // We don't care about the exact failure because we should've caught it during preprocessing
    bool
    createNode(
        const std::string & path,
        String data,
        const KeeperNodeStats & stat,
        uint64_t * digest) TSA_NO_THREAD_SAFETY_ANALYSIS;

    // Remove node in the storage
    // Returns false if it failed to remove the node, true otherwise
    // We don't care about the exact failure because we should've caught it during preprocessing
    bool removeNode(const std::string & path, int32_t version, uint64_t * digest)TSA_NO_THREAD_SAFETY_ANALYSIS;

private:
    class NodesReadView;

    /// Retire a view. When it is the last outstanding view, drains the accumulated stale nodes.
    void retireReadView(std::unique_ptr<Container::ReadView> view) noexcept;
};

}
