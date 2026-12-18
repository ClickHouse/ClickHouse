#pragma once

#include <Coordination/KeeperNodesStorage.h>
#include <Coordination/CompactChildrenSet.h>
#include <Coordination/SnapshotableHashTable.h>
#include <Common/StringHashForHeterogeneousLookup.h>

#include <map>
#include <optional>
#include <unordered_map>
#include <unordered_set>

#include <absl/container/flat_hash_set.h>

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

    /// Looks up, under one shared lock, each of `prefetch_paths` that is not in `uncommitted_nodes`: a found node is
    /// cached there (zxid 0), a missing path goes to `prefetched_absent`. clearPrefetched() must run after every request.
    void prefetchCommittedNodes();

    void clearPrefetched() noexcept
    {
        prefetch_paths.clear();
        prefetched_absent.clear();
    }

    /// Input of prefetchCommittedNodes(): views into the request being preprocessed; may hold duplicates.
    std::vector<std::string_view> prefetch_paths;

    std::vector<std::string> listCommittedChildrenNames(std::string_view path, const Node * node) const;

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

    /// Paths that prefetchCommittedNodes() did not find. The views point into the current request; clearPrefetched() clears them.
    /// No commit can add these paths while the request runs: a commit only changes paths that are in `uncommitted_nodes`.
    absl::flat_hash_set<std::string_view> prefetched_absent;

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

    /// Locking of `container`, the committed nodes.
    ///
    /// storage_mutex (owned by KeeperStorage) is held exclusively by a commit for a whole request and shared by reads.
    /// index_mutex guards only the structure of `container`: its hash index (insert, erase, rehash, the repoint of a key
    /// to a copy while a read view is outstanding) and the list elements that get freed. Every mutation of `container`
    /// holds it exclusively, for that mutation only, while also holding storage_mutex exclusively (lock order:
    /// storage_mutex, then index_mutex).
    ///
    /// Preprocessing looks up committed nodes under index_mutex shared instead of storage_mutex, so it does not wait
    /// for the rest of a running commit. Only the hash probe runs under the lock; the node is read after it is
    /// released. That is safe: preprocessing looks up a committed node only for a path that is not in
    /// `uncommitted_nodes`, and every request whose commit has not finished was preprocessed earlier and keeps each
    /// path it writes in `uncommitted_nodes` until cleanupUncommittedState() (on the preprocessing thread, for
    /// committed zxids only). So no running commit writes that node: its list element is neither changed nor freed
    /// (only elements of written keys are), and std::list elements do not move when the index rehashes.
    ///
    /// The RemoveRecursive BFS (visitUncommittedRecursive) still holds storage_mutex: it reads the children of nodes
    /// that a running commit may change. Reads hold storage_mutex and need no index_mutex.
    mutable SharedMutex index_mutex;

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

    /// The committed node at `path`, or nullptr, for preprocessing: only the hash probe runs under a shared hold of
    /// `index_mutex`. The node may be read after the call, on the preprocessing thread, for a path that is not in
    /// `uncommitted_nodes`: see `index_mutex`.
    const Node * findCommittedNodeForPreprocessing(std::string_view path);

    /// Retire a view. When it is the last outstanding view, drains the accumulated stale nodes.
    void retireReadView(std::unique_ptr<Container::ReadView> view) noexcept;
};

}
