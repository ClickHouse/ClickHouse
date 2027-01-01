#pragma once

#include <Coordination/KeeperNodesStorage.h>
#include <Coordination/CompactChildrenSet.h>
#include <Coordination/SnapshotableHashTable.h>
#include <Common/AbslFlatHashMap.h>
#include <Common/StringHashForHeterogeneousLookup.h>

#include <absl/container/inlined_vector.h>

#include <deque>
#include <optional>
#include <unordered_map>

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

    /// The node as uncommitted state has it, or null. Unlike getUncommittedNode() it does not copy a committed node into
    /// `uncommitted_nodes`. The pointer is valid until the current request writes the node or its preprocessing ends.
    const Node * peekUncommittedNode(std::string_view path);

    /// Looks up, under one shared lock, each of `prefetch_paths` that is not in `uncommitted_nodes`: a found node is
    /// copied there if the request can write it; other paths go to `prefetched`. clearPrefetched() must run after every request.
    void prefetchCommittedNodes();

    void clearPrefetched() noexcept
    {
        prefetch_paths.clear();
        prefetched.clear();
    }

    struct PrefetchPath
    {
        std::string_view path;
        /// The request only reads the node (Check), so it needs no copy.
        bool read_only = false;
    };

    /// Input of prefetchCommittedNodes(): views into the request being preprocessed; may hold duplicates.
    std::vector<PrefetchPath> prefetch_paths;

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
    /// Updates the parent's stats and creates the node.
    void prepareCreateNode(
        std::string_view parent_path, UncommittedNodeRef && parent_node, const KeeperNodeStats & new_parent_stats,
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

    struct UncommittedNode;
    /// An element of `uncommitted_nodes`. Elements do not move, also when the map rehashes.
    using UncommittedNodesEntry = std::pair<const std::string, UncommittedNode>;

    struct UncommittedNode
    {
        std::shared_ptr<Node> node{nullptr};
        /// The transactions that wrote this node, in increasing order without duplicates. Typically 1-2 entries.
        /// Empty if the node was only read by the currently prepared transaction.
        absl::InlinedVector<int64_t, 2> applied_zxids{};

        /// Children that uncommitted transactions created, as an intrusive list: `first_created_child` of the parent, then
        /// `next_sibling`. RemoveRecursive finds in it the children that the committed parent does not list yet.
        /// A create also writes the parent, so the parent's entry outlives every create that is not committed. An entry
        /// leaves the list when it or its parent's entry is erased. If the node still exists then, the committed parent
        /// lists it.
        UncommittedNodesEntry * parent = nullptr; /// Null if not in the list of the parent.
        UncommittedNodesEntry * first_created_child = nullptr;
        UncommittedNodesEntry * prev_sibling = nullptr;
        UncommittedNodesEntry * next_sibling = nullptr;
    };

    /// `uncommitted_writes` and `uncommitted_read_nodes` store iterators of this map
    /// so we should be careful when removing nodes from it
    /// Note: we rely on unordered_map iterators staying valid even after rehash. The standard
    ///       doesn't guarantee it, but apparently the libc++ we're using has this property.
    using UncommittedNodesMap = std::unordered_map<
        std::string,
        UncommittedNode,
        StringHashForHeterogeneousLookup,
        StringHashForHeterogeneousLookup::transparent_key_equal>;

    using UncommittedNodesIterator = UncommittedNodesMap::iterator;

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

    /// The committed node of each path that prefetchCommittedNodes() did not copy: null if there is none, else a node that
    /// the request only reads. The views point into the current request; clearPrefetched() clears them.
    /// No commit can change these paths while the request runs: a commit only changes paths that are in `uncommitted_nodes`.
    AbslFlatHashMap<std::string_view, const Node *> prefetched;

    /// Adds `child` to the list of children created under `parent`, if it is not there yet.
    static void linkCreatedChild(UncommittedNodesEntry & parent, UncommittedNodesEntry & child);
    /// The only function that erases from `uncommitted_nodes`: takes the entry out of the lists it is in.
    void eraseUncommittedNode(UncommittedNodesIterator it);

    /// The nodes written by each uncommitted transaction, one entry per transaction and node, for a faster cleanup.
    /// Sorted by zxid: transactions are prepared in increasing order, cleaned up from the front once they are committed,
    /// and rolled back from the back.
    struct UncommittedWrite
    {
        int64_t zxid = 0;
        UncommittedNodesIterator it;
    };
    std::deque<UncommittedWrite> uncommitted_writes;

    /// Nodes that a lookup copied from `container` to `uncommitted_nodes`, not necessarily written since. The next
    /// cleanup or rollback erases those that no transaction wrote.
    std::vector<UncommittedNodesIterator> uncommitted_read_nodes;

    void eraseUnwrittenReadNodes();
    /// Removes `write.zxid` from the node's `applied_zxids` and erases the node if it was the last one.
    void eraseUncommittedWrite(UncommittedWrite write);

    /// Main hashtable with nodes. Contain all information about data.
    /// Most other structures can be restored from container.
    Container container;

    /// Guards the structure of `container` (hash index, freed list elements); every mutation of `container` holds it
    /// exclusively, under storage_mutex. Preprocessing probes under it shared and reads the node after release: a path
    /// not in `uncommitted_nodes` is written by no unfinished commit, and list elements do not move on rehash.
    mutable SharedMutex index_mutex;

    /// Must be called before mutating any node in other prepare* functions.
    void prepareWriteCommon(std::string_view path, UncommittedNodeRef & node, KeeperStagingTransaction & staging);

    // Create node in the storage
    // Returns false if it failed to create the node, true otherwise
    // We don't care about the exact failure because we should've caught it during preprocessing
    bool
    createNode(
        const std::string & path,
        const String & data,
        const KeeperNodeStats & stat,
        uint64_t * digest) TSA_NO_THREAD_SAFETY_ANALYSIS;

    // Remove node in the storage
    // Returns false if it failed to remove the node, true otherwise
    // We don't care about the exact failure because we should've caught it during preprocessing
    bool removeNode(const std::string & path, int32_t version, uint64_t * digest)TSA_NO_THREAD_SAFETY_ANALYSIS;

private:
    class NodesReadView;

    /// Probes `container` under `index_mutex` shared. The returned node may be read after the call only for a path
    /// that is not in `uncommitted_nodes`: see `index_mutex`.
    /// Uses the result of prefetchCommittedNodes() if it has the path.
    const Node * findCommittedNodeForPreprocessing(std::string_view path);

    /// Retire a view. When it is the last outstanding view, drains the accumulated stale nodes.
    void retireReadView(std::unique_ptr<Container::ReadView> view) noexcept;
};

}
