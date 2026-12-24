#include <Coordination/KeeperLSMTNodesStorage.h>

#include <Coordination/Storage/NodeStream.h>
#include <Coordination/KeeperSnapshotManager.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <fmt/ranges.h>

#include <shared_mutex>

using namespace Coordination::Storage;

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

KeeperLSMTNodesStorage::KeeperLSMTNodesStorage(KeeperContextPtr keeper_context_, SharedMutex * storage_mutex_)
    : KeeperNodesStorage(keeper_context_, storage_mutex_), state(keeper_context_, storage_mutex_)
{
    state.startup();
}

void KeeperLSMTNodesStorage::shutdown()
{
    state.shutdown();
}

KeeperLSMTNodesStorage::NodeHolder KeeperLSMTNodesStorage::getCommittedNode(std::string_view path) const
{
    /// TODO: Change all paths in KeeperNodesStorage interface from string_view to
    /// NodePath/NodePathWithHash, ideally precalculating hashes during request parsing or batching.
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    NodeHolder node;
    node.ref = state.getCommittedNode(node_path);
    if (node.ref)
        node.ref.readWithKnownPath(node.node, node_path);
    return node;
}

KeeperLSMTNodesStorage::UncommittedNodeRef KeeperLSMTNodesStorage::getUncommittedNode(std::string_view path)
{
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    UncommittedNodeRef node;
    node.ref = state.getUncommittedNode(node_path);
    if (node.ref)
    {
        node.ref.readWithKnownPath(node.node, node_path);
        node.node.getOrCalculateDigest(); // precalculate digest for prepare*'s convenience
    }
    else
    {
        node.node.path = node_path.path;
        node.node.path_hash = node_path.hash;
    }
    return node;
}

bool KeeperLSMTNodesStorage::getCommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data)
{
    NodeRef ref = state.getCommittedNode(NodePath(path).withCalculatedHash());
    if (!ref)
        return false;
    if (!out_stats && !out_data)
        return true;

    FullNode node;
    ref.readWithoutPath(node);
    if (out_stats)
        *out_stats = node.stats;
    if (out_data)
        *out_data = std::string{node.getData()};
    return true;
}

bool KeeperLSMTNodesStorage::getUncommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data)
{
    NodeRef ref = state.getUncommittedNode(NodePath(path).withCalculatedHash());
    if (!ref)
        return false;
    if (!out_stats && !out_data)
        return true;

    FullNode node;
    ref.readWithoutPath(node);
    if (out_stats)
        *out_stats = node.stats;
    if (out_data)
        *out_data = std::string{node.getData()};
    return true;
}

std::vector<std::string> KeeperLSMTNodesStorage::listCommittedChildrenNames(std::string_view path) const
{
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    Coordination::Storage::ChildrenSet2 set;
    Arena arena;
    state.listCommittedChildrenNames(node_path, set, arena);

    std::vector<std::string> res;
    for (const auto & entry : set.set)
    {
        if (entry.action != NodeAction::Remove)
            res.emplace_back(entry.str());
    }
    return res;
}

void KeeperLSMTNodesStorage::listCommittedDirectChildrenPaginated(
    std::string_view path,
    std::string_view start_after,
    uint32_t max_results,
    std::vector<std::string> & out,
    bool & truncated) const
{
    state.listDirectChildrenPage(NodePath(path).withCalculatedHash(), start_after, max_results, out, truncated);
}

void KeeperLSMTNodesStorage::visitCommittedDirectChildrenAfter(
    std::string_view path,
    std::string_view start_after,
    absl::FunctionRef<bool(std::string_view name)> on_name) const
{
    state.visitDirectChildrenAfter(NodePath(path).withCalculatedHash(), start_after, on_name);
}

bool KeeperLSMTNodesStorage::addCommittedNodeIfNotExists(std::string_view path, const KeeperNodeStats & stats, std::string_view data, bool update_parent_num_children, uint64_t * out_digest)
{
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    if (state.getCommittedNode(node_path))
        return false;

    FullNode node;
    node.action = NodeAction::Create;
    node.stats = stats;
    node.setData(data);
    node.path = node_path.path;
    node.path_hash = node_path.hash;

    if (out_digest)
        addToDigest(*out_digest, node.getOrCalculateDigest());

    state.appendCommittedNode(node);

    if (update_parent_num_children && node_path.path.depth > 0)
    {
        NodePathWithHash parent_path = node_path.path.parentPath().withCalculatedHash();
        NodeRef parent_ref = state.getCommittedNode(parent_path);
        chassert(parent_ref);
        FullNode parent_node;
        parent_ref.readWithKnownPath(parent_node, parent_path);
        if (out_digest)
            removeFromDigest(*out_digest, parent_node.getOrCalculateDigest());
        parent_node.action = NodeAction::Update;
        parent_node.stats.increaseNumChildren();
        parent_node.digest = 0;
        if (out_digest)
            addToDigest(*out_digest, parent_node.getOrCalculateDigest());
        state.appendCommittedNode(parent_node);
    }
    return true;
}

void KeeperLSMTNodesStorage::updateCommittedNode(std::string_view path, std::optional<const KeeperNodeStats *> new_stats, std::optional<std::string_view> new_data, uint64_t * out_digest)
{
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    NodeRef ref = state.getCommittedNode(node_path);
    chassert(ref);
    FullNode node;
    ref.readWithKnownPath(node, node_path);
    if (out_digest)
        removeFromDigest(*out_digest, node.getOrCalculateDigest());
    node.action = NodeAction::Update;
    if (new_stats)
        node.stats = **new_stats;
    if (new_data)
        node.setData(*new_data);
    node.digest = 0;
    if (out_digest)
        addToDigest(*out_digest, node.getOrCalculateDigest());
    state.appendCommittedNode(node);
}

void KeeperLSMTNodesStorage::removeCommittedNode(std::string_view path)
{
    NodePathWithHash node_path = NodePath(path).withCalculatedHash();
    chassert(state.getCommittedNode(node_path));

    FullNode node;
    node.path = node_path.path;
    node.path_hash = node_path.hash;
    node.action = NodeAction::Remove;
    state.appendCommittedNode(node);
}

void KeeperLSMTNodesStorage::loadNodesFromSnapshot(KeeperSnapshotReader & reader, KeeperStorage * storage, uint64_t * out_digest)
{
    std::unique_lock lock(*storage_mutex);

    state.reserveNodeCache(reader.node_count);

    /// TODO: Autodetect long sorted runs, turn them directly into SortedRun-s.
    auto streams = reader.createStreams(1);
    chassert(streams.size() == 1);
    size_t path_size = 0;
    std::string path_buf;
    std::string data_buf;
    for (size_t iteration = 0;; ++iteration)
    {
        if (!streams[0]->readNodePathSize(path_size))
            break;

        if (iteration % 100 == 0)
        {
            /// Give background threads a chance to look at the state and plan flushes/merges.
            lock.unlock();
            state.throttleWrite();
            lock.lock();
        }

        path_buf.resize(path_size);
        size_t data_size = 0;
        streams[0]->readNodePathAndDataSize(path_buf.data(), path_size, data_size);
        FullNode node;
        node.action = NodeAction::Create;
        node.path = NodePath(path_buf);
        data_buf.resize(data_size);
        streams[0]->readNodeDataAndStats(node.path.str(), data_buf.data(), data_size, node.stats);
        node.setData(data_buf);

        if (storage)
            storage->nodeLoadedFromSnapshot(node.path.str(), node.stats);

        if (out_digest)
            addToDigest(*out_digest, node.getOrCalculateDigest());

        state.appendCommittedNode(node);
    }

    reader.finishStreams(std::move(streams));

    /// Validate the loaded tree the same way `KeeperMemNodesStorage::loadNodesFromSnapshot` does.
    /// A root-less snapshot must never be accepted: `KeeperStorage::loadFromSnapshot` would call
    /// `initializeSystemNodes` afterwards and silently recreate `"/"`, so Keeper would start with a
    /// damaged (possibly empty) database instead of failing with an actionable error.
    if (!state.getCommittedNode(NodePath("/").withCalculatedHash()))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Snapshot is missing the root node '/'. Refusing to load it: Keeper would start with a damaged database. "
            "Restore Keeper from a valid snapshot or from the changelog");

    /// Orphaned nodes (nodes whose parent is absent from the snapshot) mean the snapshot lost part
    /// of the tree. Automatic cleanup (`keeper_server.remove_orphaned_nodes_on_startup`) is
    /// implemented only by the in-memory nodes storage (the combination with `use_lsmt_storage` is
    /// rejected in `KeeperContext::initialize`), so here any orphan is a hard error.
    size_t orphaned_nodes = 0;
    std::vector<std::string> orphan_examples;
    SnapshotWriterNodeStream node_stream(state);
    while (true)
    {
        node_stream.next();
        if (node_stream.at_end)
            break;

        const std::string_view path = node_stream.node.path.str();
        if (path == "/")
            continue;

        if (!state.getCommittedNode(NodePath(Coordination::parentNodePath(path)).withCalculatedHash()))
        {
            ++orphaned_nodes;
            if (orphan_examples.size() < 10)
                orphan_examples.emplace_back(path);
        }
    }

    if (orphaned_nodes != 0)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Found {} orphaned nodes (nodes whose parent is absent) in snapshot, e.g. [{}]. Automatic removal "
            "('keeper_server.remove_orphaned_nodes_on_startup') is only supported by the in-memory nodes storage. "
            "To recover, set 'keeper_server.coordination_settings.use_lsmt_storage' to false, "
            "'keeper_server.remove_orphaned_nodes_on_startup' to true and 'keeper_server.digest_enabled' to false, then restart; "
            "'use_lsmt_storage' can be re-enabled after a successful startup",
            orphaned_nodes,
            fmt::join(orphan_examples, ", "));
}

struct KeeperLSMTNodesStorage::NodesReadView final : public KeeperNodesReadView
{
    SnapshotWriterNodeStream stream;

    explicit NodesReadView(const StorageState & state_) : stream(state_) {}
    ~NodesReadView() override = default;

    [[nodiscard]] size_t getNodeCount() const override { return stream.getNodeCount(); }

    bool next(std::string_view & out_path, std::string_view & out_data, KeeperNodeStats & out_stats) override
    {
        /// The caller is allowed to call next() again after it returned false (e.g.
        /// `system.keeper_storage` calls it once per block, retrying after the block that
        /// consumed the last node).
        if (stream.at_end)
            return false;
        stream.next();
        if (stream.at_end)
            return false;
        out_path = stream.node.path.str();
        out_data = stream.node.getData();
        out_stats = stream.node.stats;
        return true;
    }
};

std::unique_ptr<KeeperNodesReadView> KeeperLSMTNodesStorage::issueReadView()
{
    std::shared_lock lock(*storage_mutex);
    return std::make_unique<NodesReadView>(state);
}

void KeeperLSMTNodesStorage::getNodeStorageStats(KeeperStorageStats & out)
{
    state.getNodeCountAndDataSize(out.nodes_count, out.approximate_data_size);
}

void KeeperLSMTNodesStorage::fillAsynchronousMetrics(AsynchronousMetricValues & new_values)
{
    std::shared_lock lock(*storage_mutex);
    state.fillAsynchronousMetrics(new_values);
}

void KeeperLSMTNodesStorage::commitDelta(Delta & delta, uint64_t * digest)
{
    auto & op = std::get<LSMTDelta>(delta.operation);
    op.new_node.path.ptr = delta.path.data();
    if (digest)
    {
        addToDigest(*digest, op.new_node.getOrCalculateDigest());
        removeFromDigest(*digest, op.old_digest);
    }
    state.appendCommittedNode(op.new_node);
}

void KeeperLSMTNodesStorage::cleanupUncommittedState(int64_t commit_zxid)
{
    state.cleanupUncommittedState(commit_zxid);
}

void KeeperLSMTNodesStorage::rollbackUncommittedDelta(const Delta & delta)
{
    const auto & op = std::get<LSMTDelta>(delta.operation);

    /// Instead of un-appending the entry, append another entry that has the opposite effect.
    /// (Alternatively we could add support for truncating a memtable, but that seems more complex and error-prone.)

    FullNode node;
    std::string path_buf;
    if (op.new_node.action == NodeAction::Create)
    {
        node.path = op.new_node.path;
        node.path.ptr = delta.path.data();
    }
    else
    {
        op.old_node_ref.read(node, path_buf);
    }

    switch (op.new_node.action)
    {
        case NodeAction::Create: node.action = NodeAction::Remove; break;
        case NodeAction::Update: node.action = NodeAction::Update; break;
        case NodeAction::Remove: node.action = NodeAction::Create; break;
    }

    chassert(node.getOrCalculateDigest() == op.old_digest);

    state.appendUncommittedNode(node, delta.zxid);
}

bool KeeperLSMTNodesStorage::visitUncommittedRecursive(std::string_view root_path, size_t limit, std::function<bool(std::string_view /*path*/, UncommittedNodeRef &&)> check_node)
{
    DB::Arena arena; // for paths
    std::deque<NodePathWithHash> queue;
    size_t nodes_visited = 0;

    {
        UncommittedNodeRef root_node = getUncommittedNode(root_path);
        if (!root_node.get())
            return true;

        NodePathWithHash root_node_path = root_node.node.getPathWithHash();
        /// The root node counts toward `limit`, same as in `KeeperMemNodesStorage` and `TestKeeper`.
        ++nodes_visited;
        if (nodes_visited > limit || !check_node(root_path, std::move(root_node)))
            return false;
        queue.push_back(root_node_path);
    }

    while (!queue.empty())
    {
        NodePathWithHash node_path = queue.front();
        queue.pop_front();

        Coordination::Storage::ChildrenSet2 set;
        state.listUncommittedChildrenNames(node_path, set, arena);

        for (const auto & entry : set.set)
        {
            if (entry.action == NodeAction::Remove)
                continue;

            NodePathWithHash child_path = node_path.path.childPath(entry.str(), arena).withCalculatedHash();
            UncommittedNodeRef child;
            child.ref = state.getUncommittedNode(child_path);
            child.ref.readWithKnownPath(child.node, child_path);

            ++nodes_visited;
            if (nodes_visited > limit || !check_node(child.node.path.str(), std::move(child)))
            {
                return false;
            }
            queue.push_back(child_path);
        }
    }

    return true;
}

void KeeperLSMTNodesStorage::prepareImpl(std::string_view path, UncommittedNodeRef && node, KeeperStagingTransaction & staging, ACLId old_acl_id, int64_t ephemeral_owner, bool has_ttl, bool is_container)
{
    /// Container nodes have `getEphemeralOwner() == CONTAINER_EPHEMERAL_OWNER`, but they don't
    /// belong to any session and must not be registered in the ephemerals maps - otherwise they
    /// get lost on restart (nothing re-registers the fake session) and break session cleanup.
    if (ephemeral_owner == KeeperNodeStats::CONTAINER_EPHEMERAL_OWNER)
        ephemeral_owner = 0;

    chassert((!node.ref) == (node.node.action == NodeAction::Create));
    chassert((!node.ref) == (node.node.digest == 0));
    /// Digest must've been calculated by getUncommittedNode, then left unchanged by our caller.
    uint64_t old_digest = node.node.digest;
    node.node.path.ptr = path.data();
    node.node.digest = 0;
    addToDigest(staging.digest.value, node.node.getOrCalculateDigest());
    removeFromDigest(staging.digest.value, old_digest);
    NodeRef new_ref = state.appendUncommittedNode(node.node, staging.zxid);
    staging.deltas.emplace_back(std::string{path}, staging.zxid, LSMTDelta {new_ref, node.node, node.ref, old_digest, old_acl_id, ephemeral_owner, has_ttl, is_container});
}

void KeeperLSMTNodesStorage::prepareUpdateNodeStat(
    std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
    KeeperStagingTransaction & staging)
{
    ACLId old_acl_id = node.node.stats.acl_id;
    node.node.action = NodeAction::Update;
    chassert(node.node.stats.getEphemeralOwner() == new_stats.getEphemeralOwner());
    node.node.stats = new_stats;
    prepareImpl(path, std::move(node), staging, old_acl_id, new_stats.getEphemeralOwner(), new_stats.isTTL(), new_stats.isContainer());
}

void KeeperLSMTNodesStorage::prepareUpdateNodeDataAndStat(
    std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
    std::string_view new_data, KeeperStagingTransaction & staging)
{
    ACLId old_acl_id = node.node.stats.acl_id;
    node.node.action = NodeAction::Update;
    chassert(node.node.stats.getEphemeralOwner() == new_stats.getEphemeralOwner());
    node.node.stats = new_stats;
    node.node.setData(new_data);
    prepareImpl(path, std::move(node), staging, old_acl_id, new_stats.getEphemeralOwner(), new_stats.isTTL(), new_stats.isContainer());
}

void KeeperLSMTNodesStorage::prepareCreateNodeWithoutUpdatingParent(
    std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & stats,
    std::string_view data, KeeperStagingTransaction & staging)
{
    ACLId old_acl_id = node.node.stats.acl_id;
    node.node.action = NodeAction::Create;
    node.node.stats = stats;
    node.node.setData(data);
    prepareImpl(path, std::move(node), staging, old_acl_id, stats.getEphemeralOwner(), stats.isTTL(), stats.isContainer());
}

void KeeperLSMTNodesStorage::prepareRemoveNodeWithoutUpdatingParent(
    std::string_view path, UncommittedNodeRef && node, KeeperStagingTransaction & staging)
{
    ACLId old_acl_id = node.node.stats.acl_id;
    int64_t ephemeral_owner = node.node.stats.getEphemeralOwner();
    bool has_ttl = node.node.stats.isTTL();
    bool is_container = node.node.stats.isContainer();
    node.node.action = NodeAction::Remove;
    node.node.stats = {};
    prepareImpl(path, std::move(node), staging, old_acl_id, ephemeral_owner, has_ttl, is_container);
}

}
