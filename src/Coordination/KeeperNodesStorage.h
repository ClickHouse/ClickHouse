#pragma once

#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperDelta.h>
#include <Common/SharedMutex.h>

#include <base/defines.h>

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB
{

/// The digest of the storage is a rolling sum of the digests of its nodes. Nodes are added and
/// removed in an arbitrary order, so the sum is taken modulo 2^64 and wraps around on purpose.
inline void NO_SANITIZE_UNSIGNED_OVERFLOW addToDigest(uint64_t & digest, uint64_t node_digest)
{
    digest += node_digest;
}

inline void NO_SANITIZE_UNSIGNED_OVERFLOW removeFromDigest(uint64_t & digest, uint64_t node_digest)
{
    digest -= node_digest;
}

class KeeperStorage;
struct KeeperSnapshotReader;

struct AsynchronousMetricValue;
using AsynchronousMetricValues = std::unordered_map<std::string, AsynchronousMetricValue>;

/// Iterator over nodes in KeeperStorage, frozen at the moment in time when the view was issued.
/// Issuing locks storage_mutex but is relatively fast, then the long-running iteration can
/// proceed after the mutex is unlocked. Keeps the storage alive. The destructor releases the
/// view.
struct KeeperNodesReadView
{
    std::shared_ptr<KeeperStorage> storage_holder;

    [[nodiscard]] virtual size_t getNodeCount() const = 0;
    virtual bool next(std::string_view & out_path, std::string_view & out_data, KeeperNodeStats & out_stats) = 0;

    virtual ~KeeperNodesReadView() = default;
};

struct KeeperStorageStats
{
    uint64_t nodes_count = 0;
    uint64_t approximate_data_size = 0;

    uint64_t total_watches_count = 0;
    uint64_t watched_paths_count = 0;
    uint64_t sessions_with_watches_count = 0;
    uint64_t session_with_ephemeral_nodes_count = 0;
    uint64_t total_emphemeral_nodes_count = 0;
    int64_t last_committed_zxid = 0;
};

[[noreturn]] void onStorageInconsistency(std::string_view message);

/// Interface for a thing storing the bulk of keeper server's data: nodes.
/// The dispatch between two implementations uses virtual for some things and template for others.
/// (TODO: Try getting rid of templates by making NodeHolder and UncommittedNodeRef virtual and
///        passing them by unique_ptr. See if that's noticeably slower.)
///
/// There are two implementations:
///  * Legacy in-memory KeeperMemNodesStorage. Kept for now because it's relatively simple and known to work well.
///  * (TODO: The following doesn't exist yet, and the performance claims are not verified.)
///    LSM tree KeeperLSMTStorage. It may write data to files/S3 or may be used in memory-only mode.
///    It's slightly faster than the legacy storage (when all data fits in memory).
///    Its memory usage is lower than the legacy storage, even in memory-only mode.
/// (Supporting two implementations makes the code pretty awkward and big. Hopefully we'll
///  eventually delete one of them, along with this interface and all the inheritance+template
///  nonsense in KeeperStorage[Impl].)
struct KeeperNodesStorage
{
    using Delta = KeeperDelta;

    KeeperContextPtr keeper_context;

    /// Callers of all methods that operate on committed state must hold storage_mutex (in exclusive
    /// mode for writes, shared or exclusive for reads), even if called from only one thread.
    /// Because KeeperLSMTNodesStorage uses this same mutex for synchronizing with background threads.
    SharedMutex * storage_mutex = nullptr;

    KeeperNodesStorage(KeeperContextPtr keeper_context_, SharedMutex * storage_mutex_) : keeper_context(std::move(keeper_context_)), storage_mutex(storage_mutex_) {}

    virtual ~KeeperNodesStorage() = default;

    virtual void shutdown() {}

    /// Assigns just the fields relevant to node storage. Other fields are set by KeeperStorage.
    /// Caller must hold storage_mutex (shared_lock is sufficient).
    virtual void getNodeStorageStats(KeeperStorageStats & out) = 0;

    /// Populate implementation-specific asynchronous metrics. Locks storage_mutex itself.
    virtual void fillAsynchronousMetrics(AsynchronousMetricValues & /*new_values*/) {}

    /// (A little slower than getCommittedNode/getUncommittedNode, so most request processing should
    ///  be a template and use getCommittedNode instead.)
    /// (No default arguments: clang-tidy's google-default-arguments prohibits them on virtual methods.)
    virtual bool getCommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data) = 0;
    virtual bool getUncommittedNodeSimple(std::string_view path, KeeperNodeStats * out_stats, std::string * out_data) = 0;

    /// List children names without data.
    /// (Implementation should not rely on getNumChildren() stat because it may be inaccurate for system nodes.)
    [[nodiscard]] virtual std::vector<std::string> listCommittedChildrenNames(std::string_view path) const = 0;

    /// Paginated direct children in lexicographic order, strictly greater than `start_after`.
    /// An empty `start_after` is the first page. When `max_results` is zero, no limit.
    virtual void listCommittedDirectChildrenPaginated(
        std::string_view path,
        std::string_view start_after,
        uint32_t max_results,
        std::vector<std::string> & out,
        bool & truncated) const = 0;

    /// Living direct children strictly after `start_after`, in lexicographic order.
    /// `on_name` returns false to stop. The view is valid only for that call.
    virtual void visitCommittedDirectChildrenAfter(
        std::string_view path,
        std::string_view start_after,
        absl::FunctionRef<bool(std::string_view name)> on_name) const = 0;

    /// Directly create or mutate a committed node. Used to set up system nodes and by tests.
    virtual bool addCommittedNodeIfNotExists(std::string_view path, const KeeperNodeStats & stats, std::string_view data, bool update_parent_num_children, uint64_t * out_digest) = 0;
    virtual void updateCommittedNode(std::string_view path, std::optional<const KeeperNodeStats *> new_stats, std::optional<std::string_view> new_data, uint64_t * out_digest) = 0;
    virtual void removeCommittedNode(std::string_view path) = 0;

    /// Issue a consistent lock-free read view of committed nodes. Locks the storage mutex
    /// internally; caller must not hold it. The returned view doesn't pin the storage yet;
    /// issue views through KeeperStorage::issueReadView, which attaches the pin.
    virtual std::unique_ptr<KeeperNodesReadView> issueReadView() = 0;

    /// Does only createStreams-finishStreams on `reader`, the caller does everything before and after that.
    /// Caller must *not* hold storage_mutex.
    virtual void loadNodesFromSnapshot(KeeperSnapshotReader & reader, KeeperStorage * storage, uint64_t * out_digest) = 0;

    virtual void commitDelta(Delta & delta, uint64_t * digest) = 0;
    virtual void cleanupUncommittedState(int64_t commit_zxid) = 0;
    virtual void rollbackUncommittedDelta(const Delta & delta) = 0;
    virtual void cleanupAfterRollback(std::vector<uint64_t> /*rollbacked_zxids*/) {}
    /// Call to calculate digest after preparing all uncommitted changes for a given zxid.
    virtual void updateNodesDigest(uint64_t & /*current_digest*/, uint64_t /*zxid*/) const {}

    /// May sleep for a short time if the storage's background work fell behind, to backpressure
    /// writes. Call once per write transaction, without holding storage_mutex.
    virtual void throttleWrite() const {}

    virtual void recalculateStats() {}

    /// In addition to the above, the KeeperStorageImpl template argument must have the following
    /// types and methods.
    /// (We could use C++ concepts to enforce it, but the concept definition would be harder to read
    ///  than this comment.)
    ///
    ///   struct Node {
    ///       KeeperNodeStats stats;
    ///
    ///       std::string_view getData() const noexcept;
    ///       uint64_t getDigest(std::string_view path) const;
    ///   };
    ///
    ///   struct NodeHolder {
    ///       /// Pointer valid only while this NodeHolder is alive.
    ///       const Node * get() const;
    ///   };
    ///
    ///   struct UncommittedNodeRef {
    ///       /// nullptr if node doesn't exist.
    ///       /// Pointer valid only while this UncommittedNodeRef is alive.
    ///       const Node * get() const;
    ///   };
    ///
    ///   NodeHolder getCommittedNode(std::string_view path);
    ///   UncommittedNodeRef getUncommittedNode(std::string_view path);
    ///
    ///   /// Traverses subtree in pre-order (parent before children). Stops early and returns false
    ///   /// if callback returns false or if more than `limit` nodes are found.
    ///   /// The root node counts toward `limit` (so `limit = 0` never visits an existing root).
    ///   /// Returns true if the whole subtree was visited (reported to check_node).
    ///   /// If the root node doesn't exist, returns true.
    ///   bool visitUncommittedRecursive(
    ///       std::string_view root_path, size_t limit, std::function<bool(std::string_view /*path*/,
    ///       UncommittedNodeRef &&)> check_node);
    ///
    ///   /// Functions that mutate UncommittedState, add corresponding deltas to staging.deltas,
    ///   /// and update staging.digest.
    ///   void prepareUpdateNodeStat(
    ///       std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
    ///       KeeperStagingTransaction & staging);
    ///   void prepareUpdateNodeDataAndStat(
    ///       std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & new_stats,
    ///       std::string_view new_data, KeeperStagingTransaction & staging);
    ///   void prepareCreateNodeWithoutUpdatingParent(
    ///       std::string_view path, UncommittedNodeRef && node, const KeeperNodeStats & stats,
    ///       std::string_view data, KeeperStagingTransaction & staging);
    ///   void prepareRemoveNodeWithoutUpdatingParent(
    ///       std::string_view path, UncommittedNodeRef && node, KeeperStagingTransaction & staging);
};

}
