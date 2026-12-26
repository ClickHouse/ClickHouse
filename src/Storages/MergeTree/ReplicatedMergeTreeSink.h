#pragma once

#include <exception>
#include <optional>
#include <string>
#include <base/types.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Interpreters/InsertDeduplication.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/AsyncBlockIDsCache.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/DeferredPartsSync.h>


namespace Poco { class Logger; }

namespace zkutil
{
    class ZooKeeper;
    using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

class StorageReplicatedMergeTree;
struct BlockWithPartition;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

struct MergeTreeTemporaryPart;
using TemporaryPartPtr = std::unique_ptr<MergeTreeTemporaryPart>;


struct DelayedPartInPartition
{
    LoggerPtr log;
    BlockWithPartition block_with_partition;

    DeduplicationInfo::Ptr deduplication_info;
    TemporaryPartPtr temp_part;
    UInt64 elapsed_ns;
    ProfileEvents::Counters part_counters;
};


/// ReplicatedMergeTreeSink will sink data to replicated merge tree with deduplication.
/// The template argument "async_insert" indicates whether this sink serves for async inserts.
/// Async inserts will have different deduplication policy. We use a vector of "block ids" to
/// identify different async inserts inside the same part. It will remove the duplicate inserts
/// when it encounters lock and retries.
class ReplicatedMergeTreeSink : public SinkToStorage
{
public:
    /// Reject every part of this sink that turns out not to be a duplicate with `exception`.
    /// Used by `ATTACH PARTITION` when its batch would exceed the database `max_rows` limit.
    void setDatabaseRowsLimitException(std::exception_ptr exception) { database_rows_limit_exception = std::move(exception); }

    ReplicatedMergeTreeSink(
        bool async_insert_,
        StorageReplicatedMergeTree & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        size_t quorum_,
        size_t quorum_timeout_ms_,
        size_t max_parts_per_block_,
        bool quorum_parallel_,
        bool majority_quorum_,
        ContextPtr context_,
        // special flag to determine the ALTER TABLE ATTACH PART without the query context,
        // needed to set the special LogEntryType::ATTACH_PART
        bool is_attach_ = false,
        bool allow_attach_while_readonly_ = false,
        std::optional<ZooKeeperRetriesInfo> keeper_retries_info_ = std::nullopt,
        bool check_database_rows_limit_ = true);

    ~ReplicatedMergeTreeSink() override;

    void onStart() override;
    void consume(Chunk & chunk) override;
    void onFinish() override;
    void setHasDependentMaterializedViews(bool has_dependent_views) override;
    void setCheckPreconditionsOnStart(bool value) override;

    String getName() const override { return "ReplicatedMergeTreeSink"; }

    /// For `ATTACH`ing existing data on filesystem. `RESTORE` paths use `deduplicate_part = false`
    /// to preserve duplicate parts.
    bool writeExistingPart(MergeTreeData::MutableDataPartPtr & part, bool deduplicate_part = true);

protected:
    virtual void finishDelayed(const ZooKeeperWithFaultInjectionPtr & zookeeper);
    virtual TemporaryPartPtr writeNewTempPart(BlockWithPartition & block);

    ZooKeeperWithFaultInjectionPtr createKeeper(String name);

    /// We can delay processing for previous chunk and start writing a new one.
    std::vector<DelayedPartInPartition> delayed_parts;

    /// See `DeferredPartsSync`.
    bool defer_fsync = false;
    bool sync_existing_parts = false;
    /// The parts that failed to sync are not detached: the deduplication record of a part is in Keeper, and the
    /// part may already be fetched by other replicas. So a retry that relies on such a part fails only until the
    /// server restarts. It is one of the reasons why `group_fsync_before_insert_finish = 'auto'` is disabled here.
    DeferredPartsSync parts_to_sync;

    struct CommitPartResult
    {
        std::vector<DeduplicationHash> conflicts;
        /// The next attempt waits for a cache snapshot of at least this version, 0 means no wait.
        UInt64 deduplication_cache_min_version = 0;
    };

    /// Rename temporary part and commit to ZooKeeper.
    CommitPartResult commitPart(
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        MergeTreeData::MutableDataPartPtr & part,
        const std::vector<DeduplicationHash> & deduplication_hashes,
        const std::vector<String> & deduplication_block_ids,
        UInt64 deduplication_cache_min_version = 0);

    /// Adds checks to the request that commits the part. If one of them fails, `throwCommitCheckFailed` is called.
    virtual void addCommitChecks(const IMergeTreeDataPart & /*part*/, Coordination::Requests & /*ops*/) const {}
    [[noreturn]] virtual void throwCommitCheckFailed(const IMergeTreeDataPart & part) const;

    StorageReplicatedMergeTree & storage;
    StorageMetadataPtr metadata_snapshot;

    /// Checks active replicas.
    /// Returns total number of replicas.
    size_t checkQuorumPrecondition(const ZooKeeperWithFaultInjectionPtr & zookeeper);

    size_t getQuorumSize(size_t total_replicas) const;
    bool isQuorumEnabled() const;
    String quorumLogMessage() const; /// Used in logs for debug purposes
    void resolveQuorum(const ZooKeeperWithFaultInjectionPtr & zookeeper, std::string actual_part_name);
    /// Wait for quorum to be satisfied on path (quorum_path) form part (part_name)
    /// Also checks that replica still alive.
    void waitForQuorum(
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        const std::string & part_name,
        const std::string & quorum_path,
        int is_active_node_version,
        int host_node_version) const;

    struct QuorumInfo
    {
        String status_path;
        int is_active_node_version = -1;
        int host_node_version = -1;
    };

    QuorumInfo quorum_info;
    /// The configured quorum requirement (from the `insert_quorum` setting):
    /// std::nullopt means majority quorum, 0 or 1 means no quorum, larger than 1 means a fixed quorum size.
    std::optional<size_t> required_quorum_size;
    /// The total number of replicas the table has, discovered at insert time in `checkQuorumPrecondition`.
    /// Only the majority-quorum calculation in `getQuorumSize` needs it; it is 0 until then.
    size_t total_replicas_count = 0;
    bool quorum_precondition_checked = false;
    bool check_preconditions_on_start = false;
    size_t quorum_timeout_ms;
    size_t max_parts_per_block;

    /// The result of the "too many parts" check, evaluated on the query thread at sink
    /// construction and thrown from onStart, when the sink starts executing.
    std::exception_ptr too_many_parts_exception;

    /// The database `max_rows` check of an INSERT with deduplication (evaluated at sink construction)
    /// or of an `ATTACH PARTITION` batch (see `setDatabaseRowsLimitException`), thrown from
    /// `commitPart` only for a part that turns out not to be a duplicate.
    std::exception_ptr database_rows_limit_exception;

    bool is_attach = false;
    bool allow_attach_while_readonly = false;
    bool quorum_parallel = false;
    bool deduplicate = true;
    bool synchronously_commit_part_for_dependent_views = false;
    UInt64 num_blocks_processed = 0;

    LoggerPtr log;

    ContextPtr context;
    StorageSnapshotPtr storage_snapshot;
    std::optional<ZooKeeperRetriesInfo> keeper_retries_info;

    bool is_async_insert = true;
};

}
