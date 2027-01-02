#pragma once

#include <array>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <base/defines.h>
#include <Common/SettingsChanges.h>
#include <Common/AggregatedMetrics.h>
#include <Common/HashTable/Hash.h>
#include <Common/SimpleIncrement.h>
#include <Common/SharedMutex.h>
#include <Common/MultiVersion.h>
#include <Common/Logger.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/ReadBufferFromFile.h>
#include <Disks/StoragePolicy.h>
#include <Processors/Merges/Algorithms/Graphite.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/SharedPartColumns.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreePartsMover.h>
#include <Storages/MergeTree/PinnedPartUUIDs.h>
#include <Storages/MergeTree/ZeroCopyLock.h>
#include <Storages/MergeTree/TemporaryParts.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorPromoter.h>
#include <Storages/Streaming/SubscriptionManager.h>
#include <Storages/IndicesDescription.h>
#include <Parsers/DataDestinationType.h>
#include <Storages/extractKeyExpressionList.h>
#include <Storages/PartitionCommands.h>
#include <Storages/MergeTree/EphemeralLockInZooKeeper.h>
#include <Interpreters/PartLog.h>
#include <Poco/Timestamp.h>
#include <Common/ThreadPool_fwd.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap_fwd.h>

#include <chrono>

#include <boost/multi_index_container.hpp>
#include <boost/multi_index/ordered_index.hpp>
#include <boost/multi_index/global_fun.hpp>
#include <QueryPipeline/QueryPipeline.h>

#include <ranges>

namespace DB
{

struct QueryIdHolder;

/// Number of streams is not number parts, but number or parts*files, hence 100.
const size_t DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE = 100;

struct AlterCommand;
class AlterCommands;
class ASTFunction;
class InterpreterSelectQuery;
class MergeTreePartsMover;
class MergeTreeDataMergerMutator;
class MutationCommands;
class Context;
struct JobAndPool;
class MergeTreeTransaction;
class UniqueKeyTxnManager;
class PartitionLock;
class BlockAllocation;
struct DeduplicationHash;
struct ZeroCopyLock;
struct ZooKeeperRetriesInfo;

class IBackupEntry;
using BackupEntries = std::vector<std::pair<String, std::shared_ptr<const IBackupEntry>>>;

class MergeTreeTransaction;
using MergeTreeTransactionPtr = std::shared_ptr<MergeTreeTransaction>;

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
struct TemporaryDataOnDiskSettings;

struct MergeTreeSettings;
struct WriteSettings;
enum class MergeTreePartMinMaxIndexColumns : uint64_t;

class MarkCache;
using MarkCachePtr = std::shared_ptr<MarkCache>;

/// Throws if an index or primary-key expression list contains a duplicate sub-expression (unless allow_suspicious_indices)
void checkSuspiciousIndices(const ASTFunction * index_function);

/// Auxiliary struct holding information about the future merged or mutated part.
struct EmergingPartInfo
{
    String disk_name;
    String partition_id;
    size_t estimate_bytes;
};

struct CurrentlySubmergingEmergingTagger;

struct SelectQueryOptions;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
using ManyExpressionActions = std::vector<ExpressionActionsPtr>;
class MergeTreeDeduplicationLog;
class UniqueKeyDenseIndexOps;
using PartitionIdToMaxBlock = UnorderedMapWithMemoryTracking<String, Int64>;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Whether the current thread holds the parts lock of any table.
bool partsLockHeldByCurrentThread();

class PartsLockHoldCount
{
public:
    PartsLockHoldCount();
    PartsLockHoldCount(PartsLockHoldCount && other) noexcept : held(std::exchange(other.held, false)) {}
    PartsLockHoldCount & operator=(PartsLockHoldCount && other) noexcept;
    ~PartsLockHoldCount() { release(); }

    void release() noexcept;

private:
    bool held;
};

struct DataPartsLock
{
    explicit DataPartsLock(SharedMutex & data_parts_mutex_, const MergeTreeData * data_);
    ~DataPartsLock();

    DataPartsLock(const DataPartsLock &) = delete;
    DataPartsLock & operator=(const DataPartsLock &) = delete;
    DataPartsLock(DataPartsLock &&) = default;
    DataPartsLock & operator=(DataPartsLock &&) = default;

private:
    std::optional<Stopwatch> wait_watch;
    std::unique_lock<DB::SharedMutex> lock;
    PartsLockHoldCount hold_count;
    std::optional<Stopwatch> lock_watch;
    const MergeTreeData * data;
};

struct DataPartsSharedLock
{
    explicit DataPartsSharedLock(DB::SharedMutex & data_parts_mutex_);
    ~DataPartsSharedLock();

    DataPartsSharedLock(const DataPartsSharedLock &) = delete;
    DataPartsSharedLock & operator=(const DataPartsSharedLock &) = delete;
    DataPartsSharedLock(DataPartsSharedLock &&) = default;
    DataPartsSharedLock & operator=(DataPartsSharedLock &&) = default;

    void unlock();

private:
    std::optional<Stopwatch> wait_watch;
    std::shared_lock<DB::SharedMutex> lock;
    PartsLockHoldCount hold_count;
    std::optional<Stopwatch> lock_watch;
};

// Some functions can accept either type of lock at the caller's preference.
class DataPartsAnyLock final
{
public:
    DataPartsAnyLock(const DataPartsAnyLock &) = delete;
    DataPartsAnyLock(DataPartsAnyLock &&) = delete;

    DataPartsAnyLock(const DataPartsLock & lock [[clang::lifetimebound]]) noexcept // NOLINT(google-explicit-constructor)
        : held_lock(&lock) {}
    DataPartsAnyLock(const DataPartsSharedLock & lock [[clang::lifetimebound]]) noexcept // NOLINT(google-explicit-constructor)
        : held_lock(&lock) {}

private:
    /// The lock this token was built from, never dereferenced: it is what makes the annotations above verifiable.
    [[maybe_unused]] const void * held_lock;
};

/// Data structure for *MergeTree engines.
/// Merge tree is used for incremental sorting of data.
/// The table consists of several sorted parts.
/// During insertion new data is sorted according to the primary key and is written to the new part.
/// Parts are merged in the background according to a heuristic algorithm.
/// For each part the index file is created containing primary key values for every n-th row.
/// This allows efficient selection by primary key range predicate.
///
/// Additionally:
///
/// The date column is specified. For each part min and max dates are remembered.
/// Essentially it is an index too.
///
/// Data is partitioned by the value of the partitioning expression.
/// Parts belonging to different partitions are not merged - for the ease of administration (data sync and backup).
///
/// File structure of old-style month-partitioned tables (format_version = 0):
/// Part directory - / min-date _ max-date _ min-id _ max-id _ level /
/// Inside the part directory:
/// checksums.txt - contains the list of all files along with their sizes and checksums.
/// columns.txt - contains the list of all columns and their types.
/// primary.idx - contains the primary index.
/// [Column].bin - contains compressed column data.
/// [Column].mrk - marks, pointing to seek positions allowing to skip n * k rows.
///
/// File structure of tables with custom partitioning (format_version >= 1):
/// Part directory - / partition-id _ min-id _ max-id _ level /
/// Inside the part directory:
/// The same files as for month-partitioned tables, plus
/// count.txt - contains total number of rows in this part.
/// partition.dat - contains the value of the partitioning expression.
/// minmax_[Column].idx - MinMax indexes (see IMergeTreeDataPart::MinMaxIndex class) for the columns required by the partitioning expression.
///
/// Several modes are implemented. Modes determine additional actions during merge:
/// - Ordinary - don't do anything special
/// - Collapsing - collapse pairs of rows with the opposite values of sign_columns for the same values
///   of primary key (cf. CollapsingSortedTransform.h)
/// - Replacing - for all rows with the same primary key keep only the latest one. Or, if the version
///   column is set, keep the latest row with the maximal version.
/// - Summing - sum all numeric columns not contained in the primary key for all rows with the same primary key.
/// - Aggregating - merge columns containing aggregate function states for all rows with the same primary key.
/// - Graphite - performs coarsening of historical data for Graphite (a system for quantitative monitoring).

/// The MergeTreeData class contains a list of parts and the data structure parameters.
/// To read and modify the data use other classes:
/// - MergeTreeDataSelectExecutor
/// - MergeTreeDataWriter
/// - MergeTreeDataMergerMutator

class MergeTreeData : public WithMutableContext, public IStorage, public IBackgroundOperation
{
public:
    /// Function to call if the part is suspected to contain corrupt data.
    using BrokenPartCallback = std::function<void (const String & part_name, bool after_read_error)>;
    using DataPart = IMergeTreeDataPart;

    using MutableDataPartPtr = std::shared_ptr<DataPart>;
    using MutableDataPartsVector = std::vector<MutableDataPartPtr>;
    /// After the DataPart is added to the working set, it cannot be changed.
    using DataPartPtr = std::shared_ptr<const DataPart>;

    using DataPartKind = MergeTreePartInfo::Kind;
    using DataPartsKinds = std::initializer_list<DataPartKind>;

    using DataPartState = MergeTreeDataPartState;
    using DataPartStates = std::initializer_list<DataPartState>;
    using DataPartStateVector = std::vector<DataPartState>;

    using PinnedPartUUIDsPtr = std::shared_ptr<const PinnedPartUUIDs>;

    using PartitionIdToMinBlock = std::unordered_map<String, Int64>;
    using PartitionIdToMinBlockPtr = std::shared_ptr<const PartitionIdToMinBlock>;

    constexpr static auto FORMAT_VERSION_FILE_NAME = "format_version.txt";
    constexpr static auto DETACHED_DIR_NAME = "detached";
    constexpr static auto MOVING_DIR_NAME = "moving";

    /// Marker written by `FREEZE` into the snapshot's table directory of a `leader_election`
    /// table. `SYSTEM UNFREEZE` only receives an on-disk path, so when the table `UUID` cannot be
    /// resolved to a loaded table on this node (it was dropped locally, or never attached here),
    /// this marker is the only evidence that the snapshot belongs to shared storage owned by a
    /// lease. Its presence makes `SYSTEM UNFREEZE` fail closed instead of deleting a snapshot that
    /// another node's leader owns. The name deliberately contains no underscore, so it is never
    /// mistaken for a `<partition id>_<...>` part directory while unfreezing.
    constexpr static auto LEADER_ELECTION_SNAPSHOT_MARKER_FILE_NAME = "leader-election.txt";

    /// Auxiliary structure for index comparison. Keep in mind lifetime of MergeTreePartInfo.
    struct DataPartStateAndInfo
    {
        DataPartState state;
        const MergeTreePartInfo & info;
    };

    struct DataPartStateAndKind
    {
        DataPartState state;
        DataPartKind kind;
    };

    /// Auxiliary structure for index comparison
    struct DataPartStateAndPartitionID
    {
        DataPartStateAndPartitionID(DataPartState state_, const String & partition_id_)
            : state(state_), kind(MergeTreePartInfo::getKind(partition_id_)), partition_id(partition_id_)
        {
        }

        DataPartState state;
        MergeTreePartInfo::Kind kind;
        String partition_id;
    };

    struct PartitionID
    {
        explicit PartitionID(const String & partition_id_)
            : kind(MergeTreePartInfo::getKind(partition_id_)), partition_id(partition_id_)
        {
        }

        MergeTreePartInfo::Kind kind;
        String partition_id;
    };

    struct LessDataPart
    {
        using is_transparent = void;

        bool operator()(const DataPartPtr & lhs, const MergeTreePartInfo & rhs) const { return lhs->info < rhs; }
        bool operator()(const MergeTreePartInfo & lhs, const DataPartPtr & rhs) const { return lhs < rhs->info; }
        bool operator()(const DataPartPtr & lhs, const DataPartPtr & rhs) const { return lhs->info < rhs->info; }

        bool operator()(const MergeTreePartInfo & lhs, const PartitionID & rhs) const
        {
            return std::forward_as_tuple(lhs.getKind(), lhs.getPartitionId()) < std::forward_as_tuple(rhs.kind, rhs.partition_id);
        }

        bool operator()(const PartitionID & lhs, const MergeTreePartInfo & rhs) const
        {
            return std::forward_as_tuple(lhs.kind, lhs.partition_id) < std::forward_as_tuple(rhs.getKind(), rhs.getPartitionId());
        }
    };

    struct LessStateDataPart
    {
        using is_transparent = void;

        bool operator() (const DataPartStateAndInfo & lhs, const DataPartStateAndInfo & rhs) const
        {
            return std::forward_as_tuple(static_cast<UInt8>(lhs.state), lhs.info)
                   < std::forward_as_tuple(static_cast<UInt8>(rhs.state), rhs.info);
        }

        bool operator() (DataPartStateAndInfo info, const DataPartState & state) const
        {
            return static_cast<UInt8>(info.state) < static_cast<UInt8>(state);
        }

        bool operator() (const DataPartState & state, DataPartStateAndInfo info) const
        {
            return static_cast<UInt8>(state) < static_cast<UInt8>(info.state);
        }

        bool operator() (const DataPartStateAndInfo & lhs, const DataPartStateAndPartitionID & rhs) const
        {
            return std::forward_as_tuple(static_cast<UInt8>(lhs.state), lhs.info.getKind(), lhs.info.getPartitionId())
                   < std::forward_as_tuple(static_cast<UInt8>(rhs.state), rhs.kind, rhs.partition_id);
        }

        bool operator() (const DataPartStateAndPartitionID & lhs, const DataPartStateAndInfo & rhs) const
        {
            return std::forward_as_tuple(static_cast<UInt8>(lhs.state), lhs.kind, lhs.partition_id)
                   < std::forward_as_tuple(static_cast<UInt8>(rhs.state), rhs.info.getKind(), rhs.info.getPartitionId());
        }

        bool operator() (const DataPartStateAndKind & lhs, const DataPartStateAndInfo & rhs) const
        {
            return std::forward_as_tuple(static_cast<UInt8>(lhs.state), lhs.kind)
                   < std::forward_as_tuple(static_cast<UInt8>(rhs.state), rhs.info.getKind());
        }

        bool operator() (const DataPartStateAndInfo & lhs, const DataPartStateAndKind & rhs) const
        {
            return std::forward_as_tuple(static_cast<UInt8>(lhs.state), lhs.info.getKind())
                   < std::forward_as_tuple(static_cast<UInt8>(rhs.state), rhs.kind);
        }
    };

    using DataParts = std::set<DataPartPtr, LessDataPart>;
    using MutableDataParts = std::set<MutableDataPartPtr, LessDataPart>;
    using DataPartsVector = std::vector<DataPartPtr>;
    using DataPartsVectorPtr = std::shared_ptr<const DataPartsVector>;

    DataPartsLock lockParts() { return DataPartsLock(data_parts_mutex, this); }
    DataPartsSharedLock readLockParts() const { return DataPartsSharedLock(data_parts_mutex); }

    using OperationDataPartsLock = std::unique_lock<std::mutex>;
    /// NOTE: `operation_with_data_parts_mutex` is also locked directly via `std::lock` in
    /// StorageMergeTree::movePartitionToTable to avoid lock ordering issues between two tables.
    OperationDataPartsLock lockOperationsWithParts() const { return OperationDataPartsLock(operation_with_data_parts_mutex); }

    MergeTreeDataPartFormat
    choosePartFormat(size_t bytes_uncompressed, size_t rows_count, UInt32 part_level, ProjectionDescriptionRawPtr projection) const;

    MergeTreeDataPartFormat choosePartFormatOnDisk(size_t bytes_uncompressed, size_t rows_count) const;

    /// Shared data serialization version of `JSON` columns for a part of the given expected size,
    /// `is_insert` tells whether the part is created by an insert.
    MergeTreeObjectSharedDataSerializationVersion chooseObjectSharedDataSerializationVersion(
        size_t bytes_uncompressed, bool is_insert, ProjectionDescriptionRawPtr projection) const;

    MergeTreeDataPartBuilder getDataPartBuilder(
        const String & name,
        const VolumePtr & volume,
        const String & part_dir,
        const ReadSettings & read_settings,
        PartDirIntent intent) const;

    /// Auxiliary object to add a set of parts into the working set in two steps:
    /// * First, as PreActive parts (the parts are ready, but not yet in the active set).
    /// * Next, if commit() is called, the parts are added to the active set and the parts that are
    ///   covered by them are marked Outdated.
    /// If neither commit() nor rollback() was called, the destructor rollbacks the operation.
    class Transaction : private boost::noncopyable
    {
    public:
        Transaction(MergeTreeData & data_, MergeTreeTransaction * txn_);

        /// `is_refresh` skips `assertCanCommitTransaction`. Used by `loadNewlyAppearedParts`
        /// to add parts discovered on shared storage into the in-memory part set on follower
        /// replicas under `leader_election`, where the leadership assertion would otherwise
        /// reject the commit even though no new data is being produced.
        DataPartsVector commit(bool is_refresh = false);
        DataPartsVector commit(DataPartsLock & lock, bool is_refresh = false);

        /// Rename should be done explicitly, before calling commit(), to
        /// guarantee that no lock held during rename (since rename is IO
        /// bound, while data parts lock is the bottleneck)
        void renameParts();

        /// Under `leader_election`, publish the batch under the leadership epoch captured at the
        /// operation's admission: `renameParts` then re-checks the fence before EACH rename and
        /// renames the parts it already published back to their temporary directories if the
        /// lease goes stale in the middle of the batch. Without it, a lease lost after the first
        /// rename would still leave the remaining parts of an aborted DDL under their persistent
        /// names on shared storage, where the new leader can load them.
        /// `commit` also enforces the armed fence (instead of the plain leadership check of
        /// `assertCanCommitTransaction`) and undoes the published renames when it fails, so a
        /// lease lost — or lost and reacquired — between the renames and the commit cannot leave
        /// parts of a failed operation visible to the next leader. Direct renames done outside
        /// `renameParts` (insert/merge/mutation with `rename_in_transaction = false`) join the
        /// same undo journal in `preparePartForCommit`. What is not renamed back, and why, is
        /// described at `undoPublishedRenames`.
        void setPublishFenceEpoch(UInt64 admission_epoch) { publish_fence_epoch = admission_epoch; }

        /// For a table without `leader_election`: `renameParts` records the parts that it publishes in the undo
        /// journal as well, so that the rollback of the transaction (`rollbackPartsToTemporaryState`, or the
        /// destructor after a failure of `commit`) renames them back to their temporary directories. For a batch
        /// command that removes the parts from the working set on a failure instead of leaving them `Outdated`:
        /// without it, a part published before a failure in the middle of the batch would stay under its
        /// persistent name on the disk and be loaded after a restart.
        void setJournalPublishedRenames() { journal_published_renames = true; }

        /// Under `leader_election`: the parts that this transaction publishes are made of the parts that they
        /// replace, by a merge or a mutation. The publish of such a part is never taken back, also when the part
        /// is empty: see `undoPublishedRenames`.
        void setPublishesResultOfReplacedParts() { publishes_result_of_replaced_parts = true; }

        /// Run the commit-time leadership checks (the armed publish fence, or the plain
        /// `assertCanCommitTransaction` otherwise) ahead of `commit`, and remember that they
        /// passed so that `commit` does not repeat them. Needed by two-table operations
        /// (`MOVE PARTITION TO TABLE`): they commit two transactions in a row, and a check that
        /// fails inside the SECOND `commit` only undoes that transaction's own publish, leaving
        /// the first one committed — the moved partition would stay visible in both tables even
        /// though the command returned an exception. Validating both sides first makes the two
        /// commits unable to fail independently on the leadership fence, and a failure here is
        /// still undone for the whole command (each transaction undoes its own published
        /// renames, and the caller rolls both of them back).
        ///
        /// A two-table operation passes `undo_published_renames_on_failure = false` and undoes
        /// both publishes itself: the order matters there. The side that retires rows (the empty
        /// covering parts of the source) has to be undone first, and the side that holds the copy
        /// of the rows keeps it if the first one could not retract. A transaction that undid its
        /// own copy right here, before the outcome of the other side is known, could leave the
        /// rows in neither table.
        void validateCommitPreconditions(bool undo_published_renames_on_failure = true);

        /// Run every step of `commit` that can throw, and stop right before the `noexcept`
        /// bookkeeping that makes the parts active. After this returns, `commit` cannot fail.
        /// Needed by two-table operations (`MOVE PARTITION TO TABLE`): validating the leadership
        /// fence of both sides is not enough, because the rest of `commit` is throw-capable too
        /// (`IDataPartStorage::commitTransaction`, `getActivePartsToReplace`,
        /// `MergeTreeTransaction::addNewPartAndRemoveCovered`, `NonTransactionalRemovalLocks::store`).
        /// A source side that threw from any of those after the destination had already committed
        /// would leave the moved partition visible in the destination while it is still present in
        /// the source, even though the command returns an exception. Preparing both sides first and
        /// only then committing them removes that window entirely. Calling it twice is a no-op, and
        /// `commit` calls it itself when the caller did not.
        ///
        /// One step of it cannot be undone: `NonTransactionalRemovalLocks::store` writes the removal
        /// of the covered parts one by one, and a part whose removal is written stays removed. If
        /// that step throws, see `removalOfCoveredPartsMayBePartiallyStored`.
        void prepareCommit(DataPartsLock & acquired_parts_lock, bool is_refresh = false);

        /// True if `prepareCommit` threw while it was writing the removal of the covered parts
        /// without a `MergeTreeTransaction`: the removal of some of them may be stored, on a storage
        /// that persists it, and nothing takes it back. A two-table operation whose other side
        /// holds the copy of the rows of these parts must then keep that copy.
        [[nodiscard]] bool removalOfCoveredPartsMayBePartiallyStored() const { return removal_of_covered_parts_may_be_partially_stored; }

        /// Rename the parts already published by `renameParts` back to the temporary directories
        /// they came from. For two-table operations (`MOVE PARTITION TO TABLE`) that publish
        /// through two transactions: when one side's batch has fully published and the other
        /// side's publish then fails, the whole command is aborted and the completed batch must
        /// not stay visible under persistent names on shared storage either. Only does anything
        /// when the publish fence is armed (`leader_election`); a no-op otherwise. Best effort:
        /// failures are logged, not thrown, so the original rejection reaches the client.
        ///
        /// Not every publish is taken back. The parts are left in place when this node no longer
        /// holds the lease of the epoch of the publish, and always when a published part with data
        /// replaces other parts (the result of a merge or of a mutation): see the definition.
        void undoPublishedRenames();

        /// Leave every part still published by `renameParts` in place, as `undoPublishedRenames` does
        /// when this node no longer owns the shared storage. Used by two-table operations when the
        /// other side's publish can no longer be retracted, so that the data survives in at least one
        /// of the tables. It cannot fail: if it could, the rollback of this transaction would then
        /// rename the parts back, which is the opposite of what was decided.
        void abandonPublishedRenames() noexcept;

        /// Whether `undoPublishedRenames` or `abandonPublishedRenames` left some published parts in
        /// place. Valid until the transaction is cleared (by a rollback or commit).
        [[nodiscard]] bool hasAbandonedPublishedParts() const { return published_renames_abandoned && !published_parts_pending_commit.empty(); }
        /// Whether another leader may have adopted a part that this transaction published: some published
        /// parts were left in place, or a part was renamed back by a request that returned only after this
        /// node had lost the lease of the epoch of the publish, so the request may have reached the storage
        /// after the adoption. The other side of a two-table operation must then keep its publish.
        /// Valid until the transaction is cleared.
        [[nodiscard]] bool publishMayHaveBeenAdopted() const { return hasAbandonedPublishedParts() || retraction_outlived_lease; }
        [[nodiscard]] MutableDataPartsVector getAbandonedPublishedParts() const;
        /// Whether the part is one of them. Unlike building the list, it allocates nothing.
        [[nodiscard]] bool isAbandonedPublishedPart(const MutableDataPartPtr & part) const;

        void addPart(MutableDataPartPtr & part, bool need_rename);

        void rollback(DataPartsLock * acquired_lock = nullptr);

        /// Immediately remove parts from table's data_parts set and change part
        /// state to temporary. Useful for new parts which not present in table.
        void rollbackPartsToTemporaryState(DataPartsLock * acquired_lock = nullptr);

        [[nodiscard]] size_t size() const { return precommitted_parts.size(); }
        [[nodiscard]] bool isEmpty() const { return precommitted_parts.empty(); }

        ~Transaction();
        void clear();

        [[nodiscard]] TransactionID getTID() const;

        [[nodiscard]] MergeTreeTransaction * getMergeTreeTransaction() const { return txn; }

    private:
        friend class MergeTreeData;

        MergeTreeData & data;
        MergeTreeTransaction * txn;

        MutableDataParts precommitted_parts;
        MutableDataParts precommitted_parts_need_rename;

        /// Set by `setPublishFenceEpoch` under `leader_election`; empty otherwise.
        std::optional<UInt64> publish_fence_epoch;

        /// Set by `setJournalPublishedRenames`.
        bool journal_published_renames = false;

        /// Set by `validateCommitPreconditions`: the commit-time leadership checks have already
        /// been made by the caller, so `commit` must not repeat them.
        bool commit_preconditions_validated = false;

        /// Set by `prepareCommit`: every throw-capable step of the commit has already run, so
        /// `commit` only has to perform its `noexcept` part. `covered_parts_for_commit` and
        /// `covering_parts` carry the results of that work; they stay valid because the caller
        /// holds the parts lock across both calls.
        bool commit_prepared = false;
        /// Set by `prepareCommit` for the time it writes the removal of the covered parts, so it
        /// stays set if that has thrown. See `removalOfCoveredPartsMayBePartiallyStored`.
        bool removal_of_covered_parts_may_be_partially_stored = false;
        std::vector<DataPartsVector> covered_parts_for_commit;
        std::vector<DataPartPtr> covering_parts;

        /// Parts published by `renameParts`, with the temporary directory each of them came
        /// from, kept until `commit` so that an abort after a fully-published batch (see
        /// `undoPublishedRenames`) can still rename them back. Only tracked when the publish
        /// fence is armed, or after `setJournalPublishedRenames`.
        std::vector<std::pair<MutableDataPartPtr, String>> published_parts_pending_commit;

        /// Set when the parts that are still in `published_parts_pending_commit` have to stay under
        /// their persistent names: this node no longer owned the shared storage in the epoch of the
        /// publish, so another leader may have adopted them (`undoPublishedRenames`), or the other
        /// side of a two-table operation could not retract its publish (`abandonPublishedRenames`).
        /// From then on the journal is the list of the abandoned parts: nothing is renamed back, and
        /// the rollback removes them from the working set without touching their directories.
        /// It is a flag and not a second list, so that recording the decision cannot fail.
        bool published_renames_abandoned = false;

        /// See `setPublishesResultOfReplacedParts`.
        bool publishes_result_of_replaced_parts = false;

        /// Set under `leader_election` when a rename that publishes a part has thrown and the disk could not take
        /// it back (`onPublishingRenameFailed`): the part may be under its
        /// persistent name on the shared storage although the journal says that it is in its temporary directory.
        /// This node then does not know the storage, and its leadership ends once the parts of the transaction
        /// are out of the working set (`endLeadershipAfterAbandonedPublish`).
        bool publish_outcome_unknown = false;

        /// Set under `leader_election` when a part that replaces other parts is added and it has data or is
        /// the result of a merge or of a mutation: its publish is never taken back, see `undoPublishedRenames`.
        bool publish_replaces_parts = false;

        /// Set by `undoPublishedRenames` when a rename back returned after this node had lost the lease of
        /// the epoch of the publish, see `publishMayHaveBeenAdopted`.
        bool retraction_outlived_lease = false;

        void abandonPublishedParts(std::string_view reason) noexcept;

        /// Called when the parts of the transaction have been taken out of the working set, before the journal
        /// is cleared. If the journal was abandoned, the parts are on the shared storage and no longer in the
        /// memory of this node. The takeover of a leadership epoch that began meanwhile has seen them in memory
        /// and so has not loaded them, and the request of `abandonPublishedParts` names the epoch of the
        /// publish, which that takeover has already replaced. So the epoch that is current now ends as well.
        /// The same when a publishing rename has failed (`publish_outcome_unknown`).
        void endLeadershipAfterAbandonedPublish() noexcept;

        /// The rename that publishes a part has thrown. If the disk has left a change of a failed transaction on
        /// the storage meanwhile (`getAbandonedStorageRollbacks` is not `abandoned_storage_rollbacks_before`
        /// anymore), the part may be under its persistent name: the storage has applied the request and the disk
        /// could not take it back. The part object still has the path of the temporary directory then, so the
        /// journal cannot tell. A rename that the disk has taken back, or has not sent, changes nothing.
        void onPublishingRenameFailed(UInt64 abandoned_storage_rollbacks_before) noexcept;

        /// `undoPublishedRenames` for the rollback paths. A failure to rename a part back does not stop the
        /// rollback: the entries that remain in the journal are abandoned (left published, and the leadership
        /// of the epoch of the publish ends), so the rollback can take the parts out of the working set, and
        /// the exception is returned to be rethrown after that.
        std::exception_ptr undoPublishedRenamesForRollback() noexcept;
    };

    using TransactionUniquePtr = std::unique_ptr<Transaction>;

    using PathWithDisk = std::pair<String, DiskPtr>;

    struct PartsTemporaryRename : private boost::noncopyable
    {
        PartsTemporaryRename(
            const MergeTreeData & storage_,
            const String & source_dir_)
            : storage(storage_)
            , source_dir(source_dir_)
        {
        }

        /// Adds part to rename. Both names are relative to relative_data_path.
        void addPart(const String & part_name, const String & old_dir, const String & new_dir, const DiskPtr & disk);

        /// Renames part from old_name to new_name.
        /// `before_each_rename`, when set, is called immediately before each rename; an exception
        /// thrown from it stops the batch, and only the directories renamed so far are rolled back.
        /// After `fenceRollbackByEpoch`, the call of `before_each_rename` and the rename are done under the shared
        /// `takeover_publication_mutex`, so a check of the epoch in it stays valid until the rename is done.
        void tryRenameAll(const std::function<void(size_t index, const String & old_dir)> & before_each_rename = {});

        /// Under `leader_election` the directories are on a storage shared with other servers, and the rollback
        /// finds a directory by the temporary name that this server gave it. Once this server has lost the lease
        /// of the leadership epoch that admitted the command, the next leader may have removed that directory or
        /// created another one under the old name, while this server still sees the names as it left them until
        /// its view of the disk is refreshed. So the rollback renames a directory back only while this server holds
        /// the lease in that epoch (`MergeTreeData::holdsLeaseOfEpoch`), and otherwise leaves it under the temporary
        /// name, as a server that stopped in the middle of the command does.
        void fenceRollbackByEpoch(UInt64 admission_epoch) { rollback_fence_epoch = admission_epoch; }

        void rollBackAll();

        /// Renames all added parts from new_name to old_name if old name is not empty
        ~PartsTemporaryRename();

        struct RenameInfo
        {
            String part_name;
            String old_dir;
            String new_dir;
            /// Disk cannot be changed
            DiskPtr disk;
        };

        const MergeTreeData & storage;
        const String source_dir;
        std::vector<RenameInfo> old_and_new_names;
        bool renamed = false;
        /// See `fenceRollbackByEpoch`.
        std::optional<UInt64> rollback_fence_epoch;
    };

    /// Journal of the permanent changes an `ATTACH PARTITION` makes to the shared `detached/`
    /// namespace before its parts are published: the `ignored_` / `inactive_` renames and the
    /// stripped `txn_version.txt*` files. Those changes are not staged in `PartsTemporaryRename`
    /// and used to survive a command that was rejected afterwards — in particular by the publish
    /// fence, which can reject the command only after the first parts of the batch were already
    /// prepared. The journal replays them in reverse in the destructor unless `commit` was called,
    /// so a rejected command leaves the shared `detached/` contents byte-identical.
    ///
    /// That holds while this server is still the leader in the leadership epoch that admitted the
    /// command (`admission_epoch`). If it has lost the lease of that epoch, the undo is not done and
    /// the changes stay: the undo finds a directory by the name that this server gave it, and the next
    /// leader may have attached that directory (`ATTACH PART ... FROM 'inactive_...'`) or removed it
    /// meanwhile, which this server does not see until its view of the disk is refreshed. Renaming the
    /// directory "back" would then move the data of a command that the next leader has acknowledged.
    ///
    /// Only armed under `leader_election`: with the journal disarmed the methods below are plain
    /// pass-throughs to the disk, so the behaviour of every other engine is unchanged.
    struct DetachedNamespaceRollback : private boost::noncopyable
    {
        DetachedNamespaceRollback(const MergeTreeData & storage_, bool armed_, UInt64 admission_epoch_)
            : storage(storage_)
            , armed(armed_)
            , admission_epoch(admission_epoch_)
        {
        }

        /// Moves a directory inside `detached/`, remembering how to move it back.
        void renameDirectory(const DiskPtr & disk, const String & from_relative, const String & to_relative);

        /// Removes a file if it exists, remembering its contents so that it can be recreated.
        void removeFileIfExists(const DiskPtr & disk, const String & relative_path);

        /// How many permanent changes were recorded so far. Zero when the journal is disarmed.
        [[nodiscard]] size_t recordedChanges() const { return changes.size(); }

        /// Makes room in the journal for one more record, so that appending it after the storage was changed
        /// cannot throw. Called after the record itself is built and before the change is made.
        void reserveSlotForChange();

        /// The command succeeded: its changes to `detached/` are final.
        void commit() { changes.clear(); }

        ~DetachedNamespaceRollback();

        struct Change
        {
            DiskPtr disk;
            /// A rename: `renamed_to` has to be moved back to `renamed_from`.
            String renamed_from;
            String renamed_to;
            /// A removed file: `removed_path` has to be recreated with `removed_content`.
            String removed_path;
            String removed_content;
        };

        const MergeTreeData & storage;
        const bool armed;
        /// The leadership epoch (see `currentLeadershipEpoch`) that admitted the command.
        const UInt64 admission_epoch;
        std::vector<Change> changes;
    };

    /// Parameters for various modes.
    struct MergingParams
    {
        /// Merging mode. See above.
        enum Mode
        {
            Ordinary            = 0,    /// Enum values are saved. Do not change them.
            Collapsing          = 1,
            Summing             = 2,
            Aggregating         = 3,
            Replacing           = 5,
            Graphite            = 6,
            VersionedCollapsing = 7,
            Coalescing          = 8,
        };

        Mode mode{};

        /// For Collapsing and VersionedCollapsing mode.
        String sign_column;

        /// For Replacing mode. Can be empty for Replacing.
        String is_deleted_column;

        /// For Summing mode. If empty - columns_to_sum is determined automatically.
        Names columns_to_sum;

        /// For Replacing and VersionedCollapsing mode. Can be empty for Replacing.
        String version_column;

        /// For Graphite mode.
        Graphite::Params graphite_params;

        /// For Summing, Coalescing and Aggregating modes.
        bool allow_tuple_element_aggregation = false;

        /// Check that needed columns are present and have correct types.
        /// `sanity_checks` is true only when the table is being created (not attached/loaded); some
        /// checks that would break the loading of already-existing tables are gated on it.
        void check(const MergeTreeSettings & settings, const StorageInMemoryMetadata & metadata, bool sanity_checks) const;

        /// `merged_block` may also have calculated columns, such as the key expressions, which are not stored in the part.
        void checkNestedArraySizes(const Block & merged_block, const NamesAndTypesList & stored_columns, const MergeTreeSettings & settings) const;

        [[nodiscard]] String getModeName() const;

        /// True when both tables would merge a part with identical semantics, i.e. every
        /// field that feeds the merge transforms matches. Used to decide whether an adopted
        /// part's merge level may be preserved (see getLevelForAdoptedPart).
        [[nodiscard]] bool hasSameMergeSemantics(const MergingParams & rhs) const
        {
            return mode == rhs.mode
                && sign_column == rhs.sign_column
                && is_deleted_column == rhs.is_deleted_column
                && columns_to_sum == rhs.columns_to_sum
                && version_column == rhs.version_column
                && allow_tuple_element_aggregation == rhs.allow_tuple_element_aggregation
                && graphite_params == rhs.graphite_params;
        }
    };

    /// Attach the table corresponding to the directory in full_path inside policy (must end with /), with the given columns.
    /// Correctness of names and paths is not checked.
    ///
    /// date_column_name - if not empty, the name of the Date column used for partitioning by month.
    ///     Otherwise, partition_by_ast is used for partitioning.
    ///
    /// order_by_ast - a single expression or a tuple. It is used as a sorting key
    ///     (an ASTExpressionList used for sorting data in parts);
    /// primary_key_ast - can be nullptr, an expression, or a tuple.
    ///     Used to determine an ASTExpressionList values of which are written in the primary.idx file
    ///     for one row in every `index_granularity` rows to speed up range queries.
    ///     Primary key must be a prefix of the sorting key;
    ///     If it is nullptr, then it will be determined from order_by_ast.
    ///
    /// require_part_metadata - should checksums.txt and columns.txt exist in the part directory.
    /// attach - whether the existing table is attached or the new table is created.
    MergeTreeData(const StorageID & table_id_,
                  StorageInMemoryMetadata metadata_,
                  ContextMutablePtr context_,
                  const String & date_column_name,
                  const MergingParams & merging_params_,
                  std::unique_ptr<MergeTreeSettings> settings_,
                  bool require_part_metadata_,
                  LoadingStrictnessLevel mode,
                  BrokenPartCallback broken_part_callback_ = [](const String &, bool){});

    /// Out-of-line so the forward-declared `UniqueKeyDenseIndexOps`
    /// doesn't force a full-type include in callers that destroy
    /// `MergeTreeData`-derived classes.
    ~MergeTreeData() override;

    /// Build a block of minmax and count values of a MergeTree table. These values are extracted
    /// from minmax_indices, the first expression of primary key, and part rows.
    ///
    /// has_filter - if query has no filter, bypass partition pruning completely
    ///
    /// query_info - used to filter unneeded parts
    ///
    /// parts - part set to filter
    Block getMinMaxCountProjectionBlock(
        const StorageMetadataPtr & metadata_snapshot,
        const Names & required_columns,
        const ActionsDAG * filter_dag,
        const RangesInDataParts & parts,
        const PartitionIdToMaxBlock * max_block_numbers_to_read,
        ContextPtr query_context) const;

    ReservationPtr reserveSpace(UInt64 expected_size, VolumePtr & volume) const;
    static ReservationPtr tryReserveSpace(UInt64 expected_size, const IDataPartStorage & data_part_storage);
    static ReservationPtr reserveSpace(UInt64 expected_size, const IDataPartStorage & data_part_storage);

    StoragePolicyPtr getStoragePolicy() const override;

    bool isMergeTree() const override { return true; }

    /// True when parallel replicas are used.
    bool producesMergeableState(const ContextPtr & query_context) const override;

    bool supportsPrewhere() const override { return true; }

    /// The contract is std::nullopt here, so this only matters when a wrapper (`Merge`,
    /// `MaterializedView`, `Buffer`) delegating the read to this table forwards the question.
    bool supportedPrewhereColumnsIncludeSubcolumns() const override { return true; }

    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(const RangesInDataParts & parts, const Names & required_columns, ContextPtr local_context) const override;

    /// An estimator that knows the rows of `parts` and no column statistics, for a read none of whose columns has
    /// statistics, e.g. of subcolumns of a `JSON` column only. Returns nullptr if no part has statistics of any column:
    /// such a table is estimated as one without statistics.
    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimatorWithoutColumnStatistics(
        const RangesInDataParts & parts, ContextPtr local_context) const;

    /// Calls `load_part(part_index)` for every part index in `[0, num_parts)`, using up to `max_threads`
    /// threads, and `consume_part(part_index)` for every part index in their order in the calling thread.
    /// It is used to load the statistics (or the estimates) of many parts at once: each part does several
    /// small reads, so on a cold disk loading them one after another adds up the latencies. With more than one
    /// thread, the parts are processed in bounded windows of consecutive parts, and a window is consumed before
    /// the next one is loaded, so `consume_part` should release what was loaded for the part. Every part of a
    /// window is first passed to `try_load_part_from_memory(part_index)` in the calling thread, which loads the
    /// part and returns true if that needs no reads from disk, and returns false otherwise; only the parts for
    /// which it returns false are passed to `load_part`, in other threads. `load_part` must be safe to call concurrently for different
    /// parts. If it throws for some parts, the exception of the first of them in the order of parts is
    /// rethrown, and the parts from it onwards are not consumed.
    static void loadStatisticsOfPartsInParallel(
        size_t num_parts,
        size_t max_threads,
        const std::function<bool(size_t)> & try_load_part_from_memory,
        const std::function<void(size_t)> & load_part,
        const std::function<void(size_t)> & consume_part);

    /// Adds the getColumnAndSubcolumnSizes of every part to `result`; the parts that read files are sized on up to `max_threads` threads.
    /// The names are resolved in every part as names of `table_columns`, see `IMergeTreeDataPart::tryGetColumnForTable`.
    static void addColumnSizesOfParts(
        const DataPartsVector & parts,
        const Names & column_names,
        const ColumnsDescription & table_columns,
        bool with_columns,
        size_t max_threads,
        ColumnSizeByName & result);

    bool supportsFinal() const override;

    bool supportsParallelInsert() const override { return true; }
    bool isInsertOrderSensitive() const override;

    bool supportsSubcolumns() const override { return true; }
    bool supportsSubcolumnCodecs() const override { return true; }

    bool supportsSubcolumnOptimizationWithFinal() const override;
    bool hasBucketedMapSerialization() const override;

    bool supportsTTL() const override { return true; }

    bool supportsStatistics() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsQuantizedCodec() const override { return true; }
    bool supportsSparseSerialization() const override { return true; }
    bool supportsPinnedSnapshot() const override { return true; }

    bool supportsLightweightDelete() const override;

    bool hasProjection() const override;

    bool areAsynchronousInsertsEnabled() const override;

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;

    /// A snapshot of pending mutations that weren't applied to some of the parts yet
    /// and should be applied on the fly (i.e. when reading from the part).
    /// Mutations not supported by AlterConversions (isSupported*Mutation) can be omitted.
    struct IMutationsSnapshot
    {
        /// Contains info that doesn't depend on state of mutations.
        struct Params
        {
            Int64 metadata_version = -1;
            Int64 min_part_metadata_version = -1;
            /// The lowest metadata version of the patch parts the snapshot is applied with.
            Int64 min_patch_metadata_version = std::numeric_limits<Int64>::max();
            PartitionIdToMinBlockPtr min_part_data_versions = nullptr;
            PartitionIdToMaxBlockPtr max_mutation_versions = nullptr;
            bool need_data_mutations = false;
            bool need_alter_mutations = false;
            bool need_patch_parts = false;
            bool has_lightweight_delete_parts = false;
            /// `max_mutation_versions` are the block numbers that the query (a lightweight update) holds locked while it runs.
            bool max_mutation_versions_are_locked_by_query = false;
        };

        static Int64 getMinPartDataVersionForPartition(const Params & params, const String & partition_id);
        static Int64 getMaxMutationVersionForPartition(const Params & params, const String & partition_id);

        static bool needIncludeMutationToSnapshot(const Params & params, const MutationCommands & commands);

        virtual ~IMutationsSnapshot() = default;
        virtual void addPatches(DataPartsVector patches_) = 0;

        /// Returns mutation commands that are required to be applied to the `part`.
        /// @return list of mutation commands in order: oldest to newest.
        [[nodiscard]] virtual MutationCommands getOnFlyMutationCommandsForPart(const DataPartPtr & part) const = 0;
        [[nodiscard]] virtual PatchParts getPatchesForPart(const DataPartPtr & part) const = 0;
        [[nodiscard]] virtual std::shared_ptr<IMutationsSnapshot> cloneEmpty() const = 0;
        /// Columns changed on the fly by patches, data mutations and alter mutations of the whole snapshot.
        [[nodiscard]] virtual NameSet getColumnsChangedOnFly() const = 0;

        [[nodiscard]] virtual bool hasPatchParts() const = 0;
        [[nodiscard]] virtual bool hasDataMutations() const = 0;
        [[nodiscard]] virtual bool hasAlterMutations() const = 0;
        [[nodiscard]] virtual bool hasMetadataMutations() const = 0;
        [[nodiscard]] virtual bool hasLightweightDeletedMask() const = 0;
    };

    struct MutationsSnapshotBase : public IMutationsSnapshot
    {
    public:
        Params params;
        MutationCounters counters;
        PatchesByPartition patches_by_partition;

        MutationsSnapshotBase() = default;
        MutationsSnapshotBase(Params params_, MutationCounters counters_, DataPartsVector patches_);

        void addPatches(DataPartsVector patches_) override;
        [[nodiscard]] PatchParts getPatchesForPart(const DataPartPtr & part) const final;

        [[nodiscard]] bool hasPatchParts() const final { return !patches_by_partition.empty(); }
        [[nodiscard]] bool hasDataMutations() const final { return counters.num_data > 0; }
        [[nodiscard]] bool hasAlterMutations() const final { return counters.num_alter > 0; }
        [[nodiscard]] bool hasMetadataMutations() const final { return counters.num_metadata > 0; }
        [[nodiscard]] bool hasAnyMutations() const { return hasDataMutations() || hasAlterMutations() || hasMetadataMutations(); }
        [[nodiscard]] bool hasLightweightDeletedMask() const final;

    protected:
        [[nodiscard]] NameSet getColumnsUpdatedInPatches() const;
        void addSupportedCommands(const MutationCommands & commands, UInt64 mutation_version, MutationCommands & result_commands) const;

        /// Drops the commands that name partitions other than @partition_id: a command with
        /// `IN PARTITION` applies to the partitions it names alone. Reads the partition ids resolved
        /// on the command itself (`MutationCommand::partition_ids`) and evaluates nothing.
        void filterCommandsOutsidePartition(MutationCommands & commands, const String & partition_id) const;

        /// Adds the columns changed by the commands that are applied on the fly in this snapshot.
        void addColumnsChangedOnFly(const MutationCommands & commands, NameSet & result) const;
    };

    using MutationsSnapshotPtr = std::shared_ptr<const IMutationsSnapshot>;

    enum class ColumnDefaultnessStatsUnavailableReason : uint8_t
    {
        None,
        ActiveTransaction,
        PatchParts,
        DataMutations,
        AlterMutations,
        MaskingPolicy,
        UniqueKey,
    };

    ColumnDefaultnessStatsUnavailableReason getColumnDefaultnessStatsUnavailableReason(ContextPtr query_context) const;
    static const char * columnDefaultnessStatsUnavailableReasonToString(ColumnDefaultnessStatsUnavailableReason reason);

    /// True if an enabled masking policy applies to this table for the current user. Masking is
    /// applied at read time as synthetic AlterConversions (see getAlterConversionsForPart) that
    /// rewrite values but leave the on-disk defaultness stats untouched, so those stats can no
    /// longer be trusted by the sparsity optimizations. Always false outside the Cloud build.
    bool hasEnabledMaskingPolicies(const ContextPtr & query_context) const;
    /// Same, for the policies of the table named `storage_id`.
    static bool hasEnabledMaskingPolicies(const StorageID & storage_id, const ContextPtr & query_context);

    /// Snapshot for MergeTree contains the current set of data parts
    /// and mutations required to be applied at the moment of the start of query.
    struct SnapshotData : public StorageSnapshot::Data
    {
        /// Hold a reference to the storage since the snapshot cache in query context
        /// may outlive the storage and delay destruction of data parts.
        ConstStoragePtr storage;

        // shared_ptr because lifetime is as long as some query still reading it
        // const because we are sharing across multiple queries, we cannot have things mutating this.
        RangesInDataPartsPtr parts;

        MutationsSnapshotPtr mutations_snapshot;

        /// Taken no later than `parts`. Null for a table without a unique key.
        DeleteBitmapSnapshotPtr uk_read_snapshot;
    };

    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    /// The same as above but does not hold vector of data parts.
    StorageSnapshotPtr getStorageSnapshotWithoutData(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    /// Whether this node may currently write to the (possibly shared) storage that backs the
    /// parts — removing duplicate parts, detaching broken parts, and persisting removal TIDs
    /// during loading and refresh. A standalone table
    /// owns its data outright and always may. `StorageMergeTree` with `leader_election` overrides
    /// this to allow such writes only while the lease is held, so that a follower (or a node that
    /// has not yet acquired the lease) loads and refreshes its part view strictly read-only and
    /// never mutates shared object-storage metadata owned by the current leader.
    /// A part does not repair its own `checksums.txt` / `columns.txt` while it is loaded under
    /// `leader_election` at all, whoever holds the lease: see `IMergeTreeDataPart::loadChecksums`.
    virtual bool mayMutateSharedStorage() const { return true; }

    /// Re-check, immediately before an irreversible rename that publishes a part under its
    /// persistent name, that this node is still the writable leader in the same leadership epoch
    /// that admitted the operation. A no-op for every engine but `StorageMergeTree` with
    /// `leader_election` (see the override there). Declared here so that
    /// `Transaction::renameParts` — which publishes a whole batch of parts, one rename at a
    /// time — can fence each individual rename.
    virtual void assertWritableLeaderAtEpoch(UInt64 /*admission_epoch*/) const {}

    /// The leadership epoch under which the currently executing command was admitted, captured at
    /// the start of the command and passed back to `assertWritableLeaderAtEpoch` before each
    /// irreversible shared-storage side effect. Returns 0 for every engine but `StorageMergeTree`
    /// with `leader_election` (see the override there), where 0 also means "no lease".
    virtual UInt64 currentLeadershipEpoch() const { return 0; }

    /// A name of the leadership epoch `epoch` of this node that no other leadership epoch has, of this node (also
    /// after a restart) or of another node, while the number of the epoch is a counter of this node. It is a part
    /// of the names that are given to directories on the shared storage on behalf of the epoch.
    /// Empty without `leader_election`.
    virtual String getLeadershipEpochName(UInt64 /*epoch*/) const { return {}; }

    /// A copy of a part made by `IDataPartStorage::freeze` or `freezeRemote` (the copy of a part in `detached/`,
    /// the temporary copy of a part that is taken from another table or cloned by a mutation, a frozen part)
    /// removes its destination if it fails. The destination is removed by its name, and under `leader_election`
    /// it is on a storage shared with other servers. If this server stalls in the middle of the copy for longer
    /// than its lease, the next leader may remove that directory, create its own one under the same name and
    /// rename it to its final name, and this server still finds that directory by the old name while its view
    /// of the disk is not refreshed. The removal would delete what the next leader has written and acknowledged.
    ///
    /// The predicate returned here allows the removal only while this server holds the lease in the leadership
    /// epoch of this call, so it must be called before the copy creates its destination. Otherwise the
    /// destination is left as is. The lease may also be lost between the check and the removal, so the removal
    /// itself is refused if the name refers to another directory by then (see `removeDirectoryOfFailedCopy`).
    /// Without `leader_election` there is no predicate (an empty function): the removal is always allowed.
    std::function<bool()> getRemovalGuardOfFailedCopy() const;

    /// Whether this server holds the lease, and holds it in the leadership epoch `epoch` (see
    /// `currentLeadershipEpoch`). Only then may it take back a change that it made to the shared storage in that
    /// epoch: the directories of the change are found by their names, and after the lease was lost, even if it was
    /// taken again, the names may belong to what another leader has written. Always true without `leader_election`,
    /// where the epoch is 0.
    bool holdsLeaseOfEpoch(UInt64 epoch) const;

    /// Whether this server is the leader that has finished the takeover synchronization of the leadership epoch
    /// `epoch`. Then what the server has in memory was reconciled with the shared storage in this epoch (the takeover
    /// reloads the parts and the mutations), and only this server has changed the storage since then.
    /// Holding the lease (`holdsLeaseOfEpoch`, `mayMutateSharedStorage`) is less than that: a server holds it during
    /// the takeover as well, when it still has the parts as it had them without the lease, and only the takeover
    /// itself may change the storage. So anything else that changes the storage in the background because of what
    /// the server has in memory (the loaders of the outdated and of the unexpected parts) asks this.
    /// Always true without `leader_election`, where the epoch is 0.
    virtual bool isWritableLeaderAtEpoch(UInt64 /*epoch*/) const { return true; }

    /// A failed operation of the leadership epoch `epoch` left on the shared storage parts that this server no
    /// longer has in memory (see `Transaction::undoPublishedRenames`). The server must not go on as the leader of
    /// that epoch with a set of parts that differs from the storage: it stops writing at once, and the takeover
    /// that follows reads the parts from the storage again. Does not wait for anything, so that it can be called
    /// from a background operation of the table. A no-op for every engine but `StorageMergeTree` with
    /// `leader_election`.
    virtual void stepDownFromLeadershipEpoch(UInt64 /*epoch*/) const noexcept {}

    /// How many times a disk of the table has left on the shared storage a change of a transaction that failed,
    /// so that the storage is no longer what this server has in memory (`ISharedPathWriter::onRollbackAbandoned`).
    /// Always 0 without `leader_election`.
    virtual UInt64 getAbandonedStorageRollbacks() const { return 0; }

    /// Under `leader_election`. A publication of a part holds it shared from the check of the leadership epoch
    /// until the temporary directory has the name of the part (`Transaction::renameParts`, and
    /// `preparePartForCommit` for a part that is renamed outside the transaction). A node that has
    /// acquired the lease holds it exclusively from before it lists the parts of the shared storage until it has
    /// renamed the temporary directories of the earlier leaders (see `renameTemporaryDirectoriesOfEarlierLeaders`).
    ///
    /// The check of the epoch alone does not order a publication of this server with its own takeover: an
    /// operation of an earlier epoch can pass the check, wait, and rename its directory after the takeover has
    /// listed the storage and left that directory alone, because the operation still works in it. The new epoch
    /// would then write next to a part that it does not know. With this mutex, a publication that has passed the
    /// check is finished before the takeover lists the storage, and a publication that comes later is refused:
    /// it does not wait (it may hold the lock of the parts, which the takeover needs), and when the takeover
    /// is over, the epoch is another one.
    mutable SharedMutex takeover_publication_mutex;

    /// Whether this table coordinates writes via `leader_election`. Write paths that publish
    /// parts outside `Transaction::renameParts` (insert, merge, mutation) use it to decide
    /// whether to arm the transaction's publish fence (`Transaction::setPublishFenceEpoch`).
    virtual bool hasLeaderElection() const { return false; }

    /// Removes the snapshot and the metadata of this table from the query-scoped caches of
    /// `enable_shared_storage_snapshot_in_query`, so that the next reads in the query take fresh ones.
    /// Holders of the removed snapshot keep it.
    void discardSharedStorageSnapshot(const ContextPtr & query_context) const;

    /// Load the set of data parts from disk. Call once - immediately after the object is created.
    /// Returns the broken parts of rolled back transactions: the caller removes them, after their deduplication entries.
    MutableDataPartsVector loadDataParts(bool skip_sanity_checks, std::optional<std::unordered_set<std::string>> expected_parts);

    /// Check the set of data parts on disk and load if needed, assuming the data on disk can change under the hood.
    /// This method allows read-only replicas of tables on a shared storage.
    /// `refreshDataParts` is the background-task entry point: it reschedules itself afterwards.
    /// `refreshDataPartsOnce` performs a single refresh and is also used by `SYSTEM RESTART DISK`.
    void refreshDataParts(UInt64 interval_milliseconds);
    void refreshDataPartsOnce(UInt64 interval_milliseconds);

    /// Scan shared storage for new parts and add them to the in-memory set.
    /// Unlike `refreshDataParts`, does not reschedule a periodic task and does not require
    /// all disks to be read-only. Used by `leader_election` to sync a new leader's view
    /// of parts written by the previous leader before resuming writes.
    /// The caller is responsible for invalidating the disk metadata cache via
    /// `disk->refresh(...)` before this call when it needs the freshest view.
    /// Returns the number of newly loaded parts.
    ///
    /// When `strict_takeover` is true (a `leader_election` leadership acquisition), broken and
    /// duplicate parts get the same treatment startup loading would have given them on a
    /// standalone writer — detach ("broken-on-start") and remove respectively. The read-only
    /// pre-lease/follower startup loaders (`mayMutateSharedStorage`) skip that cleanup and are
    /// one-shot, so the takeover scan is where the skipped work is deterministically replayed,
    /// now under a held lease. Aborting instead would livelock leadership acquisition on the
    /// same broken part forever. The detaching is bounded by `max_suspicious_broken_parts` /
    /// `max_suspicious_broken_parts_bytes`: mass breakage still aborts the takeover, so the new
    /// leader never enables writes having detached a suspiciously large slice of the active set.
    /// The periodic follower refresh leaves `strict_takeover` false and stays best-effort
    /// read-only (a follower merely skips parts it cannot load).
    ///
    /// `stale_active_parts`, if not null, receives the names of the parts that stay active only because a part
    /// that covers them is on the storage but was not loaded (it is broken, or could not be read): for the
    /// leader they are outdated already, so it has to be told to keep them (see `collectPartsToKeepOnSharedStorage`).
    size_t loadNewlyAppearedParts(bool strict_takeover = false, NameSet * stale_active_parts = nullptr);

    /// Under `leader_election`, on a server that is not the leader: the parts that the leader must not remove from
    /// the shared storage although the set of parts of this server, refreshed just before, does not show them as
    /// needed. The leader removes an outdated part once every other server has refreshed its set of parts after the
    /// part was replaced; these are the parts that are still needed here after such a refresh:
    ///  - the outdated parts that queries still hold (a query started before the refresh keeps reading them);
    ///  - `stale_active_parts` of `loadNewlyAppearedParts`, which any new query takes;
    ///  - the patch parts that queries hold, or all of them if there are stale active parts: the leader outdates
    ///    an unused patch part without a covering part, so it stays active here until it is removed, while the
    ///    data parts that need it can still be read by a running query, or be stale active parts.
    Names collectPartsToKeepOnSharedStorage(const NameSet & stale_active_parts);

    /// Called after the set of parts was refreshed from a storage shared with other servers, if the age of the
    /// listing it was built from is known: `view_time` is a moment of the steady clock that is not later than the
    /// start of that listing. `parts_to_keep` is the result of `collectPartsToKeepOnSharedStorage` taken after the refresh.
    virtual void onPartsRefreshedFromSharedStorage(std::chrono::steady_clock::time_point /*view_time*/, Names /*parts_to_keep*/) {}

    /// Under `leader_election`, on a server that is not the leader: what the lease says about the removal of the
    /// previous copies of moved parts (see "Moves of parts between the disks" in `MergeTreeLeaderElection`). The first
    /// one is of the latest write of the lease that this server had read by `time`, the second one is read from the
    /// storage now. Nothing if it is not known.
    virtual std::optional<String> getObservedMovedPartsMarkOfLeader(std::chrono::steady_clock::time_point /*time*/) { return {}; }
    virtual std::optional<String> readMovedPartsMarkOfLeader() { return {}; }

    /// Called after the set of parts was refreshed from a storage shared with other servers: what else this server
    /// keeps in memory about the files on that storage is refreshed too.
    virtual void onRefreshedFromSharedStorage() {}

    /// The part directories a refresh scan found, keyed by the disk holding them. A disk that was
    /// scanned but holds no part directory is present with an empty set; a broken disk, which is
    /// not scanned at all, is absent altogether. The disk is part of the key because
    /// `MOVE PARTITION TO DISK` / `MOVE PARTITION TO VOLUME` and `TTL`-driven moves keep the part
    /// directory name and change only the disk the part lives on, so a listing keyed by the bare
    /// directory name cannot tell a moved part from an unchanged one.
    using PartDirectoriesByDisk = std::unordered_map<String, NameSet>;

    /// Retire (forget) active parts that are no longer present on the shared storage, according to
    /// the listing collected by `loadNewlyAppearedParts`. Only for `leader_election`, and only on a
    /// replica that is not currently writing (a follower refresh, or a takeover scan that runs
    /// before writes are enabled). Covers both `Regular` and `Patch` parts: the leader removes
    /// unused patch parts (`clearUnusedPatchParts`) without publishing a covering part, so the
    /// storage listing is the only record of that removal. Returns the number of retired parts.
    /// See the implementation for why this is what makes coverage-based retirements converge
    /// across replicas. `Outdated` parts whose directories are gone are forgotten too. The active
    /// parts for which `should_keep_active_part` returns true are kept; it is called with the lock
    /// of the parts held.
    /// A part whose directory is on another disk of the storage policy now (the leader moved it)
    /// is not forgotten: `loadNewlyAppearedParts` replaces it by the copy on that disk.
    /// `may_retire_parts` is `mayRetirePartsFromMemory`, which the caller reads once for the whole scan.
    size_t retirePartsVanishedFromStorage(
        const PartDirectoriesByDisk & part_directories_by_disk, bool may_retire_parts,
        const std::function<bool(const DataPartPtr &)> & should_keep_active_part);

    /// Find the active and outdated parts whose directory is still listed under the same name, but is no longer
    /// the directory this replica loaded (see `IMergeTreeDataPart::shared_storage_incarnation`), so that
    /// the replacement is loaded by the same scan. Same gating as `retirePartsVanishedFromStorage`.
    /// The outdated parts are forgotten, and their number is returned. The active parts are returned in
    /// `replaced_active_parts`: `loadNewlyAppearedParts` replaces each of them once the listed directory is loaded.
    /// A part in another state (`PreActive`, `Deleting`) is held by an operation that started before the scan, so
    /// it cannot be forgotten. If a listed directory would stay unloaded because of such a part, while it is not
    /// the directory of that part (it replaced it, or it is on another disk), `loadNewlyAppearedParts` refuses the
    /// takeover: it is retried once the operation, which is fenced by the leadership epoch, has given the part up.
    size_t retirePartsReplacedOnStorage(
        const PartDirectoriesByDisk & part_directories_by_disk, bool may_retire_parts, DataPartsVector & replaced_active_parts);

    /// The identity of the directory of a part on shared storage under `leader_election`: what the disk tells
    /// the directory from another one with the same name by (see `DataPartStorageOnDiskBase::getSharedStorageIdentity`).
    /// Empty when the disk does not have such identities or there is no directory.
    std::optional<String> getPartSharedStorageIncarnation(const IMergeTreeDataPart & part) const;

    /// The same for the directory `directory` (relative to the disk) on the disk named `disk_name` of the
    /// storage policy.
    std::optional<String> getPartDirectorySharedStorageIncarnation(const String & disk_name, const String & directory) const;

    /// Returns a pointer to primary index cache if it is enabled.
    PrimaryIndexCachePtr getPrimaryIndexCache() const;

    struct CachesToPrewarm
    {
        MarkCachePtr mark_cache;
        MarkCachePtr index_mark_cache;
        PrimaryIndexCachePtr primary_index_cache;
        StatisticsCachePtr statistics_cache;

        [[nodiscard]] bool hasAny() const { return mark_cache || index_mark_cache || primary_index_cache || statistics_cache; }
    };

    /// Returns caches that should be prewarmed for a part of the given size.
    CachesToPrewarm getCachesToPrewarm(size_t part_uncompressed_bytes) const;

    /// Prewarm mark cache, index mark cache, primary index cache and statistics cache for the most recent data parts.
    void prewarmCaches(ThreadPool & pool, const CachesToPrewarm & caches);

    /// An empty `index_name` selects all vector similarity indexes.
    void prewarmVectorSimilarityIndexCache(ThreadPool & pool, const ContextPtr & query_context, const String & index_name);

    String getLogName() const { return log.loadName(); }

    Int64 getMaxBlockNumber() const;

    struct ProjectionPartsVector
    {
        DataPartsVector data_parts;

        DataPartsVector projection_parts;
        DataPartStateVector projection_parts_states;

        DataPartsVector broken_projection_parts;
        DataPartStateVector broken_projection_parts_states;
    };

    /// Returns a copy of the list so that the caller shouldn't worry about locks.
    DataParts getDataParts(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds) const;

    /// Returns sorted list of the parts with specified states
    /// out_states will contain snapshot of each part state
    /// If `need_stop` is provided, it is checked periodically during the enumeration,
    /// and if it returns true, the enumeration stops and returns what it has walked so far.
    DataPartsVector getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds, const DataPartsAnyLock & lock, DataPartStateVector * out_states = nullptr, const std::function<bool()> & need_stop = {}) const;
    DataPartsVector getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds, DataPartStateVector * out_states = nullptr, const std::function<bool()> & need_stop = {}) const;
    DataPartsVector getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsAnyLock & lock, DataPartStateVector * out_states = nullptr) const;
    DataPartsVector getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, DataPartStateVector * out_states = nullptr) const;

    /// Returns parts in Active state.
    DataParts getDataPartsForInternalUsage() const;
    DataPartsVector getDataPartsVectorForInternalUsage() const;

    /// Returns patch parts.
    DataPartsVector getPatchPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsLock & lock, DataPartStateVector * out_states = nullptr) const;
    DataPartsVector getPatchPartsVectorForInternalUsage(const DataPartStates & affordable_states, DataPartStateVector * out_states = nullptr) const;
    /// Returns patch parts in Active state
    DataPartsVector getPatchPartsVectorForInternalUsage() const;
    /// Returns patch parts in Active state that relate to partition_id.
    DataPartsVector getPatchPartsVectorForPartition(const String & partition_id, const DataPartsAnyLock & lock) const;
    DataPartsVector getPatchPartsVectorForPartition(const String & partition_id) const;

    /// Returns absolutely all parts (and snapshot of their states)
    /// If `need_stop` is provided, it is checked periodically during the enumeration,
    /// and if it returns true, the enumeration stops and returns what it has walked so far.
    DataPartsVector getAllDataPartsVector(DataPartStateVector * out_states = nullptr, const std::function<bool()> & need_stop = {}) const;

    DataPartsVector getDataPartsVectorInPartitionForInternalUsage(const DataPartState & state, const String & partition_id, const DataPartsAnyLock & acquired_lock) const;
    DataPartsVector getDataPartsVectorInPartitionForInternalUsage(const DataPartState & state, const String & partition_id) const;
    DataPartsVector getDataPartsVectorInPartitionForInternalUsage(const DataPartStates & affordable_states, const String & partition_id, const DataPartsAnyLock & acquired_lock) const;

    /// Returns the number of data mutations suitable for applying on the fly.
    virtual MutationCounters getMutationCounters() const = 0;

    /// Same as above but only returns projection parts
    ProjectionPartsVector getAllProjectionPartsVector(MergeTreeData::DataPartStateVector * out_states = nullptr, const std::function<bool()> & need_stop = {}) const;

    /// Same as above but only returns projection parts
    ProjectionPartsVector getProjectionPartsVectorForInternalUsage(
        const DataPartStates & affordable_states,
        MergeTreeData::DataPartStateVector * out_states,
        const std::function<bool()> & need_stop = {}) const;

    void filterVisibleDataParts(DataPartsVector & maybe_visible_parts, CSN snapshot_version, TransactionID current_tid) const;

    /// Returns parts that visible with current snapshot
    DataPartsVector getVisibleDataPartsVector(ContextPtr local_context) const;
    /// If using a shared lock (it guarantees no mutation has happened) and there is no transactions, we can return a shared copy of parts ranges
    std::tuple<RangesInDataPartsPtr, DataPartsVectorPtr> getPossiblySharedVisibleDataPartsRanges(ContextPtr local_context) const;
    /// Whereas if a unique lock is used, mutations could have happened, meaning shared part list *may* have been invalidated.
    DataPartsVector getVisibleDataPartsVectorUnlocked(ContextPtr local_context, const DataPartsLock & lock) const;
    DataPartsVector getVisibleDataPartsVector(const MergeTreeTransactionPtr & txn) const;
    DataPartsVector getVisibleDataPartsVector(CSN snapshot_version, TransactionID current_tid) const;

    /// Returns all parts in specified partition
    DataPartsVector getVisibleDataPartsVectorInPartition(MergeTreeTransaction * txn, const String & partition_id, const DataPartsAnyLock & acquired_lock) const;
    DataPartsVector getVisibleDataPartsVectorInPartition(ContextPtr local_context, const String & partition_id, const DataPartsAnyLock & lock) const;
    DataPartsVector getVisibleDataPartsVectorInPartition(ContextPtr local_context, const String & partition_id) const;
    DataPartsVector getVisibleDataPartsVectorInPartitions(ContextPtr local_context, const std::unordered_set<String> & partition_ids) const;

    /// Return the number of marks in all parts
    size_t getTotalMarksCount() const;

    /// Returns a part in Active state with the given name or a part containing it. If there is no such part, returns nullptr.
    DataPartPtr getActiveContainingPart(const String & part_name) const;
    DataPartPtr getActiveContainingPart(const String & part_name, const DataPartsAnyLock & lock) const;
    DataPartPtr getActiveContainingPart(const MergeTreePartInfo & part_info) const;
    DataPartPtr getActiveContainingPart(const MergeTreePartInfo & part_info, DataPartState state, const DataPartsAnyLock & lock) const;

    /// Swap part with it's identical copy (possible with another path on another disk).
    /// If original part is not active or doesn't exist exception will be thrown.
    void swapActivePart(MergeTreeData::DataPartPtr part_copy, DataPartsLock &);

    /// Called by `swapActivePart` under the lock of the parts, before anything is changed, for the part that its copy
    /// on another disk replaces. Under `leader_election` the storage keeps the part, and so its directory, until the
    /// lease has recorded that the directory is going to be removed: see `releaseSourcesOfMovedParts`.
    virtual void onSourceOfMovedPartReplaced(const DataPartPtr & /*source*/) {}

    /// Under `leader_election`: lets go of the parts that `onSourceOfMovedPartReplaced` keeps, once the lease has
    /// recorded that their directories are going to be removed (see "Moves of parts between the disks" in
    /// `MergeTreeLeaderElection`). With `wait`, it waits for the write of the lease that records it.
    virtual void releaseSourcesOfMovedParts(bool /*wait*/) {}

    /// Returns the part with the given name and state or nullptr if no such part.
    DataPartPtr getPartIfExistsUnlocked(const String & part_name, const DataPartStates & valid_states, const DataPartsAnyLock & acquired_lock) const;
    DataPartPtr getPartIfExistsUnlocked(const MergeTreePartInfo & part_info, const DataPartStates & valid_states, const DataPartsAnyLock & acquired_lock) const;
    DataPartPtr getPartIfExists(const String & part_name, const DataPartStates & valid_states) const;
    DataPartPtr getPartIfExists(const MergeTreePartInfo & part_info, const DataPartStates & valid_states) const;

    bool checkPartCanBeRemoved(const MergeTreePartInfo & part_info);
    bool checkPartCanBeRemoved(const String & part_name);
    bool hasPartInAnyState(const String & part_name) const;

    /// Total size of active parts in bytes.
    size_t getTotalActiveSizeInBytes() const;
    size_t getTotalActiveSizeInRows() const;
    size_t getTotalUncompressedBytesInPatches() const;

    /// All-or-nothing aggregate of per-part `SerializationInfo::Data` for `column_name`:
    /// returns nullopt unless every part of `storage_snapshot` has exact stats (see `SparsityFilter.h`).
    std::optional<ColumnDefaultnessStats>
    getColumnDefaultnessStats(const String & column_name, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;

protected:
    /// Filters the parts of the query's storage snapshot to consult when aggregating whole-table column statistics.
    /// The base keeps the parts up to the block numbers allocated by a lightweight update, if the query is a part
    /// of one (`Context::getPartitionIdToMaxBlock`); `StorageReplicatedMergeTree` overrides this
    /// to also honor `select_sequential_consistency` the same way `totalRows` does.
    virtual DataPartsVector filterPartsForColumnDefaultnessStats(DataPartsVector parts, ContextPtr query_context) const;
public:

    size_t getAllPartsCount() const;
    size_t getActivePartsCount() const;
    size_t getOutdatedPartsCount() const;

    size_t getNumberOfOutdatedPartsWithExpiredRemovalTime() const;

    /// Returns a pair with: max number of parts in partition across partitions; sum size of parts inside that partition.
    /// (if there are multiple partitions with max number of parts, the sum size of parts is returned for arbitrary of them)
    std::pair<size_t, size_t> getMaxPartsCountAndSizeForPartitionWithState(DataPartState state) const;

    virtual std::pair<size_t, size_t> getMaxPartsCountAndSizeForPartition() const;
    virtual size_t getMaxOutdatedPartsCountForPartition() const;

    /// Whether background merges are still delayed after the startup, see `delay_merges_after_startup_seconds`.
    bool areMergesDelayedAfterStartup() const;

    /// Get min value of part->info.getDataVersion() for all active parts.
    /// Makes sense only for ordinary MergeTree engines because for them block numbering doesn't depend on partition.
    std::optional<Int64> getMinPartDataVersion() const;

    /// Returns all detached parts
    DetachedPartsInfo getDetachedParts() const;

    static void validateDetachedPartName(const String & name);

    void dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr context, std::optional<UInt64> admission_epoch = {});

    /// Under `leader_election`, throws `TABLE_IS_READ_ONLY` if the leader lease is no longer
    /// fresh (`mayMutateSharedStorage`). `DROP DETACHED` and `ATTACH` mutate the shared
    /// `detached/` namespace (prefix renames, `txn_version.txt*` removals, directory deletion)
    /// before the commit-time epoch fence, so each such side effect is re-fenced individually:
    /// a node that loses the lease mid-command must not keep mutating directories the new
    /// leader now owns. No-op for tables without `leader_election`.
    /// When `admission_epoch` is set, the side effect is additionally fenced by
    /// `assertWritableLeaderAtEpoch`: lease freshness alone is not enough, because a node that
    /// lost leadership and reacquired it as a NEW epoch has a fresh lease again, while the
    /// detached-namespace changes it is about to make belong to a command admitted under the
    /// previous epoch — and the command's own publish fence will reject it afterwards, leaving
    /// those permanent changes behind.
    /// `rollback`, when set, is the journal of the permanent changes this command already made to
    /// the shared `detached/` namespace; it only gates the test hook that simulates a lease going
    /// stale in the middle of such a sequence.
    void assertLeaseFreshForDetachedOperation(
        std::string_view action,
        const String & dir_name,
        std::optional<UInt64> admission_epoch = {},
        const DetachedNamespaceRollback * rollback = nullptr) const;

    /// Execute a merge of the specified parts to a temporary directory without committing.
    /// Used by OPTIMIZE ... DRY RUN PARTS.
    void optimizeDryRun(
        const Names & part_names,
        const StorageMetadataPtr & metadata_snapshot,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context);

    virtual void removeTemporaryPart(const MutableDataPartPtr & part) const;

    /// `pending_metadata_mutations_apply`: the pending `RENAME COLUMN` and `DROP COLUMN` of the table apply to the attached parts,
    /// so they decide which column of a part a table column reads.
    /// `admission_epoch`, when set, fences every permanent change of the shared `detached/`
    /// namespace made here (`ignored_` / `inactive_` renames, `attaching_` renames, stripping
    /// `txn_version.txt*`) against the leadership epoch that admitted the `ATTACH` command, not
    /// merely against lease freshness. See `assertLeaseFreshForDetachedOperation`.
    /// `detached_rollback`, when set, records those permanent changes so that a command rejected
    /// later (by the publish fence in the caller) undoes them. See `DetachedNamespaceRollback`.
    MutableDataPartsVector tryLoadPartsToAttach(
        const PartitionCommand & command,
        ContextPtr context,
        PartsTemporaryRename & renamed_parts,
        bool check_simple_aggregate_functions,
        bool pending_metadata_mutations_apply,
        std::optional<UInt64> admission_epoch = {},
        DetachedNamespaceRollback * detached_rollback = nullptr);

    /// The name that `ATTACH` gives to the directory of a detached part while it works with it: `attaching_<part>`.
    ///
    /// For a table with `leader_election` it is `attaching_epoch<name>_<part>`, where the name is the one of the
    /// leadership epoch that admitted the command (see `getLeadershipEpochName`). The part is published from this
    /// directory, and the object storage refuses the request if the directory has got another name meanwhile (see
    /// `renameTemporaryDirectoriesOfEarlierLeaders`), but it compares the contents of the object that keeps the
    /// name, not its history. A name that depended only on the part would come back when the next leader repeats
    /// the `ATTACH`, and the request of the former leader that arrives late would be accepted then. Nobody gives a
    /// name of a leadership epoch after its leader has lost the lease, so a name with it does not come back.
    String getDetachedDirectoryNameForAttach(const String & part_name, std::optional<UInt64> admission_epoch) const;

    /// Throws if the parts that `CLEAR COLUMN` of `_block_number` / `_block_offset` (see `isClearOfBlockColumns`) affects
    /// have unapplied patch parts.
    void assertNoPatchesForClearOfBlockColumns(const AlterCommand & command, ContextPtr local_context) const;

    bool assertNoPatchesForParts(const DataPartsVector & parts, const DataPartsVector & patches, std::string_view command, bool throw_on_error = true) const;

    /// Metadata mutations (RENAME/DROP COLUMN) are applied to a part on read, as alter conversions derived from the
    /// table's own mutation history, which a clone into another table leaves behind. Call on the SOURCE table of a
    /// cross-table clone. Refuses a part only if a column the table has would read through a lost conversion.
    void assertNoUnappliedMetadataMutationsForParts(
        const DataPartsVector & parts, const StorageMetadataPtr & metadata_snapshot, std::string_view command) const;

    /// If the table contains too many active parts, sleep for a while to give them time to merge.
    /// If until is non-null, wake up from the sleep earlier if the event happened.
    /// The decision to delay or throw is made according to settings 'parts_to_delay_insert' and 'parts_to_throw_insert'.
    /// With allow_delay = false, only the throw checks are performed and the function never sleeps:
    /// this is for a check on the query thread before the insert pipeline is built, where a sleep
    /// would run once per parallel sink stream instead of once per query.
    void delayInsertOrThrowIfNeeded(Poco::Event * until, const ContextPtr & query_context, bool allow_throw, bool allow_delay = true) const;

    /// If the table contains too many unfinished mutations, sleep for a while to give them time to execute.
    /// If until is non-null, wake up from the sleep earlier if the event happened.
    /// The decision to delay or throw is made according to settings 'number_of_mutations_to_delay' and 'number_of_mutations_to_throw'.
    void delayMutationOrThrowIfNeeded(Poco::Event * until, const ContextPtr & query_context) const;

    /// If the table contains too many uncompressed bytes in patches, throw an exception.
    void throwLightweightUpdateIfNeeded(UInt64 added_uncompressed_bytes) const;

    /// If the size of the table exceeds any of the limits from the 'max_table_size_rows',
    /// 'max_table_size_bytes_compressed', 'max_table_size_bytes_uncompressed' settings, throw an exception.
    /// The limit on the number of rows is checked against active data parts only, while the limits on the
    /// number of bytes are checked across all active and inactive data parts, because the purpose of these
    /// settings is to limit disk usage. Parts that are already accepted into the working set by a concurrent
    /// operation (in the 'PreActive' state) are counted as well.
    void throwIfTableSizeLimitsExceeded() const;

    /// The same, for an operation that adds a whole batch of parts at once and removes the parts covered by
    /// 'drop_range' only afterwards: `REPLACE PARTITION FROM` and `ATTACH PARTITION FROM` commit the new parts
    /// first, with block numbers above the range being dropped, and remove the destination partition later
    /// through `removePartsInRangeFromWorkingSet`. The parts being replaced are therefore not covered by any of
    /// the new parts and the per-part check cannot see them. The whole batch is accounted at once, and a
    /// replacement that is not larger than what it replaces is always allowed, exactly like a size-reducing
    /// merge or mutation, so that a table that has crossed a limit can be brought back under it.
    /// 'drop_range' is empty for `ATTACH PARTITION FROM`, which does not remove anything.
    void throwIfTableSizeLimitsExceededForReplacement(
        const DataPartsLock & parts_lock,
        const MutableDataPartsVector & added_parts,
        const std::optional<MergeTreePartInfo> & drop_range) const;

    /// For a table created with `CREATE TEMPORARY TABLE`, throws if adding 'added_parts' and removing the active parts
    /// covered by 'drop_range' would make the table exceed the `max_temporary_table_size_bytes_compressed` or
    /// `max_temporary_table_size_bytes_uncompressed` settings of 'query_context'. Used by the operations that add
    /// parts: `INSERT` (in `MergeTreeSink`), `ATTACH PART`, `ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`,
    /// `MOVE PARTITION TO TABLE`, `CREATE TEMPORARY TABLE ... CLONE AS` and `RESTORE`.
    void throwIfTemporaryTableSizeLimitsExceededForReplacement(
        const ContextPtr & query_context,
        const DataPartsLock & parts_lock,
        const MutableDataPartsVector & added_parts,
        const std::optional<MergeTreePartInfo> & drop_range) const;

    /// Renames temporary part to a permanent part and adds it to the parts set.
    /// It is assumed that the part does not intersect with existing parts.
    /// Adds the part in the PreActive state (the part will be added to the active set later with out_transaction->commit()).
    /// Returns true if part was added. Returns false if part is covered by bigger part.
    ///
    /// If 'check_table_size_limits' is set, throws if the table size exceeds the limits from the
    /// 'max_table_size_*' settings. It should be unset only when the part does not represent new data,
    /// e.g. on replicated fetches, which get the data that has been already accepted by another replica.
    bool renameTempPartAndAdd(
        MutableDataPartPtr & part,
        Transaction & transaction,
        DataPartsLock & lock,
        bool rename_in_transaction,
        bool check_table_size_limits = true);

    /// The same as renameTempPartAndAdd but the block range of the part can contain existing parts.
    /// Returns all parts covered by the added part (in ascending order).
    DataPartsVector renameTempPartAndReplace(
        MutableDataPartPtr & part,
        Transaction & out_transaction,
        bool rename_in_transaction,
        bool check_table_size_limits = true);
    DataPartsVector renameTempPartAndReplaceUnlocked(
        MutableDataPartPtr & part,
        DataPartsLock & lock,
        Transaction & out_transaction,
        bool rename_in_transaction,
        bool check_table_size_limits = true);

    /// Unlocked version of previous one. Useful when added multiple parts with a single lock.
    bool renameTempPartAndReplaceUnlocked(
        MutableDataPartPtr & part,
        Transaction & out_transaction,
        DataPartsLock & lock,
        bool rename_in_transaction,
        bool check_table_size_limits = true);

    /// Remove parts from working set immediately (without wait for background
    /// process). Transfer part state to temporary. Have very limited usage only
    /// for new parts which aren't already present in table.
    void removePartsFromWorkingSetImmediatelyAndSetTemporaryState(const DataPartsVector & remove);
    void removePartsFromWorkingSetImmediatelyAndSetTemporaryState(const DataPartsVector & remove, DataPartsLock & lock);

    /// Removes parts from the working set parts.
    /// Parts in add must already be in data_parts with PreActive, Active, or Outdated states.
    /// If clear_without_timeout is true, the parts will be deleted at once, or during the next call to
    /// clearOldParts (ignoring old_parts_lifetime).
    void outdateRemovedPartsLocally(const DataPartsVector & parts, DataPartsLock & lock);
    void removePartsFromWorkingSet(MergeTreeTransaction * txn, const DataPartsVector & remove, bool clear_without_timeout);
    void removePartsFromWorkingSet(MergeTreeTransaction * txn, const DataPartsVector & remove, bool clear_without_timeout, DataPartsLock & acquired_lock);

    /// Forgets the deduplication entries of a part whose transaction rolled back, so a retry of its INSERT is not a duplicate.
    virtual void dropDeduplicationOfRolledBackPart(const IMergeTreeDataPart & /*part*/) {}

    /// Removes all parts covered by drop_range from the working set parts and returns the ones that were active.
    /// Used in REPLACE PARTITION command.
    DataPartsVector removePartsInRangeFromWorkingSet(
        MergeTreeTransaction * txn, const MergeTreePartInfo & drop_range, DataPartsLock & lock, bool clear_without_timeout);

    DataPartsVector grabActivePartsToRemoveForDropRange(
        MergeTreeTransaction * txn, const MergeTreePartInfo & drop_range, const DataPartsAnyLock & lock);

    /// What happens to the data of a batch that is about to be removed without a transaction.
    enum class NonTransactionalRemovalKind
    {
        /// The data is discarded. A creation that was rolled back is fine to remove.
        Discard,
        /// The data is republished elsewhere, as in `MOVE PARTITION TO TABLE`. The creation must be
        /// committed: committing it in the destination cannot be taken back, so a creation that is
        /// still running (and may roll back) must not be moved.
        Republish,
    };

    /// Throws `SERIALIZATION_ERROR` if any of `parts` may not be removed without a transaction yet --
    /// either because the transaction that created it has not committed, or because another
    /// transaction is already removing it and holds its removal lock.
    ///
    /// `NonTransactionalRemovalLocks` already keeps a removal batch all-or-nothing, but `REPLACE
    /// PARTITION` and `MOVE PARTITION TO TABLE` commit their own new parts *before* removing the old
    /// ones, so a removal refused at that point leaves the partition half replaced or half moved.
    /// Those callers check here first, under the same parts lock they commit with.
    void checkPartsCanBeRemovedNonTransactionally(const DataPartsVector & parts, NonTransactionalRemovalKind kind) const;

    /// This wrapper is required to restrict access to parts in Deleting state
    class PartToRemoveFromZooKeeper
    {
        DataPartPtr part;
        bool was_active;

    public:
        explicit PartToRemoveFromZooKeeper(DataPartPtr && part_, bool was_active_ = true)
         : part(std::move(part_)), was_active(was_active_)
        {
        }

        /// It's safe to get name of any part
        [[nodiscard]] const String & getPartName() const { return part->name; }

        [[nodiscard]] DataPartPtr getPartIfItWasActive() const
        {
            return was_active ? part : nullptr;
        }
    };

    using PartsToRemoveFromZooKeeper = std::vector<PartToRemoveFromZooKeeper>;

    /// Same as above, but also returns list of parts to remove from ZooKeeper.
    /// It includes parts that have been just removed by these method
    /// and Outdated parts covered by drop_range that were removed earlier for any reason.
    /// With clear_without_timeout all these parts are removed without waiting for old_parts_lifetime.
    PartsToRemoveFromZooKeeper removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(
        MergeTreeTransaction * txn,
        const MergeTreePartInfo & drop_range,
        DataPartsLock & lock,
        bool create_empty_part = true,
        bool clone_to_detached = false,
        bool clear_without_timeout = true);

    /// Restores Outdated part and adds it to working set
    void restoreAndActivatePart(const DataPartPtr & part);

    /// Renames the part to detached/<prefix>_<part> and removes it from data_parts,
    //// so it will not be deleted in clearOldParts.
    /// NOTE: This method is safe to use only for parts which nobody else holds (like on server start or for parts which was not committed).
    /// For active parts it's unsafe because this method modifies fields of part (rename) while some other thread can try to read it.
    void forcefullyMovePartToDetachedAndRemoveFromMemory(const DataPartPtr & part, const String & prefix = "");

    /// This method should not be here, but async loading of Outdated parts is implemented in MergeTreeData
    virtual void forcefullyRemoveBrokenOutdatedPartFromZooKeeperBeforeDetaching(const String & /*part_name*/) {}

    /// Outdate broken part, set remove time to zero (remove as fast as possible) and make clone in detached directory.
    void outdateUnexpectedPartAndCloneToDetached(const DataPartPtr & part);

    /// If the part is Obsolete and not used by anybody else, immediately delete it from filesystem and remove from memory.
    bool tryRemovePartImmediately(DataPartPtr && part);

    /// Returns old inactive parts that can be deleted. At the same time removes them from the list of parts but not from the disk.
    /// If 'force' - don't wait for old_parts_lifetime.
    /// `may_be_used_by_other_servers`, if set, is called for every part that nothing else keeps, with the lock of the
    /// parts held: under `leader_election` the queries of the other servers hold their parts where this server cannot
    /// see them (see `MergeTreeLeaderElection`). Such a part is kept, also when `force` is set.
    using OutdatedPartPredicate = std::function<bool(const DataPartPtr &)>;
    DataPartsVector grabOldParts(bool force = false, const OutdatedPartPredicate & may_be_used_by_other_servers = {});

    /// Reverts the changes made by grabOldParts(), parts should be in Deleting state.
    void rollbackDeletingParts(const DataPartsVector & parts);

    /// Removes parts from data_parts, they should be in Deleting state
    void removePartsFinally(const MergeTreeData::DataPartsVector & parts, MergeTreeData::DataPartsVector * removed_parts = nullptr);

    /// Try to clear parts from filesystem.
    /// If we fail to remove some part and throw_on_error equal to `true` will throw an exception on the first failed part.
    /// `cleanup_epoch` is the leadership epoch (see `currentLeadershipEpoch`) sampled before the parts were selected
    /// for removal under `leader_election`: a part is removed only while this node still holds the lease in that epoch.
    void clearPartsFromFilesystemImpl(
        const DataPartsVector & parts, bool throw_on_error, NameSet * parts_failed_to_delete, std::optional<UInt64> cleanup_epoch = {});

    /// Remove parts from disk calling part->remove(). Can do it in parallel in case of big set of parts and enabled settings.
    /// Throw exception in case of errors.
    /// Otherwise, in non-parallel case will break and return.
    void clearPartsFromFilesystemImplMaybeInParallel(
        const DataPartsVector & parts_to_remove, NameSet * part_names_succeed, std::optional<UInt64> cleanup_epoch = {});

    /// Try to clear parts from filesystem.
    /// In case of error at some point for the rest of the parts its part's state is rollback Deleting - > Outdated.
    /// That allows to schedule them for deletion a bit later
    size_t clearPartsFromFilesystemAndRollbackIfError(
        const DataPartsVector & parts_to_delete, const String & parts_type, std::optional<UInt64> cleanup_epoch = {});

    /// Whether destructive background cleanup (removing outdated parts from the filesystem, ...)
    /// is currently allowed. Always true here; `StorageMergeTree` overrides it under
    /// `leader_election` with a leadership-lease freshness check. Removal loops re-check it
    /// before each part so that a lease that goes stale in the middle of a batch stops the
    /// deletion instead of letting a stale leader destroy data the new leader still serves.
    virtual bool canRunDestructiveCleanup() const { return true; }

    /// Root-level temporary directory prefixes used by periodic cleanup.
    /// Intentionally does not include `delete_tmp_`: active part removal owns those directories.
    static constexpr std::array<std::string_view, 2> ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_BACKGROUND_CLEANUP = {"tmp_", "tmp-fetch_"};

    /// Root-level temporary directory prefixes used by startup/drop recovery and by ownership checks.
    /// Includes `delete_tmp_` because it can be left by interrupted part removal.
    static constexpr std::array<std::string_view, 3> ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_RECOVERY = {"tmp_", "delete_tmp_", "tmp-fetch_"};

    /// Delete all directories which names begin with one of the valid prefixes.
    /// Must be called with locked lockForShare() because it's using relative_data_path.
    size_t clearOldTemporaryDirectories(
        size_t custom_directories_lifetime_seconds,
        std::span<const std::string_view> valid_prefixes = ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_BACKGROUND_CLEANUP);
    size_t clearOldTemporaryDirectories(const String & root_path, size_t custom_directories_lifetime_seconds, std::span<const std::string_view> valid_prefixes);

    /// Under `leader_election`, called by a node that has acquired the lease, after it has loaded the parts from a
    /// fresh listing of the shared storage and before it writes anything on behalf of its epoch.
    ///
    /// An earlier leader checks its lease before it publishes a part (renames its temporary directory to the name of
    /// the part), but the request can reach the object storage after this node has listed the directories: the part
    /// would then appear without this node knowing it, next to whatever this node has made of the parts that it
    /// replaces. A mutation of those parts on this node makes parts that neither cover that one nor are covered by it,
    /// and the table cannot be loaded.
    ///
    /// So every directory that an earlier leader could still publish is given another name here: the temporary
    /// directories of the table (to `delete_tmp_<name>_takeover<epoch>`, which the cleanup removes later),
    /// `detached/attaching_epoch<epoch>_<part>` of an unfinished `ATTACH` (back to `detached/<part>`) and
    /// `moving/<part>` of an unfinished move to another disk (to `moving/<part>_takeover<epoch>`), where `<epoch>`
    /// is the name of a leadership epoch (see `getLeadershipEpochName`), so the new names are not taken. None of
    /// these directories gets its former name again: the first and the last are never renamed back, and the name
    /// that `ATTACH` gives has the leadership epoch of the command (see `getDetachedDirectoryNameForAttach`). That
    /// matters, because the object storage compares the contents of the object that keeps the name of the
    /// directory, so a name that came back would make a request of an earlier leader acceptable again. A rename
    /// under a path shared
    /// with other servers is refused by the object storage if the directory is not the one that the renaming server
    /// knows (see `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setConditionalOnStoredState`), so
    /// - a publication that arrives after the rename made here changes nothing;
    /// - a publication that has arrived after the listing makes the rename here fail, the exception aborts the
    ///   takeover and ends this leadership epoch, and the next takeover lists the storage again and loads the part.
    /// A directory that an earlier leader creates after the listing cannot be published: its lease is checked after
    /// the directory is created, and this node holds the lease by then.
    /// A temporary directory that an operation of this server still works in (it was admitted in an earlier
    /// leadership epoch of this server) keeps its name: the operation is refused by its epoch, and it is not
    /// between the check of the epoch and the rename while the takeover runs (see `takeover_publication_mutex`).
    /// Returns the number of renamed directories.
    size_t renameTemporaryDirectoriesOfEarlierLeaders();

    size_t clearEmptyParts();

    DeleteBitmapSnapshotPtr makeDeleteBitmapSnapshot(const ContextPtr & local_context) const;

    UniqueKeyTxnManager & uniqueKeyTxnManager() const;

    /// Whether `part` holds the only copy of some other part's kills, in which case no removal
    /// path may take it. The overload taking a lock is for a caller that already holds one.
    bool isPinnedByDeleteBitmap(const IMergeTreeDataPart & part) const;
    bool isPinnedByDeleteBitmap(const IMergeTreeDataPart & part, const DataPartsAnyLock & lock) const;
    bool isVisibleToAnyReader(const MergeTreePartInfo & info, const DataPartsAnyLock & lock) const;

    /// Announce a part's directory to the bitmap store, which indexes the sidecars in it.
    void loadUniqueKeyBitmaps(const DataPartPtr & part);

    /// Forget the bitmap-store bookkeeping of parts that have left the part set.
    void dropUniqueKeyBitmaps(const DataPartsVector & parts);
    void dropUniqueKeyBitmaps(const DataPartsVector & parts, const DataPartsAnyLock & lock);

    /// The engine's part of a UNIQUE KEY write.
    virtual std::unique_ptr<PartitionLock> createUniqueKeyPartitionLock(const String & partition_id);
    /// Allocates the block of `part`, or finds that insert deduplication already has it.
    virtual std::unique_ptr<BlockAllocation> allocateUniqueKeyBlock(
        IMergeTreeDataPart & part, const std::vector<DeduplicationHash> & deduplication_hashes, const MergeTreeTransactionPtr & txn);
    /// Makes `part` Active under `txn`, not yet visible to other transactions.
    virtual void publishUniqueKeyPart(
        MutableDataPartPtr & part,
        const std::vector<DeduplicationHash> & deduplication_hashes,
        const MergeTreeTransactionPtr & txn,
        const ContextPtr & context);

    void deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr context) override;

    /// Moves to outdated state patch parts that do not need to be applied to regular parts.
    virtual size_t clearUnusedPatchParts();

    /// After the call to dropAllData() no method can be called.
    /// Deletes the data directory and flushes the uncompressed blocks cache and the marks cache.
    void dropAllData();

    /// With the `table_disk` setting the table directory is the root of the disk, which `dropAllData` does not remove
    /// recursively, so the files that the engine keeps there (besides the parts and the directories it removes by
    /// name) would survive the drop and get loaded by the next table created on the same disk. Called for each
    /// writable disk after the parts are removed, so that a failed drop can still be retried or undone with them.
    virtual void removeOwnFilesInDiskRootOnDrop(const DiskPtr & /*disk*/) {}

    /// This flag is for hardening and assertions.
    bool all_data_dropped = false;

    /// Drop data directories if they are empty. It is safe to call this method if table creation was unsuccessful.
    void dropIfEmpty();

    /// Moves the entire data directory. Flushes the uncompressed blocks cache
    /// and the marks cache. Must be called with locked lockExclusively()
    /// because changes relative_data_path.
    void rename(const String & new_table_path, const StorageID & new_table_id) override;

    /// Also rename log names.
    void renameInMemory(const StorageID & new_table_id) override;

    /// Check if the ALTER can be performed:
    /// - all needed columns are present.
    /// - all type conversions can be done.
    /// - columns corresponding to primary key, indices, sign, sampling expression, summed columns, and date are not affected.
    /// If something is wrong, throws an exception.
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    /// the half of checkAlterIsPossible that depends only on metadata and settings, without the
    /// transient guards. lets a caller ask whether a command is eligible at all
    void checkAlterEligibility(const AlterCommands & commands, ContextPtr context, bool check_unfinished_mutation_reads = false) const;

    /// Throws if a column TTL is set on a column that a key reads, directly or through a subcolumn.
    static void checkColumnTTLsForKeyColumns(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata & old_metadata);

    /// Throws if a `Nested` structure has arrays that merges of this mode can give different sizes, because a `SimpleAggregateFunction`
    /// array is aggregated on its own. The arrays share one stream of sizes (setting `share_nested_offsets`).
    /// With `old_columns`, a structure is allowed if each of its arrays was already in such a structure with the same type.
    static void checkSimpleAggregateFunctionArraysInNested(
        MergingParams::Mode mode, const ColumnsDescription & columns, const ColumnsDescription * old_columns);

    /// Throws if an element of the sorting, primary or sampling key, of a skip index or of the sorting key of a projection that
    /// stores the column is not the column itself but has the name of a stored column: writes and key analysis address columns
    /// by name, so one would be used for the other.
    /// With `old_metadata`, only an element that it does not have already is refused.
    static void checkKeyExpressionNamesForCollision(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata * old_metadata);

    /// Throws if a table or column TTL rule has a part with the name of a stored column, so that evaluating it would use
    /// one in place of the other (`TTLDescription::columns_named_like_expressions`). With `old_metadata`, only a pair that
    /// it does not have already is refused.
    static void checkTTLExpressionNamesForCollision(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata * old_metadata);

    /// Throws if a `TTL ... GROUP BY ... SET` assigns some but not all arrays of a `Nested` structure, whose arrays share their
    /// sizes. With `old_metadata`, a structure that the same rule already violates is skipped.
    static void checkTTLGroupBySetOfNestedArrays(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata * old_metadata);

    /// Throws if a lossy codec applies to the dictionary stream of a `LowCardinality` column.
    /// Only for a definition written now: an existing table with such a column must still load and replicate.
    static void checkLossyCodecOnLowCardinality(const ColumnsDescription & columns);

    static void checkVectorSimilarityIndexIsAllowed(const MergingParams & merging_params, const MergeTreeSettings & settings);

    /// Throw exception if command is some kind of DROP command (drop column, drop index, etc) or rename command
    /// and we have unfinished mutation which need this column to finish.
    void checkDropOrRenameCommandDoesntAffectInProgressMutations(
        const AlterCommand & command, const std::map<std::string, MutationCommands> & unfinished_mutations, ContextPtr context) const;

    /// A pending `CLEAR COLUMN` is applied when the part is read, so no unfinished mutation ahead of it may read the column.
    /// The same holds for an ALTER that takes away an array of a `Nested` whose sizes another member may need.
    void checkAlterDoesntReorderInProgressMutationReads(
        const AlterCommands & commands,
        const std::map<std::string, MutationCommands> & unfinished_mutations,
        const StorageInMemoryMetadata & old_metadata,
        const StorageInMemoryMetadata & new_metadata,
        ContextPtr context) const;

    /// Return mapping unfinished mutation name -> Mutation command
    virtual std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const = 0;

    /// Checks if the Mutation can be performed.
    /// (currently no additional checks: always ok)
    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;

    /// Checks that partition name in all commands is valid
    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr local_context) const override;

    /// Change MergeTreeSettings
    void changeSettings(
        const ASTPtr & new_settings,
        AlterLockHolder & table_lock_holder,
        bool run_sanity_checks = true);

    /// Settings applied on top of the definition settings at runtime only, never stored in the metadata.
    /// Engaged also when empty for a storage that has such settings, so that removed ones are reverted.
    virtual std::optional<SettingsChanges> getRuntimeSettingsOverrides() const { return {}; }

    /// Checks that the settings can change from `current_changes` to `new_changes`, both full lists of the changed settings.
    /// `new_settings` are the effective settings after the change.
    void checkSettingsChange(
        SettingsChanges current_changes,
        SettingsChanges new_changes,
        const MergeTreeSettings & new_settings,
        ContextPtr local_context,
        bool disk_setting_changed) const;

    std::pair<String, bool> getNewImplicitStatisticsTypes(const StorageInMemoryMetadata & new_metadata, const MergeTreeSettings & old_settings) const;
    static void verifySortingKey(const KeyDescription & sorting_key);

    /// True iff the resolved sorting key (column list or data types) differs between two metadata snapshots.
    static bool sortingKeyChanged(const KeyDescription & old_sorting_key, const KeyDescription & new_sorting_key);

    /// Should be called if part data is suspected to be corrupted.
    /// Has the ability to check all other parts
    /// which reside on the same disk of the suspicious part.
    virtual void reportBrokenPart(MergeTreeData::DataPartPtr data_part) const;

    /// TODO (alesap) Duplicate method required for compatibility.
    /// Must be removed.
    static ASTPtr extractKeyExpressionList(const ASTPtr & node)
    {
        return DB::extractKeyExpressionList(node);
    }

    /** Create local backup (snapshot) for parts with specified prefix.
      * Backup is created in directory clickhouse_dir/shadow/i/, where i - incremental number,
      *  or if 'with_name' is specified - backup is created in directory with specified name.
      */
    PartitionCommandsResultInfo freezePartition(
        const ASTPtr & partition,
        const String & with_name,
        ContextPtr context,
        TableLockHolder & table_lock_holder);

    /// Freezes all parts.
    PartitionCommandsResultInfo freezeAll(
        const String & with_name,
        ContextPtr context,
        TableLockHolder & table_lock_holder);

    /// Unfreezes particular partition.
    PartitionCommandsResultInfo unfreezePartition(
        const ASTPtr & partition,
        const String & backup_name,
        ContextPtr context,
        TableLockHolder & table_lock_holder);

    /// Unfreezes all parts.
    PartitionCommandsResultInfo unfreezeAll(
        const String & backup_name,
        ContextPtr context,
        TableLockHolder & table_lock_holder);

    /// Extract data from the backup and put it to the storage. `admission_epoch` is the leadership
    /// epoch (see `currentLeadershipEpoch`) the caller sampled together with its admission check,
    /// BEFORE this method reads any backup metadata: every later stage of the restore - the
    /// non-empty-table check, each part copy, the detaching of broken parts and the final publish -
    /// is fenced to it, so a lease lost and reacquired at any point after admission fails closed
    /// instead of restoring into a table an interim leader may have changed meanwhile. The
    /// `restoreDataFromBackup` override of each concrete storage samples it; nothing here does.
    void restoreDataFromBackupAtEpoch(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions, UInt64 admission_epoch);

    /// Returns true if the storage supports backup/restore for specific partitions.
    bool supportsBackupPartition() const override { return true; }

    /// Moves partition to specified Disk
    void movePartitionToDisk(const ASTPtr & partition, const String & name, bool moving_part, ContextPtr context, UInt64 admission_epoch);

    /// Moves partition to specified Volume
    void movePartitionToVolume(const ASTPtr & partition, const String & name, bool moving_part, ContextPtr context, UInt64 admission_epoch);

    /// Moves partition to specified Table
    void movePartitionToTable(const PartitionCommand & command, ContextPtr query_context);

    /// Checks that Partition could be dropped right now
    /// Otherwise - throws an exception with detailed information.
    /// We do not use mutex because it is not very important that the size could change during the operation.
    void checkPartitionCanBeDropped(const ASTPtr & partition, ContextPtr local_context);

    void checkPartCanBeDropped(const String & part_name, ContextPtr local_context);

    Pipe alterPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartitionCommands & commands,
        ContextPtr query_context) override;

    size_t getColumnCompressedSize(const std::string & name) const
    {
        /// Always keep locks order parts_lock -> sizes_lock
        auto parts_lock = readLockParts();
        std::unique_lock sizes_lock(columns_and_secondary_indices_sizes_mutex);
        calculateColumnAndSecondaryIndexSizesLazily(parts_lock, sizes_lock);
        const auto it = column_sizes.find(name);
        return it == std::end(column_sizes) ? 0 : it->second.data_compressed;
    }

    ColumnSizeByName getColumnSizes() const override
    {
        /// Always keep locks order parts_lock -> sizes_lock
        auto parts_lock = readLockParts();
        std::unique_lock sizes_lock(columns_and_secondary_indices_sizes_mutex);
        calculateColumnAndSecondaryIndexSizesLazily(parts_lock, sizes_lock);
        return column_sizes;
    }

    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override;

    IndexSizeByName getSecondaryIndexSizes() const override
    {
        /// Always keep locks order parts_lock -> sizes_lock
        auto parts_lock = readLockParts();
        std::unique_lock sizes_lock(columns_and_secondary_indices_sizes_mutex);
        calculateColumnAndSecondaryIndexSizesLazily(parts_lock, sizes_lock);
        return secondary_index_sizes;
    }

    IndexSize getPrimaryIndexSize() const
    {
        /// Always keep locks order parts_lock -> sizes_lock
        auto parts_lock = readLockParts();
        std::unique_lock sizes_lock(columns_and_secondary_indices_sizes_mutex);
        calculateColumnAndSecondaryIndexSizesLazily(parts_lock, sizes_lock);
        return primary_index_size;
    }

    /// For ATTACH/DETACH/DROP/FORGET PARTITION.
    String getPartitionIDFromQuery(const ASTPtr & ast, ContextPtr context, const DataPartsLock * acquired_lock = nullptr) const;
    std::unordered_set<String> getPartitionIDsFromQuery(const ASTs & asts, ContextPtr context) const;
    /// Returns the set of partition IDs affected by mutation commands.
    /// nullopt means all partitions are affected. An empty set means zero partitions are affected.
    /// `commands_run_in_background` tells how the commands will be interpreted: an ALTER mutation
    /// runs asynchronously with a context derived from the background context, while a lightweight
    /// update interprets its commands in the foreground with the submitting context. The predicate
    /// analysis must run in the matching context, otherwise it accepts or rejects predicates the
    /// execution would treat differently.
    /// If `analyzed_partition_ids` is not null, it receives the partition IDs whose parts every
    /// predicate-pruned command actually analyzed (the intersection of the per-command local parts
    /// snapshots). A caller that widens the result with externally visible partitions must widen
    /// only with partitions absent from this set: a partition the pruner analyzed and ruled out
    /// must not be re-added, and a partition it could not have seen must not be skipped.
    std::optional<std::set<String>> getPartitionIdsAffectedByCommands(
        const MutationCommands & commands,
        ContextPtr query_context,
        bool commands_run_in_background,
        std::unordered_set<String> * analyzed_partition_ids) const;

    /// Analyze the predicate and return partition IDs that cannot be pruned away.
    /// Returns nullopt if pruning is not possible (e.g. no partition key, predicate doesn't reference it,
    /// or an error occurred during analysis). An empty set means zero partitions are affected.
    /// If `analyzed_partition_ids` is not null, it receives the partition IDs of all parts in the
    /// snapshot the pruner iterated (both kept and pruned ones).
    std::optional<std::set<String>> getPartitionIdsPrunedByPredicate(
        const ASTPtr & predicate,
        ContextPtr query_context,
        bool command_runs_in_background,
        std::unordered_set<String> * analyzed_partition_ids) const;

    /// Returns set of partition_ids of all Active parts
    std::unordered_set<String> getAllPartitionIds() const;

    /// Extracts MergeTreeData of other *MergeTree* storage
    ///  and checks that their structure suitable for ALTER TABLE ATTACH PARTITION FROM
    /// Tables structure should be locked.
    /// A different partition key is an error unless `allow_different_partition_key` is set. A caller that sets it
    /// must check `hasSamePartitionKey`, and find the partition of every part with `getPartitionOfAdoptedParts`
    /// if the partition keys are different.
    MergeTreeData & checkStructureAndGetMergeTreeData(
        const StoragePtr & source_table, const StorageMetadataPtr & src_snapshot, const StorageMetadataPtr & my_snapshot,
        bool allow_different_partition_key = false) const;
    MergeTreeData & checkStructureAndGetMergeTreeData(
        IStorage & source_table, const StorageMetadataPtr & src_snapshot, const StorageMetadataPtr & my_snapshot,
        bool allow_different_partition_key = false) const;

    /// Whether the partition keys of two tables have the same definition.
    static bool hasSamePartitionKey(const StorageInMemoryMetadata & lhs, const StorageInMemoryMetadata & rhs);

    /// The partition in `ALTER TABLE ... ATTACH PARTITION ... FROM` is a partition of the source table. It matters
    /// if the source table has a different partition key: its partitions are parsed with that key. Returns the
    /// source table in this case, and nullptr if the command is another one or the partition keys are the same.
    std::shared_ptr<const MergeTreeData> tryGetSourceTableWithDifferentPartitionKey(const PartitionCommand & command, ContextPtr local_context) const;

    /// Level for a part adopted from `source_data` (ATTACH/REPLACE PARTITION FROM, CLONE AS,
    /// MOVE PARTITION TO TABLE). Preserve the source level only when this table merges parts
    /// identically; otherwise reset to 0 so FINAL/OPTIMIZE re-merge the lone part instead of
    /// trusting it as already-merged (issue #106798).
    UInt32 getLevelForAdoptedPart(const MergeTreeData & source_data, UInt32 source_level) const
    {
        return merging_params.hasSameMergeSemantics(source_data.merging_params) ? source_level : 0;
    }

    /// `adopted_partition` is the partition of this table for a part of a table with a different partition key
    /// (see `getPartitionOfAdoptedParts`). It replaces the partition of the source part in the clone.
    std::pair<MergeTreeData::MutableDataPartPtr, scope_guard> cloneAndLoadDataPart(
        const MergeTreeData::DataPartPtr & src_part,
        const String & tmp_part_prefix,
        const MergeTreePartInfo & dst_part_info,
        const StorageMetadataPtr & metadata_snapshot,
        const IDataPartStorage::ClonePartParams & params,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        bool must_on_same_disk,
        const MergeTreePartition * adopted_partition = nullptr);

    /// Clone part for shared merge tree
    MergeTreeData::MutableDataPartPtr cloneAndLoadDataPartOnSameDiskTransacitonal(
        const MergeTreeData::DataPartPtr & src_part,
        const String & tmp_part_prefix,
        const MergeTreePartInfo & dst_part_info,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings);

    virtual std::vector<MergeTreeMutationStatus> getMutationsStatus() const = 0;

    /// Returns true if table can create new parts with adaptive granularity
    /// Has additional constraint in replicated version
    virtual bool canUseAdaptiveGranularity() const;

    /// Get constant pointer to storage settings.
    /// Copy this pointer into your scope and you will get consistent settings.
    /// When `settings_changes` is provided, apply the overrides on top of the table settings.
    MergeTreeSettingsPtr getSettings(const SettingsChanges * settings_changes = nullptr) const;

    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const override;

    /// Whether the per-part metadata version is stored in the engine's metadata storage instead of
    /// the on-disk `metadata_version.txt` file. When true, the file is not written for new parts.
    virtual bool storesMetadataVersionInPartAttributes() const { return false; }

    String getRelativeDataPath() const { return relative_data_path; }

    /// Get table path on disk
    String getFullPathOnDisk(const DiskPtr & disk) const;

    /// Looks for detached part on all disks,
    /// returns pointer to the disk where part is found or nullptr (the second function throws an exception)
    DiskPtr tryGetDiskForDetachedPart(const String & part_name) const;
    DiskPtr getDiskForDetachedPart(const String & part_name) const;

    /// True if detached/<dir_name> exists on one of the disks getDetachedParts() enumerates, i.e. the
    /// name is already taken in the namespace ATTACH PARTITION resolves against.
    bool isDetachedNameTakenOnEnumerableDisk(const String & dir_name) const;

    bool storesDataOnDisk() const override { return !isStaticStorage(); }
    Strings getDataPaths() const override;

    /// Reserves space at least 1MB.
    ReservationPtr reserveSpace(UInt64 expected_size) const;

    /// Reserves space at least 1MB on specific disk or volume.
    static ReservationPtr reserveSpace(UInt64 expected_size, SpacePtr space);
    static ReservationPtr tryReserveSpace(UInt64 expected_size, SpacePtr space);

    /// Reserves space at least 1MB preferring best destination according to `ttl_infos`.
    ReservationPtr reserveSpacePreferringTTLRules(
        const StorageMetadataPtr & metadata_snapshot,
        UInt64 expected_size,
        const IMergeTreeDataPart::TTLInfos & ttl_infos,
        time_t time_of_move,
        size_t min_volume_index = 0,
        bool is_insert = false,
        DiskPtr selected_disk = nullptr) const;

    ReservationPtr tryReserveSpacePreferringTTLRules(
        const StorageMetadataPtr & metadata_snapshot,
        UInt64 expected_size,
        const IMergeTreeDataPart::TTLInfos & ttl_infos,
        time_t time_of_move,
        size_t min_volume_index = 0,
        bool is_insert = false,
        DiskPtr selected_disk = nullptr) const;

    /// Reserves space for the part based on the distribution of "big parts" in the same partition.
    /// Parts with estimated size larger than `min_bytes_to_rebalance_partition_over_jbod` are
    /// considered as big. The priority is lower than TTL. If reservation fails, return nullptr.
    /// `time_of_move` is the moment the move TTL rules are evaluated at; 0 means the local clock.
    ReservationPtr balancedReservation(
        const StorageMetadataPtr & metadata_snapshot,
        size_t part_size,
        size_t max_volume_index,
        const String & part_name,
        const MergeTreePartInfo & part_info,
        MergeTreeData::DataPartsVector covered_parts,
        std::optional<CurrentlySubmergingEmergingTagger> * tagger_ptr,
        const IMergeTreeDataPart::TTLInfos * ttl_infos,
        bool is_insert = false,
        time_t time_of_move = 0);

    /// Choose disk with max available free space
    /// Reserves 0 bytes
    ReservationPtr makeEmptyReservationOnLargestDisk() const { return getStoragePolicy()->makeEmptyReservationOnLargestDisk(); }

    Disks getDisks() const { return getStoragePolicy()->getDisks(); }

    std::map<std::string, DiskPtr> getDistinctDisksForParts(const DataPartsVector & parts_list) const;

    /// Returns a snapshot of mutations that probably will be applied on the fly to parts during reading.
    virtual MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const = 0;

    /// Per-partition promoters for streaming reads.
    virtual CursorPromotersMap buildPromoters() = 0;
    void triggerStreamingSubscriptionEnrichment() const;

    /// Computes snapshot-related part statistics in a single pass:
    /// min metadata version, per-partition min data version, and whether any part has a lightweight delete mask.
    struct PartsSnapshotInfo
    {
        Int64 min_metadata_version = -1;
        PartitionIdToMinBlockPtr min_data_versions;
        bool has_lightweight_delete_parts = false;
    };

    static PartsSnapshotInfo getPartsSnapshotInfo(const DataPartsVector & parts);

    /// The metadata mutations that a reader applies on the fly to `parts`, up to the metadata version of `metadata_snapshot`.
    MutationsSnapshotPtr getMutationsSnapshotForParts(const DataPartsVector & parts, const StorageMetadataPtr & metadata_snapshot) const;

    /** For every command that names partitions (`... IN PARTITION p`), resolves the partition ids into
      * `MutationCommand::partition_ids`, so that the per-part command selection of a mutations snapshot
      * can respect the scope without evaluating anything itself.
      *
      * A partition expression is arbitrary user SQL (`getPartitionIDFromQuery` ends in
      * `evaluateConstantExpression`, and the expression may even contain a subquery over the table
      * being read), so it is resolved exactly once - when the mutation entry is created - and never
      * while a storage snapshot is being built. The expression is also replaced in `ast_text` with the
      * `ID '...'` it resolved to, so the persisted entry pins the partitions: loading it again after a
      * restart or on another replica resolves the same ids and evaluates nothing. Only the commands that
      * have a partition are parsed, so an entry of the ordinary kind pays nothing here.
      *
      * With @only_pinned, which is used when a persisted entry is read back, only the commands whose
      * partitions are all named as `ID '...'` are resolved; a partition expression of an entry created
      * by an older version is left unresolved and is not evaluated.
      */
    void resolvePartitionIdsOfScopedCommands(MutationCommands & commands, ContextPtr local_context, bool only_pinned = false) const;

    /// Return alter conversions for part which must be applied on fly.
    static AlterConversionsPtr getAlterConversionsForPart(
        const MergeTreeDataPartPtr & part,
        const MutationsSnapshotPtr & mutations,
        const ContextPtr & query_context
#if CLICKHOUSE_CLOUD
        , const EnabledMaskingPoliciesPtr & enabled_masking_policies
#endif
        );

#if CLICKHOUSE_CLOUD
    /// Commands that apply the enabled masking policies on the fly.
    static MutationCommands getMaskingPolicyCommands(const StorageID & storage_id, const EnabledMaskingPoliciesPtr & enabled_masking_policies);
#endif

    /// Returns destination disk or volume for the TTL rule according to current storage policy.
    SpacePtr getDestinationForMoveTTL(const TTLDescription & move_ttl) const;

    /// Whether INSERT of a data part which is already expired should move it immediately to a volume/disk declared in move rule.
    bool shouldPerformTTLMoveOnInsert(const SpacePtr & move_destination) const;

    /// Checks if given part already belongs destination disk or volume for the
    /// TTL rule.
    bool isPartInTTLDestination(const TTLDescription & ttl, const IMergeTreeDataPart & part) const;

    /// Get count of total merges with TTL in MergeList (system.merges) for all
    /// tables (not only current table).
    /// Method is cheap and doesn't require any locks.
    size_t getTotalMergesWithTTLInMergeList() const;

    constexpr static auto EMPTY_PART_TMP_PREFIX = "tmp_empty_";

    /// `metadata_snapshot` must come from the source part being covered
    /// (via `getMetadataSnapshotForEmptyPart`) so patch parts get patch-part metadata.
    /// For a part in a patch partition, `patch_part_index` must be seeded from a covered or
    /// sibling part (see `PatchPartIndex::cloneEmpty`) to keep the partition uniform.
    /// Metadata for an empty part that covers or replaces `source_part`. For a patch part it is the
    /// synthetic patch-part metadata stamped with the metadata version of `source_part`: the synthetic
    /// metadata alone carries version 0, and an empty patch at version 0 would drag the version of every
    /// patch merged with it down to 0, so a pending `RENAME COLUMN` would be applied to the merged patch
    /// on read again.
    static StorageMetadataPtr getMetadataSnapshotForEmptyPart(const IMergeTreeDataPart & source_part);

    std::pair<MergeTreeData::MutableDataPartPtr, scope_guard> createEmptyPart(
        MergeTreePartInfo & new_part_info, const MergeTreePartition & partition,
        const String & new_part_name, const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeTransactionPtr & txn,
        std::optional<PatchPartIndex> patch_part_index) const;

    MergeTreeDataFormatVersion format_version;

    /// Merging params - what additional actions to perform during merge.
    const MergingParams merging_params;

    bool is_custom_partitioned = false;

    /// Used only for old syntax tables. Never changes after init.
    Int64 minmax_idx_date_column_pos = -1; /// In a common case minmax index includes a date column.
    Int64 minmax_idx_time_column_pos = -1; /// In other cases, minmax index often includes a dateTime column.

    /// Get expression on columns for which part-level min-max index will be calculated.
    static ExpressionActionsPtr getMinMaxExpr(const StorageInMemoryMetadata & metadata,
                                              const MergeTreeSettingsPtr & data_settings,
                                              const ExpressionActionsSettings & expr_settings);
    /// Get the columns covered by the part-level min-max index.
    static NamesAndTypesList getMinMaxColumns(const StorageInMemoryMetadata & metadata, const MergeTreeSettingsPtr & data_settings, MergeTreePartMinMaxIndexColumns up_to);
    static NamesAndTypesList getMinMaxColumns(const StorageInMemoryMetadata & metadata, const MergeTreeSettingsPtr & data_settings);

    ExpressionActionsPtr
    getPrimaryKeyAndSkipIndicesExpression(const StorageMetadataPtr & metadata_snapshot, const MergeTreeIndices & indices) const;
    /// `use_index_expression` selects skip index expressions by result name; without it all of them are used.
    ExpressionActionsPtr getSortingKeyAndSkipIndicesExpression(
        const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeIndices & indices,
        const std::function<bool(const String &)> & use_index_expression = {}) const;
    /// Returns nullptr when no expression is selected.
    ExpressionActionsPtr getSkipIndicesExpression(
        const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeIndices & indices,
        const std::function<bool(const String &)> & use_index_expression = {}) const;

    struct PartCompressionCodec
    {
        CompressionCodecPtr codec;
        bool is_explicit_recompression = false; /// True if `codec` comes from a `RECOMPRESS` TTL entry and is not `Default`.
    };

    /// Get compression codec for part according to `RECOMPRESS` TTL rules from `metadata_snapshot`,
    /// the `default_compression_codec` setting, or the <compression> section from config.xml, in that order.
    PartCompressionCodec getCompressionCodecForPart(
        const StorageMetadataPtr & metadata_snapshot,
        size_t part_size_compressed,
        const IMergeTreeDataPart::TTLInfos & ttl_infos,
        time_t current_time) const;

    /// Every codec that `getCompressionCodecForPart` can return for a part of the table.
    std::vector<CompressionCodecPtr> getPossibleCompressionCodecsForParts(const StorageMetadataPtr & metadata_snapshot) const;

    std::shared_ptr<QueryIdHolder> getQueryIdHolder(const String & query_id, UInt64 max_concurrent_queries) const;

    /// Record current query id where querying the table. Throw if there are already `max_queries` queries accessing the same table.
    /// Returns false if the `query_id` already exists in the running set, otherwise return true. Either way the
    /// caller owns a reference to the id and must release it with `removeQueryId`.
    bool insertQueryIdOrThrow(const String & query_id, size_t max_queries) const;
    bool insertQueryIdOrThrowNoLock(const String & query_id, size_t max_queries) const TSA_REQUIRES(query_id_set_mutex);

    /// Remove current query id after query finished.
    void removeQueryId(const String & query_id) const;
    void removeQueryIdNoLock(const String & query_id) const TSA_REQUIRES(query_id_set_mutex);

    static const Names virtuals_useful_for_filter;

    /// Construct a sample block of virtual columns.
    Block getHeaderWithVirtualsForFilter(const StorageMetadataPtr & metadata) const;

    /// Construct a block consisting only of possible virtual columns for part pruning.
    Block getBlockWithVirtualsForFilter(
        const StorageMetadataPtr & metadata, const RangesInDataParts & parts, bool ignore_empty = false) const;

    /// In merge tree we do inserts with several steps. One of them:
    /// X. write part to temporary directory with some temp name
    /// Y. rename temporary directory to final name with correct block number value
    /// As temp name MergeTree use just ordinary in memory counter or the deterministic name of
    /// the produced part, but in some cases it can be useful to add additional token in temp name
    /// to avoid collisions on FS (e.g. `StorageMergeTree` under `leader_election`, where several
    /// server processes create temporary names under the same shared data path).
    virtual std::string getPostfixForTempPartName() const { return ""; }

    /// For generating names of temporary parts during insertion.
    SimpleIncrement insert_increment;

    std::atomic_bool has_non_adaptive_index_granularity_parts = false;

    /// True if at least one part contains a lightweight delete mask.
    /// Used as a fallback in `supportsTrivialCountOptimization` when
    /// no storage snapshot is available (e.g. from `StorageMerge`).
    mutable std::atomic_bool has_lightweight_delete_parts = false;

    /// Parts that currently moving from disk/volume to another.
    /// This set have to be used with `currently_processing_in_background_mutex`.
    /// Moving may conflict with merges and mutations, but this is OK, because
    /// if we decide to move some part to another disk, than we
    /// assuredly will choose this disk for containing part, which will appear
    /// as result of merge or mutation.
    DataParts currently_moving_parts;

    /// Mutex for currently_moving_parts
    mutable std::mutex moving_parts_mutex;

    /// Used for streaming queries registration.
    mutable StreamSubscriptionManager subscription_manager;

    PinnedPartUUIDsPtr getPinnedPartUUIDs() const;

    /// Last-resort guard for the post-vtable-demotion window of STID 3631-4165;
    /// derived overrides are always picked in normal operation.
    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;

    /// Schedules job to move parts between disks/volumes and so on.
    bool scheduleDataMovingJob(BackgroundJobsAssignee & assignee) override;
    bool areBackgroundMovesNeeded() const;

    /// Schedules continuation jobs for in-fly streaming queries.
    bool scheduleStreamingJob(BackgroundJobsAssignee & assignee) override;

    /// Lock part in zookeeper for shared data in several nodes
    /// Overridden in StorageReplicatedMergeTree
    virtual void lockSharedData(const IMergeTreeDataPart &, bool = false, std::optional<HardlinkedFiles> = {}) const {} /// NOLINT

    /// Unlock shared data part in zookeeper
    /// Overridden in StorageReplicatedMergeTree
    virtual std::pair<bool, NameSet> unlockSharedData(const IMergeTreeDataPart &) const { return std::make_pair(true, NameSet{}); }

    /// Fetch part only if some replica has it on shared storage like S3
    /// Overridden in StorageReplicatedMergeTree
    virtual MutableDataPartPtr tryToFetchIfShared(const IMergeTreeDataPart &, const DiskPtr &, const String &) { return nullptr; }

    /// Check shared data usage on other replicas for detached/frozen part
    /// Remove local files and remote files if needed
    virtual bool removeDetachedPart(DiskPtr disk, const String & path, const String & part_name);

    virtual String getTableSharedID() const { return ""; }

    /// Store metadata for replicated tables
    /// Do nothing for non-replicated tables
    virtual void createAndStoreFreezeMetadata(DiskPtr disk, DataPartPtr part, String backup_part_path) const;

    /// Parts that currently submerging (merging to bigger parts) or emerging
    /// (to be appeared after merging finished). These two variables have to be used
    /// with `currently_submerging_emerging_mutex`.
    DataParts currently_submerging_big_parts;
    std::map<String, EmergingPartInfo> currently_emerging_big_parts;
    /// Mutex for currently_submerging_parts and currently_emerging_parts
    mutable std::mutex currently_submerging_emerging_mutex;

    /// Used for freezePartitionsByMatcher and unfreezePartitionsByMatcher
    using MatcherFn = std::function<bool(const String &)>;

    /// Returns an object that protects temporary directory from cleanup
    scope_guard getTemporaryPartDirectoryHolder(const String & part_dir_name) const;

    /// Removes a temporary part directory, keeping shared zero-copy blobs that other replicas may
    /// still reference (same rule for the background cleaner and for the reclaim below).
    void removeSharedTemporaryDirectory(const DiskPtr & disk, const String & relative_path) const;

    /// Removes a leftover of an interrupted operation at `relative_data_path / part_dir_name`, if any.
    /// The name must be claimed, and temporary (starts with "tmp", no '/'), so payload directories such
    /// as "detached/<dir>" can never be reclaimed by mistake. Runs before the part storage is built.
    void reclaimStaleTemporaryPartDirectory(const DiskPtr & disk, const String & part_dir_name) const;

    /// Claims the name (exclusive, throws a `LOGICAL_ERROR` exception if already claimed), reclaims a
    /// leftover, and returns the guard releasing the claim. Callers that know the name is collision-free
    /// (e.g. from a Keeper-allocated block number) pass `may_have_leftover = false` to skip the probe.
    scope_guard claimTemporaryPartDirectory(const DiskPtr & disk, const String & part_dir_name, bool may_have_leftover = true) const;

    /// A root scope of temporary data of a part write on `disk`, in a directory of its own in the table's data directory,
    /// beside the parts rather than inside one. The directory is claimed as a temporary one, so that the cleanup of old
    /// temporary directories skips it while it is in use, and the scope removes it when destroyed.
    TemporaryDataOnDiskScopePtr createPartDiskTemporaryDataScope(const DiskPtr & disk, const TemporaryDataOnDiskSettings & settings) const;

    /// Throws if the current query is cancelled or exceeds `max_execution_time`, whatever its `timeout_overflow_mode`.
    void waitForOutdatedPartsToBeLoaded() const;
    void waitForUnexpectedPartsToBeLoaded() const;
    bool canUsePolymorphicParts() const;

    void triggerBackgroundOperations();

    /// Returns cached metadata snapshot of a patch part that contains the following columns.
    PatchPartMetadata getPatchPartMetadata(const IMergeTreeDataPart & patch_part, ContextPtr local_context) const;

    /// Returns the effective sorting key for applying a v2 patch part:
    /// the longest common prefix of the patch's persisted sorting key and the table's current sorting key,
    /// and whether rows with equal values of that key are sorted by `(_block_number, _block_offset)` in the patch.
    std::pair<std::shared_ptr<const KeyDescription>, bool> getPatchPartSortingKey(const IMergeTreeDataPart & patch_part) const;

    static MergingParams getMergingParamsForPatchParts();

    /// Whether a new lightweight update can be executed. In addition to `supportsPatchParts`, it requires
    /// `enable_block_number_column` and `enable_block_offset_column` to be enabled in the definition of the table
    /// and not only by the server configuration: only then it is known that all parts were written with them.
    /// It also requires that no column is named like a patch part virtual column.
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override;

    /// Whether the table may have patch parts, according to the settings in effect.
    std::expected<void, PreformattedMessage> supportsPatchParts() const;

    /// Whether the setting is enabled in the definition of the table (the SETTINGS clause), under any of its names.
    static bool isSettingEnabledInDefinition(const StorageInMemoryMetadata & metadata, std::string_view setting_name);

    /// Whether a lightweight update may change @updated_columns: it does not recalculate the TTL infos
    /// of the parts it patches, so it must not change a column that a TTL expression depends on.
    static std::expected<void, PreformattedMessage> supportsLightweightUpdateOfColumns(
        const StorageInMemoryMetadata & metadata, const NameSet & updated_columns, const ContextPtr & query_context);

    /// TODO: make enabled by default in the next release if no problems found.
    bool allowRemoveStaleMovingParts() const;

    /// Generate DAG filters based on query info (for PK analysis)
    static struct ActionDAGNodes getFiltersForPrimaryKeyAnalysis(const InterpreterSelectQuery & select);

    /// Estimate the number of rows to read based on primary key analysis (which could be very rough)
    /// It is used to make a decision whether to enable parallel replicas (distributed processing) or not and how
    /// many to replicas to use
    UInt64 estimateNumberOfRowsToRead(
        ContextPtr query_context, const StorageSnapshotPtr & storage_snapshot, const SelectQueryInfo & query_info) const;

    bool initializeDiskOnConfigChange(const std::set<String> & /*new_added_disks*/) override;

    /// `produced_partition_key`, when given, is the key that computes and persists the stored partition
    /// values, which can differ from the declared `PARTITION BY` (@sa
    /// `MergeTreePartition::adjustPartitionKey`); `_partition_value` is then typed so it can hold them.
    static VirtualColumnsDescription createVirtuals(
        const KeyDescription * partition_key, const KeyDescription * produced_partition_key = nullptr);

    /// Same, deriving the produced key. Use wherever `_partition_value` is materialized from a part.
    static VirtualColumnsDescription createVirtuals(
        const KeyDescription * partition_key, const ColumnsDescription & columns, const ContextPtr & local_context);

    /// Load/unload primary keys of all data parts
    void loadPrimaryKeys() const;
    void unloadPrimaryKeys();

    /// Unloads primary keys of outdated parts that are not used by any query.
    /// Returns the number of parts for which index was unloaded.
    size_t unloadPrimaryKeysAndClearCachesOfOutdatedParts();

    /// Removes the entries of the data parts of this table from the vector similarity index cache.
    void clearVectorSimilarityIndexCache() const;

protected:
    friend class IMergeTreeDataPart;
    friend class MergeTreeDataMergerMutator;
    friend struct ReplicatedMergeTreeTableMetadata;
    friend class StorageReplicatedMergeTree;
    friend class MergeTreeDataWriter;
    friend class MergeTask;
    friend class MutateTask;
    friend class IPartMetadataManager;
    friend class IMergedBlockOutputStream; // for access to log
    friend struct DataPartsLock; // for access to shared_parts_list/shared_ranges_in_parts
    friend class VersionMetadata; // for access to log
    friend class VersionMetadataOnDisk; // for access to log
    friend class VersionMetadataOnKeeper; // for access to log
    friend class MutationsState; // for access to log
    friend class UniqueKeyDenseIndexOps; // for access to log + data_parts_by_info
    friend class DeleteBitmapStore; // for access to outdated_data_parts_loading_finished

    bool require_part_metadata;

    /// Called from Transaction::commit to verify the instance is allowed to commit changes.
    /// Overridden in StorageMergeTree to check leader election status.
    virtual void assertCanCommitTransaction() const {}

    /// Relative path data, changes during rename for ordinary databases use
    /// under lockForShare if rename is possible.
    String relative_data_path;

    /// Parts the replication queue says the table has or will have; `clearUnusedPatchParts` keeps the patches they need.
    virtual std::vector<MergeTreePartInfo> getQueuedPartInfos() const { return {}; }

private:
    /// Columns and secondary indices sizes can be calculated lazily.
    mutable std::mutex columns_and_secondary_indices_sizes_mutex;
    mutable bool are_columns_and_secondary_indices_sizes_calculated = false;
    /// Current column sizes in compressed and uncompressed form.
    mutable ColumnSizeByName column_sizes;
    /// Current secondary index sizes in compressed and uncompressed form.
    mutable IndexSizeByName secondary_index_sizes;
    mutable IndexSize primary_index_size;

protected:
    void loadPartAndFixMetadataImpl(MergeTreeData::MutableDataPartPtr part, ContextPtr local_context) const;

    void unregisterFromMergeSelection(const MergeTreeSettingsPtr & settings);

    void invalidateColumnAndSecondaryIndexSizesUnlocked() const;

    void resetColumnSizes()
    {
        std::lock_guard sizes_lock(columns_and_secondary_indices_sizes_mutex);
        column_sizes.clear();
        secondary_index_sizes.clear();
        primary_index_size = {};
        are_columns_and_secondary_indices_sizes_calculated = false;
    }

private:
    /// `SharedPartColumns::describeColumns` of the stored columns, plus the `share_nested_offsets` value
    /// the bundle was built with (readers compare its descriptions against the live setting).
    struct SharedPartColumnsCacheKey
    {
        std::reference_wrapper<const String> interning_key;
        bool collect_nested;
    };
    struct SharedPartColumnsCacheKeyHash
    {
        size_t operator()(const SharedPartColumnsCacheKey & key) const noexcept;
    };
    struct SharedPartColumnsCacheKeyEqual
    {
        bool operator()(const SharedPartColumnsCacheKey & lhs, const SharedPartColumnsCacheKey & rhs) const
        {
            return lhs.collect_nested == rhs.collect_nested && lhs.interning_key.get() == rhs.interning_key.get();
        }
    };
    mutable AggregatedMetrics::GlobalSum shared_part_columns_metric_handle;
    mutable SharedMutex shared_part_columns_cache_mutex;
    /// Interning cache for the schema-derived metadata shared across data parts (see SharedPartColumns.h).
    /// The key references the `interning_key` member of the bundle it maps to, so it is stored only once
    /// per entry; the bundle is always alive while its entry exists because the cache holds a strong
    /// reference.
    mutable std::unordered_map<SharedPartColumnsCacheKey, SharedPartColumnsPtr, SharedPartColumnsCacheKeyHash, SharedPartColumnsCacheKeyEqual>
        shared_part_columns_cache TSA_GUARDED_BY(shared_part_columns_cache_mutex);

    /// Returns the interned reference to the cache entry to be evicted when no part uses it anymore.
    /// Only `SharedPartColumnsHolder` may call it, so the reference accounting cannot be bypassed.
    void releaseSharedPartColumns(SharedPartColumnsPtr shared_part_columns) const;
    friend class SharedPartColumnsHolder;

public:
    /// Returns a holder of the shared metadata bundle for parts storing exactly these columns,
    /// building and interning it on first request. The holder returns the reference to the cache
    /// when it is destroyed or reassigned, so unused entries are evicted (see SharedPartColumns.h).
    SharedPartColumnsHolder getSharedPartColumnsForColumns(const NamesAndTypesList & columns) const;
    size_t getColumnsDescriptionsCacheSize() const;

protected:
    /// The table's unique-key write surface: partition locks, the delete-bitmap store, and the
    /// commit protocol that uses them. Null on a table without a unique key, and constructed once
    /// in the constructor rather than on first use -- every caller already sits behind
    /// `hasUniqueKey()`, so there is nothing for a lazy path to protect.
    std::unique_ptr<UniqueKeyTxnManager> unique_key_txn_manager;

    /// Engine-specific methods
    BrokenPartCallback broken_part_callback;

    AtomicLogger log;

    /// Storage settings.
    /// Use get and set to receive readonly versions.
    MultiVersion<MergeTreeSettings> storage_settings;

    /// Used to determine which UUIDs to send to root query executor for deduplication.
    mutable SharedMutex pinned_part_uuids_mutex;
    PinnedPartUUIDsPtr pinned_part_uuids;

    /// True if at least one part was created/removed with transaction.
    mutable std::atomic_bool transactions_enabled = false;

    std::atomic_bool data_parts_loading_finished = false;

    /// Work with data parts

    struct TagByInfo{};
    struct TagByStateAndInfo{};

    void initializeDirectoriesAndFormatVersion(const std::string & relative_data_path_, bool attach, const std::string & date_column_name, bool need_create_directories = true);

    static const MergeTreePartInfo & dataPartPtrToInfo(const DataPartPtr & part)
    {
        return part->info;
    }

    static DataPartStateAndInfo dataPartPtrToStateAndInfo(const DataPartPtr & part)
    {
        return {part->getState(), part->info};
    }

    using DataPartsIndexes = boost::multi_index_container<DataPartPtr,
        boost::multi_index::indexed_by<
            /// Index by Info
            boost::multi_index::ordered_unique<
                boost::multi_index::tag<TagByInfo>,
                boost::multi_index::global_fun<const DataPartPtr &, const MergeTreePartInfo &, dataPartPtrToInfo>
            >,
            /// Index by (State, Info), is used to obtain ordered slices of parts with the same state
            boost::multi_index::ordered_unique<
                boost::multi_index::tag<TagByStateAndInfo>,
                boost::multi_index::global_fun<const DataPartPtr &, DataPartStateAndInfo, dataPartPtrToStateAndInfo>,
                LessStateDataPart
            >
        >
    >;

    /// Current set of data parts.
    /// On updates shared_parts_list/shared_ranges_in_parts should be reset (will be updated in getPossiblySharedVisibleDataPartsRanges())
    mutable DB::SharedMutex data_parts_mutex;

    /// Notified when parts transition out of PreActive state (via Transaction::commit or rollback).
    /// Used by waitForPreActivePartsInRange to avoid a race between INSERT and DROP_RANGE.
    mutable std::condition_variable_any preactive_parts_cv;

    DataPartsIndexes data_parts_indexes;
    DataPartsIndexes::index<TagByInfo>::type & data_parts_by_info;
    DataPartsIndexes::index<TagByStateAndInfo>::type & data_parts_by_state_and_info;

    /// A readonly shared copy of the `data_parts_by_state_and_info`, so we don't need to copy it for every query
    /// Pointer may only be updated if you have a DataPartsLock
    /// Pointer may only be shared if you have a DataPartsSharedLock
    mutable DataPartsVectorPtr shared_parts_list;
    /// Same as above, but this time caching a copy of RangesInDataParts
    mutable RangesInDataPartsPtr shared_ranges_in_parts;

    /// Mutex for critical sections which alter set of parts
    /// It is like truncate, drop/detach partition
    mutable std::mutex operation_with_data_parts_mutex;

    /// Serialization info accumulated among all active parts.
    /// It changes only when set of parts is changed and is
    /// protected by @data_parts_mutex.
    SerializationInfoByName serialization_hints{{}};

    /// Cached metadata used to read patch parts, by the structure hash from their partition id.
    /// Bounded by the number of distinct structures of patch parts.
    mutable std::mutex patch_parts_metadata_mutex;
    mutable std::unordered_map<String, PatchPartMetadata> patch_parts_metadata_cache;

    /// Cached effective sorting keys for applying v2 patch parts.
    /// An effective key is a prefix of the table's current sorting key, so it is identified by its size.
    /// Invalidated on ALTER: the effective key depends on the table's current sorting key.
    mutable std::mutex patch_parts_sorting_keys_mutex;
    mutable std::map<size_t, std::shared_ptr<const KeyDescription>> patch_parts_sorting_keys_cache;

    MergeTreePartsMover parts_mover;

    /// UNIQUE KEY - sidecar lifecycle helper (load-time SST rebuild).
    /// Constructed unconditionally; methods are no-ops on non-UK tables.
    std::unique_ptr<UniqueKeyDenseIndexOps> unique_key_dense_index_ops;

    /// Executors are common for both ReplicatedMergeTree and plain MergeTree
    /// but they are being started and finished in derived classes, so let them be protected.
    ///
    /// Why there are two executors, not one? Or an executor for each kind of operation?
    /// It is historically formed.
    /// Another explanation is that moving operations are common for Replicated and Plain MergeTree classes.
    /// Task that schedules this operations is executed with its own timetable and triggered in a specific places in code.
    /// And for ReplicatedMergeTree we don't have LogEntry type for this operation.
    mutable BackgroundJobsAssignee background_operations_assignee;
    mutable BackgroundJobsAssignee background_moves_assignee;
    mutable BackgroundJobsAssignee background_streaming_assignee;

    /// Strongly connected with two fields above.
    /// Every task that is finished will ask to assign a new one into an executor.
    /// These callbacks will be passed to the constructor of each task.
    IExecutableTask::TaskResultCallback common_assignee_trigger;
    IExecutableTask::TaskResultCallback moves_assignee_trigger;

    using DataPartIteratorByInfo = DataPartsIndexes::index<TagByInfo>::type::iterator;
    using DataPartIteratorByStateAndInfo = DataPartsIndexes::index<TagByStateAndInfo>::type::iterator;

    std::ranges::subrange<DataPartIteratorByStateAndInfo> getDataPartsStateRange(DataPartState state, DataPartKind kind) const
    {
        auto [begin, end] = data_parts_by_state_and_info.equal_range(DataPartStateAndKind{state, kind}, LessStateDataPart());
        return {begin, end};
    }

    std::ranges::subrange<DataPartIteratorByStateAndInfo> getDataPartsStateRange(DataPartState state) const
    {
        auto [begin, end] = data_parts_by_state_and_info.equal_range(state, LessStateDataPart());
        return {begin, end};
    }

    std::ranges::subrange<DataPartIteratorByInfo> getDataPartsPartitionRange(const String & partition_id) const
    {
        auto [begin, end] = data_parts_by_info.equal_range(PartitionID(partition_id), LessDataPart());
        return {begin, end};
    }

    std::optional<UInt64> totalRowsByPartitionPredicateImpl(
        const ActionsDAG & filter_actions_dag, ContextPtr context, const RangesInDataParts & parts, const DeleteBitmapSnapshot * uk_read_snapshot = nullptr) const;

    /// Throws for an OPTIMIZE a UNIQUE KEY table does not run: on a table with TTL, or DEDUPLICATE.
    static void checkUniqueKeyOptimizeIsPossible(const StorageInMemoryMetadata & metadata, bool deduplicate);

    static decltype(auto) getStateModifier(DataPartState state)
    {
        return [state] (const DataPartPtr & part) { part->setState(state); };
    }

    void modifyPartState(DataPartIteratorByStateAndInfo it, DataPartState state, DataPartsLock & /* parts_lock */)
    {
        if (!data_parts_by_state_and_info.modify(it, getStateModifier(state)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't modify {}", (*it)->getNameWithState());
    }

    void modifyPartState(DataPartIteratorByInfo it, DataPartState state, DataPartsLock & /* parts_lock */)
    {
        if (!data_parts_by_state_and_info.modify(data_parts_indexes.project<TagByStateAndInfo>(it), getStateModifier(state)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't modify {}", (*it)->getNameWithState());
    }

    void modifyPartState(const DataPartPtr & part, DataPartState state, DataPartsLock & /* parts_lock */)
    {
        auto it = data_parts_by_info.find(part->info);
        if (it == data_parts_by_info.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} doesn't exist (info: {})", part->name, part->info.getPartNameForLogs());

        if ((*it).get() != part.get())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot modify part state {} (info: {}) to {}, because there is another copy of the same part in {} state", part->name, part->info.getPartNameForLogs(), state, (*it)->getNameWithState());

        if (!data_parts_by_state_and_info.modify(data_parts_indexes.project<TagByStateAndInfo>(it), getStateModifier(state)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't modify {}", (*it)->getNameWithState());
    }

    /// Used to serialize calls to grabOldParts.
    std::mutex grab_old_parts_mutex;
    /// The same for clearOldTemporaryDirectories.
    std::mutex clear_old_temporary_directories_mutex;
    /// The same for unloadPrimaryKeysAndClearCachesOfOutdatedParts.
    std::mutex unload_primary_key_mutex;

    /// `alter_effective_settings`, when non-null, is the MergeTree settings the table WILL have
    /// after the operation (used only by `checkAlterIsPossible`, which runs before the live
    /// settings are updated). When null the live `getSettings()` is used. See the block in
    /// `checkProperties` validating `enable_block_number_column` / `enable_block_offset_column`.
    void checkProperties(
        const StorageInMemoryMetadata & new_metadata,
        const StorageInMemoryMetadata & old_metadata,
        bool is_stored_definition,
        bool allow_empty_sorting_key,
        bool allow_nullable_key_,
        ContextPtr local_context,
        const MergeTreeSettings * alter_effective_settings = nullptr,
        bool is_projection = false) const;

    /// The `allow_nullable_key` value that `checkProperties` gets on this table's own paths.
    bool allowNullableKey() const { return allow_nullable_key; }

    /// Checks the columns of the table and the columns of its projections. A collision that must not throw is logged.
    void checkColumnFilenamesForCollision(
        const StorageInMemoryMetadata & metadata, const MergeTreeSettings & settings, bool throw_on_error, bool throw_on_projection_error) const;

    /// Runs the same metadata validation as `setProperties` but without publishing
    /// `new_metadata`. Lets `alter()` validate against freshly changed settings before
    /// the durable commit.
    void checkMetadataProperties(
        const StorageInMemoryMetadata & new_metadata,
        const StorageInMemoryMetadata & old_metadata,
        ContextPtr local_context) const;

    void setProperties(
        const StorageInMemoryMetadata & new_metadata,
        const StorageInMemoryMetadata & old_metadata,
        bool is_stored_definition = false,
        ContextPtr local_context = nullptr);

    /// The part of `setProperties` that runs after `new_metadata` is published.
    void updateCachesAfterMetadataPublish(
        const StorageInMemoryMetadata & new_metadata,
        const StorageInMemoryMetadata & old_metadata);

    /// Same as `setProperties`, but publishes the metadata and rebuilds `serialization_hints` under one `parts_lock`:
    /// a committing part reads both under that lock and must not see new column types with old-typed hints.
    void setPropertiesAndResetSerializationHints(
        const StorageInMemoryMetadata & new_metadata,
        const StorageInMemoryMetadata & old_metadata,
        bool attach = false,
        ContextPtr local_context = nullptr);

    void checkMinMaxIndexForJSON(const IndexDescription & index) const;

    void checkPartitionKeyAndInitMinMax(const StorageInMemoryMetadata & new_metadata);

    void checkTTLExpressions(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata & old_metadata) const;

    void checkStoragePolicy(const StoragePolicyPtr & new_storage_policy) const;

    void validateFormatVersion(const DiskPtr & disk) const;
    bool containsTableDataOnNewDisk(const DiskPtr & disk) const;

    /// Calculates column and secondary indexes sizes in compressed form for the current state of data_parts. Call with data_parts mutex under lock.
    void calculateColumnAndSecondaryIndexSizesImpl(DataPartsLock & parts_lock) const;

    /// Similar to above but should be called before accessing column and secondary indexes sizes for possible lazy calculation.
    /// Call it with data_parts mutex under a shared lock, and columns_and_secondary_indices_sizes_mutex mutex under a unique lock.
    void calculateColumnAndSecondaryIndexSizesLazily(DataPartsSharedLock & parts_lock, std::unique_lock<std::mutex> & sizes_lock) const;

    /// Adds or subtracts the contribution of the part to compressed column and secondary indexes sizes.
    void addPartContributionToColumnAndSecondaryIndexSizes(const DataPartPtr & part) const;
    void addPartContributionToColumnAndSecondaryIndexSizesUnlocked(const DataPartPtr & part) const;
    void removePartContributionToColumnAndSecondaryIndexSizes(const DataPartPtr & part) const;

    /// If there is no part in the partition with ID `partition_id`, returns empty ptr. Should be called under the lock.
    DataPartPtr getAnyPartInPartition(const String & partition_id, const DataPartsAnyLock & data_parts_lock) const;

    /// Return parts in the Active set that are covered by the new_part_info or the part that covers it.
    /// Will check that the new part doesn't already exist and that it doesn't intersect existing part.
    DataPartsVector getActivePartsToReplace(
        const MergeTreePartInfo & new_part_info,
        const String & new_part_name,
        DataPartPtr & out_covering_part,
        const DataPartsAnyLock & data_parts_lock) const;

    DataPartsVector getCoveredOutdatedParts(
        const DataPartPtr & part,
        DataPartsLock & data_parts_lock) const;

    /// Whether the empty part `part` still covers parts that are not removed from the storage yet, so it
    /// must be kept as the retirement marker for them: `Outdated` parts, and under `leader_election` also
    /// `Deleting` ones.
    bool hasCoveredRetiredParts(const DataPartPtr & part, DataPartsLock & data_parts_lock) const;

    struct PartHierarchy
    {
        DataPartPtr duplicate_part;
        DataPartsVector covering_parts;
        DataPartsVector covered_parts;
        DataPartsVector intersected_parts;
    };

    PartHierarchy getPartHierarchy(
        const MergeTreePartInfo & part_info,
        DataPartState state,
        const DataPartsAnyLock & /* data_parts_lock */) const;

    /// Checks whether the column is in the primary key, possibly wrapped in a chain of functions with single argument.
    bool isPrimaryOrMinMaxKeyColumnPossiblyWrappedInFunctions(const ASTPtr & node, const StorageMetadataPtr & metadata_snapshot) const;

    /// Common part for |freezePartition()| and |freezeAll()|.
    PartitionCommandsResultInfo freezePartitionsByMatcher(MatcherFn matcher, const String & with_name, ContextPtr context);
    PartitionCommandsResultInfo unfreezePartitionsByMatcher(MatcherFn matcher, const String & backup_name, ContextPtr context);

    // Partition helpers
    bool canReplacePartition(const DataPartPtr & src_part) const;
    void checkTableCanBeDropped(ContextPtr query_context) const override;
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;

    /// Tries to drop parts in background without any waits or throwing exceptions in case of errors.
    virtual void dropPartsNoWaitNoThrow(const Strings & part_names) = 0;

    /// Drops the parts that a cleanup selected: the empty parts (`only_empty`) or the unused patch parts.
    /// Returns the number of the dropped parts. The parts are released before the outdated parts are cleaned up,
    /// so the caller must not keep them either if they are to be removed right away.
    /// `cleanup_epoch` is the leadership epoch (see `currentLeadershipEpoch`) sampled before the parts were selected.
    /// The epoch and the identity of the parts matter only under `leader_election`, where a name identifies a part
    /// only within one leadership epoch, see the override in `StorageMergeTree`; otherwise this is
    /// `dropPartsNoWaitNoThrow` for the names of the parts.
    virtual size_t dropPartsSelectedByCleanup(DataPartsVector && parts, UInt64 cleanup_epoch, bool only_empty);

    virtual void dropPart(const String & part_name, bool detach, ContextPtr context) = 0;
    virtual void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) = 0;
    virtual PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) = 0;
    virtual void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) = 0;
    virtual void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) = 0;

    virtual void fetchPartition(
        const ASTPtr & partition,
        const StorageMetadataPtr & metadata_snapshot,
        const String & from,
        bool fetch_part,
        ContextPtr query_context);

    virtual void forgetPartition(const ASTPtr & partition, ContextPtr context);

    virtual void movePartitionToShard(const ASTPtr & partition, bool move_part, const String & to, ContextPtr query_context);

    void writePartLog(
        PartLogElement::Type type,
        const ExecutionStatus & execution_status,
        UInt64 elapsed_ns,
        const String & new_part_name,
        const DataPartPtr & result_part,
        const DataPartsVector & source_parts,
        const MergeListEntry * merge_entry,
        std::shared_ptr<ProfileEvents::Counters::Snapshot> profile_counters,
        const Strings & mutation_ids,
        const std::map<String, UInt64> & projections_duration_ms);

    /// Writes a RemovePart event to system.part_log for each of the parts. Best-effort: a failed
    /// write is logged, never thrown, so it cannot fail the removal or, in dropAllData(), replace
    /// the exception the drop itself is reporting.
    void writePartRemovalLog(const DataPartsVector & parts) const;

    /// If part is assigned to merge or mutation (possibly replicated)
    /// Should be overridden by children, because they can have different
    /// mechanisms for parts locking
    virtual bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const = 0;

    struct PartBackupEntries
    {
        String part_name;
        UInt128 part_checksum{}; /// same as MinimalisticDataPartChecksums::hash_of_all_files
        BackupEntries backup_entries;
    };
    using PartsBackupEntries = std::vector<PartBackupEntries>;

    /// Makes backup entries to backup the parts of this table.
    PartsBackupEntries backupParts(const DataPartsVector & data_parts, const String & data_path_in_backup, const BackupSettings & backup_settings, const ContextPtr & local_context);

    class RestoredPartsHolder;

    /// Restores the parts of this table from backup. `admission_epoch` is carried into
    /// `RestoredPartsHolder` and fences every restore task and the final publish; see
    /// `restoreDataFromBackupAtEpoch`.
    void restorePartsFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions, UInt64 admission_epoch);
    void restorePartFromBackup(std::shared_ptr<RestoredPartsHolder> restored_parts_holder, const MergeTreePartInfo & part_info, const String & part_path_in_backup, bool detach_if_broken) const;
    MutableDataPartPtr loadPartRestoredFromBackup(
        const String & part_name,
        const DiskPtr & disk,
        const String & temp_part_dir,
        bool detach_if_broken,
        UInt64 admission_epoch) const;

    /// Attaches restored parts to the storage. `query_context` is the context of the `RESTORE` query. `admission_epoch` is the leadership epoch sampled
    /// when the restore was admitted (see `currentLeadershipEpoch`); the publish must be fenced to
    /// that same epoch so a lease lost and reacquired during the restore fails closed instead of
    /// publishing under the new lease. Ignored by storages without `leader_election`.
    virtual void attachRestoredParts(
        MutableDataPartsVector && parts,
        const ContextPtr & query_context,
        const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info,
        UInt64 admission_epoch) = 0;

    /// Aggregates the active parts' serialization infos for `storage_columns` without publishing.
    SerializationInfoByName buildSerializationHints(const ColumnsDescription & storage_columns, const DataPartsLock & lock) const;

    void resetSerializationHints(const DataPartsLock & lock);

    template <typename AddedParts, typename RemovedParts>
    void updateSerializationHints(const AddedParts & added_parts, const RemovedParts & removed_parts, const DataPartsLock & lock);

    SerializationInfoByName getSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const override;

    /** A structure that explicitly represents a "merge tree" of parts
     *  which is implicitly presented by min-max block numbers and levels of parts.
     *  The children of node are parts which are covered by parent part.
     *  This tree provides the order of loading of parts.
     *
     *  We start to traverse tree from the top level and load parts
     *  corresponding to nodes. If part is loaded successfully then
     *  we stop traversal at this node. Otherwise part is broken and we
     *  traverse its children and try to load covered parts which will
     *  replace broken covering part. Unloaded nodes represent outdated parts
     *  and they are pushed to background task and loaded asynchronously.
     */
    class PartLoadingTree
    {
    public:
        struct Node
        {
            Node(const MergeTreePartInfo & info_, const String & name_, const DiskPtr & disk_)
                : info(info_), name(name_), disk(disk_)
            {
            }

            const MergeTreePartInfo info;
            const String name;
            const DiskPtr disk;

            bool is_loaded = false;
            /// Set from the ancestor that loaded `Active` and therefore covers this part.
            bool covering_part_is_non_transactional = false;
            String covering_part_name;
            std::map<MergeTreePartInfo, std::shared_ptr<Node>> children;

            /// Under `leader_election`, the identity of the directory (see `getPartSharedStorageIncarnation`)
            /// when the part was queued for the asynchronous loading of outdated parts. The request keeps only
            /// the name and the disk, so the directory can be replaced by another one with the same name before
            /// the load runs; the load compares the identity of what it read with this one.
            bool has_queued_shared_storage_incarnation = false;
            std::optional<String> queued_shared_storage_incarnation;
        };

        struct PartLoadingInfo
        {
            PartLoadingInfo(const MergeTreePartInfo & info_, const String & name_, const DiskPtr & disk_)
                : info(info_), name(name_), disk(disk_)
            {
            }

            /// Store name explicitly because it cannot be easily
            /// retrieved from info in tables with old syntax.
            MergeTreePartInfo info;
            String name;
            DiskPtr disk;
        };

        using NodePtr = std::shared_ptr<Node>;
        using PartLoadingInfos = std::vector<PartLoadingInfo>;

        /// Builds a tree from the list of part infos.
        /// @param relative_data_path - path to the table data directory on disks,
        ///   used to check for transaction metadata when parts intersect.
        static PartLoadingTree build(PartLoadingInfos nodes, const String & relative_data_path);

        /// Traverses a tree and call @func on each node.
        /// If recursive is false traverses only the top level.
        template <typename Func>
        void traverse(bool recursive, Func && func);

    private:
        /// NOTE: Parts should be added in descending order of their levels
        /// because rearranging tree to the new root is not supported.
        void add(const MergeTreePartInfo & info, const String & name, const DiskPtr & disk);
        std::unordered_map<String, NodePtr> root_by_partition;
        String relative_data_path;
    };

    using PartLoadingTreeNodes = std::vector<PartLoadingTree::NodePtr>;

    struct LoadPartResult
    {
        bool is_broken = false;
        /// Set together with `part->is_duplicate` when the already indexed part with the same part info is stored in
        /// the same directory, i.e. it is not another copy, and removing the duplicate would remove the indexed part.
        bool is_duplicate_of_own_directory = false;
        /// The directory is not the one the request described (`expected_shared_storage_incarnation` of
        /// `loadDataPart`): the part was neither indexed nor checked, and must not be removed.
        bool is_replaced_directory = false;
        std::optional<size_t> size_of_part;
        MutableDataPartPtr part;
    };

    mutable std::mutex outdated_data_parts_mutex;
    mutable std::condition_variable outdated_data_parts_cv;

    BackgroundSchedulePoolTaskHolder outdated_data_parts_loading_task;
    PartLoadingTreeNodes outdated_unloaded_data_parts TSA_GUARDED_BY(outdated_data_parts_mutex);
    bool outdated_data_parts_loading_canceled TSA_GUARDED_BY(outdated_data_parts_mutex) = false;

    mutable std::mutex unexpected_data_parts_mutex;
    mutable std::condition_variable unexpected_data_parts_cv;

    struct UnexpectedPartLoadState
    {
        PartLoadingTree::NodePtr loading_info;
        /// if it is covered by any unexpected part
        bool uncovered = true;
        bool is_broken = false;
        MutableDataPartPtr part;
    };

    BackgroundSchedulePoolTaskHolder unexpected_data_parts_loading_task;
    std::vector<UnexpectedPartLoadState> unexpected_data_parts;
    bool unexpected_data_parts_loading_canceled TSA_GUARDED_BY(unexpected_data_parts_mutex) = false;

    void loadUnexpectedDataParts();
    void loadUnexpectedDataPart(UnexpectedPartLoadState & state);

    /// This has to be "true" by default, because in case of empty table or absence of Outdated parts
    /// it is automatically finished.
    std::atomic_bool outdated_data_parts_loading_finished = true;
    std::atomic_bool unexpected_data_parts_loading_finished = true;

    bool isStorageWritable() const
    {
        return storage_is_writable.load(std::memory_order_relaxed);
    }

    std::atomic_bool storage_is_writable = false;

    void loadOutdatedDataParts(bool is_async);
    void startOutdatedAndUnexpectedDataPartsLoadingTask();
    void stopOutdatedAndUnexpectedDataPartsLoadingTask();

    BackgroundSchedulePoolTaskHolder refresh_parts_task;

    /// Serializes refreshDataPartsOnce so the background refresh task and SYSTEM RESTART DISK
    /// cannot scan and load the same new part concurrently (which would throw a duplicate-part
    /// LOGICAL_ERROR, because the "is this part already present" check and the actual load are
    /// not done under a single lock).
    std::mutex refresh_parts_mutex;

    static void incrementInsertedPartsProfileEvent(MergeTreeDataPartType type);
    static void incrementMergedPartsProfileEvent(MergeTreeDataPartType type);

    bool addTempPart(
        MutableDataPartPtr & part,
        Transaction & out_transaction,
        DataPartsLock & lock,
        DataPartsVector * out_covered_parts);

    std::vector<LoadPartResult> loadDataPartsFromDisk(PartLoadingTreeNodes & parts_to_load);

    struct LightweightUpdateResult
    {
        QueryPipeline pipeline;
        PatchPartMetadata patch_metadata;
    };

    /// Builds a pipeline that reads the updated rows and the metadata of the new patch part.
    LightweightUpdateResult updateLightweightImpl(const MutationCommands & commands, ContextPtr query_context);

    static MutableDataPartPtr asMutableDeletingPart(const DataPartPtr & part);

    void setFilenameRegexpForCachePrewarming(MergeTreeSettingsPtr settings);
    std::shared_ptr<const re2::RE2> getFilenameRegexpForCachePrewarming() const;

    StorageSnapshotPtr createStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, bool without_data) const;
    void injectSleepBeforeCreatingStorageSnapshot(ContextPtr query_context) const;

    void delayMergesAfterStartup();
    void stopDelayingMergesAfterStartup();

    /// Only a table the server loads from its metadata at startup delays its merges.
    bool merges_can_be_delayed_after_startup = false;
    /// `CLOCK_MONOTONIC` time of the startup in nanoseconds, 0 if the delay is not armed.
    std::atomic<UInt64> startup_time_ns = 0;

private:
    DeleteBitmapSnapshotPtr makeDeleteBitmapSnapshot(CSN snapshot_csn) const;
    DeleteBitmapSnapshotPtr makeDeleteBitmapSnapshot(const MergeTreeTransactionPtr & txn) const;

    /// Storage names of the columns a mutation command reads when it is executed with `metadata`.
    /// default_sources caches the source columns of the defaults of metadata. Writing a column of
    /// recalculated_columns from its default reads nothing.
    NameSet getColumnsReadByMutationCommand(
        const MutationCommand & command, const StorageInMemoryMetadata & metadata,
        std::unordered_map<String, NameSet> & default_sources, const NameSet & recalculated_columns, ContextPtr context) const;

    /// A writable `table_disk` disk holds the data of one table, which owns its root until the instance is destroyed.
    void acquireTableDiskRoots();
    void releaseTableDiskRoots();

    /// Checking that candidate part doesn't break invariants: correct partition
    void checkPartPartition(MutableDataPartPtr & part, const DataPartsAnyLock & lock) const;
    void checkPartDuplicate(MutableDataPartPtr & part, Transaction & transaction, const DataPartsAnyLock & lock) const;

    /// Preparing itself to be committed in memory: fill some fields inside part, add it to data_parts_indexes
    /// in precommitted state and to transaction
    ///
    /// @param need_rename - rename the part
    /// @param rename_in_transaction - if set, the rename will be done as part of transaction (without holding DataPartsLock), otherwise inplace (when it does not make sense).
    void preparePartForCommit(MutableDataPartPtr & part, Transaction & out_transaction, DataPartsLock & lock, bool need_rename, bool rename_in_transaction = false);

    /// Low-level method for preparing parts for commit (in-memory).
    /// FIXME Merge MergeTreeTransaction and Transaction
    bool renameTempPartAndReplaceImpl(
        MutableDataPartPtr & part,
        Transaction & out_transaction,
        DataPartsLock & lock,
        DataPartsVector * out_covered_parts,
        bool rename_in_transaction,
        bool check_table_size_limits);

    /// The same as the public throwIfTableSizeLimitsExceeded, but for the callers that already hold a lock on the parts set.
    /// The 'covered_parts' are the active parts that the committed 'added_part' replaces: they are not counted,
    /// because they are removed from the active set when the operation commits. An operation replacing them with
    /// a not larger part is always allowed, so that a table that has crossed a limit can get back under it.
    void throwIfTableSizeLimitsExceeded(
        const DataPartsAnyLock & parts_lock,
        const IMergeTreeDataPart * added_part,
        const DataPartsVector & covered_parts) const;

    /// The aggregate size of a set of data parts, as it is accounted by the 'max_table_size_*' limits.
    struct PartsSize
    {
        UInt64 rows = 0;
        UInt64 bytes_compressed = 0;
        UInt64 bytes_uncompressed = 0;
    };

    /// The size of the given parts. Patch parts represent mutations of rows in regular parts,
    /// not additional table rows, so they do not contribute to the number of rows.
    static PartsSize calculatePartsSize(const DataPartsVector & parts);

    /// The current size of the table as it is accounted by the 'max_table_size_*' limits: the number of rows
    /// of the parts that are or are about to become active, and the number of bytes of all the parts that
    /// occupy the disks, including the inactive ones.
    PartsSize calculateTableSizeForLimits(const DataPartsAnyLock & parts_lock) const;

    /// RAII Wrapper for atomic work with currently moving parts
    /// Acquire them in constructor and remove them in destructor
    /// Uses data.currently_moving_parts_mutex
    struct CurrentlyMovingPartsTagger
    {
        MergeTreeMovingParts parts_to_move;
        MergeTreeData & data;
        CurrentlyMovingPartsTagger(MergeTreeMovingParts && moving_parts_, MergeTreeData & data_);

        ~CurrentlyMovingPartsTagger();
    };

    using CurrentlyMovingPartsTaggerPtr = std::shared_ptr<CurrentlyMovingPartsTagger>;

    /// Moves part to specified space, used in ALTER ... MOVE ... queries
    std::future<MovePartsOutcome> movePartsToSpace(const CurrentlyMovingPartsTaggerPtr & moving_tagger, const ReadSettings & read_settings, const WriteSettings & write_settings, bool async, std::optional<UInt64> admission_epoch = {});

    /// Move selected parts to corresponding disks
    MovePartsOutcome moveParts(const CurrentlyMovingPartsTaggerPtr & moving_tagger, const ReadSettings & read_settings, const WriteSettings & write_settings, bool wait_for_move_if_zero_copy, std::optional<UInt64> admission_epoch = {}, std::optional<UInt64> background_move_epoch = {});

    /// Select parts for move and disks for them. Used in background moving processes.
    CurrentlyMovingPartsTaggerPtr selectPartsForMove();

    /// Check selected parts for movements. Used by ALTER ... MOVE queries.
    CurrentlyMovingPartsTaggerPtr checkPartsForMove(const DataPartsVector & parts, SpacePtr space);

    bool canUsePolymorphicParts(const MergeTreeSettings & settings, String & out_reason) const;

    virtual void startBackgroundMovesIfNeeded() = 0;

    /// Whether the started background workers may modify the table. `StorageMergeTree` keeps it unset
    /// while the table is read-only, including while a settings `ALTER` of a read-only table is between
    /// making `table_readonly = 0` visible in memory and committing it durably: the asynchronous
    /// outdated and unexpected part loaders check it before touching the disk and between parts, and
    /// the waits for them return at once while it is unset, exactly as for a read-only table, because
    /// nothing is loading.
    virtual bool areBackgroundWorkersEnabled() const { return true; }

    /// Whether the table is still durably read-only. `StorageMergeTree` keeps it set while a settings
    /// `ALTER` of a read-only table is between making `table_readonly = 0` visible in memory and
    /// committing it durably. Foreground queries that modify data must keep seeing the table as
    /// read-only in that window: a rolled-back commit restores `table_readonly = 1`, and an `INSERT`,
    /// mutation, `TRUNCATE` or partition command that slipped through would have written to a table
    /// that is durably read-only.
    virtual bool isReadonlyCommitInFlight() const { return false; }

    /// Re-arm period of an asynchronous part loader that woke up while the workers are disabled.
    static constexpr size_t DISABLED_PARTS_LOADING_RETRY_MS = 1000;

    bool allow_nullable_key = false;

    void addPartContributionToDataVolume(const DataPartPtr & part);
    void removePartContributionToDataVolume(const DataPartPtr & part);

    void increaseDataVolume(ssize_t bytes, ssize_t rows, ssize_t parts);
    void setDataVolume(size_t bytes, size_t rows, size_t parts);

    void addPartContributionToUncompressedBytesInPatches(const DataPartPtr & part);
    void removePartContributionToUncompressedBytesInPatches(const DataPartPtr & part);

    /// Whether a refresh scan may drop active parts from memory to match the shared storage: only
    /// under `leader_election`, and only on a replica that is not currently writing — a writing
    /// leader can have just published a part that a cached listing does not show yet.
    bool mayRetirePartsFromMemory(bool strict_takeover) const;

    /// Drop the in-memory record of the given active parts. Shared by the two retirement passes of
    /// `loadNewlyAppearedParts`; the caller logs why each part is being retired.
    void forgetRetiredParts(const DataPartsVector & retired_parts, DataPartsLock & parts_lock);

    std::atomic<size_t> total_active_size_bytes = 0;
    std::atomic<size_t> total_active_size_rows = 0;
    std::atomic<size_t> total_active_size_parts = 0;

    mutable std::atomic<size_t> total_outdated_parts_count = 0;
    std::atomic<size_t> total_uncompressed_bytes_in_patches = 0;

    // Query ids which access the table, each with the number of readers holding it: the last one frees the slot.
    mutable UnorderedMapWithMemoryTracking<String, size_t> query_id_set TSA_GUARDED_BY(query_id_set_mutex);
    mutable std::mutex query_id_set_mutex;

    // Get partition matcher for FREEZE / UNFREEZE queries.
    MatcherFn getPartitionMatcher(const ASTPtr & partition, ContextPtr context) const;

    /// Returns default settings for storage with possible changes from global config.
    virtual std::unique_ptr<MergeTreeSettings> getDefaultSettings() const = 0;

    /// @param is_last_attempt - if false, an I/O error, or an object store not-found of an Active part, is rethrown
    /// instead of marking the part broken, so that the load is retried.
    /// @param expected_shared_storage_incarnation - if not null, the identity of the directory the request described
    ///   (see `getPartSharedStorageIncarnation`). A directory with another identity is not loaded, and the result
    ///   has `is_replaced_directory` set.
    LoadPartResult loadDataPart(
        const MergeTreePartInfo & part_info,
        const String & part_name,
        const DiskPtr & part_disk_ptr,
        const PartLoadingTree::NodePtr & part_loading_node,
        MergeTreeDataPartState to_state,
        DB::SharedMutex & part_loading_mutex,
        bool is_last_attempt,
        const std::optional<String> * expected_shared_storage_incarnation = nullptr);

    LoadPartResult loadDataPartWithRetries(
        const MergeTreePartInfo & part_info,
        const String & part_name,
        const DiskPtr & part_disk_ptr,
        const PartLoadingTree::NodePtr & part_loading_node,
        MergeTreeDataPartState to_state,
        DB::SharedMutex & part_loading_mutex,
        size_t backoff_ms,
        size_t max_backoff_ms,
        size_t max_tries,
        const std::optional<String> * expected_shared_storage_incarnation = nullptr);

    void loadOutdatedDataPartsImpl(bool is_async, std::exception_ptr & sync_retryable_exception);

    /// Create zero-copy exclusive lock for part and disk. Useful for coordination of
    /// distributed operations which can lead to data duplication. Implemented only in ReplicatedMergeTree.
    virtual std::optional<ZeroCopyLock> tryCreateZeroCopyExclusiveLock(const String &, const DiskPtr &) { return std::nullopt; }
    virtual bool waitZeroCopyLockToDisappear(const ZeroCopyLock &, size_t) { return false; }

    /// Remove parts from disk calling part->remove(). Can do it in parallel in case of big set of parts and enabled settings.
    /// If we fail to remove some part and throw_on_error equal to `true` will throw an exception on the first failed part.
    /// Otherwise, in non-parallel case will break and return.
    void clearPartsFromFilesystemImpl(const DataPartsVector & parts, NameSet * part_names_succeed);

    mutable TemporaryParts temporary_parts;

    /// A regexp for files that should be prewarmed in the cache if cache_populated_by_fetch is enabled.
    MultiVersion<re2::RE2> filename_regexp_for_cache_prewarming;

    /// Estimate the number of marks to read to make a decision whether to enable parallel replicas (distributed processing) or not
    /// Note: it could be very rough.
    bool canUseParallelReplicasBasedOnPKAnalysis(
        ContextPtr query_context,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info) const;

    void checkColumnFilenamesForCollision(const StorageInMemoryMetadata & metadata, bool throw_on_error, bool throw_on_projection_error) const;

    bool isReadonlySetting(const std::string & setting_name) const;

    /// Whether the normally-readonly `index_granularity` / `index_granularity_bytes` (see
    /// `MergeTreeSettings::isReadonlySetting`) may still be altered on this table: true only on
    /// non-replicated, fully adaptive tables, where the change affects only newly written parts.
    /// `new_settings` are the settings the table has after the ALTER.
    bool canAlterGranularitySettingForNewParts(const String & setting_name, const MergeTreeSettings & new_settings, ContextPtr local_context) const;

    /// Is the disk should be searched for orphaned parts (ones that belong to a table based on file names, but located
    ///   on disks that are not a part of storage policy of the table).
    /// Sometimes it is better to bypass a disk e.g. to avoid interactions with a remote storage
    bool isDiskEligibleForOrphanedPartsSearch(DiskPtr disk) const;

    ConditionSelectivityEstimatorPtr cached_selectivity_estimator;
};

/// RAII struct to record big parts that are submerging or emerging.
/// It's used to calculate the balanced statistics of JBOD array.
struct CurrentlySubmergingEmergingTagger
{
    MergeTreeData & storage;
    String emerging_part_name;
    MergeTreeData::DataPartsVector submerging_parts;
    LoggerPtr log;

    CurrentlySubmergingEmergingTagger(
        MergeTreeData & storage_, const String & name_, MergeTreeData::DataPartsVector && parts_, LoggerPtr log_)
        : storage(storage_), emerging_part_name(name_), submerging_parts(std::move(parts_)), log(log_)
    {
    }

    ~CurrentlySubmergingEmergingTagger();
};

/// Look at MutationCommands if it contains mutations for AlterConversions, update the counter.
void incrementMutationsCounters(MutationCounters & mutation_counters, const MutationCommands & commands);
void decrementMutationsCounters(MutationCounters & mutation_counters, const MutationCommands & commands);

String replaceFileNameToHashIfNeeded(const String & file_name, const MergeTreeSettings & storage_settings, const IDataPartStorage * data_part_storage);

}
