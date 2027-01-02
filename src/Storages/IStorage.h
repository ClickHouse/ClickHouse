#pragma once

#include <Core/Names.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Types.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/CancellationCode.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Storages/CheckResults.h>
#include <Storages/ColumnDependency.h>
#include <Storages/ColumnSize.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/IStorageWriteSession.h>
#include <Storages/MinMaxCountStatistics.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Storages/TableLockHolder.h>
#include <Storages/StorageSnapshot.h>
#include <Common/ActionLock.h>
#include <Common/RWLock.h>
#include <Common/TypePromotion.h>
#include <DataTypes/Serializations/SerializationInfo.h>

#include <atomic>
#include <expected>
#include <functional>
#include <optional>
#include <Processors/IProcessor_fwd.h>
#include <Poco/Timespan.h>


namespace DB
{

using StorageActionBlockType = size_t;

/// The function checks that the user may write to the destination of a partition of `INSERT INTO FUNCTION ... PARTITION BY`,
/// and throws otherwise. The table function checks only the URI template, but a partition id comes from the inserted data
/// and can point outside the granted path: with `WRITE ON URL('^http://host/allowed/.*$')`, the partition id
/// `../protected/x` writes to `http://host/protected/x`.
using PartitionedWriteAccessCheck = std::function<void(const ContextPtr & context, const String & uri)>;

class ASTCreateQuery;
class ASTInsertQuery;

struct Settings;

class AlterCommands;
class SettingsChanges;
class MutationCommands;
struct PartitionCommand;
using PartitionCommands = std::vector<PartitionCommand>;

class DDLGuard;
using DDLGuardPtr = std::unique_ptr<DDLGuard>;

class Pipe;
class QueryPlan;
using QueryPlanPtr = std::unique_ptr<QueryPlan>;

class SinkToStorage;
using SinkToStoragePtr = std::shared_ptr<SinkToStorage>;

class QueryPipeline;

class IStoragePolicy;
using StoragePolicyPtr = std::shared_ptr<const IStoragePolicy>;

struct StreamLocalLimits;
class EnabledQuota;
struct SelectQueryInfo;

using NameDependencies = std::unordered_map<String, std::vector<String>>;
using DatabaseAndTableName = std::pair<String, String>;

class BackupEntriesCollector;
class RestorerFromBackup;

class ConditionSelectivityEstimator;
using ConditionSelectivityEstimatorPtr = std::shared_ptr<ConditionSelectivityEstimator>;

struct RangesInDataParts;

class ActionsDAG;

/** Storage. Describes the table. Responsible for
  * - storage of the table data;
  * - the definition in which files (or not in files) the data is stored;
  * - data lookups and appends;
  * - data storage structure (compression, etc.)
  * - concurrent access to data (locks, etc.)
  */
class IStorage : public std::enable_shared_from_this<IStorage>, public TypePromotion<IStorage>, public IHints<>
{
public:
    IStorage() = delete;
    /// Storage metadata can be set separately in setInMemoryMetadata method
    explicit IStorage(StorageID storage_id_, std::unique_ptr<StorageInMemoryMetadata> metadata_ = nullptr);

    IStorage(const IStorage &) = delete;
    IStorage & operator=(const IStorage &) = delete;

    /// The main name of the table type (e.g. Memory, MergeTree, CollapsingMergeTree).
    virtual std::string getName() const = 0;

    /// The name of the table.
    StorageID getStorageID() const;

    virtual std::vector<StorageID> getInnerStorageIDs() const { return {}; }

    virtual bool isMergeTree() const { return false; }

    virtual bool isDataLake() const { return false; }

    /// Returns true if the storage is an external database (MySQL, PostgreSQL, MongoDB, etc.)
    virtual bool isExternalDatabase() const { return false; }

    /// Returns true if the storage is object storage (S3, Azure, GCS, HDFS, etc.)
    virtual bool isObjectStorage() const { return false; }

    /// Returns true if the storage is a message queue (Kafka, RabbitMQ, NATS)
    virtual bool isMessageQueue() const { return false; }

    /// Returns true if the storage continuously consumes from an external source in the background
    /// (Kafka, RabbitMQ, NATS, S3Queue/AzureQueue).
    virtual bool isStreamingStorage() const { return false; }

    /// Returns true if the storage receives data from a remote server or servers.
    virtual bool isRemote() const { return false; }

    /// A storage that reads this table over the replicas of `cluster_for_parallel_replicas` for the query of `context`,
    /// or nullptr to read the table itself.
    virtual StoragePtr getStorageForParallelReplicasRead(const StorageSnapshotPtr & /*storage_snapshot*/, const ContextPtr & /*context*/) const
    {
        return nullptr;
    }

    /// Returns true if `read` is known to require an analyzed query (an AST or a query tree) in
    /// `SelectQueryInfo`, which not every caller of `read` has: a remote read always does, and so does a
    /// read that rewrites the query per underlying table. Wrappers answer for the table they forward to.
    virtual bool readRequiresAnalyzedQuery() const { return isRemote(); }

    /// Returns true if the storage hands back already-processed, mergeable partial state that
    /// must be combined like a remote shard's output, regardless of data locality.
    /// The planner and interpreter use it to decide how to merge aggregated data.
    /// Covers remote storages and `MergeTree` with parallel replicas (hence the context). A storage that
    /// executes the query itself up to the requested processing stage should return true as well.
    virtual bool producesMergeableState(const ContextPtr & /*query_context*/) const { return isRemote(); }

    /// Returns true for storages that do not store data themselves but read it from other tables,
    /// e.g. `Distributed`, `Merge`, `Buffer`, `Alias`. The `_table` and `_database` virtual columns
    /// of the rows read from such a storage carry the name of the table that actually produced
    /// each row, which is not necessarily the name of this storage.
    virtual bool readsFromOtherTables() const { return false; }

    /// Storages whose rows this storage returns as its own on read, e.g. the target of `Alias`.
    /// Their row policies apply to reads from this storage as well, so only a wrapper that exposes
    /// the target's schema unchanged and reads it in the caller's context may list one here.
    /// `Merge` is not listed: it resolves the policies of its children itself, per child.
    virtual std::vector<StoragePtr> getUnderlyingStorages() const { return {}; }

    /// Returns true if the storage is a view of a table or another view.
    virtual bool isView() const { return false; }

    /// Returns true if the storage is dictionary
    virtual bool isDictionary() const { return false; }

    /// Returns true if the storage supports queries with the SAMPLE section.
    virtual bool supportsSampling() const;

    /// Returns true if the storage supports queries with the FINAL section.
    virtual bool supportsFinal() const { return false; }

    /// Returns true if the storage supports `SELECT ... FROM t STREAM` continuous reads.
    virtual bool supportsStreaming() const { return false; }

    /// Returns true if the storage supports insert queries with the PARTITION BY section.
    virtual bool supportsPartitionBy() const { return false; }

    /// Returns true if the storage supports queries with the TTL section.
    virtual bool supportsTTL() const { return false; }

    /// Returns true if the storage supports column statistics. Storages that reject the dedicated
    /// `ALTER TABLE ... ADD/DROP/MODIFY STATISTICS` commands must also reject the column-declaration
    /// spelling `ALTER TABLE ... ADD/MODIFY COLUMN c UInt64 STATISTICS(...)`, which is gated on this.
    virtual bool supportsStatistics() const { return false; }

    /// Returns true if the storage supports queries with the PREWHERE section.
    virtual bool supportsPrewhere() const { return false; }

    virtual ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(const RangesInDataParts &, const Names &, ContextPtr) const;

    /// Returns which columns supports PREWHERE, or empty std::nullopt if all columns is supported.
    /// This is needed for engines whose aggregates data from multiple tables, like Merge.
    virtual std::optional<NameSet> supportedPrewhereColumns() const { return std::nullopt; }

    /// Whether a subcolumn is admitted into PREWHERE whenever `supportedPrewhereColumns` admits
    /// its origin column. Subcolumn sets are open-ended (JSON paths), so the contract enumerates
    /// top-level names only; this tells whether the storage's PREWHERE machinery resolves a
    /// subcolumn of an admitted column. Wrappers delegating the read (`Merge`, `Buffer`,
    /// `MaterializedView`) re-derive the filter by name and forward the question to the
    /// underlying tables; storages evaluating PREWHERE in a format reader (e.g. data lakes over
    /// Parquet with column mapping) cannot resolve subcolumns there, hence the fail-safe default.
    virtual bool supportedPrewhereColumnsIncludeSubcolumns() const { return false; }

    /// Returns true if the storage supports optimization of moving conditions to PREWHERE section.
    virtual bool canMoveConditionsToPrewhere() const { return supportsPrewhere(); }

    /// Returns true if the storage replicates SELECT, INSERT and ALTER commands among replicas.
    virtual bool supportsReplication() const { return false; }

    /// Returns true if the storage supports `ALTER ... MODIFY/RESET SETTING ... ON LOCAL GROUP`
    /// (per-replica-group settings overrides in Shared Catalog).
    virtual bool supportsLocalGroupSettings() const { return false; }

    /// Returns true if the storage supports parallel insert.
    /// If false, each INSERT query will call write() only once.
    /// Different INSERT queries may write in parallel regardless of this value.
    virtual bool supportsParallelInsert() const { return false; }

    /// Returns true if a sink created by `write` keeps the table locked for writing until it finishes,
    /// so one INSERT query cannot create a second sink for this table.
    virtual bool locksTableUntilSinkFinishes() const { return false; }

    /// Whether splitting a single input stream among parallel sinks can change the result.
    virtual bool isInsertOrderSensitive() const { return false; }

    /// Returns true if the storage supports deduplication of inserted data blocks.
    virtual bool supportsDeduplication() const { return false; }

    /// Returns true if the blocks shouldn't be pushed to associated views on insert.
    virtual bool noPushingToViewsOnInserts() const { return false; }

    /// Read query returns streams which automatically distribute data between themselves.
    /// So, it's impossible for one stream run out of data when there is data in other streams.
    /// Example is StorageSystemNumbers.
    virtual bool hasEvenlyDistributedRead() const { return false; }

    /// Returns true if the storage supports reading of subcolumns of complex types.
    virtual bool supportsSubcolumns() const { return false; }
    /// Returns true if the storage compresses each stream of a column with its own codec, so codecs can be declared for subcolumns.
    virtual bool supportsSubcolumnCodecs() const { return false; }
    /// Returns true if storage supports optimizations of functions by reading subcolumns.
    virtual bool supportsOptimizationToSubcolumns() const { return supportsSubcolumns(); }
    /// Same, but restricted to tuple element access (`tupleElement(t, 'x')` -> reading `t.x`).
    /// A storage that cannot serve synthesised subcolumns such as `.null`/`.size0` as standalone
    /// inputs may enable this while keeping supportsOptimizationToSubcolumns() false.
    virtual bool supportsOptimizationToTupleElementSubcolumns() const { return supportsOptimizationToSubcolumns(); }
    /// Same, for the functions of a `Map` that read only its keys or only its values (`mapKeys(m)` -> reading `m.keys`).
    virtual bool supportsOptimizationToMapKeysAndValuesSubcolumns() const { return supportsOptimizationToSubcolumns(); }

    /// True when a subcolumn read under FINAL equals the function computed on the merged column.
    /// Safe for engines whose FINAL merge selects whole rows (Replacing/Collapsing/VersionedCollapsing);
    /// unsafe for value-combining engines (Summing/Graphite/Coalescing) that recompute column values.
    /// Wrappers that resolve the table they read by name (`Merge`, `Buffer`, `Alias`, materialized views) keep the
    /// default: that table may change between this check and the read, and may have other column types.
    virtual bool supportsSubcolumnOptimizationWithFinal() const { return false; }

    /// Returns true if the storage writes `Map` columns with the bucketed serialization, where a single key
    /// can be read without reading the whole column. Gates the `m['key']` -> `m.key_<key>` rewrite.
    virtual bool hasBucketedMapSerialization() const { return false; }

    /// Returns true if the storage supports transactions for SELECT, INSERT and ALTER queries.
    /// Storage may throw an exception later if some query kind is not fully supported.
    /// This method can return true for readonly engines that return the same rows for reading (such as SystemNumbers)
    virtual bool supportsTransactions() const { return false; }

    /// Returns true if the storage supports columns with dynamic structure (like JSON or Dynamic types).
    virtual bool supportsColumnsWithDynamicStructure() const { return false; }

    /// Returns true if a column with the `Quantized` codec is allowed: the storage stores its codes, or no data of its own.
    virtual bool supportsQuantizedCodec() const { return false; }

    /// Returns true if a storage snapshot captured now can be read later and is guaranteed to return
    /// exactly the data that existed at capture time, even if the table is concurrently written or merged.
    /// Used for atomic `CREATE MATERIALIZED VIEW ... POPULATE`, which pins such a snapshot and populates
    /// the view from it (see InterpreterCreateQuery). True for the MergeTree family, which retains the
    /// pinned data parts for the lifetime of the snapshot.
    virtual bool supportsPinnedSnapshot() const { return false; }

    /// Requires squashing small blocks to large for optimal storage.
    /// This is true for most storages that store data on disk.
    virtual bool prefersLargeBlocks() const { return true; }

    /// Returns true if the storage is for system, which cannot be target of SHOW CREATE TABLE.
    virtual bool isSystemStorage() const { return false; }

    /** Returns true for a synthetic storage which stands in for a data source inside the server
      * instead of a table of the catalog - the source of a projection calculation, for example.
      * Such a storage is not a table the user can query, and it may borrow the name of an existing
      * table, so reading from it must not be affected by the row policies and the
      * `additional_table_filters` of that name, nor split between the replicas by
      * `parallel_replicas_custom_key`.
      */
    virtual bool isSyntheticDataSource() const { return false; }

    /// Returns true if asynchronous inserts are enabled for table.
    virtual bool areAsynchronousInsertsEnabled() const { return false; }

    virtual bool isSharedStorage() const { return false; }

    /// Optional size information of each physical column.
    /// Used for query optimizations by the MergeTree family of storages and by Parquet reader.
    using ColumnSizeByName = std::unordered_map<std::string, ColumnSize>;
    virtual ColumnSizeByName getColumnSizes() const { return {}; }

    /// Same as parameterless overload but also includes sizes for the requested subcolumns.
    /// Computing exact subcolumn sizes can be expensive, so `calculate_subcolumn_sizes` (driven by
    /// `allow_calculating_subcolumns_sizes_for_merge_tree_reading` at call sites) selects between the
    /// exact size and the cheaper top-level column size as an approximation.
    /// The default implementation falls back to the parameterless version.
    virtual ColumnSizeByName getColumnSizes(const Names & /*columns*/, bool /*calculate_subcolumn_sizes*/) const { return getColumnSizes(); }

    /// Same as getColumnSizes() but may return nullopt in some specific engines like Merge/Alias,
    /// and covers only the data visible to the user of `query_context`.
    virtual std::optional<ColumnSizeByName> tryGetColumnSizes(const ContextPtr & /*query_context*/) const { return getColumnSizes(); }

    /// The physical columns that `read` with `query_context` cannot read, e.g. of a type the read path chosen by the
    /// settings of the query does not support, or that change which rows `read` returns when they are read.
    /// A query that needs no column reads another column to count its rows.
    virtual NameSet getUnreadableColumns(const ContextPtr & /*query_context*/) const { return {}; }

    /// `columns` without the unreadable ones, unless no other column is left.
    NamesAndTypesList removeUnreadableColumns(NamesAndTypesList columns, const ContextPtr & query_context) const;

    /// Optional size information of each secondary index.
    /// Valid only for MergeTree family.
    using IndexSizeByName = std::unordered_map<std::string, IndexSize>;
    virtual IndexSizeByName getSecondaryIndexSizes() const { return {}; }

    /// Get immutable version (snapshot) of storage metadata. Metadata object is
    /// multiversion, so it can be concurrently changed, but returned copy can be
    /// used without any locks.
    /// Pass query context to enable metadata caching in MergeTree.
    /// Pass nullptr when no query context is available.
    virtual StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr /*context*/, bool /*bypass_metadata_cache*/) const
    {
        return metadata.get();
    }

    /// Whether this table has a unique-key constraint.
    virtual bool hasUniqueKey() const;

    /// A synchronous `DELETE FROM` on a unique-key table; the base throws.
    virtual void deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr context);

    /// Update storage metadata. Used in ALTER or initialization of Storage.
    /// Metadata object is multiversion, so this method can be called without
    /// any locks.
    void setInMemoryMetadata(const StorageInMemoryMetadata & metadata_)
    {
        metadata.set(std::make_unique<StorageInMemoryMetadata>(metadata_));
        /// Advance the process-lifetime metadata version (see `getMetadataVersionForModificationHash`).
        /// This is the single point through which table metadata is applied (initial load and every
        /// metadata-changing ALTER), so engines that fold their column/key metadata into
        /// `getModificationHash` can fold this version to make a metadata `A -> B -> A` round trip
        /// produce a different hash instead of repeating the earlier one.
        metadata_version_for_modification_hash.fetch_add(1, std::memory_order_relaxed);
    }

    /// Same as above, but publishes an already built object instead of deep-copying it.
    void setInMemoryMetadata(std::unique_ptr<const StorageInMemoryMetadata> && metadata_)
    {
        metadata.set(std::move(metadata_));
        metadata_version_for_modification_hash.fetch_add(1, std::memory_order_relaxed);
    }

    /// A process-lifetime counter that advances on every `setInMemoryMetadata` (the universal metadata
    /// setter). It is only meaningful relative to itself within one server lifetime (it resets to 0 on
    /// restart, the safe direction for the in-memory consumers). Folded into `getModificationHash` by
    /// engines whose hash includes the current column/key metadata, so that reverting a metadata-only
    /// `ALTER` (e.g. an alias/default expression) does not reproduce an earlier hash. See the
    /// `getModificationHash` contract.
    UInt64 getMetadataVersionForModificationHash() const { return metadata_version_for_modification_hash.load(std::memory_order_relaxed); }

    void setInMemoryMetadataComment(const String & comment)
    {
        auto updated = std::make_unique<StorageInMemoryMetadata>(*metadata.get());
        updated->setComment(comment);
        metadata.set(std::move(updated));
    }

    VectorWithMemoryTracking<String> getAllRegisteredNames() const override;

    NameDependencies getDependentViewsByColumn(ContextPtr context) const;

    /// Modify a CREATE TABLE query to make a variant which must be written to a backup.
    virtual void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const;

    /// Makes backup entries to backup the data of this storage.
    virtual void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions);

    /// Extracts data from the backup and put it to the storage.
    virtual void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions);

    /// Returns true if the storage supports backup/restore for specific partitions.
    virtual bool supportsBackupPartition() const { return false; }

    /// Called after all databases and tables on all replicas have been restored from backup.
    /// If this data does some background work that depends on contents of other tables, this is
    /// the place to kick off that work (and it should be paused when IStorage is created with
    /// is_restore_from_backup = true in StorageFactory::Arguments).
    virtual void finalizeRestoreFromBackup() {}

    /// Return true if storage can execute lightweight delete mutations.
    virtual bool supportsLightweightDelete() const { return false; }

    /// Returns true if storage can execute lightweight update.
    virtual std::expected<void, PreformattedMessage> supportsLightweightUpdate() const;

    /// Return true if storage has any projection.
    virtual bool hasProjection() const { return false; }

    /// Return true if storage can execute 'DELETE FROM' mutations. This is different from lightweight delete
    /// because those are internally translated into 'ALTER UDPATE' mutations.
    virtual bool supportsDelete() const { return false; }

    /// Returns true if storage can store columns in sparse serialization.
    virtual bool supportsSparseSerialization() const { return false; }

    /// Return true if the trivial count query could be optimized without reading the data at all
    /// in totalRows() or totalRowsByPartitionPredicate() methods or with optimized reading in read() method.
    /// 'storage_snapshot' may be nullptr.
    virtual bool supportsTrivialCountOptimization(const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr /*query_context*/) const
    {
        return false;
    }

    /// Returns hints for serialization of columns according to statistics accumulated by storage.
    /// The hints are returned only for the columns whose types in `metadata_snapshot` are the same as in the current metadata,
    /// because a concurrent `ALTER` may have changed the types after the caller took the snapshot,
    /// and a hint built for another type must not be applied to the type from the snapshot.
    virtual SerializationInfoByName getSerializationHints(const StorageInMemoryMetadata & /*metadata_snapshot*/) const
    {
        return SerializationInfoByName{{}};
    }

    /// Same as `getSerializationHints` but may return nullopt in some specific engines like Alias
    virtual std::optional<SerializationInfoByName> tryGetSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const
    {
        return getSerializationHints(metadata_snapshot);
    }

    /// Add engine args that were inferred during storage creation to create query to avoid the same
    /// inference on server restart. For example - data format inference in File/URL/S3/etc engines.
    virtual void addInferredEngineArgsToCreateQuery(ASTs & /*args*/, const ContextPtr & /*context*/) const {}

private:
    StorageID storage_id TSA_GUARDED_BY(id_mutex);

    mutable std::mutex id_mutex;

    /// Multiversion storage metadata. Allows to read/write storage metadata without locks.
    MultiVersionStorageMetadataPtr metadata;

    /// Process-lifetime counter advanced on every `setInMemoryMetadata`; see
    /// `getMetadataVersionForModificationHash`.
    std::atomic<UInt64> metadata_version_for_modification_hash = 0;

protected:
    RWLockImpl::LockHolder tryLockTimed(
        const RWLock & rwlock, RWLockImpl::Type type, const String & query_id, const Poco::Timespan & acquire_timeout) const;

    /// The same, but waits in slices of `check_period` and polls `need_stop` between them (see the public
    /// `tryLockForShare` overload with `need_stop` below). Returns a nullptr only if `need_stop` returned true.
    RWLockImpl::LockHolder tryLockTimedSliced(
        const RWLock & rwlock,
        RWLockImpl::Type type,
        const String & query_id,
        const Poco::Timespan & acquire_timeout,
        const std::function<bool()> & need_stop,
        const Poco::Timespan & check_period) const;

    [[noreturn]] void throwLockTimedOut(const RWLock & rwlock, RWLockImpl::Type type, const Poco::Timespan & acquire_timeout) const;

public:
    /// Lock table for share. This lock must be acquired if you want to be sure,
    /// that table will be not dropped while you holding this lock. It's used in
    /// variety of cases starting from SELECT queries to background merges in
    /// MergeTree.
    TableLockHolder lockForShare(const String & query_id, const Poco::Timespan & acquire_timeout);

    /// Similar to lockForShare, but returns a nullptr if the table is dropped while
    /// acquiring the lock instead of raising a TABLE_IS_DROPPED exception
    TableLockHolder tryLockForShare(const String & query_id, const Poco::Timespan & acquire_timeout);

    /// Similar to tryLockForShare, but waits for the lock in slices of `check_period`, calling `need_stop`
    /// between the slices, so that a query that is cancelled (or runs into its time limit) while a concurrent
    /// DDL query holds the drop lock does not sit in the lock queue for the whole `acquire_timeout`.
    /// The slicing happens below the throwing API boundary: an expired slice is a plain non-throwing retry,
    /// and only the exhaustion of the whole `acquire_timeout` throws DEADLOCK_AVOIDED, with the total wait
    /// in the message. A zero `acquire_timeout` means an infinite wait, as in the other locking methods.
    /// Returns a nullptr if the table is dropped while acquiring the lock or if `need_stop` returned true.
    TableLockHolder tryLockForShare(
        const String & query_id,
        const Poco::Timespan & acquire_timeout,
        const std::function<bool()> & need_stop,
        const Poco::Timespan & check_period);

    /// Lock table for alter. This lock must be acquired in ALTER queries to be
    /// sure, that we execute only one simultaneous alter. Doesn't affect share lock.
    using AlterLockHolder = std::unique_lock<std::timed_mutex>;
    AlterLockHolder lockForAlter(const Poco::Timespan & acquire_timeout);
    std::optional<AlterLockHolder> tryLockForAlter(const Poco::Timespan & acquire_timeout);

    /// Lock table exclusively. This lock must be acquired if you want to be
    /// sure, that no other thread (SELECT, merge, ALTER, etc.) doing something
    /// with table. For example it allows to wait all threads before DROP or
    /// truncate query.
    ///
    /// NOTE: You have to be 100% sure that you need this lock. It's extremely
    /// heavyweight and makes table irresponsive.
    TableExclusiveLockHolder lockExclusively(const String & query_id, const Poco::Timespan & acquire_timeout);

    /** Returns stage to which query is going to be processed in read() function.
      * (Normally, the function only reads the columns from the list, but in other cases,
      *  for example, the request can be partially processed on a remote server, or an aggregate projection.)
      *
      * SelectQueryInfo is required since the stage can depends on the query
      * (see Distributed() engine and optimize_skip_unused_shards,
      *  see also MergeTree engine and projection optimization).
      * And to store optimized cluster (after optimize_skip_unused_shards).
      * It will also store needed stuff for projection query pipeline.
      *
      * QueryProcessingStage::Enum required for Distributed over Distributed,
      * since it cannot return Complete for intermediate queries ever.
      */
    virtual QueryProcessingStage::Enum getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const
    {
        return QueryProcessingStage::FetchColumns;
    }

    /** Watch live changes to the table.
     * Accepts a list of columns to read, as well as a description of the query,
     *  from which information can be extracted about how to retrieve data
     *  (indexes, locks, etc.)
     * Returns a stream with which you can read data sequentially
     *  or multiple streams for parallel data reading.
     * The `processed_stage` info is also written to what stage the request was processed.
     * (Normally, the function only reads the columns from the list, but in other cases,
     *  for example, the request can be partially processed on a remote server.)
     *
     * context contains settings for one query.
     * Usually Storage does not care about these settings, since they are used in the interpreter.
     * But, for example, for distributed query processing, the settings are passed to the remote server.
     *
     * num_streams - a recommendation, how many streams to return,
     *  if the storage can return a different number of streams.
     *
     * It is guaranteed that the structure of the table will not change over the lifetime of the returned streams (that is, there will not be ALTER, RENAME and DROP).
     */
    /// Returns true if FINAL modifier must be added to SELECT query depending on required columns.
    /// It's needed for ReplacingMergeTree wrappers such as MaterializedPostrgeSQL
    virtual bool needRewriteQueryWithFinal(const Names & /*column_names*/) const { return false; }

private:
    /** Read a set of columns from the table.
      * Accepts a list of columns to read, as well as a description of the query,
      *  from which information can be extracted about how to retrieve data
      *  (indexes, locks, etc.)
      * Returns a stream with which you can read data sequentially
      *  or multiple streams for parallel data reading.
      * The `processed_stage` must be the result of getQueryProcessingStage() function.
      *
      * context contains settings for one query.
      * Usually Storage does not care about these settings, since they are used in the interpreter.
      * But, for example, for distributed query processing, the settings are passed to the remote server.
      *
      * num_streams - a recommendation, how many streams to return,
      *  if the storage can return a different number of streams.
      *
      * metadata_snapshot is consistent snapshot of table metadata, it should be
      * passed in all parts of the returned pipeline. Storage metadata can be
      * changed during lifetime of the returned pipeline, but the snapshot is
      * guaranteed to be immutable.
      */
    virtual Pipe read(
        const Names & /*column_names*/,
        const StorageSnapshotPtr & /*storage_snapshot*/,
        SelectQueryInfo & /*query_info*/,
        ContextPtr /*context*/,
        QueryProcessingStage::Enum /*processed_stage*/,
        size_t /*max_block_size*/,
        size_t /*num_streams*/);

    /// Should we process blocks of data returned by the storage in parallel
    /// even when the storage returned only one stream of data for reading?
    /// It is beneficial, for example, when you read from a file quickly,
    /// but then do heavy computations on returned blocks.
    ///
    /// This is enabled by default, but in some cases shouldn't be done (for
    /// example it is disabled for all system tables, since it is pretty
    /// useless).
    virtual bool parallelizeOutputAfterReading(ContextPtr) const { return !isSystemStorage(); }

public:
    /// Returns an upper bound on the number of sources created for a read request.
    /// The default is conservative: a storage may create one source per requested stream.
    virtual size_t getMaxReadStreams(size_t num_streams, ContextPtr) { return num_streams; }

    /// Other version of read which adds reading step to query plan.
    /// Default implementation creates ReadFromStorageStep and uses usual read.
    /// Can be called after `shutdown`, but not after `drop`.
    virtual void read(
        QueryPlan & query_plan,
        const Names & /*column_names*/,
        const StorageSnapshotPtr & /*storage_snapshot*/,
        SelectQueryInfo & /*query_info*/,
        ContextPtr /*context*/,
        QueryProcessingStage::Enum /*processed_stage*/,
        size_t /*max_block_size*/,
        size_t /*num_streams*/);

    /** Writes the data to a table.
      * Receives a description of the query, which can contain information about the data write method.
      * Returns an object by which you can write data sequentially.
      *
      * metadata_snapshot is consistent snapshot of table metadata, it should be
      * passed in all parts of the returned streams. Storage metadata can be
      * changed during lifetime of the returned streams, but the snapshot is
      * guaranteed to be immutable.
      *
      * async_insert - set to true if the write is part of async insert flushing
      */
    virtual SinkToStoragePtr write(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr /*context*/,
        bool /*async_insert*/);

    /** Starts one `INSERT` into the table. The arguments are the same as in `write`.
      * The session creates a sink for every stream of the insert, and its `commit` is called once
      * after all of them finished, e.g. to commit everything the sinks wrote at once.
      * By default, the sinks are the ones from `write`, which finish their part of the insert themselves, and `commit` does nothing.
      */
    virtual StorageWriteSessionPtr beginWrite(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        bool async_insert);

    /** Checks on the initiator that the current user is allowed to insert into this table, in
      * addition to the `INSERT` privilege on the table name checked by the interpreter.
      *
      * Called when the storage is the destination of an `INSERT`, before the query is executed or
      * queued for asynchronous insertion. A storage whose `write` guards the write with an access
      * check of its own must repeat the check here: with `async_insert = 1` the sink is created
      * later, in a background flush, so a check done only in `write` neither reaches the user
      * (with `wait_for_async_insert = 0` the query has already returned success) nor happens with
      * the privileges the user had when the query was issued.
      */
    virtual void checkInsertIsAllowed(ContextPtr /*context*/) const {}

    /** Writes the data to a table in distributed manner.
      * It is supposed that implementation looks into SELECT part of the query and executes distributed
      * INSERT SELECT if it is possible with current storage as a receiver and query SELECT part as a producer.
      *
      * Returns query pipeline if distributed writing is possible, and nullptr otherwise.
      */
    virtual std::optional<QueryPipeline> distributedWrite(const ASTInsertQuery & /*query*/, ContextPtr /*context*/);

    /** Delete the table data. Called before deleting the directory with the data.
      * The method can be called only after detaching table from Context (when no queries are performed with table).
      * The table is not usable during and after call to this method.
      * If some queries may still use the table, then it must be called under exclusive lock.
      * If you do not need any action other than deleting the directory with data, you can leave this method blank.
      */
    virtual void drop() {}

    virtual void dropInnerTableIfAny(bool /* sync */, ContextPtr /* context */) {}

    /// Return true if the storage supports TRUNCATE operation.
    /// Storages without their own data (e.g. View) return false.
    virtual bool supportsTruncate() const { return true; }

    /** Clear the table data and leave it empty.
      * Must be called under exclusive lock (lockExclusively).
      */
    virtual void truncate(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & /* metadata_snapshot */,
        ContextPtr /* context */,
        TableExclusiveLockHolder &);

    virtual void checkTableCanBeRenamed(const StorageID & /*new_name*/) const {}

    /// Checked before `RENAME DATABASE` moves this table into `new_database_name`. Unlike a table rename,
    /// only the database name changes there: the table name and the table UUID are preserved.
    virtual void checkTableCanBeRenamedByDatabaseRename(const String & /*new_database_name*/) const {}

    /** Rename the table.
      * Renaming a name in a file with metadata, the name in the list of tables in the RAM, is done separately.
      * In this function, you need to rename the directory with the data, if any.
      * Called when the table structure is locked for write.
      * Table UUID must remain unchanged, unless table moved between Ordinary and Atomic databases.
      */
    virtual void rename(const String & /*new_path_to_table_data*/, const StorageID & new_table_id)
    {
        renameInMemory(new_table_id);
    }

    /**
     * Just updates names of database and table without moving any data on disk
     * Can be called directly only from DatabaseAtomic.
     */
    virtual void renameInMemory(const StorageID & new_table_id);

    /** ALTER tables in the form of column changes that do not affect the change
      * to Storage or its parameters. Executes under alter lock (lockForAlter).
      *
      * `ddl_guard` serializes with RENAME/EXCHANGE TABLES, null when the caller already holds it.
      * Storages that wait on replicas or mutations may `ddl_guard.reset()` once the change is durably submitted.
      */
    virtual void alter(
        const AlterCommands & params,
        ContextPtr context,
        AlterLockHolder & alter_lock_holder,
        DDLGuardPtr & ddl_guard);

    /// Computes the runtime-only settings overrides of this replica's group after `commands` from `current`,
    /// and checks them like a settings ALTER, see `supportsLocalGroupSettings`.
    virtual SettingsChanges prepareLocalGroupSettings(const SettingsChanges & current, const AlterCommands & commands, ContextPtr context) const;

    /// Replaces the runtime-only settings overrides of this replica's group. With `apply = false` only stores
    /// them, so that a following settings change applies them. Executes under alter lock.
    virtual void setLocalGroupSettings(SettingsChanges overrides, AlterLockHolder & alter_lock_holder, bool apply);

    /// Updates metadata that can be changed by other processes
    /// Return true if external metadata exists and was updated.
    virtual void updateExternalDynamicMetadataIfExists(ContextPtr /* context */) { }

    /** Checks that alter commands can be applied to storage. For example, columns can be modified,
      * or primary key can be changes, etc.
      */
    virtual void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const;

    /**
      * Checks that mutation commands can be applied to storage.
      */
    virtual void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const;

    /// The storage that `mutate` hands the mutations of this storage to, or nullptr if it runs them itself.
    virtual StoragePtr getStorageForMutations(const ContextPtr & /*context*/) const { return nullptr; }

    /** ALTER tables with regard to its partitions.
      * Should handle locks for each command on its own.
      */
    virtual Pipe alterPartition(
        const StorageMetadataPtr & /* metadata_snapshot */,
        const PartitionCommands & /* commands */,
        ContextPtr /* context */);

    /// Checks that partition commands can be applied to storage.
    virtual void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr context) const;

    /** Perform any background work. For example, combining parts in a MergeTree type table.
      * Returns whether any work has been done.
      */
    virtual bool optimize(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        const ASTPtr & /*partition*/,
        bool /*final*/,
        bool /*deduplicate*/,
        const Names & /* deduplicate_by_columns */,
        bool /*cleanup*/,
        ContextPtr /*context*/);

    /// Executes update query. More lightweight than mutation.
    virtual QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr context);

    /// Mutate the table contents
    virtual void mutate(const MutationCommands &, ContextPtr);

    virtual Pipe executeCommand(const String & command_name, const ASTPtr & args, ContextPtr context);

    /// Cancel a mutation.
    virtual CancellationCode killMutation(const String & /*mutation_id*/);

    virtual void waitForMutation(const String & /*mutation_id*/, bool /*wait_for_another_mutation*/);

    virtual void setMutationCSN(const String & /*mutation_id*/, UInt64 /*csn*/);

    /// Cancel a part move to shard.
    virtual CancellationCode killPartMoveToShard(const UUID & /*task_uuid*/);

    /** If the table have to do some complicated work on startup,
      *  that must be postponed after creation of table object
      *  (like launching some background threads),
      *  do it in this method.
      * You should call this method after creation of object.
      * By default, does nothing.
      * Cannot be called simultaneously by multiple threads.
      */
    virtual void startup() {}

    /**
      * If the storage requires some complicated work on destroying,
      * then you have two virtual methods:
      * - flushAndPrepareForShutdown()
      * - shutdown()
      *
      * @see shutdown()
      * @see flushAndPrepareForShutdown()
      */
    void flushAndShutdown(bool is_drop = false)
    {
        flushAndPrepareForShutdown();
        shutdown(is_drop);
    }

    /** If the table have to do some complicated work when destroying an object - do it in advance.
      * For example, if the table contains any threads for background work - ask them to complete and wait for completion.
      * By default, does nothing.
      * Can be called simultaneously from different threads, even after a call to drop().
      */
    virtual void shutdown(bool is_drop = false) { UNUSED(is_drop); } // NOLINT

    /// Called before shutdown() to flush data to underlying storage.
    /// Might be called multiple times; only the first call needs to be processed.
    /// Data in memory need to be persistent. Any background work that affects other tables
    /// (e.g. materialized view refreshes that create/drop tables) needs to be stopped.
    /** Hand over rows that are still buffered in memory, before any database is shut down.
      *
      * A `Buffer` table writes into another table, which may live in another database or be another
      * `Buffer`. Tables are prepared for shutdown one at a time, so by the time a `Buffer` prepares
      * its destination can already be prepared, and one pass moves rows at most one link
      * down a chain. `DatabaseCatalog` therefore calls this for every table first, repeating while
      * rows keep moving; the return value is the number of buffers this call actually flushed.
      */
    virtual size_t flushBufferedRowsBeforeShutdown() { return 0; }

    virtual void flushAndPrepareForShutdown() {}

    /// Whether the table writes into other tables in the background. `DatabaseCatalog` stops such tables before flushing
    /// buffers on shutdown, so the answer must not resolve other tables.
    virtual bool hasBackgroundWrites() const { return false; }

    /// Stops and joins that background work, keeping the table writable. Only server shutdown calls it: a failed
    /// `DROP DATABASE` prepares its tables for shutdown and leaves them attached.
    virtual void stopBackgroundWrites() {}

    /// Asks table to stop executing some action identified by action_type
    /// If table does not support such type of lock, and empty lock is returned
    virtual ActionLock getActionLock(StorageActionBlockType /* action_type */)
    {
        return {};
    }

    /// Call when lock from previous method removed
    virtual void onActionLockRemove(StorageActionBlockType /* action_type */) {}

    /// Run exactly one unit of background activity now (without resuming further activity).
    /// No-op for tables without such activity.
    virtual void refreshBackgroundActivity() {}

    /// Abort the in-flight unit of background activity without blocking future ones, discarding its
    /// uncommitted result so it is retried later. No-op for tables without such activity.
    virtual void cancelBackgroundActivity() {}

    std::atomic<bool> is_dropped{false};
    std::atomic<bool> is_detached{false};
    std::atomic<bool> is_being_restarted{false};
    UUID parent_table_uuid{}; /// The table on behalf of which this one was created, see `Context::setParentTable`.

    /** A list of tasks to check a validity of data.
      * Each IStorage implementation may interpret this task in its own way.
      * E.g. for some storages it's a list of files in filesystem, for others it can be a list of parts.
      * Also it may hold resources (e.g. locks) required during check.
      */
    struct DataValidationTasksBase
    {
        /// Number of entries left to check.
        /// It decreases after each call to checkDataNext().
        [[nodiscard]] virtual size_t size() const = 0;
        virtual ~DataValidationTasksBase() = default;
    };

    using DataValidationTasksPtr = std::shared_ptr<DataValidationTasksBase>;

    /// Specifies to check all data / partition / part
    using CheckTaskFilter = std::variant<std::monostate, ASTPtr, String>;
    virtual DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & /* check_task_filter */, ContextPtr /* context */);

    /** Executes one task from the list.
      * If no tasks left - returns nullopt.
      * Note: Function `checkDataNext` is accessing `check_task_list` thread-safely,
      *   and can be called simultaneously for the same `getCheckTaskList` result
      *   to process different tasks in parallel.
      * Usage:
      *
      * auto check_task_list = storage.getCheckTaskList({}, context);
      * size_t total_tasks = check_task_list->size();
      * while (true)
      * {
      *     size_t tasks_left = check_task_list->size();
      *     std::cout << "Checking data: " << (total_tasks - tasks_left) << " / " << total_tasks << " tasks done." << std::endl;
      *     auto result = storage.checkDataNext(check_task_list);
      *     if (!result)
      *         break;
      *     doSomething(*result);
      * }
      */
    virtual std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list);

    /// Checks that table could be dropped right now
    /// Otherwise - throws an exception with detailed information.
    /// We do not use mutex because it is not very important that the size could change during the operation.
    virtual void checkTableCanBeDropped([[ maybe_unused ]] ContextPtr query_context) const {}
    /// Similar to above but checks for DETACH. It's only used for DICTIONARIES.
    virtual void checkTableCanBeDetached() const {}

    /// Size-only drop gate used by `CREATE OR REPLACE` to enforce
    /// `max_table_size_to_drop` before EXCHANGE. Narrower than
    /// `checkTableCanBeDropped` (no dictionary/view-dependency throws), so it
    /// can run on any storage engine. NOT a pure dry-run: the `MergeTreeData`
    /// override reaches `Context::checkCanBeDropped`, which removes the
    /// `force_drop_table` flag when it authorizes an over-limit drop. Callers
    /// must invoke it exactly once; a second call after the flag was consumed
    /// throws TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT.
    /// Default: no-op (engine has no on-disk data the size guard would care about).
    virtual void checkTableSizeBelowDropLimit([[ maybe_unused ]] ContextPtr query_context) const {}

    /// Returns true if Storage may store some data on disk.
    /// NOTE: may not be equivalent to !getDataPaths().empty()
    virtual bool storesDataOnDisk() const { return false; }

    /// Returns true if `DatabaseCatalog::dropTableFinally` should skip the per-disk
    /// `removeRecursive(getStoreDirPath(uuid))` loop after `drop()` returns. Storages
    /// whose data lives on shared object storage and is managed externally (for
    /// example, `MergeTree` with `leader_election = 1`) override this to true so that
    /// only one node attempts to clean up the shared prefix and the other nodes do
    /// not retry forever against keys the first node already deleted.
    virtual bool dropSkipsDataDirectoryCleanup() const { return false; }

    /// Returns true if the table can store its own unreplicated data on disk.
    /// Such a table cannot be created in a `Replicated` database while
    /// `database_replicated_allow_only_replicated_engine` is enabled.
    virtual bool hasUnreplicatedTableDataOnDisk() const { return storesDataOnDisk() && !supportsReplication(); }

    /// Returns data paths if storage supports it, empty vector otherwise.
    virtual Strings getDataPaths() const { return {}; }

    /// Same as getDataPaths() but may return nullopt in some specific engines like Alias
    virtual std::optional<Strings> tryGetDataPaths() const { return getDataPaths(); }

    /// Returns storage policy if storage supports it.
    virtual StoragePolicyPtr getStoragePolicy() const { return {}; }

    /// Same as getStoragePolicy() but may return nullopt in some specific engines like Alias
    virtual std::optional<StoragePolicyPtr> tryGetStoragePolicy() const { return getStoragePolicy(); }

    /// Returns true if all disks of storage are read-only or write-once.
    /// NOTE: write-once also does not support INSERTs/merges/... for MergeTree
    virtual bool isStaticStorage() const;

    /// If it is possible to quickly determine exact number of rows in the table at this moment of time, then return it.
    /// Used for:
    /// - Simple count() optimization
    /// - For total_rows column in system.tables
    ///
    /// Does takes underlying Storage (if any) into account.
    /// Passed context pointer must not be `nullptr`.
    virtual std::optional<UInt64> totalRows(ContextPtr) const { return {}; }

    virtual std::optional<UInt64> totalRowsInSnapshot(const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr query_context) const
    {
        return totalRows(query_context);
    }

    /// Same as above but also take partition predicate into account.
    /// Passed context pointer must not be `nullptr`.
    virtual std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG &, ContextPtr) const { return {}; }

    /// Aggregated `(num_rows, num_defaults)` for `column_name` across the parts of `storage_snapshot`,
    /// taken from per-part `SerializationInfo`. Returns nullopt when the storage cannot
    /// supply an exact count -- see `Storages/MergeTree/SparsityFilter.h` for the precise
    /// reliability rules. Default implementation returns nullopt.
    struct ColumnDefaultnessStats
    {
        UInt64 num_rows = 0;
        UInt64 num_defaults = 0;
    };
    virtual std::optional<ColumnDefaultnessStats>
    getColumnDefaultnessStats(const String & /*column_name*/, const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr) const { return {}; }

    /// Exact `min`, `max` (both `Null` if there are no non-NULL values) and number of non-NULL values of each column,
    /// together with the number of rows, taken from the table metadata without reading the data.
    virtual std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & /*columns*/, const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr) const { return {}; }

    /// If it is possible to quickly determine exact number of bytes for the table on storage:
    /// - memory (approximated, resident)
    /// - disk (compressed)
    ///
    /// Used for:
    /// - For total_bytes column in system.tables
    //
    /// Does not takes underlying Storage (if any) into account
    /// (since for Buffer we still need to know how much bytes it uses).
    ///
    /// Memory part should be estimated as a resident memory size.
    /// In particular, alloctedBytes() is preferable over bytes()
    /// when considering in-memory blocks.
    virtual std::optional<UInt64> totalBytes(ContextPtr) const { return {}; }

    /// If it is possible to quickly determine exact number of uncompressed bytes for the table on storage:
    /// - disk (uncompressed)
    ///
    /// Used for:
    /// - For total_bytes_uncompressed column in system.tables
    ///
    /// Does not take underlying Storage (if any) into account
    virtual std::optional<UInt64> totalBytesUncompressed(const Settings &) const { return {}; }

    /// Returns a value that changes whenever the data behind the table changes. There are no other
    /// guarantees: it is not a hash of the data, so two tables with identical data may have different
    /// values, and the value may also change without the data changing. Conceptually it is similar to an
    /// HTTP ETag.
    ///
    /// It tracks the table's regular columns, data and structure. It does not cover query-visible virtual
    /// columns that expose placement or external metadata - for example `_disk_name` (a MergeTree part's
    /// disk), or `_tags` / `_headers` for object storage and URL - so a change affecting only such a virtual
    /// column (moving a part between disks, or changes to object tags or HTTP response headers) may not be
    /// detected.
    ///
    /// For engines that can provide it the value is loop-free (no-ABA): it never returns to an earlier
    /// value across a change-and-change-back (an A -> B -> A transition). The consistency consumers below
    /// rely on this. Engines that cannot guarantee it must return nullopt (fail closed) - the exception is
    /// URL and object storage, which trust the resource's strong ETag and are therefore best-effort: an
    /// external A -> B -> A rewrite back to byte-identical content can in principle repeat the value.
    ///
    /// The way it is calculated is implementation-specific. For example, tables of the MergeTree family
    /// return a hash of the block number ranges of their data parts, the table structure and a per-lifetime
    /// version that advances on every data or metadata change.
    ///
    /// The storage snapshot is taken into account, so the result describes the state of the data
    /// that the snapshot refers to (important when one subquery uses a snapshot and another does not).
    ///
    /// Returns nullopt if the storage cannot tell whether its data has changed - in that case the
    /// caller must assume the worst (that the data could have changed).
    ///
    /// Used to detect when tables behind a query have changed, e.g. for query cache consistency
    /// and for `REFRESH ... IF CHANGED` of refreshable materialized views.
    virtual std::optional<UInt128> getModificationHash(const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr /*context*/) const { return {}; }

    /// Number of rows INSERTed since server start.
    ///
    /// Does not take the underlying Storage (if any) into account.
    virtual std::optional<UInt64> lifetimeRows() const { return {}; }

    /// Same as lifetimeRows() but may return nullopt in some specific engines like Alias
    virtual std::optional<std::optional<UInt64>> tryLifetimeRows() const { return lifetimeRows(); }

    /// Number of bytes INSERTed since server start.
    ///
    /// Does not take the underlying Storage (if any) into account.
    virtual std::optional<UInt64> lifetimeBytes() const { return {}; }

    /// Same as lifetimeBytes() but may return nullopt in some specific engines like Alias
    virtual std::optional<std::optional<UInt64>> tryLifetimeBytes() const { return lifetimeBytes(); }

    /// Creates a storage snapshot from given metadata.
    virtual StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr /*query_context*/) const
    {
        return std::make_shared<StorageSnapshot>(*this, metadata_snapshot);
    }

    /// Creates a storage snapshot but without holding a data specific to storage.
    virtual StorageSnapshotPtr getStorageSnapshotWithoutData(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
    {
        return getStorageSnapshot(metadata_snapshot, query_context);
    }

    /// Re initialize disks in case the underlying storage policy changed
    virtual bool initializeDiskOnConfigChange(const std::set<String> & /*new_added_disks*/) { return true; }

    /// A helper to implement read()
    static void readFromPipe(
        QueryPlan & query_plan,
        Pipe pipe,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        std::shared_ptr<IStorage> storage_);

    /// The class lets only table functions set the partitioned write access check:
    /// the setter requires the key, and only `ITableFunction` can create one.
    class PartitionedWriteAccessKey
    {
        friend class ITableFunction;
        PartitionedWriteAccessKey() = default;
    };

    void setPartitionedWriteAccessCheck(PartitionedWriteAccessCheck check, const PartitionedWriteAccessKey &)
    {
        partitioned_write_access_check = std::move(check);
    }

private:
    /// Lock required for alter queries (lockForAlter).
    /// Allows to execute only one simultaneous alter query.
    mutable std::timed_mutex alter_lock;

    /// Lock required for drop queries. Every thread that want to ensure, that
    /// table is not dropped have to table this lock for read (lockForShare).
    /// DROP-like queries take this lock for write (lockExclusively), to be sure
    /// that all table threads finished.
    mutable RWLock drop_lock = RWLockImpl::create();

    /// The write access check for each partition of `INSERT INTO FUNCTION ... PARTITION BY`. It is kept in the storage
    /// because the destinations of partitions are known only when the storage writes. Only table functions set it.
    PartitionedWriteAccessCheck partitioned_write_access_check;

protected:
    [[nodiscard]] const PartitionedWriteAccessCheck & getPartitionedWriteAccessCheck() const { return partitioned_write_access_check; }
};

/// Takes the modification hash of `storage` on behalf of a caller that hashes a table directly instead
/// of going through `computeTableModificationHashForConsistency` - the wrapper engines (`Merge`, the
/// local shard of `Distributed`, the `URL` scheme dispatch) and the `system.tables.modification_hash`
/// column.
///
/// Some engines apply metadata lazily on the first use of a table: object storage resolves the deferred
/// Hive-partitioning sample path through `setInMemoryMetadata`, which advances the metadata version
/// folded into the hash. Without refreshing that metadata first, the hash taken before the first read
/// differs from the one taken after it only because of that update, so a consistency consumer would
/// deterministically see "changed" on the first use of such a table through a wrapper, and
/// `system.tables.modification_hash` would change after the first ordinary read of it.
///
/// Returns nullopt when the metadata update fails, the storage cannot tell whether it changed, or a read
/// can evaluate a column expression that changes without the table (see `columnExpressionsMayChangeWithoutTable`).
std::optional<UInt128> getModificationHashWithRefreshedMetadata(const StoragePtr & storage, const ContextPtr & context);

/// Marks the current scope as `system.tables.modification_hash` introspection.
///
/// That column requires only `SELECT` on the row's own table, while the hash of a `SQL SECURITY
/// DEFINER` / `NONE` view is computed under the view's effective context and therefore tracks source
/// tables the caller may not be allowed to read - polling it would expose the churn of those sources.
/// The fail-close cannot be a check of the row's own storage: the wrapper engines (`Merge`, the local
/// shard of `Distributed`) recurse into such a view from a row whose storage is not a view. So the
/// introspection path marks the scope instead, and `StorageView::getModificationHash` returns nullopt
/// whenever it is reached inside it. The consistency consumers (the query result cache and
/// `REFRESH ... IF CHANGED`) do not set the flag: they must describe the rows the view actually
/// returns, and they gate access separately.
class ModificationHashIntrospectionScope
{
public:
    ModificationHashIntrospectionScope();
    ~ModificationHashIntrospectionScope();

    ModificationHashIntrospectionScope(const ModificationHashIntrospectionScope &) = delete;
    ModificationHashIntrospectionScope & operator=(const ModificationHashIntrospectionScope &) = delete;

private:
    bool previous;
};

/// Whether the current thread is inside a `ModificationHashIntrospectionScope`.
bool isModificationHashIntrospection();

/// Whether the user of `context` may have the modification hash of the table `database`.`table` with
/// the columns `columns` computed. The user must be able to read every column (or the whole table).
/// Inside a `ModificationHashIntrospectionScope` the hash is exposed as a value, and since it covers the
/// whole table, `SELECT` on a single column would reveal changes to the columns the user cannot read.
/// For the query result cache, a hit is served without the planner's checks of the columns the query
/// reads, and a partial `REVOKE` changes neither the table hash nor the cache key, so accepting `SELECT`
/// on only some columns would let a cached result keep returning a column after its grant is revoked.
bool canComputeModificationHash(const ContextPtr & context, const String & database, const String & table, const ColumnsDescription & columns);

/// Whether a reader that a cluster connection starts for the user of `context` runs with the roles this user has
/// enabled now. The reader is either the same user authenticated again (a cluster without an inter-server secret
/// whose configured user is the caller), or the initial user passed with the secret. The new session enables the
/// default roles of the user (the current roles forwarded with the secret under
/// `push_external_roles_in_interserver_queries` are not relied upon, because a peer of an older protocol revision
/// ignores them), so the roles are the same only when the caller has exactly its default roles enabled: after
/// `SET ROLE` the reader would see other grants and row policies than the caller, and the modification hash computed
/// under the caller's context would not describe what the reader reads.
bool clusterReaderHasCallerRoles(const ContextPtr & context);

}
