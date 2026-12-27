#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/InsertStartGates.h>
#include <Storages/IStorage.h>
#include <Common/ThreadPool_fwd.h>

#include <Poco/Event.h>

#include <atomic>
#include <mutex>


namespace Poco { class Logger; }


namespace DB
{

struct BufferWriteIdentity;


/** During insertion, buffers the data in the RAM until certain thresholds are exceeded.
  * When thresholds are exceeded, flushes the data to another table.
  * When reading, it reads both from its buffers and from the subordinate table.
  *
  * The buffer is a set of num_shards blocks.
  * When writing, select the block number by the remainder of the `ThreadNumber` division by `num_shards` (or one of the others),
  *  and add rows to the corresponding block.
  * When using a block, it is locked by some mutex. If during write the corresponding block is already occupied
  *  - try to lock the next block in a round-robin fashion, and so no more than `num_shards` times (then wait for lock).
  * Thresholds are checked on insertion, and, periodically, in the background thread (to implement time thresholds).
  * Thresholds act independently for each shard. Each shard can be flushed independently of the others.
  * If a block is inserted into the table, which itself exceeds the max-thresholds, it is written directly to the subordinate table without buffering.
  * Thresholds can be exceeded. For example, if max_rows = 1 000 000, the buffer already had 500 000 rows,
  *  and a part of 800 000 rows is added, then there will be 1 300 000 rows in the buffer, and then such a block will be written to the subordinate table.
  *
  * There are also separate thresholds for flush, those thresholds are checked only for non-direct flush.
  * This maybe useful if you do not want to add extra latency for INSERT queries,
  * so you can set max_rows=1e6 and flush_rows=500e3, then each 500e3 rows buffer will be flushed in background only.
  *
  * When you destroy a Buffer table, all remaining data is flushed to the subordinate table.
  * The data in the buffer is not replicated, not logged to disk, not indexed. With a rough restart of the server, the data is lost.
  */
class StorageBuffer final : public IStorage, WithContext
{
friend class BufferSource;
friend class BufferSink;

    static VirtualColumnsDescription createVirtuals();

public:
    struct Thresholds
    {
        time_t time = 0;  /// The number of seconds from the insertion of the first row into the block.
        size_t rows = 0;  /// The number of rows in the block.
        size_t bytes = 0; /// The number of (uncompressed) bytes in the block.

        [[nodiscard]] std::string toString() const;
    };

    /** num_shards - the level of internal parallelism (the number of independent buffers)
      * The buffer is flushed if all minimum thresholds or at least one of the maximum thresholds are exceeded.
      */
    StorageBuffer(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        ContextPtr context_,
        size_t num_shards_,
        const Thresholds & min_thresholds_,
        const Thresholds & max_thresholds_,
        const Thresholds & flush_thresholds_,
        const StorageID & destination_id,
        bool allow_materialized_);

    std::string getName() const override { return "Buffer"; }

    QueryProcessingStage::Enum
    getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;
    bool isRemote() const override;
    bool readRequiresAnalyzedQuery() const override;
    bool readsFromOtherTables() const override { return static_cast<bool>(destination_id); }
    StoragePtr getDestinationTable() const;
    /// The context the nested INSERT into the destination table runs with for the rows inserted with `insert_context`
    /// (a copy of it): the context of the buffer with the identity of the inserting user, see `writeBlockToDestination`.
    ContextPtr getDestinationWriteContext(const ContextPtr & insert_context) const;

    bool supportsParallelInsert() const override { return true; }

    bool supportsSubcolumns() const override
    {
        /// read() passes the requested subcolumns to the destination, so it must be able to read them (StripeLog can not).
        if (auto destination = getDestinationTable())
            return destination->supportsSubcolumns();
        return true;
    }

    bool supportsColumnsWithDynamicStructure() const override { return true; }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool /*async_insert*/) override;

    void startup() override;
    /// Flush all buffers into the subordinate table and stop background thread.
    size_t flushBufferedRowsBeforeShutdown() override;

    void flushAndPrepareForShutdown() override;
    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    bool supportsSampling() const override
    {
        /// During reads, Buffer queries both the in-memory buffers and the destination table simultaneously.
        /// Sampling on the buffer part is handled probabilistically (no sampling key required).
        /// Sampling on the destination part requires the destination to have a sampling key.
        /// If there is no destination, only the buffer is read, so sampling is always supported.
        if (auto destination = getDestinationTable())
            return destination->supportsSampling();
        return true;
    }
    bool supportsPrewhere() const override;
    /// read() hands the built PREWHERE to the destination (converting declared-type differences
    /// with a prefix), so a column must exist there and be allowed by the destination's own
    /// contract. Fails closed like supportsPrewhere(): no destination means nothing is supported.
    std::optional<NameSet> supportedPrewhereColumns() const override;
    bool supportedPrewhereColumnsIncludeSubcolumns() const override;
    bool canMoveConditionsToPrewhere() const override;
    /// read() forwards the already-analyzed query straight to the destination table, so the
    /// initiator must not rewrite functions to subcolumns when the destination opts out (e.g.
    /// Distributed). Fails closed like supportsPrewhere(): no destination means no rewrite.
    bool supportsOptimizationToSubcolumns() const override;
    bool supportsOptimizationToTupleElementSubcolumns() const override;
    bool hasBucketedMapSerialization() const override;
    bool supportsFinal() const override { return true; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    /// The structure of the subordinate table is not checked and does not change.
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;

    std::optional<UInt64> lifetimeRows() const override { return lifetime_writes.rows; }
    std::optional<UInt64> lifetimeBytes() const override { return lifetime_writes.bytes; }


private:
    struct Buffer
    {
        time_t first_write_time = 0;
        Block data;

        /// The identity the shard's rows are flushed under; null while the shard holds no rows.
        std::shared_ptr<const BufferWriteIdentity> write_identity;

        /// Schema version, checked to avoid mixing blocks with different sets of columns, from
        /// before and after an ALTER. There are some remaining mild problems if an ALTER happens
        /// in the middle of a long-running INSERT:
        ///  * The data produced by the INSERT after the ALTER is not visible to SELECTs until flushed.
        ///    That's because BufferSource skips buffers with old metadata_version instead of converting
        ///    them to the latest schema, for simplicity.
        ///  * If there are concurrent INSERTs, some of which started before the ALTER and some started
        ///    after, then the buffer's metadata_version will oscillate back and forth between the two
        ///    schemas, flushing the buffer each time. This is probably fine because long-running INSERTs
        ///    usually don't produce lots of small blocks.
        int32_t metadata_version = 0;

        /// The registries of the INSERT queries whose rows are currently in `data`. A flush writes out
        /// whatever the buffer holds - possibly the rows of several queries, not necessarily including
        /// the query that triggered it - and its pre-write decision has to be shared with exactly the
        /// queries whose rows it writes. See `StorageBuffer::flushBuffer`.
        std::vector<InsertStartGatesPtr> contributing_gates;

        std::unique_lock<std::mutex> lockForReading() const;
        std::unique_lock<std::mutex> lockForWriting() const;
        std::unique_lock<std::mutex> tryLock() const;

    private:
        mutable std::mutex mutex;

        std::unique_lock<std::mutex> lockImpl(bool read) const;
    };

    /// There are `num_shards` of independent buffers.
    const size_t num_shards;
    std::unique_ptr<ThreadPool> flush_pool;
    std::vector<Buffer> buffers;

    const Thresholds min_thresholds;
    const Thresholds max_thresholds;
    const Thresholds flush_thresholds;

    StorageID destination_id;
    bool allow_materialized;

    struct Writes
    {
        std::atomic<size_t> rows = 0;
        std::atomic<size_t> bytes = 0;
    };
    Writes lifetime_writes;
    Writes total_writes;

    LoggerPtr log;

    void flushAllBuffers(bool check_thresholds = true);
    bool flushBuffer(Buffer & buffer, bool check_thresholds, bool locked = false);
    bool checkThresholds(const Buffer & buffer, bool direct, time_t current_time, size_t additional_rows = 0, size_t additional_bytes = 0) const;
    bool checkThresholdsImpl(bool direct, size_t rows, size_t bytes, time_t time_passed) const;

    /// `table` argument is passed, as it is sometimes evaluated beforehand. It must match the `destination`.
    /// `insert_start_gates` is the registry of the INSERT query for a direct write of `BufferSink`, or
    /// the group registry of the queries whose buffered rows a flush writes out, so the nested INSERT
    /// shares the `Too many parts` gates of the queries the written rows belong to; when there is no
    /// query to share with, none is passed and the nested INSERT creates its own.
    /// `query_context` is the context of the `INSERT` that writes the block directly, or `nullptr` for a flush.
    void writeBlockToDestination(
        const Block & block,
        StoragePtr table,
        const std::shared_ptr<const BufferWriteIdentity> & write_identity,
        const InsertStartGatesPtr & insert_start_gates = nullptr,
        const Context * query_context = nullptr);

    void backgroundFlush();
    void reschedule(size_t min_delay);

    BackgroundSchedulePoolPtr bg_pool;
    BackgroundSchedulePoolTaskHolder flush_handle;

    static constexpr size_t BACKGROUND_RESCHEDULE_MIN_DELAY = 1;
};

}
