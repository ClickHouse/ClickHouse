#pragma once

#include <atomic>
#include <optional>
#include <mutex>

#include <Core/Block_fwd.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MaterializedCTE.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

#include <Common/MultiVersion.h>

namespace DB
{
class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;
struct MemorySettings;

/** Implements storage in the RAM.
  * Suitable for temporary data.
  * It does not support keys.
  * Data is stored as a set of blocks and is not stored anywhere else.
  */
class StorageMemory final : public StorageWithCommonVirtualColumns
{
friend class MemorySink;

public:
    StorageMemory(
        const StorageID & table_id_,
        ColumnsDescription columns_description_,
        ConstraintsDescription constraints_,
        const String & comment,
        const MemorySettings & memory_settings_);

    ~StorageMemory() override;

    String getName() const override { return "Memory"; }

    size_t getSize() const { return data.get()->blocks.size(); }

    /// Snapshot for StorageMemory contains current set of blocks
    /// at the moment of the start of query.
    struct SnapshotData : public StorageSnapshot::Data
    {
        std::shared_ptr<const Blocks> blocks;
        /// The exact number of rows in `blocks`.
        size_t rows = 0;
        /// The identity of the blocks for the query condition cache, see `BlocksWithCounts`.
        UInt64 generation = 0;
        UInt64 first_block_number = 0;
        /// See `BlocksWithCounts::columns_version`.
        Int32 columns_version = 0;
    };

    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    /// A snapshot: `ALTER ... MODIFY SETTING` installs a new version instead of changing this one, so hold it while reading.
    MultiVersion<MemorySettings>::Version getMemorySettings() const { return memory_settings.get(); }

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    size_t getMaxReadStreams(size_t num_streams, ContextPtr) override;

    bool supportsParallelInsert() const override { return true; }
    bool supportsSubcolumns() const override { return true; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsPinnedSnapshot() const override { return true; }

    /// `PREWHERE` (and the row-level security filter) are applied inside the reading source:
    /// only the columns of the conditions are read at first, and the remaining columns are read
    /// only for the blocks where some rows pass and only for the passing rows. For a table with
    /// `compress = true` this skips decompression of the remaining columns.
    bool supportsPrewhere() const override { return true; }

    /// Only the table's own stored columns whose values every block really contains: virtual
    /// columns (e.g. `_table`) are materialized outside the reading source, and a column with a
    /// `DEFAULT` expression can be missing from the blocks written before `ALTER ... ADD COLUMN`.
    std::optional<NameSet> supportedPrewhereColumns() const override;
    bool supportedPrewhereColumnsIncludeSubcolumns() const override { return true; }

    /// Real per-column in-memory sizes (compressed sizes when `compress = true`), so the
    /// WHERE -> PREWHERE query plan optimization can order conditions by the cost of reading
    /// their columns. Also shown in `system.columns`.
    ColumnSizeByName getColumnSizes() const override;

    /// `totalRows` is the exact row count of a committed state of the table (the counter is
    /// published together with the blocks it describes), so `SELECT count() FROM table` is served
    /// from metadata.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;

    /// Smaller blocks (e.g. 64K rows) are better for CPU cache.
    bool prefersLargeBlocks() const override { return false; }

    bool hasEvenlyDistributedRead() const override { return true; }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    void drop() override;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    void mutate(const MutationCommands & commands, ContextPtr context) override;

    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & alter_lock_holder, DDLGuardPtr & ddl_guard) override;

    std::optional<UInt64> totalRows(ContextPtr) const override;
    std::optional<UInt64> totalBytes(ContextPtr) const override;

    /** Delays initialization of StorageMemory::read() until the first read is actually happen.
      * Usually, fore code like this:
      *
      *     auto out = StorageMemory::write();
      *     auto in = StorageMemory::read();
      *     out->write(new_data);
      *
      * `new_data` won't appear into `in`.
      *  However, if delayReadForGlobalSubqueries is called, first read from `in` will check for new_data and return it.
      *
      *
      * Why is delayReadForGlobalSubqueries needed?
      *
      * The fact is that when processing a query of the form
      *  SELECT ... FROM remote_test WHERE column GLOBAL IN (subquery),
      *  if the distributed remote_test table contains localhost as one of the servers,
      *  the query will be interpreted locally again (and not sent over TCP, as in the case of a remote server).
      *
      * The query execution pipeline will be:
      * CreatingSets
      *  subquery execution, filling the temporary table with _data1 (1)
      *  CreatingSets
      *   reading from the table _data1, creating the set (2)
      *   read from the table subordinate to remote_test.
      *
      * (The second part of the pipeline under CreateSets is a reinterpretation of the query inside StorageDistributed,
      *  the query differs in that the database name and tables are replaced with subordinates, and the subquery is replaced with _data1.)
      *
      * But when creating the pipeline, when creating the source (2), it will be found that the _data1 table is empty
      *  (because the query has not started yet), and empty source will be returned as the source.
      * And then, when the query is executed, an empty set will be created in step (2).
      *
      * Therefore, we make the initialization of step (2) delayed
      *  - so that it does not occur until step (1) is completed, on which the table will be populated.
      */
    void delayReadForGlobalSubqueries() { delay_read_for_global_subqueries = true; }

    /// Marks a table created with `CREATE TEMPORARY TABLE`, which is subject to `max_temporary_table_memory_usage`.
    void markAsTemporaryTable() { is_temporary_table = true; }

    /// Stored as a weak_ptr to break the reference cycle: MaterializedCTE owns the StorageMemory
    /// (via its `storage` and `table_holder` members), and this back-pointer lets us recover the
    /// CTE descriptor from the storage. If we kept a shared_ptr here, neither object would ever
    /// be destroyed, and the temporary table would never be removed from `DatabaseMemory`.
    void setMaterializedCTE(MaterializedCTEPtr materialized_cte_) { materialized_cte = materialized_cte_; }
    MaterializedCTEPtr getMaterializedCTE() const { return materialized_cte.lock(); }

private:
    static VirtualColumnsDescription createVirtuals();

    /// Restores the data of this table from backup. `metadata_version` is the version of the table's metadata when
    /// the restore was scheduled, `names_verified` means that the column names in the backup are its names.
    /// A stored column in `unmapped_names` fails the restore instead of being dropped as a column the table lacks.
    void restoreDataImpl(
        const BackupPtr & backup, const String & data_path_in_backup, Int32 metadata_version, bool names_verified,
        const NameSet & unmapped_names, const ContextPtr & context);

    /// Renames (`new_name` is set) and drops (`new_name` is empty) of stored columns.
    struct ColumnChange
    {
        String name;
        String new_name;
    };

    /// The column changes of one `ALTER`, in order. A block left without columns keeps its number of rows: it gets
    /// `fill_column` with the type's default values or, if `fill_with_defaults` is set because every physical column
    /// has a default expression, all physical columns with the values that an `INSERT` without them would store.
    struct ColumnChangesEntry
    {
        Int32 metadata_version = 0;
        std::vector<ColumnChange> changes;
        NameAndTypePair fill_column;
        std::shared_ptr<const ColumnsDescription> fill_with_defaults;
    };

    static std::vector<ColumnChange> getColumnChanges(
        const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, ContextPtr context);
    /// `fill_actions` keeps the computation of the columns of `entry.fill_with_defaults` for the next blocks.
    static void applyColumnChanges(
        Block & block, const ColumnChangesEntry & entry, bool compress, const ContextPtr & context, ExpressionActionsPtr & fill_actions);
    static void setFillColumn(ColumnChangesEntry & entry, const StorageInMemoryMetadata & metadata);

    /// The blocks of the table together with the exact number of rows and bytes in them.
    /// The counters are a part of the same object, so they are published atomically with the
    /// blocks they describe: a reader never observes a row count that does not correspond to
    /// any state the table really had, and `SELECT count()` served from `totalRows` (the trivial
    /// count optimization) is always the exact number of rows of one of the committed states.
    struct BlocksWithCounts
    {
        Blocks blocks;
        size_t rows = 0;
        size_t bytes = 0;
        /// The metadata version of the last `ALTER` whose column renames and drops are applied to `blocks`.
        Int32 columns_version = 0;

        /// The identity of the blocks for the query condition cache: block `i` is block number
        /// `first_block_number + i` of the generation, and the same number of the same generation is
        /// always the same data. A state that is derived from the previous one by appending blocks or by
        /// removing them from the front (inserts, `max_rows_to_keep`, ...) is a copy that keeps the
        /// generation; any other state (e.g. after a mutation or `TRUNCATE`) is constructed anew and
        /// gets a new generation.
        UInt64 generation = nextGeneration();
        UInt64 first_block_number = 0;

        static UInt64 nextGeneration();
    };

    /// Table data belongs to the server: what this drops is not credited to the query, what it keeps is left to the server.
    void setData(std::unique_ptr<BlocksWithCounts> new_data);

    /// MultiVersion data storage, so that we can copy the vector of blocks to readers.

    MultiVersion<BlocksWithCounts> data;

    mutable std::mutex mutex;

    /// Every `ALTER` that renamed or dropped columns, for the writers whose blocks predate it. Protected by `mutex`.
    std::vector<ColumnChangesEntry> column_changes;

    bool delay_read_for_global_subqueries = false;
    bool is_temporary_table = false;
    MaterializedCTEWeakPtr materialized_cte;

    MultiVersion<MemorySettings> memory_settings;

    friend class ReadFromMemoryStorageStep;
};

}
