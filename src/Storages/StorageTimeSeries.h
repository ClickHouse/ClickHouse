#pragma once

#include <Core/Names.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <base/defines.h>
#include <array>
#include <mutex>


namespace DB
{
class IBackup;
class TimeSeriesDeduplicationCache;
using TimeSeriesDeduplicationCachePtr = std::shared_ptr<TimeSeriesDeduplicationCache>;
struct TimeSeriesSettings;
using TimeSeriesSettingsPtr = std::shared_ptr<const TimeSeriesSettings>;

/// Represents a table engine to keep time series received by Prometheus protocols.
/// Examples of using this table engine:
///
/// CREATE TABLE ts ENGINE = TimeSeries()
/// -OR-
/// CREATE TABLE ts ENGINE = TimeSeries() SAMPLES [db].table1 TAGS [db].table2 TIME RANGES [db].table3 METRIC FAMILIES [db].table4
/// -OR-
/// CREATE TABLE ts ENGINE = TimeSeries() SAMPLES ENGINE = MergeTree TAGS ENGINE = ReplacingMergeTree TIME RANGES ENGINE = AggregatingMergeTree METRIC FAMILIES ENGINE = ReplacingMergeTree
/// -OR-
/// CREATE TABLE ts ENGINE = TimeSeries()
///    SETTINGS tags_to_columns = {'instance': 'instance', 'job': 'job'}
///    SAMPLES ENGINE = ReplicatedMergeTree('zkpath', 'replica')
///    TAGS INNER COLUMNS (
///        id UUID DEFAULT reinterpretAsUUID(sipHash128(tags)) CODEC(ZSTD(3)),
///        instance LowCardinality(String),
///        job String)
///    ENGINE = ReplacingMergeTree, ...
///
class StorageTimeSeries final : public StorageWithCommonVirtualColumns, WithContext
{
public:
    StorageTimeSeries(const StorageID & table_id, const ContextPtr & local_context,
                      LoadingStrictnessLevel mode, bool is_restore_from_backup,
                      const ASTCreateQuery & query, const ColumnsDescription & columns, const String & comment);

    ~StorageTimeSeries() override;

    std::string getName() const override { return "TimeSeries"; }

    std::shared_ptr<const TimeSeriesSettings> getStorageSettings() const { return storage_settings.get(); }

    /// Returns the schema version of this table (the `version` setting, see TimeSeriesVersion.h).
    UInt64 getVersion() const;

    /// Returns the target table (works for both inner and external targets).
    StoragePtr getTargetTable(ViewTarget::Kind target_kind, const ContextPtr & local_context) const;
    StoragePtr tryGetTargetTable(ViewTarget::Kind target_kind, const ContextPtr & local_context) const;
    StorageID getTargetTableID(ViewTarget::Kind target_kind, const ContextPtr & local_context) const;
    StorageID tryGetTargetTableID(ViewTarget::Kind target_kind, const ContextPtr & local_context) const;

    bool isInnerTable(ViewTarget::Kind target_kind) const;
    bool hasInnerTables() const { return has_inner_tables; }

    /// Whether this table has a target of the given kind (the recent samples and time ranges targets are optional).
    bool hasTarget(ViewTarget::Kind target_kind) const;

    /// Returns all possible target kinds: Samples, RecentSamples, Tags, TimeRanges, and MetricFamilies.
    /// A concrete table can have no recent samples or time ranges target (see hasTarget).
    static constexpr std::array<ViewTarget::Kind, 5> getTargetKinds()
    {
        return {ViewTarget::Samples, ViewTarget::RecentSamples, ViewTarget::Tags, ViewTarget::TimeRanges, ViewTarget::MetricFamilies};
    }

    /// The groups of target tables an `INSERT` into this table writes into, depending on the columns it lists
    /// (empty `insert_columns` means all the columns), see `TimeSeriesSink`.
    struct InsertTargets
    {
        /// The "tags" and "samples" tables, and the optional "time ranges" and "recent samples" tables.
        bool tags_and_samples = false;
        /// The "metric families" table.
        bool metric_families = false;
        /// Whether the table stores histogram samples (has the outer column `histograms`), and whether
        /// the INSERT writes that column. If it does, the "tags" and "samples" tables are written too.
        bool has_histograms_column = false;
        bool histograms = false;

        /// Whether the target of `target_kind` belongs to one of the groups above. The optional targets the table
        /// does not have (see `hasTarget`) are not checked here.
        [[nodiscard]] bool contains(ViewTarget::Kind target_kind) const;
    };
    InsertTargets getInsertTargets(const Names & insert_columns) const;

    /// Return the caches used to skip the rows already written to the "tags" and "metric families" tables,
    /// or null if the cache is disabled by the settings (see `tags_deduplication_cache_size_bytes`
    /// and `metric_families_deduplication_cache_size_bytes`).
    TimeSeriesDeduplicationCachePtr getTagsDeduplicationCache() const;
    TimeSeriesDeduplicationCachePtr getMetricFamiliesDeduplicationCache() const;

    /// Clears the caches used by inserts, so that the next insert writes all its rows to the target tables.
    /// It's called by `TRUNCATE TABLE` and by `SYSTEM DROP TIME SERIES CACHES`.
    void clearCaches();

    /// Clears the caches (see `clearCaches`) of the `TimeSeries` tables of this server which write to the table `table_id`:
    /// of the table owning it as an inner target, and of the tables having it as an external target, also through
    /// other tables (for example, through an `Alias` of it).
    /// It's called when `TRUNCATE TABLE` removes the rows of `table_id`, whichever table the statement names:
    /// a `TimeSeries` table, its target, or a table behind that target.
    static void clearCachesOfTablesWritingTo(const StorageID & table_id, const ContextPtr & local_context);

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// With `FINAL` the read deduplicates unmerged rows of the inner "tags" table, so a series is returned
    /// exactly once (see `makeASTSelectFromTimeSeries`).
    bool supportsFinal() const override { return true; }

    static VirtualColumnsDescription createVirtuals();

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr local_context) override;

    void drop() override;
    void dropInnerTableIfAny(bool sync, ContextPtr local_context) override;

    /// Forward the size guard onto every inner target table that `dropInnerTableIfAny`
    /// will actually drop.
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;

    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    /// A table whose samples, tags and metric families targets are all external refuses `TRUNCATE` (see `truncate`),
    /// so `TRUNCATE ALL TABLES` skips it instead of failing. Its targets, external and inner, are tables on their own,
    /// and that statement truncates the ones it selects.
    bool supportsTruncate() const override;

    void renameInMemory(const StorageID & new_table_id) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;
    void alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    /// Returns the folder in a backup from which the data of an inner table is restored. It has no files if the inner table was empty.
    static String getTargetDataPathInBackup(const IBackup & backup, const String & data_path_in_backup, ViewTarget::Kind target_kind);

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;
    Strings getDataPaths() const override;
#if CLICKHOUSE_CLOUD
    std::vector<StorageID> getInnerStorageIDs() const override;
#endif

private:
    /// Represents one of the target tables; `is_inner_table` is true when the table was auto-created by TimeSeries and is owned by it.
    struct Target
    {
        ViewTarget::Kind kind{};
        StorageID table_id = StorageID::createEmpty();
        bool is_inner_table = false;
    };

    /// Reads information about the target tables from the create query without creating anything.
    static std::vector<Target> findTargets(const ASTCreateQuery & create_query);

    /// Initializes information about the target tables and creates the inner ones (unless this is an ATTACH query).
    static std::vector<Target> buildTargets(
        const ASTCreateQuery & create_query,
        const StorageID & table_id,
        const ContextPtr & local_context, LoadingStrictnessLevel mode, bool is_restore_from_backup);

    /// Returns the target of the given kind or null if this table has no such target.
    const Target * tryGetTarget(ViewTarget::Kind target_kind) const;

    /// Add this table to and remove it from the tables found by the UUIDs of their inner targets,
    /// see `clearCachesOfTablesWritingTo`.
    void registerInnerTargets();
    void unregisterInnerTargets();

    /// Auxiliary recent samples and time ranges targets do not count as owned data targets.
    bool hasInnerRequiredTables() const;

    /// Implementation for getTargetTable() and tryGetTargetTable().
    StoragePtr getTargetTableImpl(ViewTarget::Kind target_kind, const ContextPtr & local_context, bool throw_if_not_found) const;

    /// Creates a cache from the current settings, replacing the old one, or drops it when the settings disable it.
    /// The running inserts continue with the old cache.
    void createOrDropTagsDeduplicationCache();
    void createOrDropMetricFamiliesDeduplicationCache();

    MultiVersion<TimeSeriesSettings> storage_settings;

    std::vector<Target> targets;
    bool has_inner_tables = false;

    mutable std::mutex caches_mutex;
    TimeSeriesDeduplicationCachePtr tags_deduplication_cache TSA_GUARDED_BY(caches_mutex);
    TimeSeriesDeduplicationCachePtr metric_families_deduplication_cache TSA_GUARDED_BY(caches_mutex);
};

std::shared_ptr<StorageTimeSeries> storagePtrToTimeSeries(StoragePtr storage);
std::shared_ptr<const StorageTimeSeries> storagePtrToTimeSeries(ConstStoragePtr storage);

}
