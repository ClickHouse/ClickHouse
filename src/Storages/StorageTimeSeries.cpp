#include <base/pathToString.h>
#include <Storages/StorageTimeSeries.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Processors/QueryPlan/ReadFromTimeSeries.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTRenameQuery.h>
#include <Backups/BackupPathUtils.h>
#include <Parsers/ASTSetQuery.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/IBackup.h>
#include <Backups/RestorerFromBackup.h>
#include <Common/quoteString.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageProxy.h>
#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Storages/TimeSeries/TimeSeriesSink.h>
#include <Parsers/Prometheus/CreateQueryTimeSeriesSettings.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/createTimeSeriesInnerTable.h>
#include <Storages/TimeSeries/makeASTSelectFromTimeSeries.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinition.h>
#include <Storages/tryGetOwnerTable.h>
#include <base/insertAtEnd.h>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <boost/algorithm/string.hpp>
#include <base/EnumReflection.h>
#include <fmt/ranges.h>


namespace CurrentMetrics
{
    extern const Metric TimeSeriesMetricFamiliesDeduplicationCacheEntries;
    extern const Metric TimeSeriesMetricFamiliesDeduplicationCacheBytes;
    extern const Metric TimeSeriesTagsDeduplicationCacheEntries;
    extern const Metric TimeSeriesTagsDeduplicationCacheBytes;
}

namespace ProfileEvents
{
    extern const Event TimeSeriesMetricFamiliesDeduplicationCacheHits;
    extern const Event TimeSeriesMetricFamiliesDeduplicationCacheMisses;
    extern const Event TimeSeriesTagsDeduplicationCacheHits;
    extern const Event TimeSeriesTagsDeduplicationCacheMisses;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool enable_time_series_table;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsUInt64 metric_families_deduplication_cache_expiration_seconds;
    extern const TimeSeriesSettingsUInt64 metric_families_deduplication_cache_size_bytes;
    extern const TimeSeriesSettingsUInt64 tags_deduplication_cache_expiration_seconds;
    extern const TimeSeriesSettingsUInt64 tags_deduplication_cache_size_bytes;
    extern const TimeSeriesSettingsMap tags_to_columns;
    extern const TimeSeriesSettingsUInt64 version;
}

namespace ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int CANNOT_UPDATE_COLUMN;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNEXPECTED_TABLE_ENGINE;
    extern const int UNKNOWN_TABLE;
}


namespace
{
    /// The `TimeSeries` tables of the server by the UUIDs of their inner target tables.
    /// A `TimeSeries` table finds an inner target by its UUID (in a database which has UUIDs), so the target stays its target
    /// under any name: it can be renamed, moved to another database or exchanged with another table. The name of a table
    /// therefore doesn't tell which `TimeSeries` table writes to it, and this is the way back from the table to that table.
    /// A table adds itself at the end of its constructor and removes itself at the beginning of its destructor, so the tables
    /// found here stay usable while the mutex is held. Only their names, targets and settings are read under the mutex.
    struct InnerTargetOwners
    {
        std::mutex mutex;
        std::unordered_multimap<UUID, StorageTimeSeries *> owners TSA_GUARDED_BY(mutex);
    };

    InnerTargetOwners & getInnerTargetOwners()
    {
        [[clang::no_destroy]] static InnerTargetOwners inner_target_owners;
        return inner_target_owners;
    }

    /// Normalizes the create query.
    boost::intrusive_ptr<const ASTCreateQuery> makeNormalizedCreateQuery(
        const ASTCreateQuery & query, const ContextPtr & local_context, LoadingStrictnessLevel mode, bool is_restore_from_backup)
    {
        auto copy = boost::static_pointer_cast<ASTCreateQuery>(query.clone());
        normalizeTimeSeriesDefinition(*copy, local_context, mode, is_restore_from_backup);
        return copy;
    }

    /// Only the settings which don't affect the stored data can be altered
    /// (`filter_by_min_time_and_max_time` applies to tables of earlier versions, `native_histogram_bucket_limit` to tables
    /// storing histogram samples, see checkTimeSeriesSettings).
    void checkSettingCanBeAltered(std::string_view setting_name, std::string_view storage_name)
    {
        if ((setting_name != "filter_by_min_time_and_max_time")
            && (setting_name != "native_histogram_bucket_limit")
            && (setting_name != "metric_families_deduplication_cache_size_bytes")
            && (setting_name != "metric_families_deduplication_cache_expiration_seconds")
            && (setting_name != "tags_deduplication_cache_size_bytes")
            && (setting_name != "tags_deduplication_cache_expiration_seconds"))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Setting '{}' of storage {} cannot be changed after the table is created", setting_name, storage_name);
    }

    /// A mutation also recalculates the MATERIALIZED columns which read a changed column.
    std::optional<String> findChangedIdentifyingColumn(
        const NameSet & identifying_columns, const NameSet & changed_columns, const MaterializedColumnDependencies & dependencies)
    {
        for (const auto & column_name : identifying_columns)
        {
            if (changed_columns.contains(column_name) || !dependencies.findColumnsToRecalculate(column_name, changed_columns).empty())
                return column_name;
        }
        return std::nullopt;
    }

    /// Whether a target of the given kind is optional: the RecentSamples target is enabled by the `recent_samples_ttl_seconds`
    /// setting, and the TimeRanges target is enabled by the `store_time_ranges` setting.
    constexpr bool isOptionalTarget(ViewTarget::Kind target_kind)
    {
        return (target_kind == ViewTarget::RecentSamples) || (target_kind == ViewTarget::TimeRanges);
    }

    /// The codecs of the subcolumns of the generated `histograms` column as `SHOW CREATE TABLE` prints them in its column list.
    String describeHistogramsCodecsForDocs()
    {
        static constexpr std::string_view keyword = "CODEC";
        Strings lines;
        for (const auto & declaration : TimeSeriesHistogramsColumns::getCodecDeclarations())
            lines.push_back(fmt::format("    CODEC `{}.{}` {}",
                TimeSeriesColumnNames::Histograms, declaration.subcolumn, declaration.codec.substr(keyword.size())));
        return fmt::format("{}", fmt::join(lines, ",\n"));
    }
}


std::vector<StorageTimeSeries::Target> StorageTimeSeries::findTargets(const ASTCreateQuery & create_query)
{
    std::vector<Target> targets;
    for (auto target_kind : getTargetKinds())
    {
        /// An optional target exists only if the normalized create query has its clause (e.g. RECENT SAMPLES).
        /// The setting enabling the target cannot be checked here instead: a table created before the target
        /// existed has no such table on disk while the setting reads as its default enabling the target,
        /// and ATTACH never creates inner tables.
        if (isOptionalTarget(target_kind) && (!create_query.targets || !create_query.targets->tryGetTarget(target_kind)))
            continue;

        Target target;
        target.kind = target_kind;

        if (auto target_table_id = create_query.getTargetTableID(target_kind))
        {
            /// A target table is specified.
            target.table_id = target_table_id;
        }
        else
        {
            /// An inner target table should be used.
            target.table_id.uuid = create_query.getTargetInnerUUID(target_kind);
            target.is_inner_table = true;
        }

        targets.emplace_back(std::move(target));
    }

    return targets;
}


std::vector<StorageTimeSeries::Target> StorageTimeSeries::buildTargets(
    const ASTCreateQuery & create_query,
    const StorageID & table_id,
    const ContextPtr & local_context,
    LoadingStrictnessLevel mode,
    bool is_restore_from_backup)
{
    if (isFreshDefinition(mode) && !local_context->getSettingsRef()[Setting::enable_time_series_table])
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "TimeSeries table engine "
                        "is not enabled (the setting 'enable_time_series_table')");
    }

    auto targets = findTargets(create_query);

    /// Inner target tables are created only for a new table, ATTACH expects them to exist already.
    if (!expectsExistingState(mode))
    {
        for (const auto & target : targets)
        {
            if (!target.is_inner_table)
                continue;

            /// Create the inner target table using the pre-computed inner columns from the create query.
            /// The normalization always sets them; a query with an inner UUID but no inner columns
            /// can only come from hand-edited metadata.
            auto * inner_columns = create_query.getTargetInnerColumns(target.kind);
            if (!inner_columns)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The {} target of table {} has no inner columns",
                    magic_enum::enum_name(target.kind), table_id.getNameForLogs());
            auto inner_engine = boost::static_pointer_cast<ASTStorage>(
                create_query.getTargetInnerEngine(target.kind)
                    ? create_query.getTargetInnerEngine(target.kind)->ptr()
                    : ASTPtr{});
            createTimeSeriesInnerTable(
                target.kind, target.table_id.uuid, *inner_columns, inner_engine, table_id, getTimeSeriesVersion(create_query), local_context,
                is_restore_from_backup);
        }
    }

    return targets;
}


StorageTimeSeries::StorageTimeSeries(
    const StorageID & table_id,
    const ContextPtr & local_context,
    LoadingStrictnessLevel mode,
    bool is_restore_from_backup,
    const ASTCreateQuery & query,
    const ColumnsDescription & columns,
    const String & comment)
    : StorageWithCommonVirtualColumns(table_id)
    , WithContext(local_context->getGlobalContext())
{
    StorageInMemoryMetadata storage_metadata;
    auto settings = std::make_unique<TimeSeriesSettings>();

    /// The version is checked before the normalization: a definition of an unsupported version can't be normalized
    /// because it may contain settings or columns unknown to this server.
    UInt64 version = getTimeSeriesVersion(query);

    /// A table with an unsupported version can appear after a downgrade of ClickHouse. It's attached anyway,
    /// so that it can be inspected with SHOW CREATE TABLE and dropped together with its inner tables,
    /// while every operation over it is rejected (see TimeSeriesVersion.h).
    /// A new table with an unsupported version is rejected by `checkTimeSeriesSettings` during the normalization below.
    bool is_version_supported = isTimeSeriesVersionSupported(version);

    /// An unsupported version is tolerated only for a stored definition.
    if (!is_version_supported && expectsExistingState(mode) && !isFreshDefinition(mode))
    {
        /// Only the identifiers of the target tables are taken from the definition.
        targets = findTargets(query);
        (*settings)[TimeSeriesSetting::version] = version;
        storage_metadata.setColumns(columns);
    }
    else
    {
        auto normalized_create_query = makeNormalizedCreateQuery(query, local_context, mode, is_restore_from_backup);

        /// Load TimeSeries settings from the `SETTINGS` clause.
        if (normalized_create_query->storage)
            settings->loadFromQuery(*normalized_create_query->storage);

        /// The normalization checks a new table only, and `RESTORE` creates one from a definition in the backup.
        /// Before `buildTargets`, which creates the inner tables that a rejected definition would leave behind.
        if (isFreshDefinition(mode))
            checkTimeSeriesSettings(*settings);

        targets = buildTargets(*normalized_create_query, table_id, local_context, mode, is_restore_from_backup);

        /// Re-derive columns from the normalized AST rather than trusting the `columns` argument.
        /// For CREATE / RESTORE the query arrives already normalized.
        /// However for ATTACH InterpreterCreateQuery doesn't normalize the create query,
        /// so `columns` can contain prealpha outer columns which we should upgrade.
        auto normalized_columns = InterpreterCreateQuery::getColumnsDescription(
            *normalized_create_query->columns_list, local_context, mode);
        storage_metadata.setColumns(normalized_columns);

        /// The metadata must carry the whole `SETTINGS` clause because a settings alter changes that clause
        /// and the result replaces the one in the create query.
        if (normalized_create_query->storage && normalized_create_query->storage->settings)
            storage_metadata.setSettingsChanges(normalized_create_query->storage->settings->clone());
    }

    has_inner_tables = std::ranges::any_of(targets, &Target::is_inner_table);
    storage_settings.set(std::move(settings));
    createOrDropTagsDeduplicationCache();
    createOrDropMetricFamiliesDeduplicationCache();

    if (!comment.empty())
        storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    /// It's the last step: the table is found by other threads from now on, and it must not fail after that.
    registerInnerTargets();
}


UInt64 StorageTimeSeries::getVersion() const
{
    return (*storage_settings.get())[TimeSeriesSetting::version];
}


StorageTimeSeries::~StorageTimeSeries()
{
    unregisterInnerTargets();
}


void StorageTimeSeries::registerInnerTargets()
{
    try
    {
        auto & inner_target_owners = getInnerTargetOwners();
        std::lock_guard lock{inner_target_owners.mutex};
        for (const auto & target : targets)
        {
            if (target.is_inner_table && target.table_id.hasUUID())
                inner_target_owners.owners.emplace(target.table_id.uuid, this);
        }
    }
    catch (...)
    {
        /// The destructor isn't called for a table whose constructor failed.
        unregisterInnerTargets();
        throw;
    }
}

void StorageTimeSeries::unregisterInnerTargets()
{
    auto & inner_target_owners = getInnerTargetOwners();
    std::lock_guard lock{inner_target_owners.mutex};
    for (const auto & target : targets)
    {
        if (!target.is_inner_table || !target.table_id.hasUUID())
            continue;

        auto [begin, end] = inner_target_owners.owners.equal_range(target.table_id.uuid);
        for (auto it = begin; it != end;)
        {
            if (it->second == this)
                it = inner_target_owners.owners.erase(it);
            else
                ++it;
        }
    }
}


const StorageTimeSeries::Target * StorageTimeSeries::tryGetTarget(ViewTarget::Kind target_kind) const
{
    for (const auto & target : targets)
    {
        if (target.kind == target_kind)
            return &target;
    }
    return nullptr;
}


bool StorageTimeSeries::hasTarget(ViewTarget::Kind target_kind) const
{
    return tryGetTarget(target_kind) != nullptr;
}


StoragePtr StorageTimeSeries::getTargetTable(ViewTarget::Kind target_kind, const ContextPtr & local_context) const
{
    return getTargetTableImpl(target_kind, local_context, /* throw_if_not_found = */ true);
}

StoragePtr StorageTimeSeries::tryGetTargetTable(ViewTarget::Kind target_kind, const ContextPtr & local_context) const
{
    return getTargetTableImpl(target_kind, local_context, /* throw_if_not_found = */ false);
}

StoragePtr StorageTimeSeries::getTargetTableImpl(ViewTarget::Kind target_kind, const ContextPtr & local_context, bool throw_if_not_found) const
{
    const auto * target_ptr = tryGetTarget(target_kind);
    if (!target_ptr)
    {
        if (isOptionalTarget(target_kind))
        {
            if (throw_if_not_found)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "TimeSeries table {} has no {} target table",
                                getStorageID().getNameForLogs(), target_kind);
            return nullptr;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected target kind {}", target_kind);
    }
    const auto & target = *target_ptr;

    auto lookup = [&](const StorageID & id) -> StoragePtr
    {
        return DatabaseCatalog::instance()
            .tryGetDatabaseAndTable(local_context->tryResolveStorageID(id), local_context)
            .second;
    };

    /// For external targets `target.table_id` contains a table name.
    if (!target.table_id.table_name.empty())
    {
        auto res = lookup(target.table_id);
        if (!res && throw_if_not_found)
        {
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "The {} target table {} for TimeSeries table {} doesn't exist",
                            target_kind, target.table_id.getNameForLogs(), getStorageID().getNameForLogs());
        }
        return res;
    }

    /// For inner targets in Atomic databases `target.table_id` has a UUID but no name — look up directly by UUID.
    if (target.table_id.hasUUID())
    {
        auto res = DatabaseCatalog::instance().tryGetByUUID(target.table_id.uuid).second;
        if (!res && throw_if_not_found)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "The {} inner table {} for TimeSeries table {} doesn't exist",
                            target_kind, target.table_id.getNameForLogs(), getStorageID().getNameForLogs());
        return res;
    }

    chassert(target.table_id.empty());

    /// For inner targets in non-Atomic databases, `target.table_id` is empty and we look up the inner table by its constructed name.
    StorageID time_series_table_id = getStorageID();
    StorageID inner_table_id{time_series_table_id.getDatabaseName(), getTimeSeriesInnerTableName(target_kind, time_series_table_id, getVersion())};

    if (auto res = lookup(inner_table_id))
        return res;

    /// Fallback for legacy tables created before the samples inner table was renamed
    /// from `.inner.data.*` to `.inner.samples.*`
    if (target_kind == ViewTarget::Samples)
    {
        inner_table_id.table_name = getTimeSeriesInnerTableName("data", time_series_table_id);
        if (auto res = lookup(inner_table_id))
            return res;
    }

    if (throw_if_not_found)
    {
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "The {} inner table {} for TimeSeries table {} doesn't exist",
                        target_kind, inner_table_id.getNameForLogs(), getStorageID().getNameForLogs());
    }

    return nullptr;
}


StorageID StorageTimeSeries::getTargetTableID(ViewTarget::Kind target_kind, const ContextPtr & local_context) const
{
    return getTargetTable(target_kind, local_context)->getStorageID();
}

StorageID StorageTimeSeries::tryGetTargetTableID(ViewTarget::Kind target_kind, const ContextPtr & local_context) const
{
    if (auto target_table = tryGetTargetTable(target_kind, local_context))
        return target_table->getStorageID();
    return StorageID::createEmpty();
}

bool StorageTimeSeries::isInnerTable(ViewTarget::Kind target_kind) const
{
    const auto * target = tryGetTarget(target_kind);
    if (!target)
    {
        if (isOptionalTarget(target_kind))
            return false;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected target kind {}", target_kind);
    }
    return target->is_inner_table;
}


bool StorageTimeSeries::hasInnerRequiredTables() const
{
    return isInnerTable(ViewTarget::Samples)
        || isInnerTable(ViewTarget::Tags)
        || isInnerTable(ViewTarget::MetricFamilies);
}


void StorageTimeSeries::createOrDropTagsDeduplicationCache()
{
    std::lock_guard lock{caches_mutex};

    /// The settings are read under the mutex, so that the cache updated last follows the settings published last.
    auto settings_ptr = storage_settings.get();
    const auto & settings = *settings_ptr;

    size_t max_size_bytes = settings[TimeSeriesSetting::tags_deduplication_cache_size_bytes];
    UInt64 expiration_seconds = settings[TimeSeriesSetting::tags_deduplication_cache_expiration_seconds];

    /// The cache is used only by supported versions. Every insert changes `min_time` and `max_time`, so the rows of the tags table
    /// can be deduplicated only if it doesn't store these columns (tables of earlier versions with `store_min_time_and_max_time` enabled store them).
    UInt64 version = settings[TimeSeriesSetting::version];
    bool enabled = isTimeSeriesVersionSupported(version) && (version >= TimeSeriesVersion::MIN_WITH_DEDUPLICATION_CACHES)
        && !settings.hasMinTimeAndMaxTimeInTagsTable() && max_size_bytes && expiration_seconds;
    if (!enabled)
    {
        tags_deduplication_cache = nullptr;
        return;
    }

    /// A new cache replaces the old one, the running inserts continue with the old one.
    tags_deduplication_cache = std::make_shared<TimeSeriesDeduplicationCache>(
        max_size_bytes,
        expiration_seconds,
        CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries,
        CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes,
        ProfileEvents::TimeSeriesTagsDeduplicationCacheHits,
        ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses);
}

void StorageTimeSeries::createOrDropMetricFamiliesDeduplicationCache()
{
    std::lock_guard lock{caches_mutex};

    /// The settings are read under the mutex, so that the cache updated last follows the settings published last.
    auto settings_ptr = storage_settings.get();
    const auto & settings = *settings_ptr;

    size_t max_size_bytes = settings[TimeSeriesSetting::metric_families_deduplication_cache_size_bytes];
    UInt64 expiration_seconds = settings[TimeSeriesSetting::metric_families_deduplication_cache_expiration_seconds];

    /// The cache is used only by supported versions.
    UInt64 version = settings[TimeSeriesSetting::version];
    bool enabled = isTimeSeriesVersionSupported(version) && (version >= TimeSeriesVersion::MIN_WITH_DEDUPLICATION_CACHES)
        && max_size_bytes && expiration_seconds;
    if (!enabled)
    {
        metric_families_deduplication_cache = nullptr;
        return;
    }

    /// A new cache replaces the old one, the running inserts continue with the old one.
    metric_families_deduplication_cache = std::make_shared<TimeSeriesDeduplicationCache>(
        max_size_bytes,
        expiration_seconds,
        CurrentMetrics::TimeSeriesMetricFamiliesDeduplicationCacheEntries,
        CurrentMetrics::TimeSeriesMetricFamiliesDeduplicationCacheBytes,
        ProfileEvents::TimeSeriesMetricFamiliesDeduplicationCacheHits,
        ProfileEvents::TimeSeriesMetricFamiliesDeduplicationCacheMisses);
}

TimeSeriesDeduplicationCachePtr StorageTimeSeries::getTagsDeduplicationCache() const
{
    std::lock_guard lock{caches_mutex};
    return tags_deduplication_cache;
}

TimeSeriesDeduplicationCachePtr StorageTimeSeries::getMetricFamiliesDeduplicationCache() const
{
    std::lock_guard lock{caches_mutex};
    return metric_families_deduplication_cache;
}

void StorageTimeSeries::clearCaches()
{
    checkTimeSeriesVersionIsSupported(*this);
    createOrDropTagsDeduplicationCache();
    createOrDropMetricFamiliesDeduplicationCache();
}

void StorageTimeSeries::clearCachesOfTablesWritingTo(const StorageID & table_id, const ContextPtr & local_context)
{
    std::vector<StorageID> tables_to_visit{table_id};
    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> visited;

    while (!tables_to_visit.empty())
    {
        auto id = std::move(tables_to_visit.back());
        tables_to_visit.pop_back();

        if (!visited.insert(id).second)
            continue;

        auto [database, table] = DatabaseCatalog::instance().tryGetDatabaseAndTable(id, local_context);
        if (!table)
            continue;

        /// The casts don't load a table which is not loaded yet (see the `lazy_load_tables` database setting):
        /// `TimeSeries` and `Alias` tables are never loaded lazily.
        if (auto time_series = castStorage<StorageTimeSeries>(table, DeferredTable::Skip))
        {
            /// No grants are checked: clearing the caches removes nothing, the next inserts just write their rows again.
            /// A table of an unsupported version has no caches, and `clearCaches` refuses it.
            if (isTimeSeriesVersionSupported(time_series->getVersion()))
                time_series->clearCaches();

            /// The search goes on from this table as from any other one: a `TimeSeries` table can be a target
            /// of another `TimeSeries` table, which then has the rows of this one in its caches too.
        }

        /// An inner target is written to by the table owning it. The owner knows the target by its UUID, whatever its name is now.
        if (auto uuid = table->getStorageID().uuid; uuid != UUIDHelpers::Nil)
        {
            auto & inner_target_owners = getInnerTargetOwners();
            std::lock_guard lock{inner_target_owners.mutex};
            auto [begin, end] = inner_target_owners.owners.equal_range(uuid);
            for (auto it = begin; it != end; ++it)
                tables_to_visit.push_back(it->second->getStorageID());
        }

        /// The owner of an inner table is also found by the name of the table: this is how a `TimeSeries` table knows its
        /// inner targets in a database without UUIDs. A materialized view found this way is followed too, it can be a target.
        if (auto owner = tryGetOwnerStorage(database, id.table_name, local_context))
            tables_to_visit.push_back(owner->getStorageID());

        /// An `Alias` passes `TRUNCATE` on to its target, which can be a target of other `TimeSeries` tables.
        if (auto alias = castStorage<StorageAlias>(table, DeferredTable::Skip))
        {
            for (const auto & [target_database, target_table] : alias->getTargetChain())
                tables_to_visit.emplace_back(target_database, target_table);
        }

        /// A `TimeSeries` table refers to its external targets. Such a target can keep its rows in the table it refers to
        /// (an `Alias` does), so the tables referring to this one are followed too, whatever they are: clearing the caches
        /// of a table which doesn't write here costs only a repeated write of its rows.
        insertAtEnd(tables_to_visit, DatabaseCatalog::instance().getReferentialDependents(id));
    }
}

NameSet StorageTimeSeries::getIdentifyingColumnsOfTagsTable() const
{
    NameSet columns{TimeSeriesColumnNames::ID, TimeSeriesColumnNames::MetricName, TimeSeriesColumnNames::Tags};
    auto settings = getStorageSettings();
    const Map & tags_to_columns = (*settings)[TimeSeriesSetting::tags_to_columns];
    for (const auto & tag_name_and_column_name : tags_to_columns)
        columns.insert(tag_name_and_column_name.safeGet<Tuple>().at(1).safeGet<String>());
    return columns;
}

std::optional<NameSet>
StorageTimeSeries::tryGetIdentifyingColumnsOfInnerTagsTable(const StorageID & table_id, const ContextPtr & local_context)
{
    if (table_id.hasUUID())
    {
        auto & inner_target_owners = getInnerTargetOwners();
        std::lock_guard lock{inner_target_owners.mutex};
        auto [begin, end] = inner_target_owners.owners.equal_range(table_id.uuid);
        for (auto it = begin; it != end; ++it)
        {
            const auto * target = it->second->tryGetTarget(ViewTarget::Tags);
            if (target && target->is_inner_table && target->table_id.uuid == table_id.uuid)
                return it->second->getIdentifyingColumnsOfTagsTable();
        }
    }

    /// In a database without UUIDs an inner table is known by its name.
    auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name);
    if (!database)
        return std::nullopt;

    auto owner = castStorage<StorageTimeSeries>(tryGetOwnerStorage(database, table_id.table_name, local_context), DeferredTable::Skip);
    if (!owner || !owner->isInnerTable(ViewTarget::Tags) || owner->tryGetTargetTableID(ViewTarget::Tags, local_context) != table_id)
        return std::nullopt;

    return owner->getIdentifyingColumnsOfTagsTable();
}

void StorageTimeSeries::checkAlterOfInnerTableIsPossible(
    const StoragePtr & table, const ColumnsDescription & columns, const AlterCommands & commands, const ContextPtr & local_context)
{
    /// A replica must apply what its initiator has already committed.
    if (isSecondaryDDLReplay(local_context))
        return;

    const auto * id_column = columns.tryGet(TimeSeriesColumnNames::ID);
    if (!id_column)
        return;

    const auto identifying_columns = tryGetIdentifyingColumnsOfInnerTagsTable(table->getStorageID(), local_context);
    if (!identifying_columns)
        return;

    const auto & id_default = id_column->default_desc;

    auto changes_id_default = [&](const AlterCommand & command)
    {
        if (command.type != AlterCommand::MODIFY_COLUMN || command.column_name != TimeSeriesColumnNames::ID)
            return false;
        if (command.to_remove == AlterCommand::RemoveProperty::DEFAULT
            || command.to_remove == AlterCommand::RemoveProperty::MATERIALIZED
            || command.to_remove == AlterCommand::RemoveProperty::ALIAS)
            return true;
        if (!command.default_expression)
            return false;
        ColumnDefault new_default;
        new_default.kind = command.default_kind;
        new_default.expression = command.default_expression;
        return !(new_default == id_default);
    };

    /// `LowCardinality` doesn't change the values, and so it doesn't change their hashes.
    auto changes_type_of_identifying_column = [&](const AlterCommand & command)
    {
        if (command.type != AlterCommand::MODIFY_COLUMN || !command.data_type || !identifying_columns->contains(command.column_name))
            return false;
        const auto * column = columns.tryGet(command.column_name);
        return column && !recursiveRemoveLowCardinality(command.data_type)->equals(*recursiveRemoveLowCardinality(column->type));
    };

    const MaterializedColumnDependencies dependencies{columns, local_context};

    bool share_nested_offsets = true;
    if (auto merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load))
        share_nested_offsets = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

    auto find_removed_identifying_column = [&](const AlterCommand & command) -> std::optional<String>
    {
        if (command.type == AlterCommand::DROP_COLUMN)
        {
            NameSet removed_columns{command.column_name};
            /// `n` also denotes the group of the columns `n.*`: `DROP COLUMN n` can remove their data even if there is a column `n`.
            if (share_nested_offsets)
            {
                for (const auto & column : columns)
                {
                    if (column.name.starts_with(command.column_name + "."))
                        removed_columns.insert(column.name);
                }
            }
            return findChangedIdentifyingColumn(*identifying_columns, removed_columns, dependencies);
        }

        if (command.type != AlterCommand::RENAME_COLUMN)
            return std::nullopt;
        if (identifying_columns->contains(command.column_name))
            return command.column_name;
        if (!id_default.expression)
            return std::nullopt;
        /// The new name of the column is written to the `DEFAULT` expression of `id`.
        IdentifierNameSet names;
        id_default.expression->collectIdentifierNames(names);
        return names.contains(command.column_name) ? std::make_optional(command.column_name) : std::nullopt;
    };

    for (const auto & command : commands)
    {
        if (command.ignore)
            continue;

        if (changes_id_default(command))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot change or remove the DEFAULT expression of column `id` of the inner tags table of a TimeSeries table: "
                "the same time series would get another identifier");

        if (changes_type_of_identifying_column(command))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot change the type of column {} of the inner tags table of a TimeSeries table from {} to {}: "
                "the same time series could get another identifier",
                backQuote(command.column_name), columns.get(command.column_name).type->getName(), command.data_type->getName());

        if (auto column_name = find_removed_identifying_column(command))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot clear, drop, rename or recalculate column {} of the inner tags table of a TimeSeries table: "
                "the identifiers and the labels of the stored time series can't be changed",
                backQuote(*column_name));
    }
}

void StorageTimeSeries::checkMutationOfInnerTableIsPossible(
    const StoragePtr & table, const MutationCommands & commands, const ContextPtr & local_context)
{
    /// A replica must apply what its initiator has already committed.
    if (isSecondaryDDLReplay(local_context))
        return;

    auto changed_columns = commands.getAllUpdatedColumns();
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::MATERIALIZE_COLUMN)
            changed_columns.insert(command.column_name);
    }
    if (changed_columns.empty())
        return;

    const auto identifying_columns = tryGetIdentifyingColumnsOfInnerTagsTable(table->getStorageID(), local_context);
    if (!identifying_columns)
        return;

    const auto metadata_snapshot = table->getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ true);
    const MaterializedColumnDependencies dependencies{metadata_snapshot->getColumns(), local_context};
    if (auto column_name = findChangedIdentifyingColumn(*identifying_columns, changed_columns, dependencies))
        throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN,
            "Cannot update, materialize or recalculate column {} of the inner tags table of a TimeSeries table: "
            "the identifiers and the labels of the stored time series can't be changed",
            backQuote(*column_name));
}


void StorageTimeSeries::drop()
{
    /// Sync flag and the setting make sense for Atomic databases only.
    /// However, with Atomic databases, IStorage::drop() can be called only from a background task in DatabaseCatalog.
    /// Running synchronous DROP from that task leads to deadlock.
    dropInnerTableIfAny(/* sync= */ false, getContext());
}

void StorageTimeSeries::dropInnerTableIfAny(bool sync, ContextPtr local_context)
{
    if (!hasInnerTables())
        return;

    for (auto target_kind : getTargetKinds())
    {
        if (isInnerTable(target_kind))
        {
            if (auto inner_table_id = tryGetTargetTableID(target_kind, local_context))
            {
                /// DDLGuards must be locked in order of increasing table name, so the inner guard
                /// may be requested only when this table's name sorts first.
                bool may_lock_ddl_guard = getStorageID().getQualifiedName() < inner_table_id.getQualifiedName();
                InterpreterDropQuery::executeDropQuery(ASTDropQuery::Kind::Drop, local_context, inner_table_id,
                                                    sync, /* ignore_sync_setting= */ true, may_lock_ddl_guard);
            }
        }
    }
}

void StorageTimeSeries::checkTableSizeBelowDropLimit(ContextPtr query_context) const
{
    if (!hasInnerTables())
        return;

    for (auto target_kind : getTargetKinds())
    {
        if (!isInnerTable(target_kind))
            continue;

        if (auto inner_table = tryGetTargetTable(target_kind, query_context))
            inner_table->checkTableSizeBelowDropLimit(query_context);
    }
}

bool StorageTimeSeries::supportsTruncate() const
{
    return hasInnerRequiredTables();
}

void StorageTimeSeries::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr local_context, TableExclusiveLockHolder &)
{
    checkTimeSeriesVersionIsSupported(*this);

    if (!hasInnerRequiredTables())
    {
        throw Exception(ErrorCodes::INCORRECT_QUERY, "TimeSeries table {} targets only existing tables. Execute the statement directly on it.",
                        getStorageID().getNameForLogs());
    }

    /// The inner tables are truncated one by one, so everything is authorized before the first of them is changed.
    /// The grant on an inner table itself is not required. But a table that stands in place of an inner table can pass
    /// `TRUNCATE` on to other tables, as an `Alias` does, and that requires the grants on those tables.
    for (auto target_kind : getTargetKinds())
    {
        if (!isInnerTable(target_kind))
            continue;

        if (auto alias = castStorage<StorageAlias>(getTargetTable(target_kind, local_context), DeferredTable::Load))
        {
            for (const auto & [database, table] : alias->getTargetChain())
                local_context->checkAccess(AccessType::TRUNCATE, database, table);
        }
    }

    /// The caches are cleared before the truncation: if it fails in the middle, the next insert writes its rows again instead of skipping them.
    clearCaches();

    for (auto target_kind : getTargetKinds())
    {
        /// We truncate only inner tables here.
        if (isInnerTable(target_kind))
        {
            auto inner_table_id = getTargetTableID(target_kind, local_context);
            /// `propagate_metadata_transaction` is false because the transaction can only be consumed once, so the DDL worker
            /// commits it after all the inner tables are truncated. If the server dies in between, the entry is executed
            /// again, which is safe: TRUNCATE is idempotent.
            InterpreterDropQuery::executeDropQuery(
                ASTDropQuery::Kind::Truncate, local_context, inner_table_id, /* sync= */ true,
                /* ignore_sync_setting= */ false, /* need_ddl_guard= */ false, /* propagate_metadata_transaction= */ false);
        }
    }
}


std::optional<UInt64> StorageTimeSeries::totalRows(ContextPtr query_context) const
{
    if (!hasInnerTables())
        return 0;
    UInt64 total_rows = 0;
    for (auto target_kind : getTargetKinds())
    {
        if (isInnerTable(target_kind))
        {
            auto inner_table = tryGetTargetTable(target_kind, query_context);
            if (!inner_table)
                return std::nullopt;

            auto total_rows_in_inner_table = inner_table->totalRows(query_context);
            if (!total_rows_in_inner_table)
                return std::nullopt;

            total_rows += *total_rows_in_inner_table;
        }
    }
    return total_rows;
}

std::optional<UInt64> StorageTimeSeries::totalBytes(ContextPtr query_context) const
{
    if (!hasInnerTables())
        return 0;
    UInt64 total_bytes = 0;
    for (auto target_kind : getTargetKinds())
    {
        if (isInnerTable(target_kind))
        {
            auto inner_table = tryGetTargetTable(target_kind, query_context);
            if (!inner_table)
                return std::nullopt;

            auto total_bytes_in_inner_table = inner_table->totalBytes(query_context);
            if (!total_bytes_in_inner_table)
                return std::nullopt;

            total_bytes += *total_bytes_in_inner_table;
        }
    }
    return total_bytes;
}

std::optional<UInt64> StorageTimeSeries::totalBytesUncompressed(const Settings & settings) const
{
    if (!hasInnerTables())
        return 0;
    UInt64 total_bytes = 0;
    for (auto target_kind : getTargetKinds())
    {
        if (isInnerTable(target_kind))
        {
            auto inner_table = tryGetTargetTable(target_kind, getContext());
            if (!inner_table)
                return std::nullopt;

            auto total_bytes_in_inner_table = inner_table->totalBytesUncompressed(settings);
            if (!total_bytes_in_inner_table)
                return std::nullopt;

            total_bytes += *total_bytes_in_inner_table;
        }
    }
    return total_bytes;
}

Strings StorageTimeSeries::getDataPaths() const
{
    Strings data_paths;
    for (auto target_kind : getTargetKinds())
    {
        auto table = tryGetTargetTable(target_kind, getContext());
        if (!table)
            continue;

        insertAtEnd(data_paths, table->getDataPaths());
    }
    return data_paths;
}


bool StorageTimeSeries::optimize(
    const ASTPtr & query,
    const StorageMetadataPtr &,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    checkTimeSeriesVersionIsSupported(*this);

    if (!hasInnerRequiredTables())
    {
        throw Exception(ErrorCodes::INCORRECT_QUERY, "TimeSeries table {} targets only existing tables. Execute the statement directly on it.",
                        getStorageID().getNameForLogs());
    }

    bool optimized = false;
    for (auto target_kind : getTargetKinds())
    {
        if (isInnerTable(target_kind))
        {
            auto inner_table = getTargetTable(target_kind, local_context);
            const auto inner_metadata = inner_table->getInMemoryMetadataPtr(local_context, false);
            optimized |= inner_table->optimize(query, inner_metadata, partition, final, deduplicate, deduplicate_by_columns, cleanup, local_context);
        }
    }

    return optimized;
}


void StorageTimeSeries::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    /// A server must not alter the definition of a table with a version it doesn't support:
    /// it would rewrite the stored definition according to its own schema.
    checkTimeSeriesVersionIsSupported(*this);

    auto check_setting = [&](std::string_view setting_name)
    {
        /// An older initiator could alter `id_generator`, and a replica must apply what its initiator has already committed.
        if (setting_name == "id_generator" && isSecondaryDDLReplay(local_context))
            return;
        checkSettingCanBeAltered(setting_name, getName());
    };

    for (const auto & command : commands)
    {
        if (command.isCommentAlter() || command.type == AlterCommand::MODIFY_SQL_SECURITY)
            continue;
        if (command.type == AlterCommand::MODIFY_SETTING)
        {
            for (const auto & change : command.settings_changes)
                check_setting(change.name);
            continue;
        }
        if (command.type == AlterCommand::RESET_SETTING)
        {
            for (const auto & name : command.settings_resets)
                check_setting(name);
            continue;
        }
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}", command.type, getName());
    }
}

void StorageTimeSeries::alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, local_context);

    std::unique_ptr<TimeSeriesSettings> new_settings;

    bool has_settings_changes = std::any_of(
        params.begin(), params.end(), [](const AlterCommand & c) { return c.isSettingsAlter(); });

    if (has_settings_changes)
    {
        chassert(new_metadata.hasSettingsChanges());
        /// Round-trip through `TimeSeriesSettings` to validate the names/values and
        /// to write them back in a canonical form.
        new_settings = std::make_unique<TimeSeriesSettings>();
        new_settings->applyChanges(new_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes);
        checkTimeSeriesSettings(*new_settings);
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        settings_ast->changes = new_settings->changes();
        new_metadata.setSettingsChanges(settings_ast);
    }

    auto time_series_table_id = getStorageID();
    DatabaseCatalog::instance().getDatabase(time_series_table_id.database_name)->alterTable(
        local_context, time_series_table_id, new_metadata, /*validate_new_create_query=*/true);
    setInMemoryMetadata(new_metadata);

    if (new_settings)
    {
        /// The caches are updated after the new settings are published, so they read the published values.
        auto old_settings = storage_settings.get();
        auto setting_changed = [&](const auto & setting) { return (*old_settings)[setting] != (*new_settings)[setting]; };
        bool tags_cache_changed = setting_changed(TimeSeriesSetting::tags_deduplication_cache_size_bytes)
            || setting_changed(TimeSeriesSetting::tags_deduplication_cache_expiration_seconds);
        bool metric_families_cache_changed = setting_changed(TimeSeriesSetting::metric_families_deduplication_cache_size_bytes)
            || setting_changed(TimeSeriesSetting::metric_families_deduplication_cache_expiration_seconds);

        storage_settings.set(std::move(new_settings));

        if (tags_cache_changed)
            createOrDropTagsDeduplicationCache();
        if (metric_families_cache_changed)
            createOrDropMetricFamiliesDeduplicationCache();
    }
}


void StorageTimeSeries::renameInMemory(const StorageID & new_table_id)
{
    auto old_table_id = getStorageID();

    /// In an Atomic/Replicated database both ids carry a UUID; inner tables are addressed by the
    /// outer table's UUID (the `.inner_id.<kind>.<uuid>` name), which is preserved by the rename, so
    /// only the outer table id changes. In an Ordinary database the inner table names embed the old
    /// outer table name, so each inner table has to be renamed too (same as StorageMaterializedView).
    bool from_atomic_to_atomic_database = old_table_id.hasUUID() && new_table_id.hasUUID();

    if (!from_atomic_to_atomic_database && hasInnerTables())
    {
        /// Collect every inner table rename first so that all destination names can be checked
        /// before any rename is executed. The inner renames are not transactional, so renaming
        /// them one by one would leave the table half-renamed (some inner tables moved, the rest
        /// not) if a later destination name happened to be occupied.
        std::vector<std::pair<StorageID, String>> inner_renames;
        for (auto target_kind : getTargetKinds())
        {
            if (!isInnerTable(target_kind))
                continue;

            auto inner_table = tryGetTargetTable(target_kind, getContext());
            if (!inner_table)
                continue;

            auto inner_table_id = inner_table->getStorageID();
            auto new_inner_table_name = getTimeSeriesInnerTableName(target_kind, new_table_id, getVersion());

            if (DatabaseCatalog::instance().isTableExist(StorageID{new_table_id.database_name, new_inner_table_name}, getContext()))
                throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists",
                                StorageID{new_table_id.database_name, new_inner_table_name}.getNameForLogs());

            inner_renames.emplace_back(std::move(inner_table_id), std::move(new_inner_table_name));
        }

        for (const auto & [inner_table_id, new_inner_table_name] : inner_renames)
        {
            auto rename = make_intrusive<ASTRenameQuery>();
            rename->addElement(inner_table_id.database_name, inner_table_id.table_name,
                               new_table_id.database_name, new_inner_table_name);
            InterpreterRenameQuery interpreter(rename, getContext());
            interpreter.setSkipDatabaseLocks(true);
            interpreter.execute();
        }
    }

    IStorage::renameInMemory(new_table_id);
}


void StorageTimeSeries::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> &)
{
    checkTimeSeriesVersionIsSupported(*this);

    if (!hasInnerTables())
        return;

    for (auto target_kind : getTargetKinds())
    {
        /// We backup the target table's data only if it's inner.
        if (isInnerTable(target_kind))
        {
            auto table = getTargetTable(target_kind, backup_entries_collector.getContext());
            String kind_str{magic_enum::enum_name(target_kind)};
            boost::algorithm::to_lower(kind_str);
            /// A table of an older version keeps the folder name "metrics", so an older server can restore the backup.
            if (target_kind == ViewTarget::MetricFamilies && getVersion() < TimeSeriesVersion::MIN_WITH_METRIC_FAMILIES_TARGET_NAME)
                kind_str = "metrics";
            table->backupData(backup_entries_collector, joinBackupPath(data_path_in_backup, kind_str), {});
        }
    }
}

String StorageTimeSeries::getTargetDataPathInBackup(const IBackup & backup, const String & data_path_in_backup, ViewTarget::Kind target_kind)
{
    String kind_str{magic_enum::enum_name(target_kind)};
    boost::algorithm::to_lower(kind_str);
    String target_data_path = joinBackupPath(data_path_in_backup, kind_str);
    /// Support legacy backups where the samples folder was named "data" instead of "samples".
    if (target_kind == ViewTarget::Samples && !backup.hasFiles(target_data_path))
        target_data_path = joinBackupPath(data_path_in_backup, "data");
    /// Support backups where the metric families folder was named "metrics" instead of "metricfamilies".
    if (target_kind == ViewTarget::MetricFamilies && !backup.hasFiles(target_data_path))
        target_data_path = joinBackupPath(data_path_in_backup, "metrics");
    return target_data_path;
}

void StorageTimeSeries::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> &)
{
    checkTimeSeriesVersionIsSupported(*this);

    if (!hasInnerTables())
        return;

    for (auto target_kind : getTargetKinds())
    {
        /// We restore the target table's data only if it's inner.
        if (isInnerTable(target_kind))
        {
            auto table = getTargetTable(target_kind, restorer.getContext());
            table->restoreDataFromBackup(restorer, getTargetDataPathInBackup(*restorer.getBackup(), data_path_in_backup, target_kind), {});
        }
    }
}

VirtualColumnsDescription StorageTimeSeries::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageTimeSeries::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /* storage_snapshot */,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    checkTimeSeriesVersionIsSupported(*this);

    /// Run the generated read query on a child context with a few settings pinned so its results
    /// don't depend on the caller's session/profile (see getSettingsForSelectFromTimeSeries).
    auto read_context = Context::createCopy(local_context);
    /// The generated query names resolved tables: they are read as written.
    read_context->setAllowCompoundTableIdentifierQualification(false);
    if (read_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        read_context->setSetting("enable_case_insensitive_syntax", false);
    read_context->applySettingsChanges(getSettingsForSelectFromTimeSeries(*getStorageSettings(), query_info.isFinal()));

    NameSet requested_columns{column_names.begin(), column_names.end()};
    auto select_query = makeASTSelectFromTimeSeries(*this, requested_columns, query_info, read_context);
    auto options = SelectQueryOptions(QueryProcessingStage::Complete, /* subquery_depth_ = */ 0, /* is_subquery_ = */ false,
                                      query_info.settings_limit_offset_done);
    InterpreterSelectQueryAnalyzer interpreter(select_query, read_context, options, column_names);
    interpreter.addStorageLimits(*query_info.storage_limits);
    query_plan = std::move(interpreter).extractQueryPlan();

    if (!query_plan.isInitialized())
        return;

    auto generated_plan = std::make_unique<QueryPlan>(std::move(query_plan));
    query_plan = QueryPlan();
    /// The generated plan joins the outer plan only during optimization, after the outer plan has decided
    /// on distribution, so its contexts must be handed over now for a fallback to reach them.
    query_plan.takeContextsFrom(*generated_plan);
    query_plan.addDistributedPlanDecisionContext(read_context);
    query_plan.addStep(std::make_unique<ReadFromTimeSeriesStep>(std::move(generated_plan), read_context));
}


SinkToStoragePtr StorageTimeSeries::write(
    const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert)
{
    checkTimeSeriesVersionIsWritable(*this);

    Names insert_columns;
    if (const auto * insert_query = query->as<ASTInsertQuery>())
    {
        if (insert_query->columns)
            for (const auto & col : insert_query->columns->children)
                insert_columns.push_back(col->getColumnName());
    }
    return std::make_shared<TimeSeriesSink>(*this, metadata_snapshot->getSampleBlock(), insert_columns, local_context, async_insert);
}


std::shared_ptr<StorageTimeSeries> storagePtrToTimeSeries(StoragePtr storage)
{
    if (auto res = typeid_cast<std::shared_ptr<StorageTimeSeries>>(storage))
        return res;

    throw Exception(
        ErrorCodes::UNEXPECTED_TABLE_ENGINE,
        "This operation can be executed on a TimeSeries table only, the engine of table {} is not TimeSeries",
        storage->getStorageID().getNameForLogs());
}

std::shared_ptr<const StorageTimeSeries> storagePtrToTimeSeries(ConstStoragePtr storage)
{
    if (auto res = typeid_cast<std::shared_ptr<const StorageTimeSeries>>(storage))
        return res;

    throw Exception(
        ErrorCodes::UNEXPECTED_TABLE_ENGINE,
        "This operation can be executed on a TimeSeries table only, the engine of table {} is not TimeSeries",
        storage->getStorageID().getNameForLogs());
}


void registerStorageTimeSeries(StorageFactory & factory);
void registerStorageTimeSeries(StorageFactory & factory)
{
    /// The version numbers in the documentation below come from the constants, so that a renumbering leaves no stale text behind
    /// (the numbers of the earlier versions are history and stay literal).
    const String latest_version = std::to_string(TimeSeriesVersion::LATEST);
    const String histograms_version = std::to_string(TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS);
    const String bucketed_tags_version = std::to_string(TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS);
    const String last_time_ranges_version = std::to_string(TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS - 1);
    const String end_inclusive_buckets_version = std::to_string(TimeSeriesVersion::MIN_WITH_END_INCLUSIVE_BUCKETS);
    const String last_start_inclusive_buckets_version = std::to_string(TimeSeriesVersion::MIN_WITH_END_INCLUSIVE_BUCKETS - 1);
    const String plain_default_id_version = std::to_string(TimeSeriesVersion::MIN_WITH_PLAIN_DEFAULT_ID);
    const String last_low_cardinality_default_id_version = std::to_string(TimeSeriesVersion::MIN_WITH_PLAIN_DEFAULT_ID - 1);
    const String downsampling_version = std::to_string(TimeSeriesVersion::MIN_WITH_SAMPLES_DOWNSAMPLING);
    const String small_tags_granules_version = std::to_string(TimeSeriesVersion::MIN_WITH_SMALL_TAGS_GRANULES);
    const String last_large_tags_granules_version = std::to_string(TimeSeriesVersion::MIN_WITH_SMALL_TAGS_GRANULES - 1);

    /// The documentation of the histogram columns is rendered from their registry, so that the names, the types, the codecs and
    /// the descriptions are written once; the fragments are spliced into the markdown below at the places where they are shown.
    const String histograms_type = TimeSeriesHistogramsColumns::describeHistogramsArrayTypeForDocs();
    const String histograms_elements = TimeSeriesHistogramsColumns::describeHistogramsElementsForDocs();
    const String histograms_codecs = describeHistogramsCodecsForDocs();

    factory.registerStorage("TimeSeries", [](const StorageFactory::Arguments & args)
    {
        /// Pass local_context here to convey setting to inner tables.
        return std::make_shared<StorageTimeSeries>(
            args.table_id, args.getLocalContext(), args.mode, args.is_restore_from_backup,
            args.query, args.columns, args.comment);
    }
    ,
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        .supports_schema_inference = true,
        .has_builtin_setting_fn = TimeSeriesSettings::hasBuiltin,
        .stores_no_table_data = true,
    },
    Documentation{
        .description = String{R"DOCS_MD(
# TimeSeries table engine

<PrivatePreviewBadge/>

A table engine storing time series, i.e. a set of values associated with timestamps and tags (or labels):

```sql
metric_name1[tag1=value1, tag2=value2, ...] = {timestamp1: value1, timestamp2: value2, ...}
metric_name2[...] = ...
```

<Info>
This is a private preview feature that may change in backwards-incompatible ways in the future releases.
Enable usage of the TimeSeries table engine
with the `enable_time_series_table` setting.
Input the command `set enable_time_series_table = 1`.
</Info>

<Note>
The `TimeSeries` table engine is available in ClickHouse Cloud as a private preview feature.
The services that take part in the private preview already have the
`enable_time_series_table` setting configured. Other ClickHouse Cloud services
do not have this configuration, and you cannot enable the engine yourself on
such a service.
</Note>

## Syntax {#syntax}

```sql
CREATE TABLE name [(columns)] ENGINE=TimeSeries
[SETTINGS var1=value1, ...]
[SAMPLES INNER COLUMNS (...)] [SAMPLES INNER ENGINE engine(arguments)]
[RECENT SAMPLES INNER COLUMNS (...)] [RECENT SAMPLES INNER ENGINE engine(arguments)]
[TAGS INNER COLUMNS (...)] [TAGS INNER ENGINE engine(arguments)]
[TIME RANGES INNER COLUMNS (...)] [TIME RANGES INNER ENGINE engine(arguments)]
[METRIC FAMILIES INNER COLUMNS (...)] [METRIC FAMILIES INNER ENGINE engine(arguments)]
```

<Note>
The keyword `SAMPLES` has an alias `DATA`, and the keyword `METRIC FAMILIES` has an alias `METRICS`, both are kept for backwards compatibility.
The definition of a table of a [version](#schema-versioning) before 4 is written with `METRICS`, so that an older server can read it.
</Note>

<Note>
Tables of [version](#schema-versioning) 9 or earlier could use manually created tables as their targets instead of inner tables,
e.g. `TAGS db.tags_table_name`. Such tables keep working, but a new table of the latest version can have inner target tables only.
</Note>

## Usage {#usage}

It's easier to start with everything set by default (it's allowed to create a `TimeSeries` table without specifying a list of columns):

```sql
CREATE TABLE my_table ENGINE=TimeSeries
```

Then this table can be used with the following protocols (a port must be assigned in the server configuration):
- [prometheus remote-write](/concepts/features/connect-to-clickhouse/prometheus#remote-write)
- [prometheus remote-read](/concepts/features/connect-to-clickhouse/prometheus#remote-read)

### Outer columns {#outer-columns}

Columns of a TimeSeries table are generated automatically. These are outer columns, they store no data, they just provide interface for SELECT/INSERT. Actual data is stored in [target tables](#target-tables). Here is the list of the outer columns:

| Name | Type | Description |
|---|---|---|
| `metric_name` | `String` | The name of the metric |
| `tags` | `Map(String, String)` | Map of tags (labels) for the time series |
| `samples` | `Array(Tuple(DateTime64(3), Float64))` by default | Array of (timestamp, value) pairs for a time series, sorted by timestamp. A `SELECT` from a table with buckets of samples returns the rows of the [samples](#samples-table) table as they are, so a time series is returned in several rows (one per bucket; `SELECT ... FINAL` merges the rows of the same bucket which are not merged yet); use the aggregate function `timeSeriesGroupArray` to merge the rows of a time series into one array. The tuple's timestamp and value element types can be derived from the samples `INNER COLUMNS` declaration (see [Specifying outer columns](#specifying-outer-columns)). The column is named `time_series` in tables of [version](#schema-versioning) 2 and earlier |
| `histograms` | `)DOCS_MD"} + histograms_type + R"DOCS_MD(` by default | Array of the native histogram samples of a time series, sorted by timestamp, with the elements described in [Native histogram samples](#native-histogram-samples). A `SELECT` returns the rows of the [samples](#samples-table) table as they are, like `samples` (`SELECT ... FINAL` merges the rows of the same bucket which are not merged yet). Tables of [versions](#schema-versioning) before )DOCS_MD" + histograms_version + R"DOCS_MD( have no such column |
| `metric_family` | `String` | The name of the metric family (for metrics metadata) |
| `type` | `String` | The type of the metric (e.g. "counter", "gauge") |
| `unit` | `String` | The unit of the metric |
| `help` | `String` | The description of the metric |

Example:

```sql
INSERT INTO my_table (metric_name, tags, samples) VALUES
    ('cpu_usage', {'job': 'node_exporter', 'instance': 'host1:9100'},
     [(toDateTime64('2024-01-01 00:00:00', 3), 0.5), (toDateTime64('2024-01-01 00:01:00', 3), 0.7)])
```

`metric_name` is allowed to be empty on insertion, that means the metric name is specified in `tags` under `__name__`, for example:

```sql
INSERT INTO my_table (tags, samples) VALUES
    ({'__name__': 'cpu_usage', 'job': 'test'},
     [(toDateTime64('2024-01-01 00:00:00', 3), 0.5)])
```

To insert metrics metadata, insert into the `metric_family`, `type`, `unit`, and `help` columns:

```sql
INSERT INTO my_table (metric_name, tags, samples, metric_family, type, unit, help) VALUES
    ('http_requests_total', {'method': 'GET'}, [(now64(), 100.0)],
     'http_requests_total', 'counter', 'requests', 'Total HTTP requests')
```

#### Native histogram samples {#native-histogram-samples}

The tuples of the `histograms` column have the following elements:

| Element | Type | Description |
|---|---|---|
)DOCS_MD" + histograms_elements + R"DOCS_MD(
An element is addressed by its name, for example `histograms.count_int` is the array of the total counts of the integer histograms
of a row; the whole `histograms` column is read for it. `INSERT ... VALUES` takes the tuples with all their elements in order.
`INSERT ... SELECT` can insert named tuples with only some of the elements: the elements are matched by their names, the missing ones
get their default values, and the elements with other names are ignored:

```sql
INSERT INTO my_table (metric_name, tags, histograms)
SELECT 'http_request_duration_seconds', map('job', 'api'),
    CAST([(toDateTime64('2024-01-01 00:00:00', 3), 5, 2.5, [(0, 3), (1, 2)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))')
```

### Specifying outer columns {#specifying-outer-columns}

The outer `samples` column can be listed explicitly in a `CREATE TABLE` statement to override its default `Array(Tuple(DateTime64(3), Float64))` type (its old name `time_series` is accepted too). ClickHouse extracts the timestamp and value types from the tuple and propagates them to the inner samples table:

```sql
CREATE TABLE my_table (samples Array(Tuple(UInt32, Float32))) ENGINE=TimeSeries
```

This is equivalent to declaring the `samples` column of the samples table in the `INNER COLUMNS` clause directly:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp UInt32, value Float32))),
                       CODEC samples.timestamp (Delta, T64, ZSTD(3)), CODEC samples.value (ALP, ZSTD(4)))
```

If both forms are used in the same `CREATE TABLE` statement, the declared types must match.

## Target tables {#target-tables}

A `TimeSeries` table doesn't have its own data, everything is stored in its target tables.
This is similar to how a [materialized view](/reference/statements/create/view#materialized-view) works,
with the difference that a materialized view has one target table
whereas a `TimeSeries` table has three mandatory target tables named [samples](#samples-table), [tags](#tags-table), and [metric families](#metric-families-table),
and the optional [recent samples](#recent-samples-table) target table which is enabled by default
(see the [recent_samples_ttl_seconds](#settings) setting). Tables of [version](#schema-versioning) 8 to )DOCS_MD" + last_time_ranges_version + R"DOCS_MD(
also have the optional [time ranges](#time-ranges-table) target table (see the [store_time_ranges](#settings) setting).

The target tables can be either specified explicitly in the `CREATE TABLE` query
or the `TimeSeries` table engine can generate inner target tables automatically.

Rows inserted into a `TimeSeries` table are transformed, split into blocks, and inserted in these target tables.

The target tables are the following:

### Samples table {#samples-table}

The _samples_ table contains time series associated with some identifier.

A row of the _samples_ table contains the samples of one time series with timestamps in one time bucket. The length of the buckets
is defined by the [samples_bucket_step_seconds](#settings) setting (1 hour by default): when data is inserted, the samples of a time series
are sorted by timestamp, deduplicated (for samples with the same timestamp the sample with the greatest value is kept), and split into buckets;
each bucket makes a row. The rows with the same `id` and `bucket` are merged in the background by the `AggregatingMergeTree` engine
using the aggregate function `timeSeriesGroupArray`, which keeps the array of samples sorted and deduplicated.
Because of that, reading the table before a merge can return several rows for the same `id` and `bucket`.

The buckets are left-open and right-closed: a bucket contains the timestamps in `(bucket - step, bucket]`, where `step` is the length
of the buckets and the column `bucket` is the end of the bucket, i.e. the timestamp rounded up to a multiple of `step`.
In tables of [version](#schema-versioning) )DOCS_MD" + last_start_inclusive_buckets_version + R"DOCS_MD( or earlier the buckets are left-closed and right-open:
a bucket contains the timestamps in `[bucket, bucket + step)`, and `bucket` is its start, i.e. the timestamp rounded down.

From [version](#schema-versioning) )DOCS_MD" + histograms_version + R"DOCS_MD( a row also holds the native histogram samples of the time series within the bucket in the column
`histograms`, an array of tuples sorted by timestamp and merged by the same aggregate function `timeSeriesGroupArray` (for histograms
with the same timestamp a stale marker loses to any histogram that isn't one, then the one with the greatest total count is kept, on ties
the greatest sum, then the other elements decide).
An integer histogram keeps its counts as `Int64` in the `*_int` elements, a float histogram as `Float64` in the `*_float` elements;
`is_float` tells the flavour. The readers ignore the elements of the other flavour: remote write leaves them 0 and empty,
and an `INSERT` isn't validated for them.
The buckets of a side are pairs of the bucket index and the count sorted by index.
A row of a float-only series has an empty `histograms` array, a row of a histogram-only series has an empty `samples` array.
The Prometheus remote-read protocol returns both kinds of samples; a histogram with the counter reset hint `reset` is returned with
an unknown hint, as Prometheus itself returns the first sample of a chunk, so the reader detects the reset from the data instead of
trusting the hint; the first histogram of a series in the response, whose predecessor isn't in it, gets an unknown hint too
unless it is a gauge. PromQL queries evaluate the float samples only until the functions
support native histograms: the histogram samples of the selected series are ignored, only their timestamps are read to find the
rows with samples in the queried range.

Counter reset hints are maintained in two places with one set of rules. On insert, after sorting and deduplication, the hint of every
histogram sample but the first one of each row of the samples tables is detected from the data against its predecessor, whatever
hint it was sent with: a decrease of the total count is a reset; with the same schema and zero threshold, so is a decrease of any
bucket count, the disappearance of a populated bucket, or a change of the custom bucket bounds; a change of the schema or of the zero
threshold leaves the hint unknown, for the reader to resolve from the data, as Prometheus does. The first sample of a row gets an
unknown hint: its predecessor is in another row, which can be inserted or merged in any order, so the reader detects the reset from
the data, as for the first sample of a chunk in Prometheus. Gauge markers are kept. A stale sample gets an unknown hint. A counter
sample following a gauge sample, the sample following a stale one, and a sample of the other flavour than its predecessor (an integer
histogram after a float one or the reverse) get an unknown hint whatever their counts.
When rows are merged by `timeSeriesGroupArray` (in background merges, in reads with `FINAL`, and when the aggregate is called
directly), the hint of every sample whose predecessor may have changed (the first sample of every appended array but the first, and in
arrays overlapping in time every sample after one of another array) is detected again the same way against its predecessor in the
result, and the first sample of the result gets an unknown hint unless it is a gauge: its predecessor isn't in the result, e.g. when
`timeSeriesSelector` cuts a row at the start of the queried range. So a stored hint depends only on the sample and its final
predecessor, not on the order of the merges, and a reset the sender reported but the data doesn't show is not stored: Prometheus
doesn't return one either, its readers detect the resets from the data.

The _samples_ table must have columns:

| Name | Mandatory? | Default type | Possible types | Description |
|---|---|---|---|---|
| `id` | [x] | `Tuple(UInt64, UUID)` | any | Identifies a combination of a metric names and tags |
| `samples` | [x] | `SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64)))` | `SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(X), value Float32 or Float64)))`, the elements must be named `timestamp` and `value` | The samples of a time series within the bucket sorted by timestamp |
| `histograms` | [x] from version )DOCS_MD" + histograms_version + R"DOCS_MD( | `SimpleAggregateFunction(timeSeriesGroupArray, )DOCS_MD" + histograms_type + R"DOCS_MD()` | the same with `DateTime64(X)` as the type of the timestamps | The native histogram samples of a time series within the bucket sorted by timestamp (see above). The elements are described in [Native histogram samples](#native-histogram-samples) |
| `bucket` | [x] | `DateTime64(3)` | the type of the timestamps | The end of the bucket: the timestamps of the samples rounded up to a multiple of the bucket length |
| `min_time` | [x] | `SimpleAggregateFunction(min, DateTime64(3))` | `SimpleAggregateFunction(min, ...)` of the type of the timestamps | The minimum timestamp of the samples in the row |
| `max_time` | [x] | `SimpleAggregateFunction(max, DateTime64(3))` | `SimpleAggregateFunction(max, ...)` of the type of the timestamps | The maximum timestamp of the samples in the row |

The `samples` column the engine creates itself gets time-series compression codecs declared for the elements of its tuples, as codecs for subcolumns:
`CODEC samples.timestamp (Delta, T64, ZSTD(3))` and `CODEC samples.value (ALP, ZSTD(4))`; the subcolumns of the generated `histograms` column get
codecs in the same form, see the example in [Creation](#creation).
Near-monotonic timestamps barely compress under generic codecs and can otherwise dominate the on-disk size of the samples table. The `bucket`, `min_time` and `max_time` columns the engine
creates itself get the codec of the timestamps, `CODEC(Delta, T64, ZSTD(3))`: they dominate the size of the rows with few samples.
Tables of [version](#schema-versioning) 10 and earlier store one sample per row in the columns `timestamp` and `value`, and the columns the engine
created itself got the codecs `timestamp CODEC(Delta, T64, ZSTD(3))` and `value CODEC(ALP, ZSTD(3))`.
An inner table whose engine doesn't apply column codecs, such as `File` or `Memory`, gets no generated codecs.
The engine enables the codecs for subcolumns for its inner samples and recent samples tables without requiring the setting
[enable_subcolumn_codecs](/reference/settings/session-settings/enable#enable_subcolumn_codecs) to be set.
See also [Adjusting types of columns](#adjusting-column-types).

Queries reading a time range use the `bucket` column to select granules by the primary key `(id, bucket)`, and the `min_time` and `max_time`
columns to skip the rows whose samples are all outside of the range. The function `timeSeriesSliceSortedArray` then cuts out the requested interval
of the sorted array of samples.

The [samples_downsampling_periods](#settings) setting reduces old samples in place. Each level has the form `offset:interval`,
for example `30d:5m,180d:1h`: a row whose samples are all older than the offset keeps the last float sample and the last histogram
sample of each interval (see the function `timeSeriesDownsampleSortedArray`). The levels become rules of the `TTL` of the inner
samples table, added to the rules declared for it:

```sql
TTL toDateTime64(bucket, 0, 'UTC') + toIntervalSecond(offset)
    GROUP BY id, bucket
    SET samples = timeSeriesDownsampleSortedArray(timeSeriesGroupArray(samples), interval),
        histograms = timeSeriesDownsampleSortedArray(timeSeriesGroupArray(histograms), interval),
        min_time = min(min_time),
        max_time = max(max_time)
```

A row is reduced when a merge rewrites it; until then queries read the raw samples. After the reduction `min_time` can be earlier
than the first remaining sample.
The intervals are `(k * interval, (k + 1) * interval]`, and a row holds the samples of `(bucket - samples_bucket_step_seconds, bucket]`,
so each interval lies in one row.
The inner table gets the `MergeTree` setting `ttl_group_by_only_fully_expired_parts = 1`, so a `TTL` merge takes a part for a level
when all its rows have expired for it, not every `merge_with_ttl_timeout` while only some of them have. Every other merge of the part
applies the rules to its expired rows too. The recent samples table is not reduced. PromQL queries are not changed:
a window shorter than the interval of a reduced range can find no sample.

### Recent samples table {#recent-samples-table}

The _recent samples_ table is optional and enabled by default (see the [recent_samples_ttl_seconds](#settings) setting;
setting it to zero disables the table). It contains a copy of the samples newer than the TTL defined by that setting,
and it must have the same columns as the [samples](#samples-table) table. Its buckets are shorter: their length is defined by
the [recent_samples_bucket_step_seconds](#settings) setting (15 minutes by default).

Every inserted sample is written both to the samples table and to the recent samples table.
Queries whose time range fits in the TTL window read from the recent samples table instead of the main samples table
because it's much smaller (this can be disabled with the query-level setting `time_series_prefer_recent_samples_table`).

The TTL of the inner recent samples table is always derived from the [recent_samples_ttl_seconds](#settings) setting:
a row expires when all its samples are older than the TTL, i.e. the TTL expression is
`toDateTime(bucket) + toIntervalSecond(recent_samples_ttl_seconds)`: `bucket` is the end of the bucket.
In tables of [version](#schema-versioning) )DOCS_MD" + last_start_inclusive_buckets_version + R"DOCS_MD( or earlier `bucket` is the start of the bucket, and the TTL expression is
`toDateTime(bucket) + toIntervalSecond(recent_samples_ttl_seconds + recent_samples_bucket_step_seconds)`.

### Tags table {#tags-table}

The _tags_ table contains identifiers calculated for each combination of a metric name and tags.

The _tags_ table must have columns:

| Name | Mandatory? | Default type | Possible types | Description |
|---|---|---|---|---|
| `id` | [x] | `Tuple(UInt64, UUID)` | any (must match the type of `id` in the [samples](#samples-table) table) | An `id` identifies a combination of a metric name and tags. The DEFAULT expression specifies how to calculate such an identifier |
| `metric_name` | [x] | `LowCardinality(String)` | `String` or `LowCardinality(String)` | The name of a metric |
| `<tag_value_column>` | [ ] | `String` | `String` or `LowCardinality(String)` or `LowCardinality(Nullable(String))` | The value of a specific tag, the tag's name and the name of a corresponding column are specified in the [tags_to_columns](#settings) setting |
| `tags` | [x] | `Map(LowCardinality(String), String)` | `Map(String, String)` or `Map(LowCardinality(String), String)` or `Map(LowCardinality(String), LowCardinality(String))` | Map of all the tags, including the tag `__name__` containing the name of a metric and including the tags with names enumerated in the [tags_to_columns](#settings) setting. Tables created by older versions of ClickHouse stored in this column only the tags without dedicated columns and without the metric name; reading handles both cases |
| `bucket` | [x] | `DateTime64(3)` | the type of the timestamps | A time bucket in which the time series has samples, see below. Tables of [version](#schema-versioning) )DOCS_MD" + last_time_ranges_version + R"DOCS_MD( or earlier don't have this column |

The _tags_ table contains a row of a time series for each time bucket in which the time series has samples.
The length of a bucket is set by the [tags_bucket_step_seconds](#settings) setting (1 day by default), and `bucket` is the timestamp of a sample
rounded up to a multiple of it: the buckets are left-open and right-closed, the same as in the [samples](#samples-table) table.
This is how time series are filtered by time: a query over a time range reads only the rows of the buckets
intersecting that range, so it finds only the time series which have samples in those buckets.
The inner _tags_ table is partitioned by the month of `bucket`, the same way as the inner [samples](#samples-table) table
(see the [tags_partition_by](#settings) setting), and ordered by `(bucket, metric_name, id)`.
The partition keys of the two tables don't have to be the same, but a partition of the _tags_ table must be kept
while the _samples_ table has samples of its time range: the samples of a time series without a row in the _tags_ table are not found by queries.
A time series without samples is not written to the _tags_ table.
A `SELECT` from the `TimeSeries` table itself deduplicates the rows of the _tags_ table by `id`,
so its result doesn't depend on the number of rows a time series has in the _tags_ table.

New inner tags tables of [version](#schema-versioning) 5 and later with a `MergeTree` family engine have an inverted text index on `tags`:
`INDEX tags_idx tags TYPE text(tokenizer = 'keyValuePairs')`. It accelerates exact label matches such as
`{job="api"}` in PromQL by looking up the key and value together. Comparisons with an empty string also
match missing labels and do not use this index.

Explicit indexes declared in `TAGS INNER COLUMNS` replace the default index. Existing tables keep their indexes;
add and materialize the index on their tags table to enable it.

<Note>
Tables of [version](#schema-versioning) 7 or earlier store the time range of each time series in the columns `min_time` and `max_time`
of the _tags_ table instead of the separate [time ranges](#time-ranges-table) table
(see the settings `store_min_time_and_max_time`, `aggregate_min_time_and_max_time` and `filter_by_min_time_and_max_time`).
</Note>

### Time ranges table {#time-ranges-table}

Only tables of [version](#schema-versioning) 8 to )DOCS_MD" + last_time_ranges_version + R"DOCS_MD( have the _time ranges_ table: the later versions
filter time series by the `bucket` column of the [tags](#tags-table) table instead.

The _time ranges_ table is optional and enabled by default (see the [store_time_ranges](#settings) setting; setting it to `false` disables the table).
It contains the time range (the minimum and the maximum timestamp) of each time series, which is used to filter time series by time:
a query over a time range reads only the time series which have samples in that range.

The _time ranges_ table must have columns:

| Name | Mandatory? | Default type | Possible types | Description |
|---|---|---|---|---|
| `id` | [x] | `Tuple(UInt64, LowCardinality(UUID))` | any (must match the type of `id` in the [samples](#samples-table) table) | Identifies a combination of a metric name and tags |
| `min_time` | [x] | `SimpleAggregateFunction(min, DateTime64(3))` | `DateTime64(X)` or `Nullable(DateTime64(X))`, optionally wrapped in `SimpleAggregateFunction(min, ...)` | Minimum timestamp of the time series with that `id` |
| `max_time` | [x] | `SimpleAggregateFunction(max, DateTime64(3))` | `DateTime64(X)` or `Nullable(DateTime64(X))`, optionally wrapped in `SimpleAggregateFunction(max, ...)` | Maximum timestamp of the time series with that `id` |

Every insert writes the time range of the inserted samples of each time series to this table, and the inner _time ranges_ table
uses the [AggregatingMergeTree](/reference/engines/table-engines/mergetree-family/aggregatingmergetree) engine to merge those ranges into one per time series.

### Metric families table {#metric-families-table}

The _metric families_ table contains some information about the metric families being collected, the types of those metric families and their descriptions.
A metric family is a group of metrics with the same name (the `__name__` tag) and the same type, for example a histogram is a metric family which consists of multiple metrics.

The _metric families_ table must have columns:

| Name | Mandatory? | Default type | Possible types | Description |
|---|---|---|---|---|
| `metric_family` | [x] | `String` | `String` or `LowCardinality(String)` | The name of a metric family. In tables of versions before 6 this column is named `metric_family_name` (see [Version history](#version-history)) |
| `type` | [x] | `LowCardinality(String)` | `String` or `LowCardinality(String)` | The type of a metric family, one of "counter", "gauge", "summary", "stateset", "histogram", "gaugehistogram" |
| `unit` | [x] | `LowCardinality(String)` | `String` or `LowCardinality(String)` | The unit used in a metric |
| `help` | [x] | `String` | `String` or `LowCardinality(String)` | The description of a metric |

## Creation {#creation}

There are multiple ways to create a table with the `TimeSeries` table engine.
The simplest statement

```sql
CREATE TABLE my_table ENGINE=TimeSeries
```

will actually create the following table (you can see that by executing `SHOW CREATE TABLE my_table`):

```sql
CREATE TABLE my_table
(
    `metric_name` String,
    `tags` Map(String, String),
    `samples` Array(Tuple(DateTime64(3), Float64)),
    `histograms` )DOCS_MD" + histograms_type + R"DOCS_MD(,
    `metric_family` String,
    `type` String,
    `unit` String,
    `help` String
)
ENGINE = TimeSeries
SETTINGS version = )DOCS_MD" + latest_version + R"DOCS_MD(, recent_samples_ttl_seconds = 345600, samples_bucket_step_seconds = 3600, recent_samples_bucket_step_seconds = 900, tags_bucket_step_seconds = 86400
SAMPLES INNER COLUMNS
(
    `id` Tuple(UInt64, UUID),
    `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))),
    `histograms` SimpleAggregateFunction(timeSeriesGroupArray, )DOCS_MD" + histograms_type + R"DOCS_MD(),
    `bucket` DateTime64(3) CODEC(Delta, T64, ZSTD(3)),
    `min_time` SimpleAggregateFunction(min, DateTime64(3)) CODEC(Delta, T64, ZSTD(3)),
    `max_time` SimpleAggregateFunction(max, DateTime64(3)) CODEC(Delta, T64, ZSTD(3)),
    CODEC `samples.timestamp` (Delta, T64, ZSTD(3)),
    CODEC `samples.value` (ALP, ZSTD(4)),
)DOCS_MD" + histograms_codecs + R"DOCS_MD(
)
SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) SETTINGS index_granularity = 720, index_granularity_bytes = 262144
RECENT SAMPLES INNER COLUMNS
(
    `id` Tuple(UInt64, UUID),
    `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))),
    `histograms` SimpleAggregateFunction(timeSeriesGroupArray, )DOCS_MD" + histograms_type + R"DOCS_MD(),
    `bucket` DateTime64(3) CODEC(Delta, T64, ZSTD(3)),
    `min_time` SimpleAggregateFunction(min, DateTime64(3)) CODEC(Delta, T64, ZSTD(3)),
    `max_time` SimpleAggregateFunction(max, DateTime64(3)) CODEC(Delta, T64, ZSTD(3)),
    CODEC `samples.timestamp` (Delta, T64, ZSTD(3)),
    CODEC `samples.value` (ALP, ZSTD(4)),
)DOCS_MD" + histograms_codecs + R"DOCS_MD(
)
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) TTL toDateTime(bucket) + toIntervalSecond(345600) SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1
TAGS INNER COLUMNS
(
    `id` Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))),
    `metric_name` LowCardinality(String),
    `tags` Map(LowCardinality(String), String),
    `bucket` DateTime64(3),
    INDEX tags_idx tags TYPE text(tokenizer = 'keyValuePairs') GRANULARITY 100000000
)
TAGS INNER ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 1024
METRIC FAMILIES INNER COLUMNS
(
    `metric_family` String,
    `type` LowCardinality(String),
    `unit` LowCardinality(String),
    `help` String
)
METRIC FAMILIES INNER ENGINE = ReplacingMergeTree ORDER BY metric_family
```

So the columns were generated automatically and also there are four inner target tables with their own column definitions
stored in the `INNER COLUMNS` clauses. The `recent_samples_ttl_seconds`, `samples_bucket_step_seconds`, `recent_samples_bucket_step_seconds`
and `tags_bucket_step_seconds` settings were written into the `SETTINGS` clause with their default values: they define the TTL of the
recent samples table and the buckets of the samples tables and of the tags table, so their effective values are fixed at creation.
Also the latest schema version was pinned into the `version` setting (see [Schema versioning](#schema-versioning)).

Inner target tables have names like `.inner_id.samples.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`,
`.inner_id.recentsamples.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, `.inner_id.tags.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`,
`.inner_id.metricfamilies.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`
and each target table has its own set of columns:

```sql
CREATE TABLE default.`.inner_id.samples.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`
(
    `id` Tuple(UInt64, UUID),
    `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))),
    `histograms` SimpleAggregateFunction(timeSeriesGroupArray, )DOCS_MD" + histograms_type + R"DOCS_MD(),
    `bucket` DateTime64(3) CODEC(Delta(8), T64, ZSTD(3)),
    `min_time` SimpleAggregateFunction(min, DateTime64(3)) CODEC(Delta(8), T64, ZSTD(3)),
    `max_time` SimpleAggregateFunction(max, DateTime64(3)) CODEC(Delta(8), T64, ZSTD(3)),
    CODEC `samples.timestamp` (Delta(8), T64, ZSTD(3)),
    CODEC `samples.value` (ALP, ZSTD(4))
    -- the codecs of the subcolumns of `histograms` as in `SAMPLES INNER COLUMNS` above, `Delta` with the byte size: `Delta(8)`, `Delta(4)`
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)
ORDER BY (id, bucket)
SETTINGS index_granularity = 720, index_granularity_bytes = 262144
```

```sql
CREATE TABLE default.`.inner_id.recentsamples.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`
(
    `id` Tuple(UInt64, UUID),
    `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))),
    `histograms` SimpleAggregateFunction(timeSeriesGroupArray, )DOCS_MD" + histograms_type + R"DOCS_MD(),
    `bucket` DateTime64(3) CODEC(Delta(8), T64, ZSTD(3)),
    `min_time` SimpleAggregateFunction(min, DateTime64(3)) CODEC(Delta(8), T64, ZSTD(3)),
    `max_time` SimpleAggregateFunction(max, DateTime64(3)) CODEC(Delta(8), T64, ZSTD(3)),
    CODEC `samples.timestamp` (Delta(8), T64, ZSTD(3)),
    CODEC `samples.value` (ALP, ZSTD(4))
    -- the codecs of the subcolumns of `histograms` as in `SAMPLES INNER COLUMNS` above, `Delta` with the byte size: `Delta(8)`, `Delta(4)`
)
ENGINE = AggregatingMergeTree
PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5))
ORDER BY (id, bucket)
TTL toDateTime(bucket) + toIntervalSecond(345600)
SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1
```

```sql
CREATE TABLE default.`.inner_id.tags.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`
(
    `id` Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))),
    `metric_name` LowCardinality(String),
    `tags` Map(LowCardinality(String), String),
    `bucket` DateTime64(3),
    INDEX tags_idx tags TYPE text(tokenizer = 'keyValuePairs') GRANULARITY 100000000
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)
PRIMARY KEY (bucket, metric_name)
ORDER BY (bucket, metric_name, id)
SETTINGS index_granularity = 1024
```

```sql
CREATE TABLE default.`.inner_id.metricfamilies.xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`
(
    `metric_family` String,
    `type` LowCardinality(String),
    `unit` LowCardinality(String),
    `help` String
)
ENGINE = ReplacingMergeTree
ORDER BY metric_family
SETTINGS index_granularity = 8192
```

## Creating a table AS existing table {#create-as}

Statement `CREATE TABLE new_table AS existing_table` creates a `TimeSeries` table configured like `existing_table`,
which must be a `TimeSeries` table.

The statement copies from `existing_table`:

- the `SETTINGS` clause, except `version`: the new table always gets the latest version. Settings written in the statement
  itself are merged with the copied ones by name, so a written setting wins over the copied one, and `name = DEFAULT`
  resets a copied setting to its default value;
- the `INNER COLUMNS` and `INNER ENGINE` clauses of each inner table. Customized columns (e.g. extra columns, columns
  with a codec or a DEFAULT expression) and customized engine parts (e.g. an engine with arguments, a custom sorting key
  or engine setting) are kept, the other columns and engine parts are adjusted to the settings of the new table, so that
  e.g. `tags_to_columns`, `tags_partition_by` or `tags_index_granularity` written in the statement take effect.

The types of the `id`, timestamp and value columns and the replication type of the inner engines (`MergeTree`,
`ReplicatedMergeTree` or `SharedMergeTree`) are taken from `existing_table` too, unless the statement declares them itself.
The outer column list is regenerated and not copied.

A table created by an older version of ClickHouse can be used as `existing_table`: the new table gets the current
structure, e.g. the current `id` type and default identifier expression, and the customized parts copied from
`existing_table` are adjusted to it.

## Adjusting types of columns {#adjusting-column-types}

You can adjust the types of columns in the inner target tables using the `INNER COLUMNS` clause.
The simplest way to store timestamps in microseconds and values as `Float32` is to declare the outer `samples` column
(see [Specifying outer columns](#specifying-outer-columns)):

```sql
CREATE TABLE my_table (samples Array(Tuple(DateTime64(6), Float32))) ENGINE=TimeSeries
```

The same can be done by declaring the `samples` column of the samples table:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32))),
                       CODEC samples.timestamp (Delta, T64, ZSTD(3)), CODEC samples.value (ALP, ZSTD(4)))
```

Specifying inner columns without codecs means using the default codec for them:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32))))
```

The columns `timestamp` and `value` of the older schema versions are not allowed in the samples `INNER COLUMNS` clause.

## The `id` column {#id-column}

The `id` column contains identifiers, every identifier is calculated for a combination of a metric name and tags.
The type and the `DEFAULT` expression used to generate identifiers can be customized via the `TAGS INNER COLUMNS` clause:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags))
```

Since version 27.1, the following statements on the inner tags table are refused:

- an `ALTER` which changes or removes the `DEFAULT` expression of the `id` column, because the same time series would get another identifier;
- an `ALTER` which changes the type of `id`, `metric_name`, `tags`, or a column from the `tags_to_columns` setting. Only `LowCardinality` can be added or removed;
- a statement which clears, drops or renames one of these columns;
- a statement which updates or materializes one of these columns. If one of them is `MATERIALIZED`, the columns from which it is calculated can't be updated or cleared either.

The `id` column can be of any comparable non-Nullable type. The `id` types declared in the samples and tags inner tables must match.

If no `DEFAULT` expression is given for the `id` column, ClickHouse will choose the `DEFAULT` expression automatically based on the `id` type, but only if the `id` type is one of `UUID`, `UInt64`, `UInt128`, `FixedString(16)`, the same types wrapped in `LowCardinality`, or a tuple of two of those types. For such a tuple the automatically chosen expression calculates a hash of the metric name in the first component and a hash of all the tags in the second component.

A `LowCardinality` identifier type, e.g. `Tuple(UInt64, LowCardinality(UUID))`, keeps the identifiers dictionary-encoded: the samples table stores small per-block dictionaries with dictionary indexes instead of repeating the full identifier in every row. It is the default type of tables of [version](#schema-versioning) )DOCS_MD" + last_low_cardinality_default_id_version + R"DOCS_MD( or earlier.

Tables of [version](#schema-versioning) 9 or earlier could declare the type and the expression in the settings `id_type` and `id_generator`
instead (see [Settings of the earlier versions](#settings-of-earlier-versions)). `CREATE TABLE ... AS` such a table doesn't copy these settings:
the copy inherits the `id` type and gets the `DEFAULT` expression chosen for it.

## The `tags` column {#tags-column}

The `tags` column contains all the tags of a time series, including the `__name__` tag with the name of a metric.

The `tags_to_columns` setting allows to specify that a specific tag should also be stored in a separate column
in addition to the map inside the `tags` column:

```sql
CREATE TABLE my_table
ENGINE = TimeSeries
SETTINGS tags_to_columns = {'instance': 'instance', 'job': 'job'}
```

This statement will add columns `instance` and `job` to the inner [tags](#tags-table) target table.
The values of the tags `instance` and `job` will be stored both in those columns and in the `tags` column.

## Table engines of inner target tables {#inner-table-engines}

By default inner target tables use the following table engines:
- the [samples](#samples-table) table uses [AggregatingMergeTree](/reference/engines/table-engines/mergetree-family/aggregatingmergetree) because the rows
of the same time series and the same bucket must be merged into one sorted array of samples; it's partitioned by month (see the [samples_partition_by](#settings) setting);
- the [recent samples](#recent-samples-table) table uses [AggregatingMergeTree](/reference/engines/table-engines/mergetree-family/aggregatingmergetree) partitioned by 5-hour intervals (see the [recent_samples_partition_by](#settings) setting) with a `TTL` derived from
the [recent_samples_ttl_seconds](#settings) setting and with `ttl_only_drop_parts` enabled, so expired parts are dropped as a whole;
- the [tags](#tags-table) table uses [ReplacingMergeTree](/reference/engines/table-engines/mergetree-family/replacingmergetree) because the same data is often inserted multiple times to this table so we need a way
to remove duplicates (tables of [version](#schema-versioning) 7 or earlier use [AggregatingMergeTree](/reference/engines/table-engines/mergetree-family/aggregatingmergetree) instead because they aggregate the columns `min_time` and `max_time` in this table).
Most duplicates don't even reach the table: the deduplication cache of the `TimeSeries` table skips the time series written recently
(see the `tags_deduplication_cache_expiration_seconds` setting; a table of version 7 or earlier uses this cache only if it doesn't store `min_time` and `max_time`, see the `store_min_time_and_max_time` setting);
- the [time ranges](#time-ranges-table) table (tables of [version](#schema-versioning) 8 to )DOCS_MD" + last_time_ranges_version + R"DOCS_MD() uses [AggregatingMergeTree](/reference/engines/table-engines/mergetree-family/aggregatingmergetree) because every insert writes the time range of the inserted samples
and the ranges of the same time series must be merged into one;
- the [metric families](#metric-families-table) table uses [ReplacingMergeTree](/reference/engines/table-engines/mergetree-family/replacingmergetree) because the same data is often inserted multiple times to this table so we need a way
to remove duplicates. Most duplicates don't even reach the table: the deduplication cache of the `TimeSeries` table skips the metric families
written recently (see the `metric_families_deduplication_cache_expiration_seconds` setting).

The engine family of the generated inner tables follows the `default_table_engine` query-level setting:
with `default_table_engine = ReplicatedMergeTree` or `SharedMergeTree` the inner tables use the corresponding
`Replicated` or `Shared` engines. With `default_table_engine = None` (or any other value) the engines of the inner tables
must be specified explicitly.

All the inner tables must have the same replication type: if one of them is replicated (or shared), the other inner
tables must be replicated (or shared) too, otherwise their contents would diverge between replicas. For example,
declaring `SAMPLES INNER ENGINE = ReplicatedMergeTree(...)` requires the other inner engines to be replicated as well -
either declared explicitly or generated with `default_table_engine = ReplicatedMergeTree`.

Other table engines also can be used for inner target tables if it's specified so:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
SAMPLES ENGINE=ReplicatedAggregatingMergeTree
RECENT SAMPLES ENGINE=ReplicatedAggregatingMergeTree
TAGS ENGINE=ReplicatedReplacingMergeTree
METRIC FAMILIES ENGINE=ReplicatedReplacingMergeTree
```

The [samples](#samples-table) and [recent samples](#recent-samples-table) tables of a table with buckets of samples require an engine
of the `AggregatingMergeTree` family (`AggregatingMergeTree`, `ReplicatedAggregatingMergeTree` or `SharedAggregatingMergeTree`), because the rows
of the same time series and bucket must be merged by `timeSeriesGroupArray`. `CREATE TABLE ... AS` doesn't copy an inner engine of another kind
than the new table generates (e.g. `MergeTree` of a samples table of [version](#schema-versioning) 10 or earlier): the copy gets the generated engine
of the same family, without the arguments of the old engine.

An engine of the [tags](#tags-table) table which merges rows (any engine of the `MergeTree` family except `MergeTree` itself) must have
`id` and `bucket` in its sorting key in tables of [version](#schema-versioning) )DOCS_MD" + bucketed_tags_version + R"DOCS_MD( or later:
otherwise a merge would mix the rows of different time series or buckets, so such a `CREATE TABLE` query is rejected.

The [tags](#tags-table) table keeps the tag columns (and the `tags` Map) outside its sorting key,
which `AggregatingMergeTree` rejects by default (see [`allow_dimensions_outside_sorting_key`](/reference/engines/table-engines/mergetree-family/aggregatingmergetree)).
This is safe here because those columns are functionally dependent on `id`, which is part of the sorting key, so all
rows that a background merge collapses together share the same values. When an aggregating engine of the inner tags table
is generated (tables of version 7 or earlier) or specified inline, `TimeSeries` sets `allow_dimensions_outside_sorting_key = 1` on it automatically.

The default partition keys of the inner samples, recent samples and tags tables and the TTL of the inner recent samples table are expressions over
the column `bucket` converted to a date-time (`toDateTime64(bucket, 0, 'UTC')`, `toDateTime(bucket, 'UTC')` and `toDateTime(bucket)`),
so they work for any type of the timestamps (e.g. a raw `UInt32`) and the partitions don't depend on the server timezone.
The column `bucket` is the end of a bucket, so the default partition keys take the time one second earlier (`- 1`):
the bucket ending at midnight of the first day of a month is stored in the partition of the previous month, where its samples belong.

## Retention {#retention}

By default the [samples](#samples-table) table has no `TTL`, so samples are kept forever.
To delete old samples, declare a `TTL` in the engine of the inner samples table:

```sql
CREATE TABLE my_table ENGINE=TimeSeries
SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY toDate(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket)
    TTL toDateTime(bucket, 'UTC') + INTERVAL 30 DAY SETTINGS ttl_only_drop_parts = 1
```

With `ttl_only_drop_parts` a part is dropped as a whole when all its samples are expired, instead of being rewritten.
Partitioning by the UTC day of the bucket keeps the samples of different days in different parts, so each day is dropped once its newest bucket expires.
The day is taken one second before the end of the bucket, as the default partition keys do: `bucket` is the end of a bucket, and the bucket ending at midnight belongs to the previous day.
A partition key that depends on the server time zone can make a query skip parts with matching samples after that time zone changes.

The [recent samples](#recent-samples-table) table keeps its own `TTL` set by the [recent_samples_ttl_seconds](#settings) setting.
Keep the `TTL` of the samples table longer than that, otherwise a query whose time range fits in the recent samples window
can return samples which are already deleted from the samples table.

By default the [tags](#tags-table) table has no `TTL`: a time series stays in it after all its samples are deleted.

## Altering settings {#altering-settings}

The following settings can be changed after `CREATE`:

- `metric_families_deduplication_cache_size_bytes`, `metric_families_deduplication_cache_expiration_seconds`
- `tags_deduplication_cache_size_bytes`, `tags_deduplication_cache_expiration_seconds`
- `native_histogram_bucket_limit` (tables of [version](#schema-versioning) )DOCS_MD" + histograms_version + R"DOCS_MD( or later)

```sql
ALTER TABLE my_table MODIFY SETTING metric_families_deduplication_cache_expiration_seconds = 600;
ALTER TABLE my_table RESET SETTING metric_families_deduplication_cache_expiration_seconds;
```

Changing a setting of a deduplication cache replaces the cache with an empty one, so the next insert writes all its rows again.
Setting the size or the expiration to 0 disables the cache.
Changing `native_histogram_bucket_limit` applies to the inserts started after the change; the histograms already stored are not
checked again.

<Note>
Tables of [version](#schema-versioning) 7 or earlier can also change the `filter_by_min_time_and_max_time` setting.

Since version 27.1, the `id_generator` setting (tables of version 9 or earlier) can't be changed.
Before that it could be changed, so a table changed earlier can contain two identifiers for the same metric name and tags.
For such a table the Prometheus HTTP API endpoints `/api/v1/series`, `/api/v1/labels` and `/api/v1/label/<name>/values`
may return the time series written with the previous generator even if they have no samples in the requested time range.
</Note>

The other settings can't be changed with `ALTER ... MODIFY SETTING`: most of them are baked into the schema of the inner tables at `CREATE` time,
and the `version` setting is pinned automatically at `CREATE` time and identifies the schema itself (see [Schema versioning](#schema-versioning)).

## Settings {#settings}

Here is a list of settings which can be specified while defining a `TimeSeries` table:

| Name | Type | Default | Description |
|---|---|---|---|
| `version` | UInt64 | )DOCS_MD" + latest_version + R"DOCS_MD( | The version of the table: it identifies the set of the target tables and their structure. The version is pinned automatically when a table is created and can't be changed afterwards, normally it should be omitted in the `CREATE TABLE` query (see [Schema versioning](#schema-versioning)) |
| `tags_to_columns` | Map | {} | Map specifying which tags should be put to separate columns in the [tags](#tags-table) table. Syntax: `{'tag1': 'column1', 'tag2' : column2, ...}` |
| `store_time_ranges` | Bool | true | If set to true then the table stores the time range of each time series in the [time ranges](#time-ranges-table) table and uses it to filter time series by time. Set to false to disable the time ranges table. Applies to tables of [version](#schema-versioning) 8 to )DOCS_MD" + last_time_ranges_version + R"DOCS_MD( only: the earlier versions use `store_min_time_and_max_time` instead, the later versions filter time series by the `bucket` column of the [tags](#tags-table) table |
| `samples_bucket_step_seconds` | UInt64 | 3600 | The length in seconds of the time buckets of the [samples](#samples-table) table: a row of the table contains the samples of one time series with timestamps in one bucket, and the `bucket` column contains the end of the bucket, i.e. the timestamp rounded up to a multiple of this setting. The default is 1 hour; the effective value is pinned into the table definition at CREATE time |
| `samples_partition_by` | Expression | `toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)` | Partition key of the inner [samples](#samples-table) table, for example `toStartOfWeek(toDateTime(bucket, 'UTC'))`. When set explicitly, it overrides the partition key from the engine declaration; if neither is set, one partition per month is used |
| `metric_families_deduplication_cache_size_bytes` | UInt64 | 10485760 | Maximum size in bytes of the deduplication cache of the [metric families](#metric-families-table) table. The cache remembers the descriptions of the metric families written recently, so they aren't written again with every insert. When the cache is full, the entries used only once are evicted first, then the least recently used ones (SLRU). Set to 0 to disable the cache, see also `metric_families_deduplication_cache_expiration_seconds` |
| `metric_families_deduplication_cache_expiration_seconds` | UInt64 | 3600 | Time after which an entry of the deduplication cache of the [metric families](#metric-families-table) table expires, counted from the moment the metric family was written. The actual lifetime of an entry is uniformly random in the range `[0.8 * expiration_seconds, expiration_seconds]`, so the metric families written together aren't all written again at the same moment. So every metric family is written again at least once per this period, which limits any difference between the cache and the table. The cache is local to the server and cleared by `TRUNCATE TABLE` executed on it or by `SYSTEM DROP TIME SERIES CACHES`. Set to 0 to disable the cache |
| `tags_deduplication_cache_size_bytes` | UInt64 | 104857600 | Maximum size in bytes of the deduplication cache of the [tags](#tags-table) table. The cache remembers the time series written recently, so their tags aren't written again with every insert. When the cache is full, the entries used only once are evicted first, then the least recently used ones (SLRU). The cache is used only when the [tags](#tags-table) table doesn't store `min_time` and `max_time` (tables of [version](#schema-versioning) 7 or earlier store them unless `store_min_time_and_max_time` is disabled), because otherwise every insert changes these columns: the default value is ignored then, and an explicit non-zero value is rejected. Set to 0 to disable the cache, see also `tags_deduplication_cache_expiration_seconds` |
| `tags_deduplication_cache_expiration_seconds` | UInt64 | 108000 | Time after which an entry of the deduplication cache of the [tags](#tags-table) table expires, counted from the moment the time series was written. The actual lifetime of an entry is uniformly random in the range `[0.8 * expiration_seconds, expiration_seconds]`, so the time series written together aren't all written again at the same moment. So every time series is written again at least once per this period, which limits any difference between the cache and the table. The cache is local to the server and cleared by `TRUNCATE TABLE` executed on it or by `SYSTEM DROP TIME SERIES CACHES`. Used only when the [tags](#tags-table) table doesn't store `min_time` and `max_time`, see `tags_deduplication_cache_size_bytes`. Set to 0 to disable the cache |
| `tags_bucket_step_seconds` | UInt64 | 86400 | The length in seconds of the time buckets of the [tags](#tags-table) table: the table contains a row of a time series for each bucket with samples of the series, and the `bucket` column contains the end of the bucket, i.e. the timestamp rounded up to a multiple of this setting. An inner table is ordered by `bucket` and partitioned by it (see `tags_partition_by`), and the time series are filtered by time with this column. The default is 1 day; the effective value is pinned into the table definition at CREATE time. Requires `version` to be at least )DOCS_MD" + bucketed_tags_version + R"DOCS_MD( |
| `tags_partition_by` | Expression | `toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)` | Partition key of the inner [tags](#tags-table) table, for example `toStartOfWeek(toDateTime(bucket, 'UTC'))`. When set explicitly, it overrides the partition key from the engine declaration; if neither is set, one partition per month is used, the same as the default partition key of the [samples](#samples-table) table. A partition of the tags table must not be dropped while the samples table still has samples of its time range, otherwise those samples become invisible to queries. Requires `version` to be at least )DOCS_MD" + bucketed_tags_version + R"DOCS_MD( |
| `samples_index_granularity` | UInt64 | 720 | Sets `index_granularity` of the inner [samples](#samples-table) table. When set explicitly, it overrides `index_granularity` from the engine declaration. Ignored for a non-MergeTree engine. The default is 256 for tables of [versions](#schema-versioning) 11 to )DOCS_MD" + last_large_tags_granules_version + R"DOCS_MD(, and 32768 for tables of version 10 or earlier, which store one sample per row |
| `samples_index_granularity_bytes` | UInt64 | 262144 | Sets `index_granularity_bytes` of the inner [samples](#samples-table) table. When set explicitly, it overrides `index_granularity_bytes` from the engine declaration. Ignored for a non-MergeTree engine |
| `recent_samples_ttl_seconds` | UInt64 | 345600 | Retention of the additional [recent samples](#recent-samples-table) target table, which every inserted sample is written to as well. An inner recent samples table always gets `TTL toDateTime(bucket) + toIntervalSecond(recent_samples_ttl_seconds)` derived from this setting (overriding any TTL from the engine declaration): a row expires when all its samples are older than the TTL. Queries whose time range fits in the TTL window prefer the recent samples table to the main samples table (see the query-level setting `time_series_prefer_recent_samples_table`). The default is 4 days; the effective value is pinned into the table definition at CREATE time. Set to 0 to disable the recent samples table |
| `samples_downsampling_periods` | String | empty | Downsampling levels of the inner [samples](#samples-table) table, a comma-separated list of `offset:interval` with the durations in whole seconds in the PromQL syntax, for example `30d:5m,180d:1h`. Every interval must divide `samples_bucket_step_seconds` and be a multiple of the previous one, the offsets must increase, and the first offset must be at least `recent_samples_ttl_seconds` + `recent_samples_bucket_step_seconds`. The primary key of the inner table must be `(id, bucket)` or `(bucket, id)`, and the inner table can't declare `TTL ... GROUP BY` rules itself. An empty value keeps every sample. Requires [version](#schema-versioning) )DOCS_MD" + downsampling_version + R"DOCS_MD( or later |
| `recent_samples_bucket_step_seconds` | UInt64 | 900 | The length in seconds of the time buckets of the [recent samples](#recent-samples-table) table, see `samples_bucket_step_seconds`. The default is 15 minutes; the effective value is pinned into the table definition at CREATE time. Requires `recent_samples_ttl_seconds` to be non-zero |
| `recent_samples_partition_by` | Expression | `toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5))` | Partition key of the inner [recent samples](#recent-samples-table) table, for example `toStartOfHour(toDateTime(bucket, 'UTC'))`. When set explicitly, it overrides the partition key from the engine declaration; if neither is set, one partition per 5 hours is used. Requires `recent_samples_ttl_seconds` to be non-zero |
| `recent_samples_index_granularity` | UInt64 | 256 | Sets `index_granularity` of the inner [recent samples](#recent-samples-table) table. When set explicitly, it overrides `index_granularity` from the engine declaration. Ignored for a non-MergeTree engine. The default is 8192 for tables of [version](#schema-versioning) 10 or earlier, which store one sample per row. Requires `recent_samples_ttl_seconds` to be non-zero |
| `recent_samples_index_granularity_bytes` | UInt64 | 131072 | Sets `index_granularity_bytes` of the inner [recent samples](#recent-samples-table) table. When set explicitly, it overrides `index_granularity_bytes` from the engine declaration. Ignored for a non-MergeTree engine. Requires `recent_samples_ttl_seconds` to be non-zero |
| `native_histogram_bucket_limit` | UInt64 | 0 | The maximum number of buckets (positive and negative together) a single native histogram sample may have. Unlike the Prometheus scrape option of the same name, it doesn't reduce the number of buckets of a bigger histogram by lowering its resolution: an insert with such a histogram is rejected. 0 means no limit. Requires `version` to be at least 12. Can be changed with `ALTER TABLE ... MODIFY SETTING` (see [Altering settings](#altering-settings)) |
| `tags_index_granularity` | UInt64 | 1024 | Sets `index_granularity` of the inner [tags](#tags-table) table. When set explicitly, it overrides `index_granularity` from the engine declaration. Ignored for a non-MergeTree engine. The default is 8192 for tables of [version](#schema-versioning) )DOCS_MD" + last_large_tags_granules_version + R"DOCS_MD( or earlier |

### Settings of the earlier versions {#settings-of-earlier-versions}

The following settings apply to tables of earlier [versions](#schema-versioning) only, so a table of the latest version can't have them:

| Name | Type | Default | Description |
|---|---|---|---|
| `id_type` | Data type | depends on the `id` column | The type of the `id` column of the target tables. Applies to tables of version 9 or earlier only, the later versions declare the type in `TAGS INNER COLUMNS`. For those versions the type is normally declared in the `INNER COLUMNS` clauses of the inner tables too, and the setting is recorded automatically at `CREATE` time if the type isn't kept in the definition otherwise: if the tags target is an external table, or if the `id_generator` setting is set. Requires `version` to be at least 2 |
| `id_generator` | Expression | depends on `id` type | Expression that computes the identifier (fingerprint) of a time series from its tags. Applies to tables of version 9 or earlier only, the later versions declare the expression as the `DEFAULT` expression of the `id` column in `TAGS INNER COLUMNS`. If set, it's used to generate `id` even if the column's `DEFAULT` contains a different expression; if unset, the `DEFAULT` expression of the `id` column is used, or the expression chosen automatically for the `id` type. For an external tags table the setting is recorded automatically at `CREATE` time if `version` is at least 2 |
| `store_min_time_and_max_time` | Bool | true | If set to true then the table will store `min_time` and `max_time` for each time series in the [tags](#tags-table) table. Applies to tables of [version](#schema-versioning) 7 or earlier only, the later versions use `store_time_ranges` instead |
| `aggregate_min_time_and_max_time` | Bool | true | When creating an inner target `tags` table, this flag enables using `SimpleAggregateFunction(min, Nullable(DateTime64(3)))` instead of just `Nullable(DateTime64(3))` as the type of the `min_time` column, and the same for the `max_time` column. Applies to tables of version 7 or earlier only |
| `filter_by_min_time_and_max_time` | Bool | true | If set to true then the table will use the `min_time` and `max_time` columns of the [tags](#tags-table) table for filtering time series. Applies to tables of version 7 or earlier only |
| `use_all_tags_column_to_generate_id` | Bool | false | Obsolete setting, does nothing |

## Schema versioning {#schema-versioning}

The `TimeSeries` table engine and the PromQL execution layer are under active development:
the set of the target tables and their structure can change between ClickHouse versions.
To make such changes detectable, every `TimeSeries` table stores its version in the [version](#settings) setting.
The version is pinned automatically into the `CREATE` query when a table is created - its value is the latest version known to the server (currently )DOCS_MD" + latest_version + R"DOCS_MD() -
persists in the table metadata, and can't be changed by `ALTER`. Tables created before the setting was introduced are considered as version 0.
Normally the setting should just be omitted in the `CREATE TABLE` query - then the table gets the latest version.
An explicit `version` is accepted if the server supports that version; then the table is defined the way that version does it (see [Version history](#version-history)).
`CREATE TABLE ... AS other_table` doesn't copy the version of the other table, see [Creating a table AS existing table](#create-as).

A server supports a range of versions, and the minimum version can differ for reading with `SELECT`, for writing with `INSERT`
or the Prometheus remote-write protocol, and for evaluating PromQL (the [prometheusQuery](/reference/functions/table-functions/prometheusQuery),
[prometheusQueryRange](/reference/functions/table-functions/prometheusQueryRange),
and [timeSeriesSelector](/reference/functions/table-functions/timeSeriesSelector) table functions,
the `promql` dialect, and the Prometheus HTTP query API):

- If the version of a `TimeSeries` table is too old for PromQL, PromQL queries over it are rejected. The exception suggests to re-create the table:
  create a new `TimeSeries` table, copy the data with an `INSERT ... SELECT` query, and replace the old table with the new one.
- If the version is too old to write into, `INSERT` queries and the Prometheus remote-write protocol are rejected, while `SELECT` queries still work.
- If the version is too old for the server at all, every query over the table (except `SHOW CREATE TABLE`, `DETACH` and `DROP`) is rejected.

### Version history {#version-history}

| Version | Changes |
|---|---|
| 0 | Tables created before the `version` setting was introduced, including "prealpha" tables (which declared the columns of the target tables as [outer columns](#outer-columns)) and tables without the [recent samples](#recent-samples-table) table |
| 1 | The `version` setting was introduced |
| 2 | The [`id_type`](#settings) setting was introduced: a table with an external tags table records the type of the `id` column in `id_type` and the expression generating identifiers in [`id_generator`](#settings), so its definition doesn't depend on the external table. `id_type` is also recorded when `id_generator` is set (see [The `id` column](#id-column)) |
| 3 | The outer column `time_series` was renamed to `samples` (see [Outer columns](#outer-columns)). Tables of earlier versions keep the old name of the column, and the [prometheusQuery](/reference/functions/table-functions/prometheusQuery) and [prometheusQueryRange](/reference/functions/table-functions/prometheusQueryRange) table functions return the column under the name the table uses. The stored data didn't change |
| 4 | The `metrics` target table was renamed to `metric families`: the inner table is named `.inner_id.metricfamilies.<uuid>` instead of `.inner_id.metrics.<uuid>`, and the definition is written with the keyword `METRIC FAMILIES` instead of `METRICS`. The stored data didn't change |
| 5 | New inner tags tables with a `MergeTree` family engine get a `keyValuePairs` text index on the `tags` map by default (see [Tags table](#tags-table)) |
| 6 | The column `metric_family_name` of the [metric families](#metric-families-table) table was renamed to `metric_family`, the name of the corresponding outer column. Tables of earlier versions keep the old name of the column, and the [timeSeriesMetricFamilies](/reference/functions/table-functions/timeSeriesMetricFamilies) table function returns the column under the name the table uses. An external metric families table must name the column the way the version of the `TimeSeries` table does |
| 7 | The deduplication caches of the [metric families](#metric-families-table) and [tags](#tags-table) tables were introduced together with their settings (see [`metric_families_deduplication_cache_expiration_seconds`](#settings) and [`tags_deduplication_cache_expiration_seconds`](#settings)). Tables of earlier versions don't use the caches. The stored data didn't change |
| 8 | The columns `min_time` and `max_time` were moved from the [tags](#tags-table) table to the new optional [time ranges](#time-ranges-table) table (the inner table `.inner_id.timeranges.<uuid>`, the keyword `TIME RANGES`), which is enabled by the [`store_time_ranges`](#settings) setting. The time ranges are always aggregated and always used to filter time series by time. The settings `store_min_time_and_max_time`, `aggregate_min_time_and_max_time` and `filter_by_min_time_and_max_time` apply to the earlier versions only. The inner tags table of a new table uses `ReplacingMergeTree` |
| 9 | The default partition key of an inner [recent samples](#recent-samples-table) table names the timezone: `toStartOfInterval(toDateTime(timestamp, 'UTC'), toIntervalHour(5))`. Earlier versions generate it without one, and `toStartOfInterval` counts hours from local midnight, so a change of the server timezone moves the meaning of the partition values they have already written. Existing tables keep the key they were created with, which no `ALTER` can change |
| 10 | External target tables are not supported for new tables: every target of a table of this version is an inner table. The settings `id_type` and `id_generator` are not supported either: the type of the `id` column and the expression generating identifiers are declared in `TAGS INNER COLUMNS` (see [The `id` column](#id-column)). Tables of earlier versions keep their external target tables and these settings. The stored data didn't change |
| 11 | The [samples](#samples-table) and [recent samples](#recent-samples-table) tables store buckets of samples: a row keeps the samples of one time series within one time bucket (the columns `samples`, `bucket`, `min_time`, `max_time`) in an `AggregatingMergeTree` ordered by `(id, bucket)`. The column `bucket` is the start of the bucket, i.e. the timestamp rounded down to a multiple of the length of the buckets. The settings [`samples_bucket_step_seconds`](#settings), [`samples_partition_by`](#settings), [`samples_index_granularity_bytes`](#settings), [`recent_samples_bucket_step_seconds`](#settings) and [`recent_samples_index_granularity_bytes`](#settings) were introduced, and the defaults of [`samples_index_granularity`](#settings) and [`recent_samples_index_granularity`](#settings) changed. Tables of earlier versions store one sample per row in the columns `timestamp` and `value`: they can still be read, written into and queried with PromQL, and the [timeSeriesSelector](/reference/functions/table-functions/timeSeriesSelector) table function reads them without a conversion when its argument `return_columns` is `'id_timestamp_value'` |
| )DOCS_MD" + histograms_version + R"DOCS_MD( | The [samples](#samples-table) and [recent samples](#recent-samples-table) tables store native histogram samples in the column `histograms` of the same rows as the float samples (integer and float histograms with their own count types, the buckets as pairs of the bucket index and the count), with counter reset hints updated as described [above](#samples-table), and merged by `timeSeriesGroupArray`; the outer column `histograms` and the setting [`native_histogram_bucket_limit`](#settings) were introduced. Tables of earlier versions store no histograms: the Prometheus remote-write protocol drops the native histograms sent to them with a warning |
| )DOCS_MD" + bucketed_tags_version + R"DOCS_MD( | The [tags](#tags-table) table stores a row of a time series for each time bucket with samples of the series (the column `bucket`, the setting [`tags_bucket_step_seconds`](#settings)). The column `bucket` is the start of the bucket, i.e. the timestamp rounded down to a multiple of that setting. An inner table is partitioned by the month of `bucket` (the setting [`tags_partition_by`](#settings)) and ordered by `(bucket, metric_name, id)`. The time series are filtered by time with the `bucket` column, so there is no [time ranges](#time-ranges-table) table and no `store_time_ranges` setting |
| )DOCS_MD" + end_inclusive_buckets_version + R"DOCS_MD( | The time buckets of the [samples](#samples-table), [recent samples](#recent-samples-table) and [tags](#tags-table) tables are left-open and right-closed: a bucket contains the timestamps in `(bucket - step, bucket]`, and the column `bucket` is the end of the bucket, i.e. the timestamp rounded up to a multiple of the length of the buckets. PromQL reads samples in ranges `(t - window, t]`, so such a range with `t` and `window` aligned to the buckets covers whole buckets. The TTL of an inner recent samples table counts from the end of the bucket, and the default partition keys of the inner tables take the time one second before it: `toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)` for the samples and tags tables, `toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5))` for the recent samples table |
| )DOCS_MD" + plain_default_id_version + R"DOCS_MD( | The default type of the `id` column is `Tuple(UInt64, UUID)`, generated by `tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags)))`. Tables of earlier versions use `Tuple(UInt64, LowCardinality(UUID))` by default. A table of any version can declare another type (see [The `id` column](#id-column)) |
| )DOCS_MD" + downsampling_version + R"DOCS_MD( | The [`samples_downsampling_periods`](#settings) setting was introduced: levels of the form `offset:interval` become `TTL ... GROUP BY` rules of the inner [samples](#samples-table) table that keep the last float sample and the last histogram sample of each interval. Tables of earlier versions must not have the setting |
| )DOCS_MD" + small_tags_granules_version + R"DOCS_MD( | The default of [`tags_index_granularity`](#settings) is 1024 instead of 8192: a row of the inner [tags](#tags-table) table is one time series in one time bucket, so a selector matching a few of the time series of a bucket reads fewer rows. The default of [`samples_index_granularity`](#settings) is 720 instead of 256, which reduces the CPU time of remote-write inserts into the inner [samples](#samples-table) table and of its merges. Tables of earlier versions keep their defaults. New tables get this version since ClickHouse 27.1 |

# Functions {#functions}

Here is a list of functions supporting a `TimeSeries` table as an argument:
- [timeSeriesSamples](/reference/functions/table-functions/timeSeriesSamples)
- [timeSeriesTags](/reference/functions/table-functions/timeSeriesTags)
- [timeSeriesTimeRanges](/reference/functions/table-functions/timeSeriesTimeRanges)
- [timeSeriesMetricFamilies](/reference/functions/table-functions/timeSeriesMetricFamilies)
)DOCS_MD",
        .syntax = "ENGINE = TimeSeries()"});
}

}
