#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>

#include <Databases/LoadingStrictnessLevel.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Storages/ObjectStorage/StorageObjectStorageSink.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Common/FailPoint.h>
#include <Core/Settings.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/StorageURL.h>
#include <IO/CompressionMethod.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <Poco/URI.h>

#include <algorithm>

#include <fmt/ranges.h>

namespace DB
{

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString disk;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char split_on_write_fail_to_publish_third_path[];
}

namespace Setting
{
    extern const SettingsFileLikeEngineDefaultPartitionStrategy file_like_engine_default_partition_strategy;
}

void StorageObjectStorageConfiguration::appendPath(const Path & path, bool written_by_split)
{
    std::lock_guard lock(paths_mutex);
    Paths & paths = getMutablePathsUnlocked();
    const bool is_new_path = std::find_if(paths.begin(), paths.end(), [&](const auto & p) { return p.path == path.path; }) == paths.end();
    const bool is_new_split_path = written_by_split && !paths_written_by_split.contains(path.path);
    if (!is_new_path && !is_new_split_path)
        return;

    try
    {
        /// The third path: the failure happens after a split insert has already published a key of its own.
        if (is_new_path && paths.size() == 2)
        {
            fiu_do_on(FailPoints::split_on_write_fail_to_publish_third_path,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to publish the new path {}", path.path);
            });
        }
        if (is_new_split_path)
            paths_written_by_split.insert(path.path);
        if (is_new_path)
        {
            paths.push_back(path);
            onPathsUpdatedUnlocked();
        }
    }
    catch (...)
    {
        if (is_new_split_path)
            paths_written_by_split.erase(path.path);
        if (is_new_path && !paths.empty() && paths.back().path == path.path)
        {
            paths.pop_back();
            onPathsUpdatedUnlocked();
        }
        throw;
    }
}

namespace
{

/// `body(...)` is supported only by the `url` table function (it forms the HTTP request body). Object
/// storages have no request-body semantics. The positional argument parsers reject it, but the
/// named-collection path silently ignores non-`equals` function arguments (with the default
/// `allow_named_collection_override_by_default = 1`), so reject it explicitly before that branch.
void rejectBodyArgument(const ASTs & args)
{
    for (const auto & arg : args)
    {
        const auto * function = arg->as<ASTFunction>();
        if (function && function->name == "body")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The 'body' argument is supported only by the 'url' table function.");
    }
}

}

std::optional<String> StorageObjectStorageConfiguration::tryGetDiskConfigurationPrefix(
    const Poco::Util::AbstractConfiguration & config, const String & disk_name)
{
    static constexpr auto disks_section = "storage_configuration.disks.";
    static constexpr size_t max_depth = 100;

    String prefix = disks_section + disk_name;
    if (!config.has(prefix))
        return std::nullopt;

    /// Layered disk configs (cache, encrypted) reference the next disk by name in their `disk`
    /// key; the object storage settings live in the section of the innermost disk.
    for (size_t depth = 0; config.has(prefix + ".disk"); ++depth)
    {
        if (depth >= max_depth)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too deep or cyclic `disk` references in configuration of disk {}", disk_name);

        prefix = disks_section + config.getString(prefix + ".disk");
        if (!config.has(prefix))
            return std::nullopt;
    }

    /// Multi-location disks keep the backend object storage settings in per-location
    /// subsections. The table's storage is a copy of the local location's backend
    /// (see `DiskObjectStorage::getObjectStorage`), so pick the location marked `local`.
    if (config.has(prefix + ".locations"))
    {
        Poco::Util::AbstractConfiguration::Keys locations;
        config.keys(prefix + ".locations", locations);
        if (locations.empty())
            return std::nullopt;

        for (const auto & location : locations)
        {
            if (config.getBool(prefix + ".locations." + location + ".local", false))
                return prefix + ".locations." + location;
        }

        return prefix + ".locations." + locations.front();
    }

    return prefix;
}

void StorageObjectStorageConfiguration::update( ///NOLINT
    ObjectStoragePtr object_storage_ptr,
    ContextPtr context)
{
    IObjectStorage::ApplyNewSettingsOptions options{.allow_client_change = !isStaticConfiguration()};

    if (source_disk_name.has_value())
    {
        /// The settings of a disk come from the server config and the server-level settings only. Apply
        /// them under the global context, exactly as the config reload of the disk itself does (see
        /// `DiskSelector::updateFromConfig`): the query context would leak the session's `s3_*`/`azure_*`
        /// overrides into the table's long-lived copy of the disk's object storage, and they would stick,
        /// because a later query with default settings does not mark them as changed and cannot revert them.
        auto global_context = context->getGlobalContext();
        const auto & config = global_context->getConfigRefSlow();
        const auto disk_config_prefix = tryGetDiskConfigurationPrefix(config, *source_disk_name);
        if (!disk_config_prefix)
            return;

        /// The table works through a private copy of the disk's object storage (see `DataLakeConfiguration::fromDisk`),
        /// so rebuilding its client cannot affect the disk. The settings of a disk come from the server config, not from
        /// the query, so `isStaticConfiguration` does not apply: the object storage itself decides whether the settings
        /// its client is built from have changed.
        options.allow_client_change = true;
        object_storage_ptr->applyNewSettings(config, *disk_config_prefix + ".", global_context, options);
        return;
    }

    options.explicit_request_settings = getExplicitRequestSettings();
    object_storage_ptr->applyNewSettings(context->getConfigRefSlow(), getTypeName() + ".", context, options);
}

void StorageObjectStorageConfiguration::lazyInitializeIfNeeded(
    ObjectStoragePtr object_storage_ptr,
    ContextPtr context)
{
    update(object_storage_ptr, context);
}

void StorageObjectStorageConfiguration::create( ///NOLINT
    ObjectStoragePtr /*object_storage_ptr*/,
    ContextPtr /*context*/,
    const std::optional<ColumnsDescription> & /*columns*/,
    ASTPtr /*partition_by*/,
    ASTPtr /*order_by*/,
    bool /*if_not_exists*/,
    std::shared_ptr<DataLake::ICatalog> /*catalog*/,
        const StorageID & /*table_id_*/)
{
}

ReadFromFormatInfo StorageObjectStorageConfiguration::prepareReadingFromFormat(
    ObjectStoragePtr,
    const Strings & requested_columns,
    const StorageSnapshotPtr & storage_snapshot,
    bool supports_subset_of_columns,
    bool supports_tuple_elements,
    ContextPtr local_context,
    const PrepareReadingFromFormatHiveParams & hive_parameters)
{
    return DB::prepareReadingFromFormat(requested_columns, storage_snapshot, local_context, supports_subset_of_columns, supports_tuple_elements, hive_parameters);
}

std::optional<ColumnsDescription> StorageObjectStorageConfiguration::tryGetTableStructureFromMetadata(ContextPtr) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method tryGetTableStructureFromMetadata is not implemented for basic configuration");
}

std::optional<DataLakeTableStateSnapshot> StorageObjectStorageConfiguration::getTableStateSnapshot(ContextPtr) const
{
    return std::nullopt;
}

std::unique_ptr<StorageInMemoryMetadata> StorageObjectStorageConfiguration::buildStorageMetadataFromState(
    const DataLakeTableStateSnapshot &, ContextPtr) const
{
    return nullptr;
}

bool StorageObjectStorageConfiguration::shouldReloadSchemaForConsistency(ContextPtr) const
{
    return false;
}


void StorageObjectStorageConfiguration::initialize(
    StorageObjectStorageConfiguration & configuration_to_initialize,
    ASTs & engine_args,
    ContextPtr local_context,
    bool with_table_structure,
    const StorageID * table_id,
    LoadingStrictnessLevel mode,
    bool is_restore_from_backup)
{
    std::string disk_name;
    if (configuration_to_initialize.isDataLakeConfiguration())
    {
        const auto storage_settings = configuration_to_initialize.getDataLakeSettings();
        disk_name = (*storage_settings)[DataLakeStorageSetting::disk].changed
            ? (*storage_settings)[DataLakeStorageSetting::disk].value
            : "";
    }
    if (engine_args.empty() && table_id)
    {
        if (!disk_name.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Table engine arguments cannot be omitted when `disk` is set: the catalog assigns an absolute "
                "table location, while `disk` requires a path relative to its own root. "
                "Specify the path in the table engine arguments explicitly");

        engine_args = configuration_to_initialize.completeEngineArgsFromCatalog(*table_id, local_context);
    }

    if (!disk_name.empty())
        configuration_to_initialize.fromDisk(disk_name, engine_args, local_context, with_table_structure);
    else if (auto named_collection = tryGetNamedCollectionWithOverrides(
                 engine_args,
                 local_context,
                 configuration_to_initialize.getSecretArgumentsSpec(),
                 true,
                 nullptr,
                 table_id,
                 /* settings= */ nullptr,
                 configuration_to_initialize.is_replayed_definition))
    {
        /// `fromNamedCollection` does not see the raw arguments, so an unsupported `body(...)` would be
        /// silently dropped here. Reject it before taking the named-collection branch.
        rejectBodyArgument(engine_args);
        configuration_to_initialize.fromNamedCollection(*named_collection, local_context);
        configuration_to_initialize.named_collection_name = *getNamedCollectionName(engine_args);
        configuration_to_initialize.named_collection = std::move(named_collection);

        /// A base-URL setting (e.g. `s3_base`) rewrote a relative URL coming from the named
        /// collection. Materialize the resolved URL back into the engine args as a `url='...'`
        /// override, so that the persisted DDL (`SHOW CREATE TABLE`, DETACH/ATTACH, server
        /// restart) does not depend on the value of the setting at attach time.
        /// `skip_userinfo=true` keeps credentials that may originate from the base setting
        /// out of the persisted arguments.
        if (!configuration_to_initialize.url_overridden_by_base_setting.empty())
            StorageURL::overrideURLInEngineArgs(
                engine_args,
                configuration_to_initialize.url_overridden_by_base_setting,
                local_context,
                /*skip_userinfo=*/ true,
                configuration_to_initialize.is_replayed_definition);
    }
    else
        configuration_to_initialize.fromAST(engine_args, local_context, with_table_structure);

    /// A definition stored by an older version may have user information in its S3 URL, and must still load. A named collection
    /// gives its URL at each load, so this also applies to a URL that `ALTER NAMED COLLECTION` set later.
    /// The messages have no URL, because the user information is a secret.
    if (configuration_to_initialize.isURLUserInfoIgnored())
    {
        if (!configuration_to_initialize.is_replayed_definition && !configuration_to_initialize.arguments_from_stored_definition)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in an S3 URL");

        LOG_WARNING(
            getLogger("StorageObjectStorageConfiguration"),
            "The S3 URL of {} has user information. User information is not supported in an S3 URL, so it is ignored. "
            "Remove it from the table definition or from its named collection.",
            table_id ? "table " + table_id->getNameForLogs() : String("a stored table definition"));
    }

    if (configuration_to_initialize.isNamespaceWithGlobs())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Expression can not have wildcards inside {} name", configuration_to_initialize.getNamespaceType());

    if (configuration_to_initialize.isDataLakeConfiguration())
    {
        if (configuration_to_initialize.partition_strategy_type != PartitionStrategyFactory::StrategyType::NONE)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `partition_strategy` argument is incompatible with data lakes");
        }

        /// Reject only a fresh user-supplied definition: `CREATE TABLE` (also `... AS f(...)`) or a
        /// table function in a query. Every other mode replays metadata that was
        /// already accepted when the table was originally created, and is deliberately exempt
        /// as a compatibility path so pre-fix tables still load after an upgrade:
        ///  - every `ATTACH` form (`ATTACH`/`FORCE_ATTACH`/`FORCE_RESTORE`), including a
        ///    user-supplied full-definition `ATTACH TABLE ... ENGINE = ...`, which can therefore
        ///    still persist a definition carrying `compression_method`; per review the gate is
        ///    intentionally kept simple rather than special-casing the `ATTACH` shapes;
        ///  - `SECONDARY_CREATE`, which covers both `RESTORE TABLE` and the replay of stored
        ///    `CREATE TABLE` text by `DatabaseReplicated::recoverLostReplica`. A fresh
        ///    `CREATE` in a `Replicated` database is still rejected, because the initiator runs
        ///    it as an initial query and therefore with `mode == CREATE`.
        /// The tables of a catalog-backed database (`DataLakeCatalog`) derive their engine arguments
        /// from the `CREATE DATABASE` query, so the database passes `CREATE` while it is the one
        /// created in this server run and `ATTACH` once its definition is replayed from persisted
        /// metadata (see `DatabaseDataLake::table_definition_mode`).
        /// The `is_restore_from_backup` guard is kept so that a restore is never rejected even
        /// if it is ever executed with another mode.
        /// An explicit `auto` (in any case) or an empty string is the same as omitting the argument
        /// (see `chooseCompressionMethod`), so it is accepted: users pass it explicitly, and
        /// `addStructureAndFormatToArgsIfNeededAzure` inserts an `auto` placeholder before the
        /// structure argument when a `*AzureCluster` table function forwards the query to the
        /// other nodes of the cluster.
        /// An explicit `none` (in any case) is accepted as well: it applies no outer codec, so the
        /// data files are read and written exactly as the lake format defines them. Rejecting it
        /// would break views and materialized views created before this check, whose stored
        /// queries call a data lake table function with `'none'`: their table functions are parsed
        /// again as fresh ones (with `CREATE`) every time they are used.
        const auto is_codec = [](const String & method)
        {
            return !method.empty() && !boost::iequals(method, "auto") && !boost::iequals(method, "none");
        };
        /// On a disk, the engine arguments are the only source of `compression_method`.
        const bool explicit_compression_method = configuration_to_initialize.compression_method_user_provided || !disk_name.empty();
        if (mode == LoadingStrictnessLevel::CREATE
            && !is_restore_from_backup
            && ((explicit_compression_method && is_codec(configuration_to_initialize.compression_method))
                || is_codec(configuration_to_initialize.ignored_compression_argument)))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The `compression_method` argument is not supported by data lake engines. "
                "Data lake formats use their own internal compression codec; set it via the "
                "format-specific setting (for example, `output_format_parquet_compression_method`) instead.");
        }

        /// Same reasoning for an explicit `format` that the lake cannot store its data files in.
        /// A `DeltaLake` table written with, say, `format = 'RowBinary'` is corrupted for good:
        /// the file is committed into the Delta log as an ordinary data file, and every reader -
        /// including ClickHouse itself - parses it as `Parquet`, because the log records no
        /// per-file format. Reading with such a format is worse still: it silently returns
        /// garbage rows instead of throwing.
        /// `auto` is left alone here - it is resolved to the lake's default below.
        if (mode == LoadingStrictnessLevel::CREATE
            && !is_restore_from_backup
            && configuration_to_initialize.format != "auto")
        {
            const auto supported_formats = configuration_to_initialize.getSupportedDataLakeFormats();
            const auto is_supported = std::any_of(
                supported_formats.begin(),
                supported_formats.end(),
                [&](const auto & supported) { return boost::iequals(supported, configuration_to_initialize.format); });

            if (!supported_formats.empty() && !is_supported)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The `{}` format is not supported by the {} data lake engine, which stores its data files as {}. "
                    "Accepting it would write data files that no reader of this table format can parse.",
                    configuration_to_initialize.format,
                    configuration_to_initialize.getEngineName(),
                    fmt::join(supported_formats, ", "));
            }
        }
    }
    else if (!configuration_to_initialize.partition_strategy_was_set
        && configuration_to_initialize.partition_strategy_type == PartitionStrategyFactory::StrategyType::NONE
        && configuration_to_initialize.getRawPath().hasPartitionWildcard()
        && local_context->getSettingsRef()[Setting::file_like_engine_default_partition_strategy].value
            == FileLikeEngineDefaultPartitionStrategy::WILDCARD)
    {
        /// Backwards compatibility: promote to WILDCARD only when it is the effective default strategy.
        configuration_to_initialize.partition_strategy_type = PartitionStrategyFactory::StrategyType::WILDCARD;
    }
    if (configuration_to_initialize.format == "auto")
    {
        if (configuration_to_initialize.isDataLakeConfiguration())
        {
            configuration_to_initialize.format = "Parquet";
        }
        else
        {
            configuration_to_initialize.format
                = FormatFactory::instance()
                      .tryGetFormatFromFileName(configuration_to_initialize.isArchive() ? configuration_to_initialize.getPathInArchive() : configuration_to_initialize.getRawPath().path)
                      .value_or("auto");
        }
    }
    else
        FormatFactory::instance().checkFormatName(configuration_to_initialize.format);

    /// It might be changed on `StorageObjectStorageConfiguration::initPartitionStrategy`
    /// We shouldn't set path for disk setup because path prefix is already set in used object_storage.
    if (disk_name.empty())
        configuration_to_initialize.read_path = configuration_to_initialize.getRawPath();

    configuration_to_initialize.initialized = true;
}

String StorageObjectStorageConfiguration::computeSchemaHash(const ColumnsDescription & columns)
{
    SipHash hash;
    auto columns_str = columns.getAllPhysical().toString();
    hash.update(columns_str.data(), columns_str.size());
    return getSipHash128AsHexString(hash);
}

void StorageObjectStorageConfiguration::setSchemaHash(const String & hash)
{
    schema_hash = hash;
    boost::replace_all(read_path.path, SCHEMA_HASH_WILDCARD, schema_hash);

    if (getPaths().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected exactly one path when setting schema hash, got {}", getPaths().size());
    auto path = getRawPath();
    boost::replace_all(path.path, SCHEMA_HASH_WILDCARD, schema_hash);
    setRawPath(path);
    setPaths({path});
}

namespace
{

bool hasAlias(const IAST & ast)
{
    if (!ast.tryGetAlias().empty())
        return true;
    for (const auto & child : ast.children)
        if (hasAlias(*child))
            return true;
    return false;
}

/// A stored definition with `PARTITION BY`, no `partition_strategy` and a path with neither a glob nor
/// `{_partition_id}` was created either before 26.6, with no partition strategy (`PARTITION BY` was ignored),
/// or since, with the implicit `hive` strategy. The text of the two is the same. A table of the first kind
/// is told apart only when `hive` could not have taken its partition key: then no `CREATE` since 26.6
/// produced it under `hive`. Returns why `hive` can't take the key, or nothing if it can.
///
/// The check repeats the conditions under which a table with an implicit `hive` strategy loaded from 26.6 on
/// (`createHivePartitionStrategy` and the constructor of `StorageObjectStorage`), without analyzing the key:
/// before 26.6 `PARTITION BY` of such a table was never analyzed, so it can name a column that doesn't exist
/// or apply a function to the wrong type. It may say that `hive` takes a key it doesn't, never the reverse.
/// Keep the conditions as they are even if `hive` later takes more keys (e.g. `Nullable` columns): a
/// table created before 26.6 with such a key would then load as `hive` and read no rows.
///
/// The result must not depend on anything a load can change in the stored definition: the load does not store
/// the strategy it picks, and an `ATTACH` replaces a format `auto` with the format it infers, so the format
/// is not checked.
///
/// An alias anywhere in the key changes what its names refer to (in `tuple(toString(x) AS k, k AS v)` the second
/// `k` is `toString(x)`, not the column `k`), which is not known without analyzing the key. So a key with an alias
/// is left to `hive`, as before this check.
///
/// A definition without columns (a full `ATTACH` or a replayed `CREATE` that infers them from the data) is left to
/// `hive` too: the inferred columns are stored, and the next load would judge the key by them.
std::optional<String> whyImplicitHiveCanNotTakePartitionKey(
    const ASTPtr & partition_by, const NamesAndTypesList & ordinary_columns, bool path_has_schema_hash)
{
    if (path_has_schema_hash)
        return "the path has a `{_schema_hash}` placeholder";

    if (hasAlias(*partition_by) || ordinary_columns.empty())
        return std::nullopt;

    ASTs key_elements;
    if (const auto * tuple = partition_by->as<ASTFunction>(); tuple && tuple->name == "tuple")
    {
        if (tuple->arguments)
            key_elements = tuple->arguments->children;
    }
    else
        key_elements.push_back(partition_by);

    NameSet key_columns;
    for (const auto & key_element : key_elements)
    {
        /// As in the analyzed key, an element names a column by its result name: `toString(k)` names a column `toString(k)`.
        const auto name = key_element->getColumnName();
        const auto column = ordinary_columns.tryGetByName(name);
        if (!column)
            return fmt::format("`{}` is not an ordinary column of the table", name);

        /// The type of an expression is not known without analyzing it, so only the type of a column is checked.
        const auto & type = column->type;
        if (key_element->as<ASTIdentifier>()
            && !isInteger(type) && !isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(type) && !isStringOrFixedString(type))
            return fmt::format("column `{}` has type `{}`", name, type->getName());

        key_columns.insert(name);
    }

    if (key_columns == ordinary_columns.getNameSet())
        return "the partition key has every column of the table";

    return std::nullopt;
}

}

void StorageObjectStorageConfiguration::initPartitionStrategy(ASTPtr partition_by, const ColumnsDescription & columns, ContextPtr context)
{
    /// An explicit `partition_strategy = 'none'` contradicts a `{_partition_id}` placeholder in
    /// the path: only the `wildcard` strategy substitutes the placeholder, so under `none` it
    /// would be read and written literally. Reject the definition, but only a fresh one: loading
    /// from existing metadata must not throw, since that would abort server startup.
    if ((is_create_query || !is_replayed_definition)
        && partition_by
        && partition_strategy_was_set
        && partition_strategy_type == PartitionStrategyFactory::StrategyType::NONE
        && getRawPath().hasPartitionWildcard())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Partition strategy 'none' can not be used with a path containing a '{{_partition_id}}' placeholder; "
            "use the 'wildcard' strategy or remove the placeholder from the path");
    }

    /// Data lake engines (Iceberg, Delta Lake, etc.) implement their own partitioning and
    /// do not use the file-like `partition_strategy`. Skip applying a default strategy here.
    /// Also skip when there is no `PARTITION BY` - there is no strategy to apply, but we still
    /// fall through to `PartitionStrategyFactory::get` so that consistency checks (e.g. explicit
    /// `partition_columns_in_data_file = 0` combined with strategy `none`) keep raising.
    if (partition_by
        && !partition_strategy_was_set
        && partition_strategy_type == PartitionStrategyFactory::StrategyType::NONE
        && !isDataLakeConfiguration())
    {
        partition_strategy_was_inferred = true;
        if (getRawPath().hasPartitionWildcard())
        {
            /// A `{_partition_id}` placeholder in the path is valid only under the `wildcard`
            /// strategy — `hive` rejects such paths. When no explicit `partition_strategy` is
            /// given, the path alone therefore determines the only strategy that can work, so
            /// apply it regardless of `file_like_engine_default_partition_strategy`. Consulting
            /// the `hive` default here instead would reject with `BAD_ARGUMENTS` every pre-26.6
            /// CREATE statement that uses a `{_partition_id}` path, breaking existing DDL.
            /// An explicit `partition_strategy = 'hive'` still rejects such paths.
            partition_strategy_type = PartitionStrategyFactory::StrategyType::WILDCARD;
        }
        else if (!getRawPath().hasGlobsIgnorePlaceholders())
        {
            if (!is_create_query)
            {
                /// Backward compatibility on ATTACH / server startup / RESTORE / replicated-DDL replay:
                /// derive the implicit strategy from the definition rather than from the mutable default.
                /// A key `hive` can't take means the table was created before 26.6, with no strategy.
                if (const auto reason = whyImplicitHiveCanNotTakePartitionKey(
                        partition_by, columns.getOrdinary(), getRawPath().hasSchemaHashWildcard()))
                    LOG_INFO(
                        getLogger("StorageObjectStorageConfiguration"),
                        "The definition of the table at '{}' has `PARTITION BY` and no `partition_strategy`, and the 'hive' "
                        "strategy can not take its partition key: {}. Loading it with no partition strategy, as before 26.6",
                        getRawPath().path, *reason);
                else
                    partition_strategy_type = PartitionStrategyFactory::StrategyType::HIVE;
            }
            else
            {
                switch (context->getSettingsRef()[Setting::file_like_engine_default_partition_strategy].value)
                {
                    case FileLikeEngineDefaultPartitionStrategy::WILDCARD:
                    {
                        /// Without `{_partition_id}`, preserve the pre-26.6 `NONE` strategy.
                        break;
                    }
                    case FileLikeEngineDefaultPartitionStrategy::HIVE:
                    {
                        partition_strategy_type = PartitionStrategyFactory::StrategyType::HIVE;
                        break;
                    }
                }
            }
        }
        /// Globbed paths without `{_partition_id}` remain `NONE`, as they did before 26.6.

        /// The default for `partition_columns_in_data_file` was computed at parse time against
        /// `partition_strategy_type == NONE`. Recompute it now that the effective strategy is known,
        /// unless the user provided an explicit value.
        if (!partition_columns_in_data_file_was_set)
            partition_columns_in_data_file = partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE;
    }

    /// The `hive` strategy builds its read glob from the compression method (see
    /// `HiveStylePartitionStrategy::getPathForRead`), and table reads set `throw_on_zero_files_match = false`,
    /// so reject a misspelled codec in a fresh definition rather than let the table look empty. Only there:
    /// loading existing metadata must not throw, since that would abort server startup.
    if ((is_create_query || !is_replayed_definition) && partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE)
        chooseCompressionMethod(/* path */ "", compression_method);

    partition_strategy = PartitionStrategyFactory::get(
        partition_strategy_type,
        partition_by,
        columns.getOrdinary(),
        context,
        format,
        getRawPath().hasGlobsIgnorePlaceholders(),
        getRawPath().hasPartitionWildcard(),
        partition_columns_in_data_file,
        compression_method,
        /* format_may_be_unresolved */ may_keep_format_unresolved && !columns.empty());

    if (partition_strategy)
    {
        read_path = partition_strategy->getPathForRead(getRawPath().path);
        LOG_DEBUG(getLogger("StorageObjectStorageConfiguration"), "Initialized partition strategy {}", magic_enum::enum_name(partition_strategy_type));
    }
}

const StorageObjectStorageConfiguration::Path & StorageObjectStorageConfiguration::getPathForRead() const
{
    return read_path;
}

String StorageObjectStorageConfiguration::getURIForAccessCheck(const String & write_path) const
{
    /// The URI as the user typed it, which passed the source access check, e.g. `http://host/bucket/data/{_partition_id}.tsv`,
    /// and the path inside the storage that it names, e.g. `data/{_partition_id}.tsv`.
    const String granted_uri(getRawURI());
    String granted_path = getRawPath().path;

    /// When the URI is the path itself, e.g. for a local path, the path is used as is: parsing it as a URI
    /// would decode escapes like `%41`, which are literal characters of the path. A data lake adds a '/' to the path.
    if (granted_uri == granted_path || granted_uri + '/' == granted_path)
        return write_path;

    /// The path is replaced in the parsed URI, not in the typed string, because the typed URI can spell the path
    /// differently from the decoded path that is written to, e.g. `%7B_partition_id%7D` for `{_partition_id}`.
    try
    {
        Poco::URI uri(granted_uri);
        /// The decoded path component of the URI, e.g. `/bucket/data/{_partition_id}.tsv`.
        String granted_uri_path = uri.getPath();
        /// `setSchemaHash` expands `{_schema_hash}` in the getRawPath().path, but not in the getRawURI().
        /// So we need to replace the SCHEMA_HASH_WILDCARD in the granted_uri_path with the schema_hash.
        if (!schema_hash.empty())
            boost::replace_all(granted_uri_path, SCHEMA_HASH_WILDCARD, schema_hash);
        /// A data lake adds a '/' to the path, which the URI can lack.
        if (granted_path.ends_with('/') && !granted_uri_path.ends_with('/'))
            granted_path.pop_back();

        /// The URI path and the storage path end the same way, but each can have its own prefix. The URI path has
        /// the bucket of a path-style S3 URI, e.g. `/bucket/` in `http://host/bucket/data/x.tsv`. The storage path
        /// has the prefix that a server-level `url_scheme_mappers` entry adds when its `to` contains a path:
        ///
        ///     <url_scheme_mappers>
        ///         <minio><to>http://host/root/{bucket}</to></minio>
        ///     </url_scheme_mappers>
        ///
        /// maps `minio://data/x.tsv` to the key `data/x.tsv` in the bucket `root`, while the URI as the user typed it,
        /// which grants are matched against, has only the path `/x.tsv`. The two are aligned on their longest common
        /// suffix, and the result keeps the form the user typed.
        size_t common_suffix_size = 0;
        while (common_suffix_size < granted_uri_path.size() && common_suffix_size < granted_path.size()
               && granted_uri_path[granted_uri_path.size() - 1 - common_suffix_size]
                   == granted_path[granted_path.size() - 1 - common_suffix_size])
            ++common_suffix_size;

        const String uri_path_prefix = granted_uri_path.substr(0, granted_uri_path.size() - common_suffix_size);
        const String storage_path_prefix = granted_path.substr(0, granted_path.size() - common_suffix_size);
        /// The write path comes from the storage path, so it keeps its prefix, unless it was renamed into it.
        if (!write_path.starts_with(storage_path_prefix))
            return {};

        /// `setPath` decodes its argument, but the write path is already decoded, so a `%` in it is a literal character.
        /// URI prefix plus the rest of write_path, encoded, put into the URI path.
        String encoded_write_uri_path;
        Poco::URI::encode(uri_path_prefix + write_path.substr(storage_path_prefix.size()), "", encoded_write_uri_path);
        uri.setPath(encoded_write_uri_path);
        return uri.toString();
    }
    catch (const Poco::Exception &)
    {
        return {};
    }
}

StorageObjectStorageConfiguration::Path StorageObjectStorageConfiguration::getPathForWrite(const std::string & partition_id) const
{
    auto raw_path = getRawPath();

    if (!schema_hash.empty())
        boost::replace_all(raw_path.path, SCHEMA_HASH_WILDCARD, schema_hash);

    if (!partition_strategy)
    {
        return raw_path;
    }

    return Path {partition_strategy->getPathForWrite(raw_path.path, partition_id)};
}

NumberedFileNames StorageObjectStorageConfiguration::getNumberedPathsForWrite(const std::string & partition_id, const std::string & path_for_write) const
{
    if (!partition_strategy)
        return getNumberedFileNames(path_for_write);

    /// The same pattern that `getPathForWrite` substitutes the partition key into.
    auto raw_path = getRawPath();
    if (!schema_hash.empty())
        boost::replace_all(raw_path.path, SCHEMA_HASH_WILDCARD, schema_hash);

    return partition_strategy->getNumberedPathsForWrite(raw_path.path, partition_id, path_for_write);
}

bool StorageObjectStorageConfiguration::Path::hasPartitionWildcard() const
{
    static const String PARTITION_ID_WILDCARD = "{_partition_id}";
    return path.contains(PARTITION_ID_WILDCARD);
}

bool StorageObjectStorageConfiguration::Path::hasSchemaHashWildcard() const
{
    return path.contains(StorageObjectStorageConfiguration::SCHEMA_HASH_WILDCARD);
}

bool StorageObjectStorageConfiguration::Path::hasGlobsIgnorePlaceholders() const
{
    if (!hasPartitionWildcard() && !hasSchemaHashWildcard())
        return hasGlobs();
    String cleaned = PartitionedSink::replaceWildcards(path, "");
    boost::replace_all(cleaned, StorageObjectStorageConfiguration::SCHEMA_HASH_WILDCARD, "");
    return cleaned.find_first_of("*?{") != std::string::npos;
}

bool StorageObjectStorageConfiguration::Path::hasGlobs() const
{
    return path.find_first_of("*?{") != std::string::npos;
}

std::string StorageObjectStorageConfiguration::Path::cutGlobs(bool supports_partial_prefix) const
{
    if (supports_partial_prefix)
    {
        return path.substr(0, path.find_first_of("*?{"));
    }

    auto first_glob_pos = path.find_first_of("*?{");
    auto end_of_path_without_globs = path.substr(0, first_glob_pos).rfind('/');
    if (end_of_path_without_globs == std::string::npos || end_of_path_without_globs == 0)
        return "/";
    return path.substr(0, end_of_path_without_globs);
}

void StorageObjectStorageConfiguration::check(ContextPtr)
{
    checkFormat();
}

void StorageObjectStorageConfiguration::checkFormat() const
{
    /// `auto` is a sentinel meaning the format must be inferred from the data; it is not a real format
    /// name and is resolved (and thus validated) during schema/format inference. Skipping it here lets
    /// `check` run before inference (e.g. to enforce HTTP host/header filters first).
    if (format != "auto")
        FormatFactory::instance().checkFormatName(format);
}

bool StorageObjectStorageConfiguration::isNamespaceWithGlobs() const
{
    return getNamespace().find_first_of("*?{") != std::string::npos;
}

bool StorageObjectStorageConfiguration::isPathInArchiveWithGlobs() const
{
    return getPathInArchive().find_first_of("*?{") != std::string::npos;
}

std::string StorageObjectStorageConfiguration::getMetadataLocationURI() const
{
    return Iceberg::makeIcebergLocationURI(getTypeName(), getNamespace(), getRawPath().path);
}

std::string StorageObjectStorageConfiguration::getPathInArchive() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} is not archive", getRawPath().path);
}

void StorageObjectStorageConfiguration::assertInitialized() const
{
    if (!initialized)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Configuration was not initialized before usage");
    }
}

void StorageObjectStorageConfiguration::addDeleteTransformers(
    ObjectInfoPtr,
    QueryPipelineBuilder &,
    const std::optional<FormatSettings> &,
    FormatParserSharedResourcesPtr,
    ContextPtr) const
{
}

void StorageObjectStorageConfiguration::initializeFromParsedArguments(const StorageParsedArguments & parsed_arguments)
{
    format = parsed_arguments.format;
    compression_method = parsed_arguments.compression_method;
    compression_method_user_provided = parsed_arguments.compression_method_user_provided;
    ignored_compression_argument = parsed_arguments.ignored_compression_argument;
    structure = parsed_arguments.structure;
    partition_strategy_type = parsed_arguments.partition_strategy_type;
    partition_strategy_was_set = parsed_arguments.partition_strategy_was_set;
    partition_columns_in_data_file = parsed_arguments.partition_columns_in_data_file;
    partition_columns_in_data_file_was_set = parsed_arguments.partition_columns_in_data_file_was_set;
    partition_strategy = parsed_arguments.partition_strategy;
    url_overridden_by_base_setting = parsed_arguments.url_overridden_by_base_setting;
}
}
