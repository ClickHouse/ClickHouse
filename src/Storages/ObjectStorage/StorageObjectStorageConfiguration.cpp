#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>

#include <Storages/NamedCollectionsHelpers.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Storages/ObjectStorage/StorageObjectStorageSink.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/StorageURL.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>

#include <boost/algorithm/string/replace.hpp>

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
}

namespace Setting
{
    extern const SettingsFileLikeEngineDefaultPartitionStrategy file_like_engine_default_partition_strategy;
}

void StorageObjectStorageConfiguration::update( ///NOLINT
    ObjectStoragePtr object_storage_ptr,
    ContextPtr context)
{
    IObjectStorage::ApplyNewSettingsOptions options{.allow_client_change = !isStaticConfiguration()};
    object_storage_ptr->applyNewSettings(context->getConfigRef(), getTypeName() + ".", context, options);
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
    const StorageID * table_id)
{
    std::string disk_name;
    if (configuration_to_initialize.isDataLakeConfiguration())
    {
        const auto & storage_settings = configuration_to_initialize.getDataLakeSettings();
        disk_name = storage_settings[DataLakeStorageSetting::disk].changed
            ? storage_settings[DataLakeStorageSetting::disk].value
            : "";
    }
    if (!disk_name.empty())
        configuration_to_initialize.fromDisk(disk_name, engine_args, local_context, with_table_structure);
    else if (auto named_collection = tryGetNamedCollectionWithOverrides(
                 engine_args, local_context, configuration_to_initialize.getNamedCollectionDestinationKeys(), true, nullptr, table_id))
    {
        configuration_to_initialize.fromNamedCollection(*named_collection, local_context);
        configuration_to_initialize.initialized_from_named_collection = true;

        /// A base-URL setting (e.g. `s3_base`) rewrote a relative URL coming from the named
        /// collection. Materialize the resolved URL back into the engine args as a `url='...'`
        /// override, so that the persisted DDL (`SHOW CREATE TABLE`, DETACH/ATTACH, server
        /// restart) does not depend on the value of the setting at attach time.
        /// `skip_userinfo=true` keeps credentials that may originate from the base setting
        /// out of the persisted arguments.
        if (!configuration_to_initialize.url_overridden_by_base_setting.empty())
            StorageURL::overrideURLInEngineArgs(
                engine_args, configuration_to_initialize.url_overridden_by_base_setting, local_context, /*skip_userinfo=*/ true);
    }
    else
        configuration_to_initialize.fromAST(engine_args, local_context, with_table_structure);

    if (configuration_to_initialize.isNamespaceWithGlobs())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Expression can not have wildcards inside {} name", configuration_to_initialize.getNamespaceType());

    if (configuration_to_initialize.isDataLakeConfiguration())
    {
        if (configuration_to_initialize.partition_strategy_type != PartitionStrategyFactory::StrategyType::NONE)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `partition_strategy` argument is incompatible with data lakes");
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
    /// would be read and written literally. Reject the definition, but only on `CREATE`: loading
    /// from existing metadata must not throw, since that would abort server startup.
    if (is_create_query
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

    partition_strategy = PartitionStrategyFactory::get(
        partition_strategy_type,
        partition_by,
        columns.getOrdinary(),
        context,
        format,
        getRawPath().hasGlobsIgnorePlaceholders(),
        getRawPath().hasPartitionWildcard(),
        partition_columns_in_data_file);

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
    structure = parsed_arguments.structure;
    partition_strategy_type = parsed_arguments.partition_strategy_type;
    partition_strategy_was_set = parsed_arguments.partition_strategy_was_set;
    partition_columns_in_data_file = parsed_arguments.partition_columns_in_data_file;
    partition_columns_in_data_file_was_set = parsed_arguments.partition_columns_in_data_file_was_set;
    partition_strategy = parsed_arguments.partition_strategy;
    url_overridden_by_base_setting = parsed_arguments.url_overridden_by_base_setting;
}
}
