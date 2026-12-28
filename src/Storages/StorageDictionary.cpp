#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/DefinerDependencies.h>
#include <Access/EnabledRowPolicies.h>
#include <Common/CurrentThread.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/ExternalLoaderDictionaryStorageConfigRepository.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromDictionaryStep.h>
#include <Dictionaries/getDictionaryConfigurationFromAST.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTCreateQuery.h>
#if CLICKHOUSE_CLOUD
#include <Dictionaries/SystemDictionaryUUIDs.h>
#endif
#include <Storages/AlterCommands.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Core/ServerSettings.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool dictionary_validate_primary_key_type;
    extern const SettingsBool throw_on_unknown_storage_setting;
}

namespace ServerSetting
{
    extern const ServerSettingsBool dictionaries_lazy_load;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int THERE_IS_NO_COLUMN;
    extern const int CANNOT_DETACH_DICTIONARY_AS_TABLE;
    extern const int DICTIONARY_ALREADY_EXISTS;
    extern const int INCORRECT_QUERY;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_SETTING;
}

namespace
{
    /// Makes the check that a loader name is free and the registration of the dictionary under it one step.
    std::mutex dictionary_names_mutex;

    void checkDictionarySettingNames(const StorageFactory::Arguments & args)
    {
        const auto * dict_settings = args.query.dictionary ? args.query.dictionary->dict_settings : nullptr;
        if (!dict_settings)
            return;

        const auto local_context = args.getLocalContext();
        if (isReplayedTableDefinition(args.mode, args.query, local_context))
            return;

        /// Loading the dictionary ignores an unknown name, so nothing after this reports it.
        const auto & access_control = local_context->getAccessControl();
        const bool throw_on_unknown = local_context->getSettingsRef()[Setting::throw_on_unknown_storage_setting];
        for (const auto & change : dict_settings->changes)
        {
            if (change.name == "profile" || access_control.isSettingNameAllowed(change.name))
                continue;

            if (throw_on_unknown)
                throw Exception(
                    ErrorCodes::UNKNOWN_SETTING,
                    "Unknown setting '{}' for dictionary {}. Set `throw_on_unknown_storage_setting = 0` to ignore it",
                    change.name, args.table_id.getNameForLogs());

            LOG_WARNING(
                getLogger("StorageDictionary"),
                "Ignoring unknown setting '{}' for dictionary {}, because `throw_on_unknown_storage_setting` is disabled",
                change.name, args.table_id.getNameForLogs());
        }
    }

    void checkNamesAndTypesCompatibleWithDictionary(const String & dictionary_name, const ColumnsDescription & columns, const DictionaryStructure & dictionary_structure)
    {
        auto dictionary_names_and_types = StorageDictionary::getNamesAndTypes(dictionary_structure, false);
        std::set<NameAndTypePair> names_and_types_set(dictionary_names_and_types.begin(), dictionary_names_and_types.end());

        for (const auto & column : columns.getOrdinary())
        {
            if (!names_and_types_set.contains(column))
            {
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Not found column {} {} in dictionary {}. There are only columns {}",
                                column.name, column.type->getName(), backQuote(dictionary_name),
                                dictionary_names_and_types.toNamesAndTypesDescription());
            }
        }
    }
}


NamesAndTypesList StorageDictionary::getNamesAndTypes(const DictionaryStructure & dictionary_structure, bool validate_id_type)
{
    NamesAndTypesList dictionary_names_and_types;

    if (dictionary_structure.id)
    {
        if (validate_id_type)
        {
            /// A simple key is always materialized as `UInt64`, so a `LowCardinality` wrapper around it is equivalent.
            const auto & id_type = removeLowCardinality(dictionary_structure.id->type);

            if (id_type->getTypeId() != TypeIndex::UInt64)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect type of ID column: must be UInt64, but it is {}", id_type->getFamilyName());
        }

        dictionary_names_and_types.emplace_back(dictionary_structure.id->name, make_intrusive<DataTypeUInt64>());
    }
    /// In old-style (XML) configuration we don't have this attributes in the
    /// main attribute list, so we have to add them to columns list explicitly.
    /// In the new configuration (DDL) we have them both in range_* nodes and
    /// main attribute list, but for compatibility we add them before main
    /// attributes list.
    if (dictionary_structure.range_min)
        dictionary_names_and_types.emplace_back(dictionary_structure.range_min->name, dictionary_structure.range_min->type);

    if (dictionary_structure.range_max)
        dictionary_names_and_types.emplace_back(dictionary_structure.range_max->name, dictionary_structure.range_max->type);

    if (dictionary_structure.key)
    {
        for (const auto & attribute : *dictionary_structure.key)
            dictionary_names_and_types.emplace_back(attribute.name, attribute.type);
    }

    for (const auto & attribute : dictionary_structure.attributes)
    {
        /// Some attributes can be already added (range_min and range_max)
        if (!dictionary_names_and_types.contains(attribute.name))
            dictionary_names_and_types.emplace_back(attribute.name, attribute.type);
    }

    return dictionary_names_and_types;
}

StorageDictionary::StorageDictionary(
    const StorageID & table_id_,
    const String & dictionary_name_,
    const ColumnsDescription & columns_,
    const String & comment,
    Location location_,
    ContextPtr context_)
    : StorageWithCommonVirtualColumns(table_id_), WithContext(context_->getGlobalContext()), dictionary_name(dictionary_name_), location(location_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageDictionary::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


StorageDictionary::StorageDictionary(
    const StorageID & table_id_,
    const String & dictionary_name_,
    const DictionaryStructure & dictionary_structure_,
    const String & comment,
    Location location_,
    ContextPtr context_)
    : StorageDictionary(
          table_id_,
          dictionary_name_,
          ColumnsDescription{getNamesAndTypes(dictionary_structure_, context_->getSettingsRef()[Setting::dictionary_validate_primary_key_type])},
          comment,
          location_,
          context_)
{
}

StorageDictionary::StorageDictionary(
    const StorageID & table_id,
    LoadablesConfigurationPtr dictionary_configuration,
    ContextPtr context_,
    const ASTPtr & sql_security_)
    : StorageDictionary(
        table_id,
        table_id.getFullNameNotQuoted(),
        context_->getExternalDictionariesLoader().getDictionaryStructure(*dictionary_configuration), /// NOLINT(readability-static-accessed-through-instance)
        dictionary_configuration->getString("dictionary.comment", ""),
        Location::SameDatabaseAndNameAsDictionary,
        context_)
{
#if CLICKHOUSE_CLOUD
    if (table_id.database_name == "system")
        SystemDictionaryUUIDs::instance().add(table_id.uuid);
#endif
    configuration = dictionary_configuration;

    std::optional<String> definer;
    if (sql_security_)
    {
        /// The source of the dictionary takes the SQL security from the configuration. The metadata of the table
        /// keeps it for `ALTER`, which rewrites the stored definition, and for the `definer` column of `system.tables`.
        const auto metadata_snapshot = getInMemoryMetadataPtr(context_, false);
        StorageInMemoryMetadata storage_metadata = *metadata_snapshot;
        storage_metadata.setSQLSecurity(sql_security_->as<ASTSQLSecurity &>());

        if (storage_metadata.sql_security_type == SQLSecurityType::DEFINER)
        {
            if (!storage_metadata.definer)
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Dictionary {} has SQL SECURITY DEFINER without a definer. DEFINER = CURRENT_USER cannot be resolved "
                    "without a current user; if the definer is a user named `CURRENT_USER`, quote it in the stored definition",
                    table_id.getNameForLogs());
            definer = storage_metadata.definer;
        }

        setInMemoryMetadata(storage_metadata);
    }

    auto repository = std::make_unique<ExternalLoaderDictionaryStorageConfigRepository>(*this);
    remove_repository_callback = context_->getExternalDictionariesLoader().addConfigRepository(std::move(repository));

    /// The definer cannot be dropped while the dictionary reads its source as that user.
    /// As for a view, the definer of an object without a UUID is not tracked: such a dictionary fails to load
    /// with `UNKNOWN_USER` after its definer is dropped.
    /// The last step: `drop` is not called for a dictionary whose constructor failed.
    if (definer)
        DefinerDependencies::instance().addDependency(*definer, table_id);
}

StorageDictionary::~StorageDictionary()
{
#if CLICKHOUSE_CLOUD
    if (getStorageID().database_name == "system")
        SystemDictionaryUUIDs::instance().remove(getStorageID().uuid);
#endif
    removeDictionaryConfigurationFromRepository();
}

void StorageDictionary::drop()
{
    const auto metadata_handle = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    metadata_handle->removeDefinerDependency(getStorageID());
}

void StorageDictionary::checkTableCanBeDropped([[ maybe_unused ]] ContextPtr query_context) const
{
    if (location == Location::SameDatabaseAndNameAsDictionary)
        throw Exception(ErrorCodes::CANNOT_DETACH_DICTIONARY_AS_TABLE,
            "Cannot drop/detach dictionary {} as table, use DROP DICTIONARY or DETACH DICTIONARY query instead",
            dictionary_name);
    if (location == Location::DictionaryDatabase)
        throw Exception(ErrorCodes::CANNOT_DETACH_DICTIONARY_AS_TABLE,
            "Cannot drop/detach table '{}' from a database with DICTIONARY engine, use DROP DICTIONARY or DETACH DICTIONARY query instead",
            dictionary_name);
}

void StorageDictionary::checkTableCanBeDetached() const
{
    /// Actually query context (from DETACH query) should be passed here.
    /// But we don't use it for this type of storage
    checkTableCanBeDropped(getContext());
}

void StorageDictionary::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t max_block_size,
    const size_t num_streams)
{
    auto dictionary = getDictionary(local_context);
    auto header = std::make_shared<const Block>(dictionary->getReadHeader(storage_snapshot->getSampleBlockForColumns(column_names)));

    query_plan.addStep(std::make_unique<ReadFromDictionaryStep>(
        std::move(header), shared_from_this(), std::move(dictionary), column_names, max_block_size, num_streams, query_info.storage_limits, local_context));
}

void StorageDictionary::checkDictionaryAccess(const StorageID & dictionary_id, const ContextPtr & local_context)
{
    /**
     * For backward compatibility reasons we require either SELECT or dictGet permission to read directly from the dictionary.
     * If none of these conditions are met - we ask to grant a dictGet.
     */
    auto dictionary_database = IDictionary::getDatabaseOrNoDatabaseTag(dictionary_id);
    const auto & access = local_context->getAccess();
    if (!access->isGranted(AccessType::dictGet, dictionary_database, dictionary_id.getTableName())
        && !access->isGranted(AccessType::SELECT, dictionary_database, dictionary_id.getTableName()))
        local_context->checkAccess(AccessType::dictGet, dictionary_database, dictionary_id.getTableName());
}

std::shared_ptr<const IDictionary> StorageDictionary::getDictionary(const ContextPtr & query_context) const
{
    auto registered_dictionary_name = location == Location::SameDatabaseAndNameAsDictionary ? getStorageID().getInternalDictionaryName() : dictionary_name;
    const auto & external_loader = getContext()->getExternalDictionariesLoader();

    /// Check access before loading the dictionary, because loading contacts the dictionary source,
    /// and load the dictionary that passed the check.
    auto dictionary = external_loader.resolveDictionary(registered_dictionary_name, query_context);
    checkDictionaryAccess(dictionary.id, query_context);

    /// The planner applies the row policies of the dictionary only to its own table, so other reads cannot apply them.
    if (location != Location::SameDatabaseAndNameAsDictionary)
    {
        auto row_policy_filter = query_context->getRowPolicyFilter(
            IDictionary::getDatabaseOrNoDatabaseTag(dictionary.id), dictionary.id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot read dictionary {} through the `dictionary` table function or a `Dictionary` table "
                "because a row policy is applied on it",
                dictionary.id.getNameForLogs());
    }

    return external_loader.getDictionary(dictionary, query_context);
}

void StorageDictionary::shutdown(bool)
{
    removeDictionaryConfigurationFromRepository();
}

void StorageDictionary::startup()
{
    auto global_context = getContext();

    bool lazy_load = global_context->getServerSettings()[ServerSetting::dictionaries_lazy_load];
    if (!lazy_load)
    {
        const auto & external_dictionaries_loader = global_context->getExternalDictionariesLoader();

        /// reloadConfig() is called here to force loading the dictionary.
        external_dictionaries_loader.reloadConfig(getStorageID().getInternalDictionaryName());
    }
}

void StorageDictionary::removeDictionaryConfigurationFromRepository()
{
    remove_repository_callback.reset();
}

LoadablesConfigurationPtr StorageDictionary::getConfiguration() const
{
    std::lock_guard lock(dictionary_config_mutex);
    return configuration;
}

void StorageDictionary::renameInMemory(const StorageID & new_table_id)
{
    auto old_table_id = getStorageID();
    std::unique_lock<std::mutex> dictionary_names_lock;

    /// In an `Ordinary` database the dictionary is registered in the loader by its full name, which can be taken
    /// by a dictionary of another database (`c` in `r.b` and `b.c` in `r`) or by a dictionary from *.xml config files.
    /// The lock is taken even if the name stays the same, because the name is free while the repository is re-added below.
    if (location == Location::SameDatabaseAndNameAsDictionary && new_table_id.uuid == UUIDHelpers::Nil)
    {
        dictionary_names_lock = std::unique_lock(dictionary_names_mutex);
        const auto & external_dictionaries_loader = getContext()->getExternalDictionariesLoader();
        if (new_table_id.getInternalDictionaryName() != old_table_id.getInternalDictionaryName()
            && external_dictionaries_loader.getCurrentStatus(new_table_id.getFullNameNotQuoted()) != ExternalLoader::Status::NOT_EXIST)
            throw Exception(ErrorCodes::DICTIONARY_ALREADY_EXISTS,
                    "Dictionary {} already exists.", new_table_id.getFullNameNotQuoted());
    }

    /// The definer is tracked by the UUID of the dictionary, so a dictionary that gets a UUID (it moves from
    /// an `Ordinary` to an `Atomic` database) starts to be tracked. Before anything is changed, because it can throw.
    /// In the other direction the dependency stays registered with the old UUID, which no longer refers to a table:
    /// `DROP USER` ignores it, and it keeps the persistent copy of an ephemeral definer from being removed while
    /// the dictionary, now without a UUID, still reads its source as that user.
    if (old_table_id.uuid == UUIDHelpers::Nil && new_table_id.uuid != UUIDHelpers::Nil)
    {
        const auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
        if (metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER && metadata_snapshot->definer)
            DefinerDependencies::instance().addDependency(*metadata_snapshot->definer, new_table_id);
    }

    IStorage::renameInMemory(new_table_id);

    chassert((location == Location::SameDatabaseAndNameAsDictionary) == (getConfiguration().get() != nullptr));
    if (location != Location::SameDatabaseAndNameAsDictionary)
        return;

    /// It's DDL dictionary, need to update configuration and reload

    bool move_to_atomic = old_table_id.uuid == UUIDHelpers::Nil && new_table_id.uuid != UUIDHelpers::Nil;
    bool move_to_ordinary = old_table_id.uuid != UUIDHelpers::Nil && new_table_id.uuid == UUIDHelpers::Nil;
    chassert(old_table_id.uuid == new_table_id.uuid || move_to_atomic || move_to_ordinary);

    /// It's better not to update an associated `IDictionary` directly here because it can be not loaded yet or
    /// it can be in the process of loading or reloading right now.
    /// The correct way is to update the dictionary's configuration first and then ask ExternalDictionariesLoader to reload our dictionary.

    {
        std::lock_guard lock(dictionary_config_mutex);
        auto new_configuration = ConfigHelper::clone(*configuration);

        new_configuration->setString("dictionary.database", new_table_id.database_name);
        new_configuration->setString("dictionary.name", new_table_id.table_name);

        if (move_to_atomic)
            new_configuration->setString("dictionary.uuid", toString(new_table_id.uuid));
        else if (move_to_ordinary)
            new_configuration->remove("dictionary.uuid");

        configuration = new_configuration;
    }

    const auto & external_dictionaries_loader = getContext()->getExternalDictionariesLoader();

    /// Dictionary is moving between databases of different engines or is renaming inside Ordinary database
    bool recreate_dictionary = old_table_id.uuid == UUIDHelpers::Nil || new_table_id.uuid == UUIDHelpers::Nil;

    if (recreate_dictionary)
    {
        /// For an ordinary database the config repositories of dictionaries are identified by the full name (database name + dictionary name),
        /// so we cannot change the dictionary name or the database name on the fly (without extra reloading) and have to recreate the config repository.
        removeDictionaryConfigurationFromRepository();
        auto repository = std::make_unique<ExternalLoaderDictionaryStorageConfigRepository>(*this);
        remove_repository_callback = external_dictionaries_loader.addConfigRepository(std::move(repository));
        /// Dictionary will be now reloaded lazily.
    }
    else
    {
        /// For an atomic database dictionaries are identified inside the ExternalLoader by UUID,
        /// so we can change the dictionary name or the database name on the fly (without extra reloading) because UUID doesn't change.
        external_dictionaries_loader.reloadConfig(old_table_id.getInternalDictionaryName());
    }

    dictionary_name = new_table_id.getFullNameNotQuoted();
}

void StorageDictionary::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /* context */) const
{
    for (const auto & command : commands)
    {
        if (location == Location::DictionaryDatabase || command.type != AlterCommand::COMMENT_TABLE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());
    }
}

void StorageDictionary::alter(const AlterCommands & params, ContextPtr alter_context, AlterLockHolder & lock_holder, DDLGuardPtr & ddl_guard)
{
    IStorage::alter(params, alter_context, lock_holder, ddl_guard);

    if (location == Location::Custom)
        return;

    auto metadata_snapshot = getInMemoryMetadataPtr(alter_context, false);
    auto new_comment = metadata_snapshot->comment;

    /// It's better not to update an associated `IDictionary` directly here because it can be not loaded yet or
    /// it can be in the process of loading or reloading right now.
    /// The correct way is to update the dictionary's configuration first and then ask ExternalDictionariesLoader to reload our dictionary.

    {
        std::lock_guard lock(dictionary_config_mutex);
        auto new_configuration = ConfigHelper::clone(*configuration);
        new_configuration->setString("dictionary.comment", new_comment);
        configuration = new_configuration;
    }

    const auto & external_dictionaries_loader = getContext()->getExternalDictionariesLoader();
    external_dictionaries_loader.reloadConfig(getStorageID().getInternalDictionaryName());
}

void registerStorageDictionary(StorageFactory & factory);
void registerStorageDictionary(StorageFactory & factory)
{
    factory.registerStorage("Dictionary", [](const StorageFactory::Arguments & args)
    {
        auto query = args.query;

        auto local_context = args.getLocalContext();

        if (query.is_dictionary)
        {
            checkDictionarySettingNames(args);

            auto dictionary_id = args.table_id;
            auto & external_dictionaries_loader = local_context->getExternalDictionariesLoader();
            std::unique_lock dictionary_names_lock(dictionary_names_mutex);

            /// A dictionary with the same full name could be defined in *.xml config files.
            if (external_dictionaries_loader.getCurrentStatus(dictionary_id.getFullNameNotQuoted()) != ExternalLoader::Status::NOT_EXIST)
                throw Exception(ErrorCodes::DICTIONARY_ALREADY_EXISTS,
                        "Dictionary {} already exists.", dictionary_id.getFullNameNotQuoted());

            /// Create dictionary storage that owns underlying dictionary
            auto abstract_dictionary_configuration = getDictionaryConfigurationFromAST(args.query, local_context, dictionary_id.database_name);

            /// The overrides of stored keys of a named collection need the same privilege as in table engines.
            /// The dictionary is loaded later with the global context, so the user's privileges are checked here.
            Poco::Util::AbstractConfiguration::Keys source_keys;
            abstract_dictionary_configuration->keys("dictionary.source", source_keys);
            if (source_keys.empty() || source_keys.size() > 2)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Expected one or two child elements in the source of dictionary {}",
                    dictionary_id.getNameForLogs());
            /// The source type is chosen as in `DictionarySourceFactory::create`.
            const auto & source_type = source_keys.front() == "settings" ? source_keys.back() : source_keys.front();
            checkNamedCollectionOverridesInDictionarySource(
                *abstract_dictionary_configuration,
                "dictionary.source." + source_type,
                local_context,
                DictionarySourceFactory::instance().getSecretArgumentsSpec(source_type));
            auto result_storage = std::make_shared<StorageDictionary>(
                dictionary_id, abstract_dictionary_configuration, local_context, args.query.sql_security);
            dictionary_names_lock.unlock();

            bool lazy_load = external_dictionaries_loader.getObjectLazyLoadOverride(*abstract_dictionary_configuration, "dictionary")
                .value_or(local_context->getServerSettings()[ServerSetting::dictionaries_lazy_load].value);
            /// Not on `RESTORE`: the source data is restored after the dictionary.
            if (isFreshDefinition(args.mode) && args.mode != LoadingStrictnessLevel::RESTORE && !lazy_load)
            {
                /// load() is called here to force loading the dictionary, wait until the loading is finished,
                /// and throw an exception if the loading is failed.
                try
                {
                    external_dictionaries_loader.load(dictionary_id.getInternalDictionaryName());
                }
                catch (...)
                {
                    /// The dictionary is not created, so nothing else would release its definer.
                    result_storage->drop();
                    throw;
                }
            }

            return result_storage;
        }

        /// Create dictionary storage that is view of underlying dictionary

        if (args.engine_args.size() != 1)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Storage Dictionary requires single parameter: name of dictionary");

        args.engine_args[0] = evaluateConstantExpressionOrIdentifierAsLiteral(args.engine_args[0], local_context);
        String dictionary_name = checkAndGetLiteralArgument<String>(args.engine_args[0], "dictionary_name");

        /// Not on `RESTORE`: loading the dictionary to compare its structure would read a source that is not restored yet.
        if (isFreshDefinition(args.mode) && args.mode != LoadingStrictnessLevel::RESTORE)
        {
            /// The user creating the table must be allowed to read the dictionary. Check it before loading the dictionary,
            /// because loading contacts the dictionary source. The name is resolved with the query context,
            /// like when the table is read.
            const auto & external_loader = local_context->getExternalDictionariesLoader();
            auto resolved_dictionary = external_loader.resolveDictionary(dictionary_name, local_context);
            StorageDictionary::checkDictionaryAccess(resolved_dictionary.id, local_context);
            const auto & dictionary = external_loader.getDictionary(resolved_dictionary, local_context);
            const DictionaryStructure & dictionary_structure = dictionary->getStructure();
            checkNamesAndTypesCompatibleWithDictionary(dictionary_name, args.columns, dictionary_structure);
        }

        return std::make_shared<StorageDictionary>(
            args.table_id, dictionary_name, args.columns, args.comment, StorageDictionary::Location::Custom, local_context);
    },
    SecretArgumentsSpec{},
    {.stores_no_table_data = true},
    Documentation{
        .description = R"DOCS_MD(
The `Dictionary` engine displays the [dictionary](/reference/statements/create/dictionary) data as a ClickHouse table.

## Example {#example}

As an example, consider a dictionary of `products` with the following configuration:

```xml
<dictionaries>
    <dictionary>
        <name>products</name>
        <source>
            <odbc>
                <table>products</table>
                <connection_string>DSN=some-db-server</connection_string>
            </odbc>
        </source>
        <lifetime>
            <min>300</min>
            <max>360</max>
        </lifetime>
        <layout>
            <flat/>
        </layout>
        <structure>
            <id>
                <name>product_id</name>
            </id>
            <attribute>
                <name>title</name>
                <type>String</type>
                <null_value></null_value>
            </attribute>
        </structure>
    </dictionary>
</dictionaries>
```

Query the dictionary data:

```sql
SELECT
    name,
    type,
    key,
    attribute.names,
    attribute.types,
    bytes_allocated,
    element_count,
    source
FROM system.dictionaries
WHERE name = 'products'
```

```text
┌─name─────┬─type─┬─key────┬─attribute.names─┬─attribute.types─┬─bytes_allocated─┬─element_count─┬─source──────────┐
│ products │ Flat │ UInt64 │ ['title']       │ ['String']      │        23065376 │        175032 │ ODBC: .products │
└──────────┴──────┴────────┴─────────────────┴─────────────────┴─────────────────┴───────────────┴─────────────────┘
```

You can use the [dictGet\*](/reference/functions/regular-functions/ext-dict-functions) functions to get the dictionary data in this format.

This view isn't helpful when you need to get raw data, or when performing a `JOIN` operation. For these cases, you can use the `Dictionary` engine, which displays the dictionary data in a table.

Syntax:

```sql
CREATE TABLE %table_name% (%fields%) engine = Dictionary(%dictionary_name%)`
```

Usage example:

```sql
CREATE TABLE products (product_id UInt64, title String) ENGINE = Dictionary(products);
```

Ok

Take a look at what's in the table.

```sql
SELECT * FROM products LIMIT 1;
```

```text
┌────product_id─┬─title───────────┐
│        152689 │ Some item       │
└───────────────┴─────────────────┘
```

**See Also**

- [Dictionary function](/reference/functions/table-functions/dictionary)
)DOCS_MD",
        .syntax = "ENGINE = Dictionary(dictionary_name)"});
}

}
