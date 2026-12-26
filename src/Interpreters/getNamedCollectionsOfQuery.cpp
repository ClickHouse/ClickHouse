#include <Interpreters/getNamedCollectionsOfQuery.h>

#include <Access/Common/AccessRightsElement.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupUtils.h>
#include <Common/checkStackSize.h>
#include <Databases/DatabaseFactory.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Disks/getDiskConfigurationFromAST.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/isDiskFunction.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Poco/String.h>

#include <algorithm>


namespace DB
{

namespace
{

/// An empty name uses no collection.
void insertName(const String & name, NameSet & names)
{
    if (!name.empty())
        names.insert(name);
}

/// The AST kept in the value of a setting: `disk = disk(...)`.
ASTPtr getSettingValueAST(const Field & value)
{
    CustomType custom;
    if (value.tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST"))
        return dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast;
    return nullptr;
}

/// `cache_name` of a `disk(...)`, see `getCacheNameOfDisk`.
/// A `cache_name` that an `include` of the definition adds is not named by the query, so it is not collected here.
/// The disk checks the access to it when it is created, on the resolved configuration (`getOrCreateCustomDisk`):
/// the hosts of a replay have no right to such a collection and refuse the query.
void collectDiskFunction(const ASTFunction & disk_function, NamedCollectionsOfQuery & result)
{
    for (const auto & argument : disk_function.arguments->children)
    {
        const auto * equals = argument->as<ASTFunction>();
        if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
            continue;
        const auto * key = equals->arguments->children[0]->as<ASTIdentifier>();
        if (!key || key->name() != "cache_name")
            continue;
        if (auto value = tryGetDiskFunctionArgumentValue(equals->arguments->children[1]))
            insertName(*value, result.used);
    }
}

/// The collection that `arguments[position]` names, see `tryGetNamedCollectionWithOverrides`. The arguments after it
/// may replace stored keys of the collection.
void collectArguments(const ASTs & arguments, size_t position, NamedCollectionsOfQuery & result)
{
    if (position >= arguments.size())
        return;
    const auto name = getNamedCollectionName(ASTs(arguments.begin() + position, arguments.end()));
    if (!name || name->empty())
        return;
    result.used.insert(*name);
    if (arguments.size() > position + 1)
        result.overridden.insert(*name);
}

void collectQuery(const ASTPtr & ast, NamedCollectionsOfQuery & result, bool table_function_argument = false);

/// A call of a table function. Its arguments may be table functions too (`remote(..., fuzzJSON(collection))`).
void collectTableFunction(const ASTFunction & function, NamedCollectionsOfQuery & result)
{
    if (!function.arguments)
        return;
    const auto properties = TableFunctionFactory::instance().tryGetProperties(function.name);
    if (properties && properties->named_collection_argument)
        collectArguments(function.arguments->children, *properties->named_collection_argument, result);
    for (const auto & argument : function.arguments->children)
        collectQuery(argument, result, /*table_function_argument=*/ true);
}

void collectBackupDestination(const ASTFunction * destination, NamedCollectionsOfQuery & result)
{
    if (destination)
        result.merge(getNamedCollectionsOfBackupDestination(BackupInfo::fromAST(*destination)));
}

void collectStorage(const ASTStorage & storage, bool is_database, bool external_engine_replaced_to_null, NamedCollectionsOfQuery & result)
{
    const auto & storages = StorageFactory::instance().getAllStorages();
    const auto * engine = storage.engine;
    const auto storage_it = (engine && !is_database) ? storages.find(engine->name) : storages.end();

    /// `replaceExternalEngineWithNullIfNeeded` replaces the whole storage, its settings included.
    if (external_engine_replaced_to_null && engine && storage_it != storages.end() && StorageFactory::instance().getSourceAccessObject(engine->name))
        return;

    if (engine && engine->arguments)
    {
        bool named_collection_argument = false;
        if (is_database)
        {
            const auto * features = DatabaseFactory::instance().tryGetDatabaseEngineFeatures(engine->name);
            named_collection_argument = features && features->named_collection_argument;
        }
        else if (storage_it != storages.end())
        {
            named_collection_argument = storage_it->second.features.named_collection_argument;
        }
        const auto & arguments = engine->arguments->children;
        if (named_collection_argument)
        {
            collectArguments(arguments, 0, result);
            /// Several engines take their settings from the collection, which their `SETTINGS` may replace (`Kafka`, `MySQL`).
            if (storage.settings && !storage.settings->changes.empty())
            {
                if (auto name = getNamedCollectionName(arguments); name && !name->empty())
                    result.overridden.insert(*name);
            }
        }
        /// `DataLakeCatalog(url, collection)` sends the credentials to an endpoint chosen by the database,
        /// so it always requires `SHOW NAMED COLLECTIONS SECRETS`, even without explicit overrides.
        if (is_database && engine->name == "DataLakeCatalog" && arguments.size() == 2)
        {
            if (const auto * collection = arguments[1]->as<ASTIdentifier>())
            {
                insertName(collection->name(), result.used);
                insertName(collection->name(), result.overridden);
            }
        }
        /// The table functions in the arguments: `Remote('host', fuzzJSON(collection))`.
        for (const auto & argument : arguments)
            collectQuery(argument, result, /*table_function_argument=*/ true);
        /// `Backup(database_name, locator)` reads its backup, see `DatabaseBackup::parseAndAuthorizeLocator`.
        if (is_database && engine->name == "Backup" && arguments.size() == 2)
            collectBackupDestination(arguments[1]->as<ASTFunction>(), result);
    }

    /// `ORDER BY`, `PARTITION BY`, `TTL` and the other expressions of the storage.
    for (const auto & child : storage.children)
    {
        if (child.get() != storage.engine && child.get() != storage.settings)
            collectQuery(child, result);
    }

    if (!storage.settings)
        return;
    for (const auto & change : storage.settings->changes)
    {
        if (auto value = getSettingValueAST(change.value))
            collectQuery(value, result);
        /// The credentials of the cluster of a `Replicated` database.
        if (is_database && engine && engine->name == "Replicated" && change.name == "collection_name"
            && change.value.getType() == Field::Types::String)
            insertName(change.value.safeGet<String>(), result.used);
    }
}

bool addsSQLOutsideDictionarySource(const ASTCreateQuery & create)
{
    const auto & specs = DictionarySourceFactory::instance().getSecretArgumentsSpecs();
    const auto spec = specs.find(Poco::toLower(create.dictionary->source->name));
    if (spec == specs.end() || spec->second.data_keys.empty())
        return false;

    if (create.dictionary_attributes_list)
    {
        for (const auto & child : create.dictionary_attributes_list->children)
        {
            const auto * attribute = child->as<ASTDictionaryAttributeDeclaration>();
            if (attribute && attribute->expression)
                return true;
        }
    }

    /// Only the loader reads `dictionary_lazy_load`.
    return spec->second.applies_dictionary_settings && create.dictionary->dict_settings
        && std::ranges::any_of(
            create.dictionary->dict_settings->changes, [](const SettingChange & change) { return change.name != "dictionary_lazy_load"; });
}

/// The source of a dictionary: `NAME` names the collection, the other keys may replace its stored keys.
void collectDictionarySource(const ASTCreateQuery & create, NamedCollectionsOfQuery & result)
{
    const auto name = InterpreterCreateQuery::getNamedCollectionOfDictionarySource(create);
    if (!name || name->empty())
        return;
    result.used.insert(*name);
    if (create.dictionary->source->elements->children.size() > 1 || addsSQLOutsideDictionarySource(create))
        result.overridden.insert(*name);
}

void collectDefinition(const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced, NamedCollectionsOfQuery & result)
{
    /// Defaults, constraints, indices and projections.
    if (create.columns_list)
        collectQuery(create.columns_list->ptr(), result);
    if (create.storage)
        collectStorage(*create.storage, /*is_database=*/ !create.table, replaced.external_engines, result);
    if (create.targets)
    {
        for (const ASTStorage * inner_engine : create.targets->getInnerEngines())
            collectStorage(*inner_engine, /*is_database=*/ false, replaced.external_engines, result);
    }
    if (!replaced.external_dictionary_source)
        collectDictionarySource(create, result);
    /// The table functions of `AS table_function(...)` and of the `SELECT`.
    if (create.as_table_function && !replaced.external_table_function)
        collectQuery(create.as_table_function->ptr(), result);
    if (create.select)
        collectQuery(create.select->ptr(), result);
}

/// Walks the whole query: disk functions and table functions can be anywhere in it, settings values included. A table
/// function is a call the parser marks as one, or a direct argument of a table function or an engine whose name is a
/// table function. Only the text decides, never the state of a server (its user-defined functions): the initiator and the
/// hosts must derive the same rights.
void collectQuery(const ASTPtr & ast, NamedCollectionsOfQuery & result, bool table_function_argument)
{
    checkStackSize();

    if (const auto * create = ast->as<ASTCreateQuery>())
    {
        collectDefinition(*create, {}, result);
        return;
    }

    if (const auto * backup = ast->as<ASTBackupQuery>())
    {
        collectBackupDestination(backup->backup_name, result);
        collectBackupDestination(backup->base_backup_name, result);
        /// The initiator removes `system.named_collections` from a wildcard selection of a user who may not read the
        /// values of the collections, and requires the rights for an explicit selection (see `BackupsWorker`).
        if (backup->kind == ASTBackupQuery::Kind::BACKUP
            && BackupSettings::fromBackupQuery(*backup).backup_named_collections != false
            && (BackupUtils::explicitSelectionExportsSystemNamedCollections(backup->elements)
                || BackupUtils::wildcardSelectionExportsSystemNamedCollections(backup->elements)))
            result.all_values = true;
    }
    else if (const auto * set = ast->as<ASTSetQuery>())
    {
        for (const auto & change : set->changes)
        {
            if (auto value = getSettingValueAST(change.value))
                collectQuery(value, result);
        }
    }
    else if (isDiskFunction(ast))
    {
        collectDiskFunction(ast->as<ASTFunction &>(), result);
    }
    else if (const auto * function = ast->as<ASTFunction>();
             function && (function->getKind() == ASTFunction::Kind::TABLE_FUNCTION
                          || (table_function_argument && TableFunctionFactory::instance().isTableFunctionName(function->name))))
    {
        collectTableFunction(*function, result);
        return;
    }
    else if (table_function_argument && function && function->name == "equals" && function->arguments)
    {
        /// A named argument, `Remote(collection, database = fuzzJSON(other_collection))`.
        for (const auto & argument : function->arguments->children)
            collectQuery(argument, result, /*table_function_argument=*/ true);
        return;
    }

    for (const auto & child : ast->children)
        collectQuery(child, result);
}

}

AccessRightsElements NamedCollectionsOfQuery::getUseRights() const
{
    AccessRightsElements rights;
    for (const auto & name : used)
        rights.emplace_back(AccessType::NAMED_COLLECTION, name);
    return rights;
}

AccessRightsElements NamedCollectionsOfQuery::getRights() const
{
    AccessRightsElements rights = getUseRights();
    for (const auto & name : overridden)
        rights.emplace_back(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, name);
    if (all_values)
        rights.emplace_back(AccessFlags{AccessType::SHOW_NAMED_COLLECTIONS} | AccessType::SHOW_NAMED_COLLECTIONS_SECRETS);
    return rights;
}

NamedCollectionsOfQuery getNamedCollectionsOfBackupDestination(const BackupInfo & info)
{
    NamedCollectionsOfQuery result;
    insertName(info.id_arg, result.used);
    if (!info.id_arg.empty() && !info.kv_args.empty())
        result.overridden.insert(info.id_arg);
    return result;
}

NamedCollectionsOfQuery getNamedCollectionsOfDefinition(const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced)
{
    NamedCollectionsOfQuery result;
    collectDefinition(create, replaced, result);
    return result;
}

NamedCollectionsOfQuery getNamedCollectionsOfQuery(const ASTPtr & query)
{
    NamedCollectionsOfQuery result;
    if (query)
        collectQuery(query, result);
    return result;
}

}
