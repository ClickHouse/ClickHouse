#include <Interpreters/getNamedCollectionsOfQuery.h>

#include <Backups/BackupInfo.h>
#include <Common/checkStackSize.h>
#include <Databases/DatabaseFactory.h>
#include <Disks/getDiskConfigurationFromAST.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/isDiskFunction.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <TableFunctions/TableFunctionFactory.h>


namespace DB
{

namespace
{

void insertName(String name, NameSet & names)
{
    /// An empty name uses no collection.
    if (!name.empty())
        names.insert(std::move(name));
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
void collectNamesOfDiskFunction(const ASTFunction & disk_function, NameSet & names)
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
            insertName(std::move(*value), names);
    }
}

void collectNamesOfTableFunction(const ASTPtr & table_function, NameSet & names)
{
    const auto * function = table_function->as<ASTFunction>();
    if (!function || !function->arguments)
        return;
    const auto properties = TableFunctionFactory::instance().tryGetProperties(function->name);
    if (!properties || !properties->named_collection_argument)
        return;
    const auto & arguments = function->arguments->children;
    const size_t position = *properties->named_collection_argument;
    if (position < arguments.size())
    {
        if (auto name = getNamedCollectionName(ASTs(arguments.begin() + position, arguments.end())))
            insertName(std::move(*name), names);
    }
}

void collectNamesOfBackupDestination(const ASTFunction * destination, NameSet & names)
{
    if (destination)
        insertName(BackupInfo::fromAST(*destination).id_arg, names);
}

/// Walks the whole query: disk functions and table functions can be anywhere in it, settings values included.
void collectNamesOfQuery(const ASTPtr & ast, NameSet & names)
{
    checkStackSize();

    if (const auto * create = ast->as<ASTCreateQuery>())
        names.merge(getNamedCollectionsOfDefinition(*create));
    else if (const auto * backup = ast->as<ASTBackupQuery>())
    {
        collectNamesOfBackupDestination(backup->backup_name, names);
        collectNamesOfBackupDestination(backup->base_backup_name, names);
    }
    else if (const auto * table_expression = ast->as<ASTTableExpression>(); table_expression && table_expression->table_function)
        collectNamesOfTableFunction(table_expression->table_function, names);
    else if (const auto * insert = ast->as<ASTInsertQuery>(); insert && insert->table_function)
        collectNamesOfTableFunction(insert->table_function, names);
    else if (const auto * set = ast->as<ASTSetQuery>())
    {
        for (const auto & change : set->changes)
        {
            if (auto value = getSettingValueAST(change.value))
                collectNamesOfQuery(value, names);
        }
    }
    else if (isDiskFunction(ast))
        collectNamesOfDiskFunction(ast->as<ASTFunction &>(), names);

    for (const auto & child : ast->children)
        collectNamesOfQuery(child, names);
}

void collectNamesOfStorage(const ASTStorage & storage, bool is_database, bool external_engine_replaced_to_null, NameSet & names)
{
    const auto & storages = StorageFactory::instance().getAllStorages();
    const auto * engine = storage.engine;
    const auto storage_it = (engine && !is_database) ? storages.find(engine->name) : storages.end();

    /// `replaceExternalEngineWithNullIfNeeded` replaces the whole storage, its settings included.
    if (external_engine_replaced_to_null && storage_it != storages.end()
        && StorageFactory::instance().getSourceAccessObject(engine->name))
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
        if (named_collection_argument)
        {
            if (auto name = getNamedCollectionName(engine->arguments->children))
                insertName(std::move(*name), names);
        }
    }

    if (!storage.settings)
        return;
    for (const auto & change : storage.settings->changes)
    {
        if (auto value = getSettingValueAST(change.value))
            collectNamesOfQuery(value, names);
        /// The credentials of the cluster of a `Replicated` database.
        if (is_database && engine && engine->name == "Replicated" && change.name == "collection_name"
            && change.value.getType() == Field::Types::String)
            insertName(change.value.safeGet<String>(), names);
    }
}

}

NameSet getNamedCollectionsOfDefinition(const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced)
{
    NameSet names;
    if (create.storage)
        collectNamesOfStorage(*create.storage, /*is_database=*/ !create.table, replaced.external_engines, names);
    if (create.targets)
    {
        for (const ASTStorage * inner_engine : create.targets->getInnerEngines())
            collectNamesOfStorage(*inner_engine, /*is_database=*/ false, replaced.external_engines, names);
    }
    if (create.as_table_function && !replaced.external_table_function)
        collectNamesOfTableFunction(create.as_table_function->ptr(), names);
    if (!replaced.external_dictionary_source)
    {
        if (auto collection_name = InterpreterCreateQuery::getNamedCollectionOfDictionarySource(create))
            insertName(std::move(*collection_name), names);
    }
    return names;
}

NameSet getNamedCollectionsOfQuery(const ASTPtr & query)
{
    NameSet names;
    if (query)
        collectNamesOfQuery(query, names);
    return names;
}

}
