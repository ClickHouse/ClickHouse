#include <Storages/StreamingSQLSecurity.h>

#include <Access/DefinerDependencies.h>
#include <Core/Settings.h>
#include <Core/SettingsFields.h>
#include <Databases/IDatabase.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/CurrentThread.h>
#include <Common/NamedCollections/NamedCollections.h>


namespace DB
{

namespace Setting
{
    extern const SettingsString format_schema_source;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace StreamingSQLSecurity
{

namespace
{

void updateDefinerDependency(const StorageInMemoryMetadata & metadata, const StorageID & table_id)
{
    auto & instance = DefinerDependencies::instance();
    if (metadata.sql_security_type == SQLSecurityType::DEFINER)
        instance.addDependency(*metadata.definer, table_id);
    else
        instance.removeDependencies(table_id);
}

}

bool isSchemaQueryFromNamedCollection(
    const NamedCollection * named_collection,
    const ASTStorage & storage_def,
    const String & engine_schema_setting,
    const SettingFieldString & format_schema_source,
    const ContextPtr & context)
{
    if (!named_collection)
        return false;

    auto in_definition = [&](const String & key)
    { return named_collection->isQueryOverridden(key) || (storage_def.settings && storage_def.settings->changes.tryGet(key)); };
    const bool from_collection = !in_definition("format_schema")
        && (named_collection->has("format_schema")
            || (named_collection->has(engine_schema_setting) && !in_definition(engine_schema_setting)));
    if (!from_collection)
        return false;

    /// The consumer takes the source from the table or its collection, else from the server's settings, and neither
    /// changes while the table is loaded.
    const String consumer_schema_source = format_schema_source.changed
        ? format_schema_source.value
        : context->getGlobalContext()->getSettingsRef()[Setting::format_schema_source].value;
    return consumer_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY;
}

void checkSQLSecurity(
    const ASTSQLSecurity & sql_security, const String & engine_name, bool schema_query_from_named_collection, const String & collection_name)
{
    if (sql_security.type == SQLSecurityType::NONE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SQL SECURITY NONE is not supported by the {} engine", engine_name);

    if (sql_security.type == SQLSecurityType::DEFINER && schema_query_from_named_collection)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "SQL SECURITY DEFINER cannot be used with a schema from the named collection `{}`: "
            "set the schema in the table's SETTINGS, not in the named collection",
            collection_name);
}

void checkAlterIsPossible(
    const AlterCommands & commands, const String & engine_name, bool schema_query_from_named_collection, const String & collection_name)
{
    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
            checkSQLSecurity(
                command.sql_security->as<const ASTSQLSecurity &>(), engine_name, schema_query_from_named_collection, collection_name);
        else if (!command.isCommentAlter())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}", command.type, engine_name);
    }
}

void alter(IStorage & storage, const AlterCommands & commands, ContextPtr local_context)
{
    auto table_id = storage.getStorageID();
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    commands.apply(new_metadata, local_context);
    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
    updateDefinerDependency(new_metadata, table_id);
    storage.setInMemoryMetadata(new_metadata);
}

void dropDefinerDependency(const IStorage & storage)
{
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    if (metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER)
        DefinerDependencies::instance().removeDependencies(storage.getStorageID());
}

std::optional<FormatSettings> getBackgroundConsumerFormatSettings(
    const StorageInMemoryMetadata & metadata,
    const ContextPtr & consumer_context,
    bool schema_query_from_named_collection,
    const std::optional<FormatSettings> & format_settings)
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER || schema_query_from_named_collection)
        return format_settings;

    auto result = format_settings ? *format_settings : getFormatSettings(consumer_context);
    if (result.schema.format_schema_source != FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY)
        return format_settings;

    result.schema.definer_context = metadata.getSQLSecurityOverriddenContext(consumer_context);
    return result;
}

}

}
