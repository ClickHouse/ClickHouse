#include <Storages/IStreamingStorage.h>

#include <Formats/FormatSettings.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Storages/AlterCommands.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>

namespace DB
{

void IStreamingStorage::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /*context*/) const
{
    StreamingSQLSecurity::checkAlter(commands, getName());
    for (const auto & command : commands)
        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
            checkDefinerNotFromNamedCollection(command.sql_security->as<const ASTSQLSecurity &>());
}

void IStreamingStorage::alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    IStorage::alter(commands, context, table_lock_holder, ddl_guard);
    const auto metadata_handle = getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
    metadata_handle->updateDefinerDependency(getStorageID());
}

void IStreamingStorage::drop()
{
    const auto metadata_handle = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), /*bypass_metadata_cache=*/ false);
    metadata_handle->removeDefinerDependency(getStorageID());
}

void IStreamingStorage::setDefinerKeyFromNamedCollection(const String & collection, const String & key)
{
    definer_named_collection = collection;
    definer_key_from_named_collection = key;
}

void IStreamingStorage::checkDefinerNotFromNamedCollection(const ASTSQLSecurity & sql_security) const
{
    StreamingSQLSecurity::checkDefinerNotFromNamedCollection(sql_security, definer_named_collection, definer_key_from_named_collection);
}

ContextMutablePtr IStreamingStorage::makeParsingContext(const ContextMutablePtr & context, const StorageInMemoryMetadata & metadata) const
{
    if (takesDefinerKeyFromNamedCollection())
    {
        /// The table was stored with a definer, but now takes a key from the named collection (e.g. `ALTER NAMED COLLECTION`
        /// added it after the table was created), so the definer is ignored and the data is parsed without a user. Warn, or
        /// the operator only sees the parsing fail downstream, e.g. with `Only literals are accepted` for the `Values` format.
        if (metadata.sql_security_type == SQLSecurityType::DEFINER)
            std::call_once(
                definer_ignored_warning_flag,
                [this]
                {
                    LOG_WARNING(
                        getLogger(getStorageID().getNameForLogs()),
                        "Ignoring the stored SQL SECURITY DEFINER: the table takes `{}` from the named collection `{}`, "
                        "so the data is parsed without a user, as with SQL SECURITY INVOKER. SQL expressions in the data, "
                        "such as in the `Values` format, are not interpreted: only literals are accepted.",
                        definer_key_from_named_collection,
                        definer_named_collection);
                });
        return context;
    }
    return StreamingSQLSecurity::makeParsingContext(context, metadata);
}

std::optional<FormatSettings> IStreamingStorage::makeParsingFormatSettings(const ContextPtr & context, const StorageInMemoryMetadata & metadata) const
{
    return StreamingSQLSecurity::makeParsingFormatSettings(context, metadata, takesDefinerKeyFromNamedCollection());
}

FormatSettings IStreamingStorage::makeParsingFormatSettings(
    FormatSettings table_format_settings, const ContextPtr & context, const StorageInMemoryMetadata & metadata) const
{
    return StreamingSQLSecurity::makeParsingFormatSettings(
        std::move(table_format_settings), context, metadata, takesDefinerKeyFromNamedCollection());
}

}
