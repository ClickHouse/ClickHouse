#include <Storages/StreamingSQLSecurity.h>

#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace StreamingSQLSecurity
{

bool parsesBackgroundDataAsDefiner(const IStorage & storage)
{
    return StorageFactory::instance().parsesBackgroundDataAsDefiner(storage.getName());
}

bool parsesBackgroundDataAsDefiner(const ASTCreateQuery & create)
{
    if (create.isView() || create.is_dictionary || !create.storage || !create.storage->engine)
        return false;
    return StorageFactory::instance().parsesBackgroundDataAsDefiner(create.storage->engine->name);
}

void throwIfEmptySecurityType(const ASTSQLSecurity & sql_security, const String & engine_name)
{
    if (sql_security.type == SQLSecurityType::NONE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SQL SECURITY NONE is not supported by the {} engine", engine_name);
}

void initialize(IStorage & storage, const ASTPtr & sql_security)
{
    /// A table created before the clause existed has no `sql_security`. Leaving the type unset keeps parsing without a user.
    if (!sql_security)
        return;

    const auto & sql_security_ast = sql_security->as<ASTSQLSecurity &>();
    throwIfEmptySecurityType(sql_security_ast, storage.getName());

    const auto current_metadata = storage.getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ true);
    StorageInMemoryMetadata metadata = *current_metadata;
    metadata.setSQLSecurity(sql_security_ast);
    metadata.addDefinerDependency(storage.getStorageID());
    storage.setInMemoryMetadata(metadata);
}

String findKeyFromNamedCollection(const NamedCollection & collection, const ASTStorage & storage, std::initializer_list<std::string_view> keys)
{
    for (std::string_view key : keys)
    {
        const String key_name(key);
        if (collection.has(key_name) && !collection.isQueryOverridden(key_name) && !(storage.settings && storage.settings->changes.tryGet(key)))
            return key_name;
    }
    return {};
}

String findSchemaKeyFromNamedCollection(
    const NamedCollection & collection, const ASTStorage & storage, std::string_view schema_alias)
{
    auto in_definition = [&](std::string_view key)
    { return collection.isQueryOverridden(String(key)) || (storage.settings && storage.settings->changes.tryGet(key)); };

    /// `format_schema` wins over the alias; if the table definition sets it, the collection's schema is unused.
    if (in_definition("format_schema"))
        return {};
    if (collection.has("format_schema"))
        return "format_schema";

    const String alias(schema_alias);
    if (collection.has(alias) && !in_definition(alias))
        return alias;

    return {};
}

void checkDefinerNotFromNamedCollection(const ASTSQLSecurity & sql_security, const String & collection, const String & key)
{
    if (sql_security.type == SQLSecurityType::DEFINER && !key.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "SQL SECURITY DEFINER cannot be used with `{}` from the named collection `{}`. "
            "Either set `{}` in the table definition instead of the named collection, "
            "or parse the data without a user with SQL SECURITY INVOKER "
            "(for CREATE TABLE ... AS, which can't carry the clause, "
            "SET default_streaming_table_sql_security = 'INVOKER').",
            key,
            collection,
            key);
}

void checkDefinerNotFromNamedCollection(
    const ASTCreateQuery & query, LoadingStrictnessLevel mode, const String & collection, const String & key)
{
    if (query.sql_security && isFreshDefinition(mode))
        checkDefinerNotFromNamedCollection(query.sql_security->as<const ASTSQLSecurity &>(), collection, key);
}

bool isSQLSecurityAlter(const AlterCommands & commands)
{
    if (commands.empty())
        return false;
    for (const auto & command : commands)
        if (command.type != AlterCommand::MODIFY_SQL_SECURITY)
            return false;
    return true;
}

void checkAlter(const AlterCommands & commands, const String & engine_name)
{
    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
            throwIfEmptySecurityType(command.sql_security->as<ASTSQLSecurity &>(), engine_name);
        else if (!command.isCommentAlter())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}", command.type, engine_name);
    }
}

String documentation(std::string_view engine)
{
    return R"DOCS_MD(## SQL security {#sql-security}

The table parses the data it consumes in the background with the rights of its definer, as a [materialized view](/reference/statements/create/view#sql_security) runs its query. It matters for formats that evaluate expressions, such as `Values`. The clause follows the engine and its settings:

```sql
CREATE TABLE t (...) ENGINE = )DOCS_MD" + String(engine) + R"DOCS_MD( [SETTINGS ...] [DEFINER = { user | CURRENT_USER }] [SQL SECURITY { DEFINER | INVOKER }]
```

- `SQL SECURITY DEFINER` — the data is parsed with the access of the definer. The format settings come from the table and the server, not from the settings profile of the definer, so the same data is parsed the same with any definer.
- `SQL SECURITY INVOKER` — the data is parsed without a user, because nobody invokes the background consumption, so SQL expressions in it, such as in the `Values` format, are not interpreted: only literals are accepted.
- `SQL SECURITY NONE` is not supported.

A table without the clause, such as one created before version 26.12, parses the data without a user, as with `SQL SECURITY INVOKER`. A new table gets the clause by default only if the [`apply_default_sql_security_to_streaming_tables`](/reference/settings/server-settings/settings/other#apply_default_sql_security_to_streaming_tables) server setting is enabled: then it gets [`default_streaming_table_sql_security`](/reference/settings/session-settings/default#default_streaming_table_sql_security), which is `DEFINER = CURRENT_USER SQL SECURITY DEFINER`.

A direct `SELECT` from the table parses the data with the rights of the user who runs it. `ALTER TABLE ... MODIFY SQL SECURITY` changes the clause. A user can't be dropped while it is the definer of a table, except of a table in an `Ordinary` database, which then stops consuming. A server of version 26.11 or older can't load a table with the clause.

A table can't have a definer if it takes the source of the data, such as the address, the topic or the path, the format, or the schema from a [named collection](/reference/statements/create/named-collection): set them in the table definition, so that `ALTER NAMED COLLECTION` can't change what is parsed as the definer. A stored table with a definer that takes them from the collection loads, but parses the data without a user.

)DOCS_MD";
}

ContextMutablePtr makeParsingContext(const ContextMutablePtr & context, const StorageInMemoryMetadata & metadata)
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER)
        return context;

    /// The data is parsed with the rights of the definer and under the definer's settings profile, so the
    /// definer's access, resource limits and constraints all bound what an expression in the data (such as in
    /// the `Values` format) can do. `getSQLSecurityOverriddenContext` already applies that profile and restricts
    /// the result, exactly as a view body runs under its definer.
    auto parsing_context = metadata.getSQLSecurityOverriddenContext(context);

    /// The data must be parsed the same way with any definer. The caller pins the format settings to the table
    /// and the server with `makeParsingFormatSettings` and hands them to the format explicitly, so they are not
    /// taken from this context. The only parsing inputs left on the context are the parser limits, so pin those
    /// to `context` too; everything else stays the definer's.
    const auto & engine_settings = context->getSettingsRef();
    for (std::string_view name : {"max_parser_depth", "max_parser_backtracks"})
        parsing_context->setSetting(name, engine_settings.get(name));

    return parsing_context;
}

std::optional<FormatSettings> makeParsingFormatSettings(
    const ContextPtr & context, const StorageInMemoryMetadata & metadata, bool takes_definer_key_from_named_collection)
{
    /// Only a `DEFINER` table parses under a context other than the engine one (see `makeParsingContext`), so only it
    /// needs the format settings pinned away from that context. A table parsed without a definer already parses with
    /// the engine context, from which the format takes its settings by default: `nullopt` keeps that.
    if (metadata.sql_security_type != SQLSecurityType::DEFINER || takes_definer_key_from_named_collection)
        return std::nullopt;

    return makeParsingFormatSettings(getFormatSettings(context), context, metadata, takes_definer_key_from_named_collection);
}

FormatSettings makeParsingFormatSettings(
    FormatSettings table_format_settings,
    const ContextPtr & context,
    const StorageInMemoryMetadata & metadata,
    bool takes_definer_key_from_named_collection)
{
    /// A schema query of `format_schema_source = 'query'` runs as the definer, like the rest of the parsing.
    if (metadata.sql_security_type == SQLSecurityType::DEFINER && !takes_definer_key_from_named_collection
        && table_format_settings.schema.format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY)
        table_format_settings.schema.definer_context = metadata.getSQLSecurityOverriddenContext(context);

    return table_format_settings;
}

}

}
