#pragma once

#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <optional>

namespace DB
{

class AlterCommands;
class ASTSQLSecurity;
class ASTStorage;
class IStorage;
class NamedCollection;
struct SettingFieldString;
struct StorageInMemoryMetadata;

/// `SQL SECURITY DEFINER` of the streaming engines (`Kafka`, `RabbitMQ`, `NATS`, `Pulsar`, `S3Queue`, `AzureQueue`):
/// the definer runs only the schema query of `format_schema_source = 'query'` in the background consumer.
namespace StreamingSQLSecurity
{

/// Whether the background consumer runs a schema query that comes from the table's named collection (which may be null).
/// The schema is `format_schema` if set, else `engine_schema_setting`; a value in the table definition wins over the
/// collection. `format_schema_source` is the table's value, and the global context's one when it is not set.
bool isSchemaQueryFromNamedCollection(
    const NamedCollection * named_collection,
    const ASTStorage & storage_def,
    const String & engine_schema_setting,
    const SettingFieldString & format_schema_source,
    const ContextPtr & context);

/// `SQL SECURITY NONE` is not supported. A definer runs the schema query, which `ALTER NAMED COLLECTION` must not
/// change: when the schema in use comes from the table's named collection, a definer is refused.
void checkSQLSecurity(
    const ASTSQLSecurity & sql_security, const String & engine_name, bool schema_query_from_named_collection, const String & collection_name);

/// Allows comment alters and `MODIFY SQL SECURITY`.
void checkAlterIsPossible(
    const AlterCommands & commands, const String & engine_name, bool schema_query_from_named_collection, const String & collection_name);

/// Applies what `checkAlterIsPossible` allows and moves the definer dependency.
void alter(IStorage & storage, const AlterCommands & commands, ContextPtr local_context);

void dropDefinerDependency(const IStorage & storage);

/// `format_settings` (when `nullopt`: those of `consumer_context`) with `schema.definer_context` set, for a `DEFINER`
/// table whose consumer runs a schema query that is not from the named collection. Otherwise `format_settings` as is.
std::optional<FormatSettings> getBackgroundConsumerFormatSettings(
    const StorageInMemoryMetadata & metadata,
    const ContextPtr & consumer_context,
    bool schema_query_from_named_collection,
    const std::optional<FormatSettings> & format_settings = {});

}

}
