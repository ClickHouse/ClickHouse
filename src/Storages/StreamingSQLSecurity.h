#pragma once

#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

#include <optional>
#include <string_view>

namespace DB
{

class IStorage;
class AlterCommands;
class ASTSQLSecurity;
class ASTCreateQuery;
class ASTStorage;
class NamedCollection;
struct StorageInMemoryMetadata;
struct FormatSettings;

/// Streaming engines (`Kafka`, `RabbitMQ`, `NATS`, `Pulsar`, `FileLog`, `S3Queue`, `AzureQueue`) consume data in the background,
/// with no user. Parsing can evaluate expressions (for example, in the `Values` format), so its rights come from the
/// `SQL SECURITY` clause of the table:
/// - `DEFINER`: the rights of the definer.
/// - `INVOKER`: no user, because the background consumption has no invoker, so only literals are accepted where the
///   format would evaluate an expression (see `Context::areExpressionsInInputDataAllowed`). A table without the clause,
///   such as one created before it existed, behaves the same.
/// - `NONE`: refused. For a view it means running with full access, which a streaming engine must never do.
/// A direct `SELECT` from such a table always parses with the rights of the user who runs it.
namespace StreamingSQLSecurity
{

/// Returns whether the engine of `storage` parses the data it consumes in the background with the rights of the definer.
bool parsesBackgroundDataAsDefiner(const IStorage & storage);

/// The same for the table that `create` defines. False for a view or a dictionary, and for a table without an engine yet.
/// Such an engine gets the `SQL SECURITY` semantics of a materialized view.
bool parsesBackgroundDataAsDefiner(const ASTCreateQuery & create);

/// Throws if `sql_security` is `SQL SECURITY NONE`.
void throwIfEmptySecurityType(const ASTSQLSecurity & sql_security, const String & engine_name);

/// Stores the `SQL SECURITY` clause of the `CREATE` query in the table metadata and registers the definer.
/// Called by `StorageFactory::get` for the engines with `parses_background_data_as_definer`.
void initialize(IStorage & storage, const ASTPtr & sql_security);

/// Returns the first of `keys` that the table takes from `collection`: the collection has it, and neither an override in the
/// engine arguments nor the `SETTINGS` of `storage` set it. Returns an empty string if there is none.
String findKeyFromNamedCollection(const NamedCollection & collection, const ASTStorage & storage, std::initializer_list<std::string_view> keys);

/// Returns the schema key that the table takes from `collection`, or an empty string. With `format_schema_source = 'query'`
/// the schema is a `SELECT` executed as the definer, so a collection that supplies it (which `ALTER NAMED COLLECTION` could
/// later change) must block `SQL SECURITY DEFINER`, exactly as a source or format key does. The source is read live by the
/// background consumer and the server default can be changed to `query` at any time, so the schema is blocked whenever the
/// collection supplies it, regardless of the current `format_schema_source`. The schema in use is `format_schema` if set,
/// else the engine's `schema_alias` (such as `kafka_schema`); a value in the table definition wins over the collection.
String findSchemaKeyFromNamedCollection(
    const NamedCollection & collection, const ASTStorage & storage, std::string_view schema_alias);

/// Throws if `sql_security` is `DEFINER` and the table takes `key`, which decides what it consumes or how it parses it, from
/// the named collection `collection`, see `IStreamingStorage::setDefinerKeyFromNamedCollection`. Does nothing if `key` is empty.
void checkDefinerNotFromNamedCollection(const ASTSQLSecurity & sql_security, const String & collection, const String & key);

/// The same for the `CREATE` query of a table before it is created, only for a fresh definition: a stored one stays loadable.
void checkDefinerNotFromNamedCollection(
    const ASTCreateQuery & query, LoadingStrictnessLevel mode, const String & collection, const String & key);

/// Returns whether `commands` is not empty and every command is `MODIFY SQL SECURITY`.
bool isSQLSecurityAlter(const AlterCommands & commands);

/// Throws if any of `commands` is neither a comment alter nor `MODIFY SQL SECURITY`, or is `MODIFY SQL SECURITY NONE`.
void checkAlter(const AlterCommands & commands, const String & engine_name);

/// Returns the context for parsing the data consumed in the background. With `SQL SECURITY DEFINER`, it has the access
/// rights of the definer, while the format, polling, and engine settings still come from `context`. Otherwise, returns
/// `context` unchanged. Throws if the definer does not exist.
ContextMutablePtr makeParsingContext(const ContextMutablePtr & context, const StorageInMemoryMetadata & metadata);

/// The `FormatSettings` for parsing the data consumed in the background, built from `context` (the engine context: the
/// table and the server), so the same data is parsed the same way with any definer rather than under the definer's
/// settings profile. With `SQL SECURITY DEFINER` the schema query of `format_schema_source = 'query'` still runs as the
/// definer. Returns `nullopt` when the data is parsed without a definer (not `DEFINER`, or the table takes a key from a
/// named collection): then the format takes its settings from the parsing context, which is `context` unchanged.
/// A caller hands the result to the format explicitly so that, unlike `makeParsingContext`, the definer's context is never
/// consulted for the format settings.
std::optional<FormatSettings> makeParsingFormatSettings(
    const ContextPtr & context, const StorageInMemoryMetadata & metadata, bool takes_definer_key_from_named_collection);

/// The same for an engine that builds the format settings of the table itself rather than taking them from `context`,
/// such as `S3Queue`: returns `table_format_settings`, with the definer attached for the schema query of
/// `format_schema_source = 'query'` when the data is parsed with a definer.
FormatSettings makeParsingFormatSettings(
    FormatSettings table_format_settings,
    const ContextPtr & context,
    const StorageInMemoryMetadata & metadata,
    bool takes_definer_key_from_named_collection);

/// Returns the "SQL security" section of the documentation of an engine, with `engine` as its arguments in the syntax.
String documentation(std::string_view engine);

}

}
