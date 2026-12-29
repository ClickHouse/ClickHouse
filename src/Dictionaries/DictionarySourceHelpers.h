#pragma once

#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/ISimpleTransform.h>
#include <base/types.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

struct DictionaryStructure;
class SettingsChanges;

/// For simple key

Block blockForIds(const DictionaryStructure & dict_struct, const VectorWithMemoryTracking<UInt64> & ids);

/// For composite key

Block blockForKeys(
    const DictionaryStructure & dict_struct, const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows);

/// Used for applying settings to copied context in some register[...]Source functions
SettingsChanges readSettingsFromDictionaryConfig(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);
ContextMutablePtr copyContextAndApplySettingsFromDictionaryConfig(const ContextPtr & context, const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);

/// The query text comes from the dictionary definition (possibly a `CREATE DICTIONARY` written by a user
/// who has no other privileges) and is executed with privileges that user may not have: as an `internal`
/// query for a local ClickHouse source, or with the credentials of the source for an external database
/// (possibly taken from a named collection). So only a `SELECT` is allowed.
void checkDictionaryQueryIsSelect(const String & query, const String & description, const char * error_message);

/// The same for a query sent to an external database (MySQL, PostgreSQL, ODBC). It is parsed by ClickHouse,
/// so what the database can read differently is rejected too: comments (MySQL executes `/*! ... */`), heredocs,
/// typographic quotes, backslashes in quoted tokens (PostgreSQL and SQL Server read them literally), and `INTO OUTFILE`,
/// `FORMAT` and `SETTINGS`, which are a part of a `SELECT` only for ClickHouse.
void checkExternalDictionaryQueryIsSelect(const String & query, const String & source_description, const char * error_message);

/// Whether a source of an external database checks its queries with `checkExternalDictionaryQueryIsSelect` and
/// `checkExternalDictionaryLoadQueryIsSelect`: for a dictionary created by `CREATE DICTIONARY`, unless the server setting
/// `dictionaries_external_source_queries_select_only` is disabled. A dictionary from the server configuration is written
/// by the administrator, so it is not checked.
bool shouldCheckExternalDictionaryQueries(const ContextPtr & context, bool created_from_ddl);

/// Checks the load query of a source of an external database, see `checkExternalDictionaryQueryIsSelect`. It is checked once,
/// when the source is created. The lookups of `direct` and `cache` layouts add to it a condition on the requested keys, which
/// comes from the caller of `dictGet`, not from the definition, so it is not checked here: the escaping of the keys is unchanged.
void checkExternalDictionaryLoadQueryIsSelect(const String & load_all_query, const String & source_name);

/// The condition on the requested keys replaces `{condition}` in `query`, so `{condition}` cannot be in a string literal or
/// a quoted identifier: there, the quotes of the condition would end the quoted token of the definition, and the keys, which
/// come from the caller of `dictGet`, would become a part of the query. It is checked together with
/// `checkExternalDictionaryLoadQueryIsSelect`, which rejects comments and heredocs, where `{condition}` would be quoted too.
void checkExternalDictionaryQueryConditionPlaceholder(const String & query, const String & source_name);

/// For an ODBC source, whose database and its dialect are unknown, rejects what SQL Server can read as several statements while
/// ClickHouse reads one `SELECT`: square brackets (`[']` is an identifier in brackets for SQL Server, an array of a string for
/// ClickHouse), an alias written without `AS` (`SELECT 1 SHUTDOWN` is `SELECT 1` and `SHUTDOWN` for SQL Server), and a word after
/// an expression that SQL Server does not reserve (`FROM t QUALIFY EXEC('...')` is a table with the alias `QUALIFY` and `EXEC` for SQL Server).
/// Curly braces are rejected too, because the ODBC driver can read them as an escape sequence, and so is whitespace other than
/// ASCII. It is called together with `checkExternalDictionaryQueryIsSelect` or `checkExternalDictionaryLoadQueryIsSelect`, after them.
void checkExternalDictionaryODBCQueryIsUnambiguous(const String & query, const String & source_description);

/// Throws `PATH_ACCESS_DENIED` unless `path` is inside `user_files_path`. A symlink inside `user_files_path`
/// that leaves it is followed, but a `..` after such a symlink cannot be used to step out.
void checkDictionarySourcePathIsInsideUserFiles(const String & path, const String & user_files_path);

/** A stream, adds additional columns to each block that it will read from inner stream.
     *
     *  block_to_add rows size must be equal to final sum rows size of all inner stream blocks.
     */
class TransformWithAdditionalColumns final : public ISimpleTransform
{
public:
    TransformWithAdditionalColumns(SharedHeader block_to_add_, SharedHeader header);

    void transform(Chunk & chunk) override;

    String getName() const override;

private:
    SharedHeader block_to_add;
    size_t current_range_index = 0;
};

}
