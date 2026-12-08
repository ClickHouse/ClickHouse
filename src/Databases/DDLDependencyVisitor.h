#pragma once

#include <Core/QualifiedTableName.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <optional>
#include <unordered_set>


namespace DB
{
struct ASTTableExpression;

using TableNamesSet = std::unordered_set<QualifiedTableName>;

struct CreateQueryDependencies
{
    TableNamesSet dependencies;
    std::optional<StorageID> mv_to_dependency;
    std::optional<StorageID> mv_from_dependency;
};


/// Returns a list of all tables explicitly referenced in the create query of a specified table.
/// For example, a column default expression can use dictGet() and thus reference a dictionary.
/// Does not validate AST, works a best-effort way.
/// @param validate_current_database - if false, skips validation that database exists when setting current database (for bootstrap/restore scenarios)
CreateQueryDependencies getDependenciesFromCreateQuery(const ContextPtr & global_context, const QualifiedTableName & table_name, const ASTPtr & ast, const String & current_database, bool can_throw = false, bool validate_current_database = true);

/// The name of a parameterized view called with its database, `db.view(...)`. A table function has a name of one part.
std::optional<QualifiedTableName> tryGetNameOfCalledParameterizedView(const ASTTableExpression & table_expression);

/// Returns a list of all tables explicitly referenced in the select query specified as a dictionary source.
TableNamesSet getDependenciesFromDictionaryNestedSelectQuery(const ContextPtr & global_context, const QualifiedTableName & table_name, const ASTPtr & ast, const String & select_query, const String & current_database, bool can_throw = false);

}
