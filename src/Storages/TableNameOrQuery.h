#pragma once

#include <Core/Types.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Parsers/LiteralEscapingStyle.h>

#include <optional>

namespace DB
{

/** The data source of an external SQL database integration (MySQL, PostgreSQL, SQLite, ...).
  * It is either a remote table name, or a user-provided SELECT query that is passed to the external
  * database as is. In the latter case the structure is inferred from the query result and the storage
  * is read-only.
  */
class TableNameOrQuery
{
public:
    enum class Type : uint8_t
    {
        TABLE,
        QUERY,
    };

    TableNameOrQuery() : type(Type::TABLE) {}
    TableNameOrQuery(Type type_, const String & target_) : type(type_), target(target_) {}

    [[nodiscard]] Type getType() const { return type; }

    [[nodiscard]] const String & getTableName() const;
    [[nodiscard]] const String & getQuery() const;

    [[nodiscard]] bool isTable() const { return type == Type::TABLE; }
    [[nodiscard]] bool isQuery() const { return type == Type::QUERY; }

    /// Human-readable representation for error messages and logging.
    [[nodiscard]] String format() const;

private:
    Type type;
    String target;
};

/** Detect whether a table-function/engine argument is a query rather than a table name.
  * Two syntaxes are accepted:
  *   - a subquery:        `(SELECT ...)`
  *   - a `query` call:    `query('SELECT ...')`
  * Returns the query text if either matches, otherwise std::nullopt (the argument is an ordinary table name).
  *
  * The subquery form is parsed by the ClickHouse parser and re-serialized before being sent to the external
  * database, so it is formatted with the external database's identifier-quoting and string-literal-escaping
  * style (e.g. double quotes for PostgreSQL, backticks for MySQL/SQLite). Syntax that cannot be represented as
  * ClickHouse SQL must use the `query('...')` form instead, which is passed through verbatim.
  *
  * The round trip through the ClickHouse parser also loses the information of whether an identifier was
  * quoted: `"Foo"` and `Foo` parse to the same identifier. For an external database that folds unquoted
  * identifiers (PostgreSQL), a mixed-case name is therefore always emitted unquoted and ends up folded, so a
  * source that has to address a case-sensitive mixed-case object must use the `query('...')` form too.
  */
std::optional<String> tryGetExternalDatabaseQuery(
    const ASTPtr & argument,
    const ContextPtr & context,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    IdentifierQuotingRule identifier_quoting_rule = IdentifierQuotingRule::WhenNecessary);

/// Returns the evaluated string argument of a `query('...')` call, or std::nullopt if the argument is not such a call.
std::optional<String> tryGetQueryFunctionArgument(const ASTPtr & argument, const ContextPtr & context);

/// If `argument` is `query(<expression>)`, replaces it by `query('<query>')`, the text the expression evaluated to
/// (see `shouldStoreEvaluatedArgument`).
void storeQueryFunctionArgument(ASTPtr & argument, const String & query, const ContextPtr & context);

/** Build `SELECT <columns> FROM (<query>) AS __subquery`, projecting the requested columns from the result
  * of a user-provided query. Identifiers are quoted according to the given style of the external database.
  */
String buildQueryForExternalDatabaseSubquery(
    const String & query, const Names & columns, IdentifierQuotingStyle identifier_quoting_style);

}
