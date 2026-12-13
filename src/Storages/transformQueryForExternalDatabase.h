#pragma once

#include <base/types.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Storages/SelectQueryInfo.h>
#include <Interpreters/Context_fwd.h>

#include <functional>
#include <optional>


namespace DB
{

class IAST;

/** A check of the caller for a comparison of a column of the table with a constant. It is for an external
  * database that does not compare some values the way ClickHouse does: a type of a lower precision that rounds
  * the constant, a collation that is not binary, a constant that is converted with the settings of the session.
  *
  * `function` is the comparison: `equals`, `notEquals`, `less`, `greater`, `lessOrEquals`, `greaterOrEquals`,
  * `in` or `notIn`; for the last two the converter is called for every element of the set.
  * It is the comparison as it reads with the column on the left: for `5 < x` the converter gets `greater`.
  * It is also called for `isNull` and `isNotNull` of a column, with a `NULL` constant: a `NULL` of the external
  * database may be read into the column as another value.
  * `negated` tells that the comparison is under an odd number of `NOT`, where a remote comparison that matches
  * more rows than the one of ClickHouse turns into one that matches fewer.
  *
  * Returns the constant to write into the query for the external database - `literal` itself or another form
  * of the same value - or `std::nullopt` if ClickHouse has to do the comparison.
  */
using ExternalDatabaseLiteralConverter = std::function<std::optional<Field>(
    const String & function, bool negated, const NameAndTypePair & column, const Field & literal)>;

/** For given ClickHouse query,
  * creates another query in a form of
  *
  * SELECT columns... FROM db.table WHERE ...
  *
  * where 'columns' are all required columns to read from "left" table of original query,
  * and WHERE contains subset of (AND-ed) conditions from original query,
  * that contain only compatible expressions.
  *
  * If limit is passed additionally apply LIMIT in result query.
  *
  * If `limit_for_caller` is passed, the limit is not written into the query: the value that would have
  * been written is returned through it instead (and it is left unchanged if no limit can be pushed
  * down). This is for external databases that have no `LIMIT` clause - the caller adds the limit in
  * the syntax of its dialect (`TOP`, `FETCH FIRST ... ROWS ONLY`).
  *
  * If `literal_converter` is passed, the only comparisons that are pushed down are those of a column with
  * a constant that the converter accepts (see `ExternalDatabaseLiteralConverter`), together with `IS NULL`
  * and `IS NOT NULL` of a column that it accepts, and the logical operators over them. The text of a constant of a date and time type with an
  * explicit time zone is then the local time of the time zone of the session and not of its own one, the way
  * the converter gets every other constant of these types (without the analyzer, such a constant expression
  * is not replaced with its value at all, so its condition is not pushed down).
  *
  * Functions listed in `unsupported_functions` are kept for local filtering even if they are otherwise
  * compatible. This lets a caller exclude operators whose semantics differ in its external database.
  *
  * Columns listed in `local_only_columns` belong to this source but their predicates must be evaluated
  * locally. This includes external columns whose comparison semantics differ and plan-time virtual columns
  * that do not exist in the external database. Their conditions are removed from the remote filter; because
  * removing a disjunct would narrow the remote filter instead of widening it, a disjunction with a branch
  * over such a column is kept local as a whole. Under `external_table_strict_query` this throws
  * `INCORRECT_QUERY`, like any other condition that cannot be pushed down.
  *
  * When `require_dialect_neutral_literals` is set, a string literal that the SQL dialects read back
  * differently (one holding a quote, a backslash or a control character) is not pushed down. A caller
  * that does not know the literal escaping dialect of its remote - the XDBC bridge reports the
  * identifier quoting style only - sets it, so that such a predicate is filtered by ClickHouse instead
  * of being compared against different bytes on the remote side.
  *
  * Compatible expressions are comparisons of identifiers, constants, and logical operations on them.
  *
  * Throws INCORRECT_QUERY if external_table_strict_query (from context settings)
  * is set and some expression from WHERE is not compatible.
  */
String transformQueryForExternalDatabase(
    const SelectQueryInfo & query_info,
    const Names & column_names,
    const NamesAndTypesList & available_columns,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    const String & database,
    const String & table,
    const StorageID & source_storage_id,
    ContextPtr context,
    std::optional<size_t> limit = {},
    const NameSet & unsupported_functions = {},
    const NameSet & local_only_columns = {},
    bool require_dialect_neutral_literals = false,
    bool allow_limit_push_down = true,
    std::optional<size_t> * limit_for_caller = nullptr,
    const ExternalDatabaseLiteralConverter & literal_converter = {});

/** When the data source of an external database integration is a user-provided query (passed to the external
  * database as is), the query is not rewritten by `transformQueryForExternalDatabase` and no outer predicate can
  * be pushed down into it. Under `external_table_strict_query = 1` the contract is that an outer filter that
  * cannot be executed remotely must fail instead of being silently applied locally in ClickHouse. This throws
  * INCORRECT_QUERY when strict mode is enabled and the outer query has a filter on the source; otherwise it does
  * nothing (the filter is applied locally, as usual).
  */
void rejectOuterFilterForQueryBackedExternalSourceIfStrict(
    const SelectQueryInfo & query_info,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    const StorageID & source_storage_id,
    const NameSet & local_only_columns = {});

/** Recursively normalize `node` so that it re-serializes into SQL the external database can parse. Used for
  * user-provided `(SELECT ...)` subqueries that are formatted from the raw AST and therefore bypass the
  * normalization done by `transformQueryForExternalDatabase`:
  * - single-row multi-column `IN`/`NOT IN` sets (e.g. `(a, b) IN ((1, 'x'))`) keep their outer parentheses
  *   instead of collapsing to a flat scalar list (`IN (1, 'x')`);
  * - the internal `_CAST(literal, 'Type')` wrapper that the analyzer's `ConstantNode::toAST` puts around
  *   literals whose type does not survive the text round trip is unwrapped back to the plain literal;
  * - the `tuple` function with at least two arguments is marked to be formatted in the parenthesized
  *   operator form `(a, b)` (a row value in MySQL / PostgreSQL / SQLite) instead of the ClickHouse-only
  *   call form `tuple(a, b)` - but only in positions where those databases accept a row value, i.e. as
  *   an operand of a comparison or `IN`; in any other position (e.g. the SELECT list) both the `tuple`
  *   call and the equivalent tuple literal throw `BAD_ARGUMENTS`, because the row value would be a
  *   syntax error for the external database there (SQLite reports "row value misused");
  * - expressions that only have a ClickHouse-specific text form (`tuple` with fewer than two arguments,
  *   `array`, `map`, and - for the `Regular` escaping style, where no dialect field visitor rejects them
  *   at format time - literals containing an `Array` / `Map` or a tuple with fewer than two elements)
  *   throw `BAD_ARGUMENTS` instead of being sent to the external database as SQL it cannot parse.
  */
void normalizeSubqueryForExternalDatabase(ASTPtr & node, LiteralEscapingStyle literal_escaping_style);

/** Render the predicate of a mutation (`ALTER TABLE ... DELETE WHERE ...` / `DELETE FROM ... WHERE ...`)
  * as a WHERE clause for the external database.
  *
  * Unlike `transformQueryForExternalDatabase`, nothing may be dropped from the predicate: a `SELECT`
  * pushdown that loses a condition reads extra rows and filters them locally, while a mutation
  * pushdown that loses a condition modifies rows the query did not ask to modify. So any
  * subexpression that cannot be translated for the external database throws `INCORRECT_QUERY`,
  * regardless of `external_table_strict_query`.
  *
  * Constant expressions are folded into literals first, so a predicate like `d < '2026-01-01'::Date`
  * is translated even though the external database does not know the ClickHouse functions involved.
  *
  * `column_checker`, when set, is invoked once for every occurrence of a column in a comparison, with
  * how that column is used. A mutation applies whatever match the remote computes and cannot re-filter
  * it locally (unlike a `SELECT`), so an engine passes a checker that proves each column's remote
  * comparison semantics equal ClickHouse's for that usage and throws otherwise. It runs after the
  * predicate is validated as fully translatable, so every column named here is a real table column.
  */
enum class ExternalDatabaseMutationColumnUsage
{
    Equality,   /// =, !=, IN, NOT IN
    Ordering,   /// <, >, <=, >=
    Pattern,    /// LIKE, NOT LIKE
    IsNull,     /// IS NULL, IS NOT NULL
};

using ExternalDatabaseMutationColumnChecker
    = std::function<void(const String & column_name, ExternalDatabaseMutationColumnUsage usage)>;

String transformMutationPredicateForExternalDatabase(
    const IAST & predicate,
    const NamesAndTypesList & available_columns,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    ContextPtr context,
    const ExternalDatabaseMutationColumnChecker & column_checker = {});

}
