#include "config.h"

#if USE_AVRO

#include <Databases/DataLake/IcebergViewQuery.h>

#include <unordered_set>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>

#include <fmt/ranges.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_geo_types_in_iceberg;
    extern const SettingsString iceberg_view_dialects;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int LOGICAL_ERROR;
    extern const int UNSUPPORTED_METHOD;
}

}

namespace DB
{

namespace
{

/// The alias of the derived table of the view's own SQL in the query that renames and casts its columns.
constexpr std::string_view VIEW_SUBQUERY_ALIAS = "__iceberg_view";
constexpr std::string_view VIEW_COLUMN_PREFIX = "__iceberg_view_column_";

/// Replaces the table references of the SQL of an Iceberg view with tables of the database, see `buildIcebergViewDefinition`.
class TableReferenceResolver
{
public:
    TableReferenceResolver(const String & database_name_, const String & view_name_, const String & default_namespace_)
        : database_name(database_name_), view_name(view_name_), default_namespace(default_namespace_)
    {
    }

    void visit(ASTPtr & ast)
    {
        checkStackSize();

        if (auto * select = ast->as<ASTSelectQuery>())
        {
            visitSelect(*select);
            return;
        }

        if (auto * table_expression = ast->as<ASTTableExpression>())
        {
            if (table_expression->table_function)
                throw Exception(
                    ErrorCodes::UNSUPPORTED_METHOD,
                    "The SQL of Iceberg view `{}` uses the table function `{}`, but a view can only read the tables of its catalog",
                    view_name,
                    table_expression->table_function->as<ASTFunction &>().name);
            if (table_expression->database_and_table_name)
                replaceChild(
                    *table_expression,
                    table_expression->database_and_table_name,
                    resolve(table_expression->database_and_table_name, /*alias_short_name=*/ true));
            for (auto & child : table_expression->children)
                if (child != table_expression->database_and_table_name)
                    visit(child);
            return;
        }

        /// The right argument of `IN` can be a table.
        if (auto * function = ast->as<ASTFunction>(); function && functionIsInOrGlobalInOperator(function->name) && function->arguments
            && function->arguments->children.size() == 2 && function->arguments->children[1]->as<ASTIdentifier>())
        {
            auto & right = function->arguments->children[1];
            right = resolve(right, /*alias_short_name=*/ false);
            visit(function->arguments->children[0]);
            return;
        }

        for (auto & child : ast->children)
            visit(child);
    }

    std::vector<String> referenced_tables;

private:
    void visitSelect(ASTSelectQuery & select)
    {
        Scope scope;
        if (select.with())
            for (const auto & child : select.with()->children)
                if (const auto * with_element = child->as<ASTWithElement>())
                    scope.common_table_expressions.insert(with_element->name);
        if (select.tables())
            for (const auto & element : select.tables()->children)
                if (const auto * table_element = element->as<ASTTablesInSelectQueryElement>(); table_element && table_element->table_expression)
                    for (const auto & table : table_element->table_expression->children)
                        if (auto alias = table->tryGetAlias(); !alias.empty())
                            scope.table_aliases.insert(alias);

        scopes.push_back(std::move(scope));
        for (auto & child : select.children)
            visit(child);
        scopes.pop_back();
    }

    [[nodiscard]] bool isCommonTableExpression(const String & name) const
    {
        return std::ranges::any_of(scopes, [&](const Scope & scope) { return scope.common_table_expressions.contains(name); });
    }

    /// The table of the database that the identifier `ast` names, or `ast` itself if it names a common table expression.
    /// With `alias_short_name`, a table without an alias gets its short name as one, see below.
    ASTPtr resolve(const ASTPtr & ast, bool alias_short_name)
    {
        const auto & identifier = ast->as<ASTIdentifier &>();
        if (identifier.isParam())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "The SQL of Iceberg view `{}` has a query parameter in place of a table name", view_name);

        const auto & parts = identifier.name_parts;
        String table_name;
        if (parts.size() == 1)
        {
            if (isCommonTableExpression(parts[0]))
                return ast;
            if (default_namespace.empty())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "The SQL of Iceberg view `{}` reads the table `{}` without a namespace, but the view has no default namespace",
                    view_name,
                    parts[0]);
            table_name = default_namespace + "." + parts[0];
        }
        else if (parts.size() == 2)
        {
            table_name = parts[0] + "." + parts[1];
        }
        else
        {
            throw Exception(
                ErrorCodes::UNSUPPORTED_METHOD,
                "The SQL of Iceberg view `{}` reads the table `{}`, but a table name can have at most two parts: the namespace and the name",
                view_name,
                fmt::join(parts, "."));
        }

        if (std::ranges::find(referenced_tables, table_name) == referenced_tables.end())
            referenced_tables.push_back(table_name);

        auto resolved = make_intrusive<ASTTableIdentifier>(database_name, table_name);
        /// A table without an alias keeps its short name as one, so that a column qualified by it (`t.x`) still resolves.
        /// The table `db.\`ns.t\`` is otherwise known as `ns.t` only. Two tables with the same short name keep only the first.
        String alias = identifier.alias;
        if (alias.empty() && alias_short_name && !scopes.empty() && scopes.back().table_aliases.insert(parts.back()).second)
            alias = parts.back();
        if (!alias.empty())
            resolved->setAlias(alias);
        return resolved;
    }

    static void replaceChild(IAST & parent, ASTPtr & member, ASTPtr replacement)
    {
        for (auto & child : parent.children)
            if (child.get() == member.get())
                child = replacement;
        member = std::move(replacement);
    }

    struct Scope
    {
        std::unordered_set<String> common_table_expressions;
        std::unordered_set<String> table_aliases;
    };

    const String & database_name;
    const String & view_name;
    const String & default_namespace;
    std::vector<Scope> scopes;
};

ASTPtr parseSelect(const String & query, const String & description, const Settings & settings)
{
    ParserSelectWithUnionQuery parser;
    return parseQuery(
        parser, query, description, settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
}

/// `SELECT CAST(c0, 'T0') AS name0, ... FROM (<inner_query>) AS __iceberg_view(c0, ...)`: the columns of `inner_query`,
/// matched by position to `columns`, renamed and cast to them. The column aliases of the derived table make a query with
/// a different number of columns fail.
ASTPtr wrapInnerQuery(const ASTPtr & inner_query, const NamesAndTypesList & columns, const String & view_name, const Settings & settings)
{
    if (columns.empty())
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "The schema of Iceberg view `{}` has no columns", view_name);

    WriteBufferFromOwnString projection;
    WriteBufferFromOwnString aliases;
    size_t i = 0;
    for (const auto & column : columns)
    {
        if (i)
        {
            projection << ", ";
            aliases << ", ";
        }
        const String position_name = fmt::format("{}{}", VIEW_COLUMN_PREFIX, i);
        projection << "CAST(" << VIEW_SUBQUERY_ALIAS << "." << position_name << ", " << quoteString(column.type->getName()) << ") AS "
                   << backQuoteIfNeed(column.name);
        aliases << position_name;
        ++i;
    }

    /// The SQL of the view is put in place of a placeholder rather than formatted into the query: formatting could hide secrets.
    auto query = parseSelect(
        fmt::format("SELECT {} FROM (SELECT 1) AS {}({})", projection.str(), VIEW_SUBQUERY_ALIAS, aliases.str()),
        "query of Iceberg view",
        settings);

    const auto & select = query->as<ASTSelectWithUnionQuery &>().list_of_selects->children.at(0)->as<ASTSelectQuery &>();
    const auto & element = select.tables()->children.at(0)->as<ASTTablesInSelectQueryElement &>();
    auto * subquery = element.table_expression->as<ASTTableExpression &>().subquery->as<ASTSubquery>();
    if (!subquery || subquery->children.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected structure of the query of Iceberg view `{}`", view_name);
    subquery->children[0] = inner_query;
    return query;
}

String describeRepresentations(const Iceberg::ViewVersion & version)
{
    std::vector<String> descriptions;
    for (const auto & representation : version.representations)
    {
        if (const auto * sql = std::get_if<Iceberg::ViewSQLRepresentation>(&representation))
            descriptions.push_back(fmt::format("SQL in dialect '{}'", sql->dialect));
        else
            descriptions.push_back(fmt::format("a representation of type '{}'", std::get<Iceberg::ViewUnknownRepresentation>(representation).type));
    }
    if (descriptions.empty())
        return "no representations";
    return fmt::format("{}", fmt::join(descriptions, ", "));
}

}

ASTPtr makeIcebergViewErrorQuery(const String & message, const ContextPtr & context)
{
    return parseSelect(fmt::format("SELECT throwIf(true, {})", quoteString(message)), "query of Iceberg view", context->getSettingsRef());
}

std::vector<String> parseIcebergViewDialects(std::string_view dialects)
{
    std::vector<String> result;
    size_t begin = 0;
    while (begin <= dialects.size())
    {
        size_t end = dialects.find(',', begin);
        if (end == std::string_view::npos)
            end = dialects.size();
        auto dialect = dialects.substr(begin, end - begin);
        while (!dialect.empty() && isWhitespaceASCII(dialect.front()))
            dialect.remove_prefix(1);
        while (!dialect.empty() && isWhitespaceASCII(dialect.back()))
            dialect.remove_suffix(1);
        if (!dialect.empty())
        {
            String lowercase(dialect);
            for (auto & c : lowercase)
                c = toLowerIfAlphaASCII(c);
            result.push_back(std::move(lowercase));
        }
        begin = end + 1;
    }
    return result;
}

IcebergViewDefinition buildIcebergViewDefinition(
    const Iceberg::ViewMetadata & metadata,
    const String & database_name,
    const String & view_name,
    const String & timezone_for_timestamptz,
    const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    const auto & version = metadata.getCurrentVersion();

    IcebergViewDefinition result;
    result.columns = metadata.getClickHouseSchema(version.schema_id, settings[Setting::allow_geo_types_in_iceberg], timezone_for_timestamptz);

    const String allowed_dialects = settings[Setting::iceberg_view_dialects];
    result.representation = version.findSQLRepresentation(parseIcebergViewDialects(allowed_dialects));
    if (!result.representation)
    {
        result.query = makeIcebergViewErrorQuery(
            fmt::format(
                "Iceberg view `{}` has no SQL representation in a dialect that ClickHouse runs. The current version of the view has {}. "
                "The setting `iceberg_view_dialects` allows: '{}'",
                view_name,
                describeRepresentations(version),
                allowed_dialects),
            context);
        return result;
    }

    try
    {
        try
        {
            result.inner_query = parseSelect(result.representation->sql, "SQL of Iceberg view", settings);
        }
        catch (Exception & e)
        {
            e.addMessage("while parsing the SQL of Iceberg view `{}` in dialect '{}' as ClickHouse SQL", view_name, result.representation->dialect);
            throw;
        }

        const String default_namespace = fmt::format("{}", fmt::join(version.default_namespace, "."));
        TableReferenceResolver resolver(database_name, view_name, default_namespace);
        resolver.visit(result.inner_query);
        result.referenced_tables = std::move(resolver.referenced_tables);

        result.query = wrapInnerQuery(result.inner_query->clone(), result.columns, view_name, settings);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            throw;
        result.inner_query = nullptr;
        result.referenced_tables.clear();
        result.query = makeIcebergViewErrorQuery(e.message(), context);
    }
    return result;
}

}

#endif
