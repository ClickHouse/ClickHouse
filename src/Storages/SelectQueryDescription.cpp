#include <Storages/SelectQueryDescription.h>

#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTWithElement.h>
#include <Interpreters/getTableExpressions.h>
#include <Interpreters/Context.h>

#include <unordered_map>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
extern const int QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW;
}

SelectQueryDescription::SelectQueryDescription(const SelectQueryDescription & other)
    : select_table_id(other.select_table_id)
    , select_query(other.select_query ? other.select_query->clone() : nullptr)
    , inner_query(other.inner_query ? other.inner_query->clone() : nullptr)
{
}

SelectQueryDescription & SelectQueryDescription::SelectQueryDescription::operator=(const SelectQueryDescription & other)
{
    if (&other == this)
        return *this;

    select_table_id = other.select_table_id;
    if (other.select_query)
        select_query = other.select_query->clone();
    else
        select_query.reset();

    if (other.inner_query)
        inner_query = other.inner_query->clone();
    else
        inner_query.reset();
    return *this;
}


namespace
{

/// A parenthesized operand of a set operation with a `SETTINGS` clause of its own keeps its
/// `ASTSelectWithUnionQuery` wrapper (see `ParserUnionQueryElement`): `SELECT ... UNION ALL (SELECT ... SETTINGS x = 1)`.
/// It is still a simple `SELECT`, and the clause stays on the `ASTSelectQuery`, so look through the wrapper.
ASTSelectQuery * getSimpleSelectQuery(const ASTPtr & operand)
{
    if (auto * query = operand->as<ASTSelectQuery>())
        return query;
    if (const auto * union_query = operand->as<ASTSelectWithUnionQuery>())
    {
        if (union_query->list_of_selects->children.size() == 1)
            return union_query->list_of_selects->children[0]->as<ASTSelectQuery>();
    }
    return nullptr;
}

/// The CTEs that a name can refer to at some place of the query: for every name, its declarations
/// from the outermost `WITH` clause to the innermost one.
using VisibleCTEs = std::unordered_map<String, std::vector<const ASTWithElement *>>;

VisibleCTEs addDeclaredCTEs(const ASTSelectQuery & query, VisibleCTEs visible)
{
    if (auto with = query.with())
    {
        for (const auto & child : with->children)
            if (const auto * with_element = child->as<ASTWithElement>())
                visible[with_element->name].push_back(with_element);
    }
    return visible;
}

/// The CTE that the first table expression refers to, if it is a name without a database that is declared as a CTE.
/// The declaration is removed from `visible`: inside its body the name is an outer CTE or a table.
const ASTWithElement * tryGetReferencedCTE(const ASTSelectQuery & query, VisibleCTEs & visible)
{
    auto db_and_table = getDatabaseAndTable(query, 0);
    if (!db_and_table || !db_and_table->database.empty())
        return nullptr;

    auto it = visible.find(db_and_table->table);
    if (it == visible.end())
        return nullptr;

    const auto * with_element = it->second.back();
    it->second.pop_back();
    if (it->second.empty())
        visible.erase(it);
    return with_element;
}

/// What the first table expression is: the body of a CTE for a reference to it, or as `extractTableExpression`.
ASTPtr extractFirstTableExpression(const ASTSelectQuery & query, VisibleCTEs & visible)
{
    if (const auto * with_element = tryGetReferencedCTE(query, visible))
        return with_element->subquery->children.at(0);
    return extractTableExpression(query, 0);
}

StorageID extractDependentTableFromSelectQuery(const ASTSelectQuery & query, const ContextPtr & context, const VisibleCTEs & enclosing)
{
    auto visible = addDeclaredCTEs(query, enclosing);

    auto table_expression = extractFirstTableExpression(query, visible);
    if (!table_expression)
        return StorageID::createEmpty();

    if (const auto * identifier = table_expression->as<ASTTableIdentifier>())
    {
        /// A stored definition has the database of every table. A name without one is a temporary table,
        /// or it is a table of the current database in a definition that was not written by the server.
        auto table_id = identifier->getTableId();
        bool is_temporary_table = !context->isGlobalContext() && context->getExternalTables().contains(table_id.table_name);
        if (table_id.database_name.empty() && !is_temporary_table)
            table_id.database_name = context->getCurrentDatabase();
        return StorageID(table_id.database_name, table_id.table_name);
    }

    auto * ast_select = table_expression->as<ASTSelectWithUnionQuery>();
    if (!ast_select)
        throw Exception(
            ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW,
            "StorageMaterializedView cannot be created from table functions ({})",
            table_expression->formatForErrorMessage());

    auto * inner_query = getSimpleSelectQuery(ast_select->list_of_selects->children.at(0));
    if (!inner_query)
        throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW support query with multiple simple UNION [ALL] only");

    return extractDependentTableFromSelectQuery(*inner_query, context, visible);
}


void checkAllowedQueries(const ASTSelectWithUnionQuery & select, const VisibleCTEs & enclosing)
{
    for (const auto & children : select.list_of_selects->children)
    {
        auto * query = getSimpleSelectQuery(children);

        if (query == nullptr)
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW support query with multiple simple UNION [ALL] only");

        if (query->prewhere() || query->final() || query->sampleSize())
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW cannot have PREWHERE, SAMPLE or FINAL.");

        auto visible = addDeclaredCTEs(*query, enclosing);
        ASTPtr subquery = extractFirstTableExpression(*query, visible);
        if (!subquery)
            return;

        if (const auto * ast_select_with_union = subquery->as<ASTSelectWithUnionQuery>())
        {
            checkAllowedQueries(*ast_select_with_union, visible);
        }
    }
}

}

SelectQueryDescription SelectQueryDescription::getSelectQueryFromASTForMatView(const ASTPtr & select, bool refreshable, ContextPtr context)
{
    SelectQueryDescription result;
    result.select_query = select->as<ASTSelectWithUnionQuery &>().clone();

    ASTSelectWithUnionQuery & query = result.select_query->as<ASTSelectWithUnionQuery &>();

    /// Skip all the checks, none of them apply to refreshable views.
    /// Don't assign select_table_id. This way no materialized view dependency gets registered,
    /// so data doesn't get pushed to the refreshable view on source table inserts.
    if (refreshable)
        return result;

    checkAllowedQueries(query, {});
    /// We trigger only for the first found table
    ASTSelectQuery & new_inner_query = *getSimpleSelectQuery(query.list_of_selects->children.at(0));
    /// Extracting first found table ID. The query is not changed: its table names have the database already.
    result.select_table_id = extractDependentTableFromSelectQuery(new_inner_query, context, {});
    result.inner_query = new_inner_query.clone();

    return result;
}

}
