#include <Storages/SelectQueryDescription.h>

#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Interpreters/getTableExpressions.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Context.h>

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

StorageID extractDependentTableFromSelectQuery(const ASTSelectQuery & query)
{
    if (auto db_and_table = getDatabaseAndTable(query, 0))
    {
        return StorageID(db_and_table->database, db_and_table->table/*, db_and_table->uuid*/);
    }
    if (auto subquery = extractTableExpression(query, 0))
    {
        auto * ast_select = subquery->as<ASTSelectWithUnionQuery>();
        if (!ast_select)
            throw Exception(
                ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW,
                "StorageMaterializedView cannot be created from table functions ({})",
                subquery->formatForErrorMessage());

        auto * inner_query = getSimpleSelectQuery(ast_select->list_of_selects->children.at(0));
        if (!inner_query)
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW support query with multiple simple UNION [ALL] only");

        return extractDependentTableFromSelectQuery(*inner_query);
    }
    return StorageID::createEmpty();
}


void checkAllowedQueries(const ASTSelectWithUnionQuery & select, bool stop_at_select_without_table = true)
{
    for (const auto & children : select.list_of_selects->children)
    {
        auto * query = getSimpleSelectQuery(children);

        if (query == nullptr)
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW support query with multiple simple UNION [ALL] only");

        if (query->prewhere() || query->final() || query->sampleSize())
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "MATERIALIZED VIEW cannot have PREWHERE, SAMPLE or FINAL.");

        ASTPtr subquery = extractTableExpression(*query, 0);
        if (!subquery)
        {
            if (stop_at_select_without_table)
                return;
            continue;
        }

        if (const auto * ast_select_with_union = subquery->as<ASTSelectWithUnionQuery>())
        {
            checkAllowedQueries(*ast_select_with_union);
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

    checkAllowedQueries(query);
    AddDefaultDatabaseVisitor(context, context->getCurrentDatabase()).visit(query);

    const auto & selects = query.list_of_selects->children;
    const auto & first_select = *getSimpleSelectQuery(selects.at(0));
    /// We trigger only for the first found table
    result.select_table_id = extractDependentTableFromSelectQuery(first_select);
    /// `pushOrderByIntoView` takes a union of one `SELECT` for the query of an ordinary view.
    result.inner_query = selects.size() == 1 ? first_select.clone() : result.select_query->clone();

    return result;
}

void SelectQueryDescription::checkNewDefinition() const
{
    /// No INSERT triggers a view without a source table.
    if (select_table_id)
        checkAllowedQueries(select_query->as<const ASTSelectWithUnionQuery &>(), /*stop_at_select_without_table=*/ false);
}

}
