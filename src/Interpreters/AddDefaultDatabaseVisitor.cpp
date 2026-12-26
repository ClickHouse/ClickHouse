#include <Interpreters/AddDefaultDatabaseVisitor.h>

#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/getTableExpressions.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Storages/IStorage.h>

namespace DB
{

struct AddDefaultDatabaseVisitor::TTLScopes::Inputs
{
    UnorderedMapWithMemoryTracking<const ASTTableExpression *, StorageMetadataHandle> snapshots;
    UnorderedMapWithMemoryTracking<const IAST *, QueryTreeNodePtr> matchers;

    /// The first branch of a set operation supplies its output names.
    static const ASTSelectQuery * getProjection(const ASTPtr & subquery)
    {
        auto * query = subquery.get();
        while (query)
        {
            if (auto * select = query->as<ASTSelectQuery>())
                return select;
            if (auto * union_query = query->as<ASTSelectWithUnionQuery>())
                query = union_query->list_of_selects.get();
            if (query->children.empty())
                break;
            query = query->children.front().get();
        }
        return nullptr;
    }

    /// Read metadata only for an ambiguous name. An unused `WITH` body may refer to a
    /// missing table. Do not execute subqueries or table functions to obtain their headers.
    bool hasTableColumn(
        const ASTTableExpression & source, const String & name, const Scope * asterisk, const ContextPtr & query_context)
    {
        if (!source.database_and_table_name)
            return false;
        const auto & identifier = source.database_and_table_name->as<ASTTableIdentifier &>();
        if (!identifier.compound() || identifier.isParam())
            return false;

        auto [it, inserted] = snapshots.try_emplace(&source);
        if (inserted)
        {
            if (auto table = DatabaseCatalog::instance().tryGetTable(identifier.getTableId(), query_context))
                it->second = table->getInMemoryMetadataPtr(query_context, false);
        }
        const auto & metadata = it->second;
        if (!metadata)
            return false;

        if (const auto * column = metadata->getColumns().tryGet(name))
        {
            if (!asterisk)
                return true;
            const auto kind = column->default_desc.kind;
            return kind == ColumnDefaultKind::Default
                || (kind == ColumnDefaultKind::Alias && asterisk->include_alias_columns)
                || (kind == ColumnDefaultKind::Materialized && asterisk->include_materialized_columns);
        }
        return (!asterisk || asterisk->include_virtual_columns) && metadata->virtuals.has(name);
    }

    /// Use the same column lists, patterns and `EXCEPT` rules as a `SELECT`. Building
    /// the matcher alone does not resolve or execute the surrounding query.
    const MatcherNode * getMatcher(const ASTPtr & column, const String & name, const ContextPtr & query_context)
    {
        if (!column->as<ASTAsterisk>() && !column->as<ASTQualifiedAsterisk>()
            && !column->as<ASTColumnsRegexpMatcher>() && !column->as<ASTColumnsListMatcher>()
            && !column->as<ASTQualifiedColumnsRegexpMatcher>() && !column->as<ASTQualifiedColumnsListMatcher>())
            return nullptr;

        auto [it, inserted] = matchers.try_emplace(column.get());
        if (inserted)
            it->second = buildQueryTree(column, query_context);
        auto & matcher = it->second->as<MatcherNode &>();
        if (!matcher.isMatchingColumn(name))
            return nullptr;
        for (const auto & transformer : matcher.getColumnTransformers().getNodes())
            if (const auto * except = transformer->as<ExceptColumnTransformerNode>(); except && except->isColumnMatching(name))
                return nullptr;
        return &matcher;
    }

    static bool matchesSource(const MatcherNode & matcher, const ASTTableExpression & source)
    {
        if (!matcher.isQualified())
            return true;

        const auto & identifier = matcher.getQualifiedIdentifier();
        DatabaseAndTableWithAlias qualifier;
        qualifier.table = identifier.back();
        if (identifier.getPartsSize() == 2)
            qualifier.database = identifier.front();
        return qualifier.satisfies(DatabaseAndTableWithAlias(source), true);
    }
};

void AddDefaultDatabaseVisitor::visitTableTTL(ASTPtr & ast, const ContextPtr & context, const String & database_name, ExpandedASTBudget & budget)
{
    /// A stored `TTL` uses server settings and cannot depend on temporary tables of the session.
    /// Leave CTE references to the analyzer. Copying just the body would discard the column
    /// aliases and `MATERIALIZED` on the `WITH` element.
    TTLScopes::Inputs inputs;
    TTLScopes scopes(inputs);
    ApplyWithSubqueryVisitor::visit(ast, context->getGlobalContext(), budget, &scopes);
    AddDefaultDatabaseVisitor visitor(context, database_name);
    visitor.external_tables.clear();
    visitor.unexpanded_with = &scopes;
    /// Bind `FROM` first. Even a later subquery can supply columns through `SELECT *`.
    visitor.visit(ast);
    scopes.collecting_tables = false;
    visitor.visit(ast);
}

/// In `x IN vals` a source column takes precedence over a table. Follow `*` through
/// derived tables and CTEs without expanding their bodies or following cycles.
bool AddDefaultDatabaseVisitor::hasSourceColumn(const String & name) const
{
    using Input = std::pair<const ASTSelectQuery *, const MatcherNode *>;
    VectorWithMemoryTracking<Input> pending;
    for (const auto * scope = expression_aliases; scope; scope = scope->parent)
        if (scope->select && scope->select->tables())
            pending.emplace_back(scope->select, nullptr);

    auto & inputs = unexpanded_with->inputs;
    UnorderedSetWithMemoryTracking<const IAST *> visited;
    while (!pending.empty())
    {
        const auto [select, matcher] = pending.back();
        pending.pop_back();
        for (const auto * source : getTableExpressions(*select))
        {
            if (matcher && !TTLScopes::Inputs::matchesSource(*matcher, *source))
                continue;

            auto subquery = source->subquery;
            auto columns = source->column_aliases;
            if (auto it = unexpanded_with->cte_sources.find(source); it != unexpanded_with->cte_sources.end())
            {
                subquery = it->second->subquery;
                if (!columns)
                    columns = it->second->aliases;
            }

            if (!subquery && !columns)
            {
                const auto * asterisk = matcher && matcher->isAsteriskMatcher() ? &unexpanded_with->scopes.at(select) : nullptr;
                if (inputs.hasTableColumn(*source, name, asterisk, context))
                    return true;
                continue;
            }

            /// A derived table cannot see its own output while defining it. An explicit
            /// column list replaces the names of the underlying projection.
            if (subquery && unexpanded_with->active_subqueries.contains(subquery.get()))
                continue;
            const auto * projection = columns ? nullptr : TTLScopes::Inputs::getProjection(subquery);
            if (projection)
                columns = projection->select();
            if (!columns)
                continue;

            for (const auto & column : columns->children)
            {
                if (auto alias = column->tryGetAlias(); !alias.empty())
                {
                    if (alias == name)
                        return true;
                }
                else if (const auto * identifier = column->as<ASTIdentifier>())
                {
                    if (identifier->shortName() == name)
                        return true;
                }
                else if (projection && visited.emplace(column.get()).second)
                {
                    if (const auto * nested_matcher = inputs.getMatcher(column, name, context))
                        pending.emplace_back(projection, nested_matcher);
                }
            }
        }
    }
    return false;
}

}
