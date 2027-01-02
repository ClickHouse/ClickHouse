#include <Interpreters/ColumnAliasesVisitor.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <DataTypes/NestedUtils.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <IO/WriteHelpers.h>
#include <Common/checkStackSize.h>

#include <algorithm>

namespace DB
{

namespace
{

void collectNames(const IAST & ast, NameSet & names)
{
    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        names.insert(identifier->name());
        if (identifier->compound())
            names.insert(identifier->name_parts.front());
    }

    if (auto alias = ast.tryGetAlias(); !alias.empty())
        names.insert(alias);

    for (const auto & child : ast.children)
        collectNames(*child, names);
}

/// The aliases declared in @ast outside nested lambdas.
void collectScopeAliases(const IAST & ast, NameSet & aliases)
{
    if (auto alias = ast.tryGetAlias(); !alias.empty())
        aliases.insert(std::move(alias));

    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
        return;

    for (const auto & child : ast.children)
        collectScopeAliases(*child, aliases);
}

void addAlias(std::unordered_map<String, size_t> & aliases, const String & name)
{
    ++aliases[name];
}

void removeAlias(std::unordered_map<String, size_t> & aliases, const String & name)
{
    auto it = aliases.find(name);
    if (it == aliases.end())
        return;

    --it->second;
    if (it->second == 0)
        aliases.erase(it);
}

/// Adds the aliases one lambda body declares to @aliases, once each, and lists them in @added.
void addScopeAliases(const IAST & body, std::unordered_map<String, size_t> & aliases, Names & added)
{
    NameSet scope;
    collectScopeAliases(body, scope);
    for (const auto & name : scope)
    {
        addAlias(aliases, name);
        added.push_back(name);
    }
}

/// A quoted `k.a` is never a field of a lambda parameter `k`, but it becomes `getSubcolumn(k, 'a')` later.
String quotedSubcolumnParent(const String & name)
{
    return Nested::splitName(name).first;
}

/// The names @ast reads from its enclosing scope; names bound to its own lambda parameters are left out.
void collectFreeNames(const IAST & ast, const ColumnsDescription & columns, NameSet & bound, NameSet & names)
{
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
    {
        Names added;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            if (bound.insert(name).second)
                added.push_back(std::move(name));

        collectFreeNames(*function->arguments->children[1], columns, bound, names);

        for (const auto & name : added)
            bound.erase(name);
        return;
    }

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        const auto & name = identifier->name();
        if (!bound.contains(name) && !(identifier->compound() && bound.contains(identifier->name_parts.front())))
        {
            names.insert(name);
            /// An ALIAS named `p.f` is expanded, so it does not read `p`.
            const auto * column = columns.tryGet(name);
            if (identifier->compound() && (!column || column->default_desc.kind != ColumnDefaultKind::Alias))
                names.insert(identifier->name_parts.front());
            else if (!column)
                names.insert(quotedSubcolumnParent(name));
        }
    }

    for (const auto & child : ast.children)
        collectFreeNames(*child, columns, bound, names);
}

/// The free names the ALIAS definitions reachable from @ast bring along when expanded, and the columns of its quoted subcolumns.
/// An identifier bound to a lambda parameter or to an alias of an enclosing lambda body is not an ALIAS reference.
void collectReachableAliasNames(
    const IAST & ast, const ColumnAliasesMatcher::Data & data, NameSet & bound, std::unordered_map<String, size_t> & aliases,
    NameSet & names, NameSet & visited, bool lift = true)
{
    /// Inside the expression of `expr AS a` the name `a` is the column.
    if (auto alias = ast.tryGetAlias(); lift && !alias.empty() && aliases.contains(alias))
    {
        removeAlias(aliases, alias);
        collectReachableAliasNames(ast, data, bound, aliases, names, visited, /*lift=*/ false);
        addAlias(aliases, alias);
        return;
    }

    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
    {
        Names added;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            if (bound.insert(name).second)
                added.push_back(std::move(name));

        Names added_aliases;
        addScopeAliases(*function->arguments->children[1], aliases, added_aliases);

        collectReachableAliasNames(*function->arguments->children[1], data, bound, aliases, names, visited);

        for (const auto & name : added)
            bound.erase(name);
        for (const auto & name : added_aliases)
            removeAlias(aliases, name);
        return;
    }

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        const auto & name = identifier->name();
        if (bound.contains(name) || aliases.contains(name)
            || (identifier->compound() && bound.contains(identifier->name_parts.front())))
            return;

        if (!data.columns.has(name))
        {
            if (!identifier->compound())
                names.insert(quotedSubcolumnParent(name));
            return;
        }

        const auto & column = data.columns.get(name);
        if (column.default_desc.kind != ColumnDefaultKind::Alias || !column.default_desc.expression || !visited.insert(name).second)
            return;

        names.insert(name);

        const auto & definition = *column.default_desc.expression;
        NameSet table_scope;
        std::unordered_map<String, size_t> table_aliases;
        collectFreeNames(definition, data.columns, table_scope, names);
        collectReachableAliasNames(definition, data, table_scope, table_aliases, names, visited);
        return;
    }

    for (const auto & child : ast.children)
        collectReachableAliasNames(*child, data, bound, aliases, names, visited);
}

/// Renames the references to the lambda parameter @from. @parameters are those of the same lambda, @nested of the lambdas inside it.
/// An identifier belongs to the innermost lambda with a parameter of its whole name or of its first part; there the whole name goes first.
void renameBoundIdentifiers(ASTPtr & ast, const String & from, const String & to, const NameSet & parameters, const NameSet & nested = {})
{
    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
    {
        NameSet visible = nested;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            visible.insert(std::move(name));

        renameBoundIdentifiers(function->arguments->children[1], from, to, parameters, visible);
        return;
    }

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const auto & name = identifier->name();
        auto parts = identifier->name_parts;
        if (nested.contains(name) || (identifier->compound() && nested.contains(parts.front())))
            return;

        if (name == from)
            parts = {to};
        else if (identifier->compound() && parts.front() == from && !parameters.contains(name))
            parts.front() = to;
        else
            return;

        auto renamed = make_intrusive<ASTIdentifier>(std::move(parts));
        renamed->setAlias(identifier->tryGetAlias());
        ast = std::move(renamed);
        return;
    }

    for (auto & child : ast->children)
        renameBoundIdentifiers(child, from, to, parameters, nested);
}

void renameCapturingParameters(ASTFunction & lambda, ColumnAliasesMatcher::Data & data)
{
    auto parameters = RequiredSourceColumnsMatcher::extractNamesFromLambda(lambda);
    auto & body = lambda.arguments->children[1];

    NameSet bound = data.private_aliases;
    auto aliases = data.lambda_aliases;
    NameSet capturable;
    NameSet visited;
    collectReachableAliasNames(lambda, data, bound, aliases, capturable, visited);

    if (std::ranges::none_of(parameters, [&](const auto & parameter) { return capturable.contains(parameter); }))
        return;

    NameSet taken = capturable;
    collectNames(lambda, taken);
    /// The aliases an expanded definition declares end up in the lambda body.
    for (const auto & name : visited)
        collectNames(*data.columns.get(name).default_desc.expression, taken);

    for (auto & parameter : lambda.arguments->children[0]->as<ASTFunction &>().arguments->children)
    {
        auto & identifier = parameter->as<ASTIdentifier &>();
        const String name = identifier.name();
        if (!capturable.contains(name))
            continue;

        String fresh;
        for (size_t n = 1;; ++n)
        {
            fresh = name + "_" + toString(n);
            if (!taken.contains(fresh) && !data.columns.has(fresh))
                break;
        }

        taken.insert(fresh);
        renameBoundIdentifiers(body, name, fresh, {parameters.begin(), parameters.end()});
        identifier.setShortName(fresh);
    }
}

/// Visits @ast in the order of `ColumnAliasesMatcher::Visitor`, but lifts an alias of `lambda_aliases`
/// while visiting its own `expr AS a`: there the name is the column.
void visitLambdaScope(ASTPtr & ast, ColumnAliasesMatcher::Data & data)
{
    checkStackSize();

    auto alias = ast->tryGetAlias();
    const bool own_alias = !alias.empty() && data.lambda_aliases.contains(alias);
    if (own_alias)
        removeAlias(data.lambda_aliases, alias);

    for (auto & child : ast->children)
    {
        if (!ColumnAliasesMatcher::needChildVisit(ast, child, data))
            continue;

        IAST * old_child = child.get();
        visitLambdaScope(child, data);
        if (child.get() != old_child)
            ast->updatePointerToChild(old_child, child);
    }

    ColumnAliasesMatcher::visit(ast, data);

    if (own_alias)
        addAlias(data.lambda_aliases, alias);
}

}

bool ColumnAliasesMatcher::needChildVisit(const ASTPtr & node, const ASTPtr &, const Data & data)
{
    if (data.excluded_nodes.contains(node.get()))
        return false;

    if (const auto * f = node->as<ASTFunction>())
    {
        /// "lambda" visits children itself.
        if (f->name == "lambda")
            return false;
    }

    return !(node->as<ASTTableExpression>()
            || node->as<ASTSubquery>()
            || node->as<ASTArrayJoin>());
}

void ColumnAliasesMatcher::visit(ASTPtr & ast, Data & data)
{
    if (auto * func = ast->as<ASTFunction>())
        visit(*func, ast, data);
    else if (auto * ident = ast->as<ASTIdentifier>())
        visit(*ident, ast, data);
}

void ColumnAliasesMatcher::visit(ASTFunction & node, ASTPtr & /*ast*/, Data & data)
{
    /// Do not add formal parameters of the lambda expression
    if (node.name == "lambda")
    {
        if (data.rename_lambda_parameters)
            renameCapturingParameters(node, data);

        Names local_aliases;
        auto names_from_lambda = RequiredSourceColumnsMatcher::extractNamesFromLambda(node);
        for (const auto & name : names_from_lambda)
        {
            if (data.private_aliases.insert(name).second)
            {
                local_aliases.push_back(name);
            }
        }
        /// visit child with masked local aliases
        Names body_aliases;
        if (data.rename_lambda_parameters)
        {
            addScopeAliases(*node.arguments->children[1], data.lambda_aliases, body_aliases);
            visitLambdaScope(node.arguments->children[1], data);
        }
        else
        {
            Visitor(data).visit(node.arguments->children[1]);
        }
        for (const auto & name : local_aliases)
            data.private_aliases.erase(name);
        for (const auto & name : body_aliases)
            removeAlias(data.lambda_aliases, name);
    }
}

void ColumnAliasesMatcher::visit(ASTIdentifier & node, ASTPtr & ast, Data & data)
{
    if (auto column_name = IdentifierSemantic::getColumnName(node))
    {
        if (data.array_join_result_columns.contains(*column_name) || data.array_join_source_columns.contains(*column_name)
            || data.private_aliases.contains(*column_name) || data.lambda_aliases.contains(*column_name)
            || !data.columns.has(*column_name))
            return;

        /// A field of a lambda argument, such as `z.v` in `arrayExists(z -> z.v = 'a', arr)`, is resolved through
        /// the argument before any column, so it must not be replaced by an `ALIAS` column that happens to be named `z.v`.
        if (node.compound() && data.private_aliases.contains(node.name_parts.front()))
            return;

        const auto & col = data.columns.get(*column_name);
        if (col.default_desc.kind == ColumnDefaultKind::Alias)
        {
            auto alias = node.tryGetAlias();
            auto alias_expr = col.default_desc.expression->clone();
            auto original_column = alias_expr->getColumnName();
            // If expanded alias is used in array join, avoid expansion, otherwise the column will be mis-array joined
            if (data.array_join_result_columns.contains(original_column) || data.array_join_source_columns.contains(original_column))
                return;
            ast = addTypeConversionToAST(std::move(alias_expr), col.type->getName(), data.columns.getAll(), data.context);
            // We need to set back the original column name, or else the process of naming resolution will complain.
            if (!alias.empty())
                ast->setAlias(alias);
            else
                ast->setAlias(*column_name);

            data.changed = true;
            // revisit ast to track recursive alias columns
            if (!data.rename_lambda_parameters)
            {
                Visitor(data).visit(ast);
                return;
            }

            /// The definition is written at table scope, where the parameters and aliases of the lambdas around it are not visible.
            auto enclosing_parameters = std::exchange(data.private_aliases, {});
            auto enclosing_aliases = std::exchange(data.lambda_aliases, {});
            Visitor(data).visit(ast);
            data.private_aliases = std::move(enclosing_parameters);
            data.lambda_aliases = std::move(enclosing_aliases);
        }
    }
}


}
