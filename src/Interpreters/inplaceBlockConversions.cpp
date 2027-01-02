#include <Interpreters/inplaceBlockConversions.h>

#include <unordered_set>
#include <functional>
#include <utility>

#include <Core/Block.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWithAlias.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnQBit.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Functions/FunctionFactory.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageDummy.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>

#include <Planner/CollectTableExpressionData.h>
#include <Planner/Utils.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool prefer_column_name_to_alias;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// Whether `type` declares the subcolumn `subcolumn_name`, as opposed to resolving it dynamically from the data
/// (a path of a `JSON` column, a key of a `Map`). These are the subcolumns that `ColumnsDescription` lists.
bool hasDeclaredSubcolumn(const DataTypePtr & type, std::string_view subcolumn_name)
{
    bool found = false;
    IDataType::forEachSubcolumn([&](const auto &, const auto & name, const auto &)
    {
        if (name == subcolumn_name)
            found = true;
    }, ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type));
    return found;
}

}

/// Finds the column of the table that owns the subcolumn `name`, and the name of the subcolumn inside it.
/// Several columns may own a subcolumn with the same full name, e.g. `x.n.v` is a subcolumn of both
/// `x Tuple(n Tuple(v UInt8))` and `` `x.n` Tuple(v UInt8) ``. The owner is the one that `ColumnsDescription::tryGetColumn`
/// finds, i.e. the column that a `SELECT` from the table reads (the first of them in the table). A subcolumn that the
/// type of a column declares takes precedence over one that a column resolves dynamically, as there: next to a `JSON`
/// column `a` and a `Tuple` column `a.x`, `a.x.y` is the element `y` of `a.x`, not the path `x.y` of `a`. Among the
/// dynamic ones, the owner is the shortest prefix that names a column with such a subcolumn. The choice must not depend
/// on the set of columns in the block, otherwise the same default expression would read different columns for
/// different inserts.
/// An `ALIAS` column owns its subcolumns as well: it is never in the block, and it is computed by its expression as
/// any other missing column. So does an `EPHEMERAL` column, which is an input of the default expressions.
/// A default expression cannot depend on the column it defines, so the defined column (`defined_column`, if not empty)
/// is not considered an owner: e.g. in the default of `c Tuple(n Tuple(x UInt8))` the reference `c.n.x` is bound to
/// the column `` `c.n` Tuple(x UInt8) `` if there is one. The defined column is returned only when no other column owns
/// the subcolumn, so that such a self-reference can be detected (it can never be evaluated).
std::optional<std::pair<String, String>> tryGetColumnOwningSubcolumn(
    const ColumnsDescription & columns, const String & name, const String & defined_column)
{
    if (auto subcolumn = columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), name);
        subcolumn && subcolumn->isSubcolumn() && subcolumn->getNameInStorage() != defined_column)
        return std::pair{subcolumn->getNameInStorage(), subcolumn->getSubcolumnName()};

    /// The subcolumn is not declared, or the column that declares it first is the defined column.
    std::optional<std::pair<String, String>> defined_column_owner;
    for (bool declared_only : {true, false})
    {
        for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
        {
            auto column = columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All), String(column_name));
            if (!column || !column->type->tryGetSubcolumnType(subcolumn_name))
                continue;

            if (declared_only && !hasDeclaredSubcolumn(column->type, subcolumn_name))
                continue;

            if (!defined_column.empty() && column_name == defined_column)
            {
                if (!defined_column_owner)
                    defined_column_owner.emplace(String(column_name), String(subcolumn_name));
                continue;
            }

            return std::pair{String(column_name), String(subcolumn_name)};
        }
    }
    return defined_column_owner;
}

namespace
{

/// Whether more than one column of the table, other than `defined_column`, owns the subcolumn `name`
/// (see `tryGetColumnOwningSubcolumn`): e.g. `x.n.v` is owned by both `x Tuple(n Tuple(v UInt8))` and
/// `` `x.n` Tuple(v UInt8) ``.
bool isSubcolumnOwnedBySeveralColumns(const ColumnsDescription & columns, const String & name, const String & defined_column)
{
    size_t owners = 0;
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        if (!defined_column.empty() && column_name == defined_column)
            continue;

        auto column = columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All), String(column_name));
        if (!column || !column->type->tryGetSubcolumnType(subcolumn_name))
            continue;
        ++owners;
        if (owners > 1)
            return true;
    }
    return false;
}

/// Names bound in a default expression itself, which shadow the columns of the table:
/// aliases of expressions (visible in the whole expression, or in the body of the lambda they are in)
/// and parameters of lambdas (visible in their bodies).
using BoundNames = std::unordered_set<String>;

/// Collects the aliases of the expressions of `ast` outside of the lambdas in it: the aliases in the body of a lambda
/// are visible only in that lambda (see `collectLambdaBodyAliases`). The alias of a lambda itself is collected.
void collectExpressionAliases(const ASTPtr & ast, BoundNames & aliases)
{
    /// A subquery has its own scope.
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(ast.get()))
    {
        String alias = with_alias->tryGetAlias();
        if (!alias.empty())
            aliases.insert(std::move(alias));
    }

    if (const auto * function = ast->as<ASTFunction>();
        function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        return;

    for (const auto & child : ast->children)
        collectExpressionAliases(child, aliases);
}

/// Whether an identifier may be bound to a name of the expression rather than to a column of the table.
/// An identifier is bound by its whole name or by its leading parts, e.g. `x.n.v` is bound to the lambda parameter `x`.
bool isBoundInExpression(const ASTIdentifier & identifier, const BoundNames & bound_names)
{
    if (bound_names.empty())
        return false;

    String prefix;
    for (const auto & part : identifier.name_parts)
    {
        if (!prefix.empty())
            prefix += '.';
        prefix += part;
        if (bound_names.contains(prefix))
            return true;
    }
    return bound_names.contains(identifier.name());
}

/// Returns the parameters of a lambda, or nullptr if the function is not a well-formed lambda.
const ASTs * tryGetLambdaParameters(const ASTFunction & function)
{
    if (function.name != "lambda" || !function.arguments || function.arguments->children.size() != 2)
        return nullptr;

    const auto * parameters = function.arguments->children[0]->as<ASTFunction>();
    if (!parameters || parameters->name != "tuple" || !parameters->arguments)
        return nullptr;

    return &parameters->arguments->children;
}

/// Calls `callback(ast, identifier)` for every identifier of a default expression that is not bound to an alias
/// or to a lambda parameter of the expression itself, i.e. may reference a column of the table or its subcolumn.
/// The callback may replace `ast`. Subqueries have their own scope and are not visited.
template <typename Callback>
void forEachUnboundIdentifier(ASTPtr & ast, const BoundNames & bound_names, Callback && callback)
{
    /// A subquery has its own scope.
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTTableIdentifier>())
        return;

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (!isBoundInExpression(*identifier, bound_names))
            callback(ast, *identifier);
        return;
    }

    if (const auto * function = ast->as<ASTFunction>())
    {
        if (const auto * parameters = tryGetLambdaParameters(*function))
        {
            /// Do not visit the declarations of the parameters, and let them and the aliases in the body
            /// shadow the columns in the body.
            BoundNames body_bound_names = bound_names;
            for (const auto & parameter : *parameters)
                if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                    body_bound_names.insert(parameter_identifier->name());
            collectExpressionAliases(function->arguments->children[1], body_bound_names);

            forEachUnboundIdentifier(function->arguments->children[1], body_bound_names, callback);
            return;
        }
    }

    for (auto & child : ast->children)
        forEachUnboundIdentifier(child, bound_names, callback);
}

template <typename Callback>
void forEachUnboundIdentifier(ASTPtr & ast, Callback && callback)
{
    BoundNames aliases;
    collectExpressionAliases(ast, aliases);
    forEachUnboundIdentifier(ast, aliases, callback);
}

}

std::vector<std::pair<String, String>> getReferencesToSubcolumns(
    const ASTPtr & expression, const ColumnsDescription & columns, const String & defined_column)
{
    std::vector<std::pair<String, String>> references;
    auto ast = expression->clone();

    /// The defaults of the columns are calculated together and share one scope of aliases (see `OtherDefaultsScope`),
    /// so an alias defined in the default of another column may bind the identifier as well.
    BoundNames aliases;
    collectExpressionAliases(ast, aliases);
    for (const auto & column : columns)
        if (column.name != defined_column && column.default_desc.expression)
            collectExpressionAliases(column.default_desc.expression, aliases);

    forEachUnboundIdentifier(ast, aliases, [&](ASTPtr &, const ASTIdentifier & identifier)
    {
        /// An exact column name takes precedence over a subcolumn.
        const String & name = identifier.name();
        if (columns.has(name))
            return;

        if (auto owner = tryGetColumnOwningSubcolumn(columns, name, defined_column))
            references.emplace_back(name, std::move(owner->first));
    });
    return references;
}

namespace
{

/// The parameters of `lambda(tuple(x, y), body)`, see `RequiredSourceColumnsMatcher`.
std::vector<ASTPtr *> getLambdaParameters(ASTFunction & lambda)
{
    std::vector<ASTPtr *> res;
    auto & parameters = lambda.arguments->children[0];
    if (auto * parameters_tuple = parameters->as<ASTFunction>(); parameters_tuple && parameters_tuple->arguments)
    {
        for (auto & parameter : parameters_tuple->arguments->children)
            if (parameter->as<ASTIdentifier>())
                res.push_back(&parameter);
    }
    else if (parameters->as<ASTIdentifier>())
        res.push_back(&parameters);
    return res;
}

ASTFunction * tryGetLambda(const ASTPtr & ast)
{
    auto * function = ast->as<ASTFunction>();
    if (function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        return function;
    return nullptr;
}

/// The aliases of the expressions in the body of a lambda. The analyzer resolves an identifier in the body of a lambda
/// to such an alias before the columns, wherever the alias is in the body. The aliases in the body of a nested lambda
/// are visible only in that lambda, see `QueryExpressionsAliasVisitor`.
void collectLambdaBodyAliases(const ASTPtr & ast, NameSet & aliases)
{
    checkStackSize();

    if (auto alias = ast->tryGetAlias(); !alias.empty())
        aliases.insert(alias);

    if (tryGetLambda(ast))
        return;

    for (const auto & child : ast->children)
        collectLambdaBodyAliases(child, aliases);
}

/// The aliases of the lambdas in the body of a lambda, and the aliases of the short identifiers there with the names
/// of these identifiers.
void collectCallableAliasCandidates(
    const ASTPtr & ast, NameSet & lambda_aliases, std::vector<std::pair<String, String>> & identifier_aliases)
{
    checkStackSize();

    if (tryGetLambda(ast))
    {
        if (auto alias = ast->tryGetAlias(); !alias.empty())
            lambda_aliases.insert(alias);
        return;
    }

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (auto alias = ast->tryGetAlias(); !alias.empty() && !identifier->compound())
            identifier_aliases.emplace_back(alias, identifier->name());
        return;
    }

    for (const auto & child : ast->children)
        collectCallableAliasCandidates(child, lambda_aliases, identifier_aliases);
}

/// The callable aliases in the body of a lambda. Only such an alias is found by the name of a function call:
/// the alias of a lambda (`((x -> x + 1) AS f, f(1))`) or of a short identifier that refers to a callable alias
/// (`(f AS g, g(1))`), see `QueryExpressionsAliasVisitor::updateAliasesIfNeeded`
/// and `IdentifierResolver::tryResolveIdentifierFromExpressionArguments`. The alias of an identifier that refers to
/// a value (`(v AS g)` with a parameter `v`) is not callable, so it does not hide a callable alias `g` of an outer lambda.
/// As a function, an identifier in the body refers to a callable alias in the body first, and then to a name around
/// the lambda, which is callable if it is in `outer_callable_names`: the parameters of the lambda are values, so the
/// function lookup skips them (see `IdentifierResolver::tryResolveIdentifierFromExpressionArguments`).
void collectLambdaBodyLambdaAliases(const ASTPtr & body, NameSet & aliases, const NameSet & outer_callable_names = {})
{
    std::vector<std::pair<String, String>> identifier_aliases;
    collectCallableAliasCandidates(body, aliases, identifier_aliases);

    bool changed = true;
    while (changed)
    {
        changed = false;
        for (const auto & [alias, identifier_name] : identifier_aliases)
        {
            if (aliases.contains(alias))
                continue;

            /// A function call is not resolved to a parameter or to an alias of a value (`0 AS f`), so the alias of
            /// such a name `f` as a function refers to a callable name `f` around the lambda.
            bool is_callable = aliases.contains(identifier_name) || outer_callable_names.contains(identifier_name);

            if (is_callable)
            {
                aliases.insert(alias);
                changed = true;
            }
        }
    }
}

/// The callable names visible in the body of a lambda: its callable aliases (`body_callable_aliases`) and the callable
/// names around it (`outer_callable_names`). A parameter or an alias of a value with the same name does not hide a
/// callable name around the lambda, because the function lookup skips the values.
NameSet getCallableNamesInLambdaBody(const NameSet & outer_callable_names, const NameSet & body_callable_aliases)
{
    NameSet res = outer_callable_names;
    res.insert(body_callable_aliases.begin(), body_callable_aliases.end());
    return res;
}

void renameLambdaBodyAliases(ASTPtr & ast, const String & old_name, const String & new_name)
{
    checkStackSize();

    if (ast->tryGetAlias() == old_name)
        ast->setAlias(new_name);

    if (tryGetLambda(ast))
        return;

    for (auto & child : ast->children)
        renameLambdaBodyAliases(child, old_name, new_name);
}

/// The names that a lambda binds in its body: its parameters and the aliases of the expressions in its body.
NameSet getLambdaBoundNames(ASTFunction & lambda)
{
    NameSet res;
    for (const auto * parameter : getLambdaParameters(lambda))
        res.insert((*parameter)->as<ASTIdentifier &>().name());
    collectLambdaBodyAliases(lambda.arguments->children[1], res);
    return res;
}

/// An identifier refers to a parameter of a lambda by its full name or by its first part (`p.1` is an element of
/// the parameter `p`), see `IdentifierResolver::tryResolveIdentifierFromExpressionArguments`.
/// The quoted `p.x` is one part, so it does not refer to the parameter `p`.
/// The same holds for an alias in the body of a lambda.
bool isLambdaParameterReference(const ASTIdentifier & identifier, const NameSet & lambda_parameters)
{
    return lambda_parameters.contains(identifier.name())
        || (identifier.compound() && lambda_parameters.contains(identifier.name_parts.front()));
}

void replaceIdentifier(ASTPtr & ast, std::vector<String> && name_parts)
{
    auto alias = ast->tryGetAlias();
    ast = make_intrusive<ASTIdentifier>(std::move(name_parts));
    if (!alias.empty())
        ast->setAlias(alias);
}

bool hasFreeReference(const ASTPtr & ast, const String & name, const NameSet & lambda_parameters)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
        return identifier->name() == name && !isLambdaParameterReference(*identifier, lambda_parameters);

    if (auto * lambda = tryGetLambda(ast))
    {
        NameSet parameters = lambda_parameters;
        parameters.merge(getLambdaBoundNames(*lambda));
        return hasFreeReference(lambda->arguments->children[1], name, parameters);
    }

    return std::ranges::any_of(ast->children, [&](const ASTPtr & child) { return hasFreeReference(child, name, lambda_parameters); });
}

/// Collect the names that a fresh name must not collide with: the identifiers and the aliases of the expressions.
void collectIdentifierNames(const ASTPtr & ast, NameSet & names)
{
    checkStackSize();

    if (auto alias = ast->tryGetAlias(); !alias.empty())
        names.insert(alias);

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        names.insert(identifier->name());
        names.insert(identifier->name_parts.front());
        return;
    }

    /// The name of a function call may refer to the alias of a lambda.
    if (const auto * function = ast->as<ASTFunction>())
        names.insert(function->name);

    for (const auto & child : ast->children)
        collectIdentifierNames(child, names);
}

bool isCalledInScope(const ASTPtr & body, NameSet names, const NameSet & other_callable_names);

bool isCalledInScopeImpl(const ASTPtr & ast, const NameSet & names, const NameSet & other_callable_names)
{
    checkStackSize();

    if (auto * lambda = tryGetLambda(ast))
    {
        /// A callable alias of the nested lambda hides a name with the same name around it, also when it refers to
        /// another callable name (`(f AS g)` in `x -> arraySum(arrayMap((f AS g), [x])) + g(1)`).
        const auto & body = lambda->arguments->children[1];
        NameSet hiding_aliases;
        collectLambdaBodyLambdaAliases(body, hiding_aliases, other_callable_names);
        NameSet body_names;
        for (const auto & name : names)
            if (!hiding_aliases.contains(name))
                body_names.insert(name);
        if (body_names.empty())
            return false;
        return isCalledInScope(body, std::move(body_names), getCallableNamesInLambdaBody(other_callable_names, hiding_aliases));
    }

    if (const auto * function = ast->as<ASTFunction>(); function && names.contains(function->name))
        return true;

    return std::ranges::any_of(ast->children, [&](const ASTPtr & child) { return isCalledInScopeImpl(child, names, other_callable_names); });
}

/// Whether a function is called in `body`, the body of a lambda or a whole expression, by one of the callable names
/// `names` visible there: directly, or through an alias of an identifier (`(g AS abs) + abs(-2)` calls `g`), also in
/// the nested lambdas. `other_callable_names` are the other callable names visible in `body`: an alias of a nested
/// lambda that refers to one of them is another callable, which hides a name of `names` in that lambda.
bool isCalledInScope(const ASTPtr & body, NameSet names, const NameSet & other_callable_names)
{
    NameSet lambda_aliases;
    std::vector<std::pair<String, String>> identifier_aliases;
    collectCallableAliasCandidates(body, lambda_aliases, identifier_aliases);

    bool changed = true;
    while (changed)
    {
        changed = false;
        for (const auto & [alias, identifier_name] : identifier_aliases)
            if (names.contains(identifier_name) && !lambda_aliases.contains(alias) && names.insert(alias).second)
                changed = true;
    }

    return isCalledInScopeImpl(body, names, other_callable_names);
}

/// The identifiers `old_name` of `body`, the body of a lambda or a whole expression, are not renamed, because they
/// refer to a value (a parameter of the lambda, or a column of the table with `prefer_column_name_to_alias`), while
/// the calls `old_name(...)` are renamed with the callable alias `old_name` around it (`callable_names` are the
/// callable names visible around `body`). The alias `g` of such an identifier (`(old_name AS g) + g(-2)`) refers to
/// the value as a value, but to the renamed callable alias as a function, see
/// `QueryExpressionsAliasVisitor::updateAliasesIfNeeded`. One alias cannot keep both. Returns whether such an alias
/// is called, directly or through another alias: an alias that is only used as a value refers only to the value,
/// which is kept.
bool areValueAliasesCalled(const ASTPtr & body, const String & old_name, const NameSet & callable_names)
{
    NameSet lambda_aliases;
    std::vector<std::pair<String, String>> identifier_aliases;
    collectCallableAliasCandidates(body, lambda_aliases, identifier_aliases);

    NameSet value_aliases;
    for (const auto & [alias, identifier_name] : identifier_aliases)
        if (identifier_name == old_name)
            value_aliases.insert(alias);
    if (value_aliases.empty())
        return false;

    /// The callable names visible in `body` that do not refer to the renamed alias, as in `collectLambdaBodyLambdaAliases`.
    NameSet other_callable_names = callable_names;
    other_callable_names.insert(lambda_aliases.begin(), lambda_aliases.end());
    other_callable_names.erase(old_name);
    bool changed = true;
    while (changed)
    {
        changed = false;
        for (const auto & [alias, identifier_name] : identifier_aliases)
            if (identifier_name != old_name && !value_aliases.contains(alias) && other_callable_names.contains(identifier_name)
                && other_callable_names.insert(alias).second)
                changed = true;
    }

    return isCalledInScope(body, value_aliases, other_callable_names);
}

/// Whether `renameLambdaParameterReferences` with the same arguments keeps the meaning of the expression: it does not,
/// if an alias of an identifier `old_name` that is not renamed is called (see `areValueAliasesCalled`).
/// It follows the scopes as `renameLambdaParameterReferences` does.
bool renameKeepsValueAliases(
    const ASTPtr & ast, const String & old_name, bool rename_calls, const NameSet & callable_names, bool rename_identifiers)
{
    checkStackSize();

    if (auto * lambda = tryGetLambda(ast))
    {
        const auto & body = lambda->arguments->children[1];
        auto bound_names = getLambdaBoundNames(*lambda);
        bool nested_rename_identifiers = rename_identifiers;
        bool nested_rename_calls = rename_calls;
        NameSet lambda_aliases;
        collectLambdaBodyLambdaAliases(body, lambda_aliases, callable_names);
        if (bound_names.contains(old_name))
        {
            nested_rename_identifiers = false;
            if (lambda_aliases.contains(old_name))
                nested_rename_calls = false;
        }
        if (!nested_rename_identifiers && !nested_rename_calls)
            return true;
        if (!nested_rename_identifiers && areValueAliasesCalled(body, old_name, callable_names))
            return false;
        return renameKeepsValueAliases(
            body, old_name, nested_rename_calls, getCallableNamesInLambdaBody(callable_names, lambda_aliases), nested_rename_identifiers);
    }

    return std::ranges::all_of(ast->children, [&](const ASTPtr & child)
    {
        return renameKeepsValueAliases(child, old_name, rename_calls, callable_names, rename_identifiers);
    });
}

/// Throws if `renameLambdaParameterReferences` with the same arguments would change the meaning of the expression.
void checkRenameKeepsValueAliases(
    const ASTPtr & ast, const String & old_name, bool rename_calls, const NameSet & callable_names, bool rename_identifiers)
{
    if (!renameKeepsValueAliases(ast, old_name, rename_calls, callable_names, rename_identifiers))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot rewrite the default expression that reads a subcolumn of a calculated column: "
            "an alias of the identifier {} refers to both a value and the callable alias {} around it",
            backQuote(old_name), backQuote(old_name));
}

/// Rename the references to the parameter or the alias `old_name` of a lambda in its body.
/// `sibling_parameters` are the other names bound by this lambda, `nested_parameters` are the names bound by the lambdas
/// nested in it down to `ast` (their parameters and the aliases in their bodies).
/// An identifier is resolved in the innermost lambda that binds it, by its full name or by its first part,
/// and only then in the outer ones. Inside one lambda, the full name is looked up before the first part.
/// So the parameters of the lambdas around this one do not matter here: this lambda binds the identifier before them.
/// If `old_name` is a callable alias (see `collectLambdaBodyLambdaAliases`), the calls `old_name(...)` refer to it
/// as well (`rename_calls`). A function call is resolved only to a callable alias, so only such an alias of a nested
/// lambda hides it. `callable_names` are the callable names visible at `ast`.
/// `rename_identifiers` is false inside a nested lambda that binds `old_name` in another way: the identifiers there
/// refer to that binding, while the calls still refer to the alias of the outer lambda.
/// An alias of an identifier `old_name` that is not renamed may refer to the renamed callable alias as well:
/// the caller checks that it does not with `renameKeepsValueAliases`.
void renameLambdaParameterReferences(
    ASTPtr & ast,
    const String & old_name,
    const String & new_name,
    const NameSet & sibling_parameters,
    bool rename_calls,
    const NameSet & callable_names,
    const NameSet & nested_parameters = {},
    bool rename_identifiers = true)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (!rename_identifiers)
            return;

        /// With the parameters `p.x` of this lambda and `p` of a nested one,
        /// the unquoted `p.x` is an element of the nested parameter.
        if (isLambdaParameterReference(*identifier, nested_parameters))
            return;

        if (identifier->name() == old_name)
        {
            replaceIdentifier(ast, {new_name});
        }
        else if (identifier->compound() && identifier->name_parts.front() == old_name && !sibling_parameters.contains(identifier->name()))
        {
            /// An element of the parameter, such as `p.x` of the parameter `p`,
            /// unless the lambda has a parameter `p.x` as well.
            auto name_parts = identifier->name_parts;
            name_parts.front() = new_name;
            replaceIdentifier(ast, std::move(name_parts));
        }
        return;
    }

    if (auto * lambda = tryGetLambda(ast))
    {
        auto & body = lambda->arguments->children[1];
        NameSet nested = nested_parameters;
        auto bound_names = getLambdaBoundNames(*lambda);
        bool nested_rename_identifiers = rename_identifiers;
        bool nested_rename_calls = rename_calls;
        NameSet lambda_aliases;
        collectLambdaBodyLambdaAliases(body, lambda_aliases, callable_names);
        /// The nested lambda has a parameter or an alias with the same name: its body refers to that one.
        if (bound_names.contains(old_name))
        {
            nested_rename_identifiers = false;
            if (lambda_aliases.contains(old_name))
                nested_rename_calls = false;
        }
        if (!nested_rename_identifiers && !nested_rename_calls)
            return;
        auto nested_callable_names = getCallableNamesInLambdaBody(callable_names, lambda_aliases);
        nested.merge(bound_names);
        renameLambdaParameterReferences(
            body, old_name, new_name, sibling_parameters, nested_rename_calls, nested_callable_names, nested,
            nested_rename_identifiers);
        return;
    }

    if (auto * function = ast->as<ASTFunction>(); function && rename_calls && function->name == old_name)
        function->name = new_name;

    for (auto & child : ast->children)
        renameLambdaParameterReferences(
            child, old_name, new_name, sibling_parameters, rename_calls, callable_names, nested_parameters, rename_identifiers);
}

/// `name`, with as many `_` appended as needed to differ from `used_names` and `reserved_names`.
String makeFreshName(String name, const NameSet & used_names, const NameSet & reserved_names)
{
    while (used_names.contains(name) || reserved_names.contains(name))
        name += "_";
    return name;
}

/// Whether the NULLs of the column `name` of the block are replaced by the default of the column of type `type`.
bool convertsNullToDefault(const Block & block, const String & name, const DataTypePtr & type, bool null_as_default)
{
    const auto * column = block.findByName(name);
    return null_as_default && column && isNullableOrLowCardinalityNullable(column->type) && !isNullableOrLowCardinalityNullable(type);
}

/// The default expressions that may be calculated for one block (see `defaultRequiredExpressions`): the defaults of the
/// required columns and of the columns they depend on, transitively, which are either not in the block or are in the
/// block with their NULLs replaced by their defaults. The other defaults (of the columns of the block, or of the columns
/// that are not required, such as an unused `ALIAS` column) are not calculated, so they are not in the scope of aliases
/// of the calculated ones. The dependencies are taken from the default expressions as they are written, and a reference
/// to a subcolumn counts as a dependency on every column that may own it, so the set is a superset of the defaults that
/// `addDefaultRequiredExpressionsRecursively` adds, which is enough for the checks of `OtherDefaultsScope`.
/// The names used in these defaults are collected once on the first use and shared by all the defaults of the block,
/// so planning the defaults of a wide table does not scan all the defaults for each of them.
class DefaultsOfBlock
{
public:
    DefaultsOfBlock(
        const Block & block,
        const NamesAndTypesList & required_columns,
        const ColumnsDescription & columns_,
        bool null_as_default,
        const NameToNameMap & nested_sizes_sources)
        : columns(columns_)
    {
        /// Follows `addDefaultRequiredExpressionsRecursively`.
        std::vector<NameAndTypePair> stack;
        NameSet visited;
        auto push = [&](const String & name, const DataTypePtr & type)
        {
            if (visited.insert(name).second)
                stack.emplace_back(name, type);
        };

        for (const auto & column : required_columns)
            push(column.name, column.type);

        while (!stack.empty())
        {
            const auto [name, type] = std::move(stack.back());
            stack.pop_back();

            const auto * column = columns.tryGet(name);
            if (!column)
            {
                /// A reference to a subcolumn is replaced by a reference to the calculated column that owns it.
                for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
                {
                    const String prefix = name.substr(0, dot);
                    if (const auto * owner = columns.tryGet(prefix))
                        push(prefix, owner->type);
                }
                continue;
            }

            const bool in_block = block.has(name);
            if (in_block && !convertsNullToDefault(block, name, type, null_as_default))
                continue;

            if (column->default_desc.expression)
            {
                calculated.insert(name);
                RequiredSourceColumnsVisitor::Data columns_context;
                RequiredSourceColumnsVisitor(columns_context).visit(column->default_desc.expression);
                for (const auto & required_name : columns_context.requiredColumns())
                {
                    const auto * required_column = columns.tryGet(required_name);
                    push(required_name, required_column ? required_column->type : type);
                }
            }
            else if (!in_block)
            {
                /// A member of a `Nested` structure takes the sizes of the arrays from a member that has a default.
                auto sizes_source_it = nested_sizes_sources.find(Nested::extractTableName(name));
                if (sizes_source_it != nested_sizes_sources.end())
                    if (const auto * sizes_source = columns.tryGet(sizes_source_it->second))
                        push(sizes_source->name, sizes_source->type);
            }
        }
    }

    const ColumnsDescription & getColumns() const { return columns; }

    bool isCalculated(const String & name) const { return calculated.contains(name); }

    /// The default expression of a calculated column, or nullptr.
    ASTPtr tryGetCalculatedDefault(const String & name) const
    {
        if (!calculated.contains(name))
            return nullptr;
        return columns.get(name).default_desc.expression;
    }

    /// The number of the calculated defaults that define the alias `name` outside of the lambdas.
    size_t aliasCount(const String & name) const
    {
        compute();
        auto it = alias_counts.find(name);
        return it == alias_counts.end() ? 0 : it->second;
    }

    /// The number of the calculated defaults that use the name `name`, see `collectIdentifierNames`.
    size_t usedNameCount(const String & name) const
    {
        compute();
        auto it = used_name_counts.find(name);
        return it == used_name_counts.end() ? 0 : it->second;
    }

    /// The names of the columns of the table and the names used in all the calculated defaults.
    const NameSet & allUsedNames() const
    {
        compute();
        return all_used_names;
    }

private:
    void compute() const
    {
        if (computed)
            return;

        for (const auto & column : columns)
        {
            all_used_names.insert(column.name);
            if (!calculated.contains(column.name))
                continue;

            NameSet aliases;
            collectLambdaBodyAliases(column.default_desc.expression, aliases);
            for (const auto & alias : aliases)
                ++alias_counts[alias];

            NameSet used_names;
            collectIdentifierNames(column.default_desc.expression, used_names);
            for (const auto & used_name : used_names)
                ++used_name_counts[used_name];
            all_used_names.merge(used_names);
        }

        computed = true;
    }

    const ColumnsDescription & columns;
    NameSet calculated;
    mutable bool computed = false;
    mutable UnorderedMapWithMemoryTracking<String, size_t> alias_counts;
    mutable UnorderedMapWithMemoryTracking<String, size_t> used_name_counts;
    mutable NameSet all_used_names;
};

/// The default expressions of the other columns that are calculated for the block (see `DefaultsOfBlock`). They are
/// calculated together (see `defaultRequiredExpressions`), so they share one scope of aliases: an alias defined in the
/// default of another column is visible in this one, and an alias defined in this default is visible there. A rewrite
/// of this default must not be captured by such an alias, and it must not rename an alias that another default may
/// refer to.
/// The names of the other defaults are the names of all the calculated defaults without the names of this one.
/// The checks of callable aliases are computed on the first use: a callable alias `getSubcolumn` is rare.
class OtherDefaultsScope
{
public:
    OtherDefaultsScope(const DefaultsOfBlock & defaults_, const String & defined_column_, bool prefer_column_name_to_alias_)
        : defaults(defaults_), columns(defaults_.getColumns()), defined_column(defined_column_)
        , prefer_column_name_to_alias(prefer_column_name_to_alias_)
    {
    }

    /// Whether another default defines the alias `name` outside of the lambdas.
    bool hasAlias(const String & name) const
    {
        size_t count = defaults.aliasCount(name);
        if (count == 0)
            return false;
        computeOwnNames();
        return count > (own_aliases.contains(name) ? 1 : 0);
    }

    /// Whether `name` is a name of a column of the table or a name used in another default.
    bool isUsedName(const String & name) const
    {
        if (columns.has(name))
            return true;
        size_t count = defaults.usedNameCount(name);
        if (count == 0)
            return false;
        computeOwnNames();
        return count > (own_used_names.contains(name) ? 1 : 0);
    }

    /// The names a fresh name must not collide with: a superset of the columns of the table and the names used in the
    /// other defaults.
    const NameSet & reservedNames() const { return defaults.allUsedNames(); }

    /// Whether a callable alias `getSubcolumn` in another default may capture the calls of the function `getSubcolumn`
    /// in this one. Only a callable alias is found by the name of a function call, an alias of a value
    /// (`1 AS getSubcolumn`) is not (see `collectLambdaBodyLambdaAliases`). A callable alias that the other default
    /// renames when it is calculated (see `canRenameGetSubcolumnAlias`) does not capture them.
    bool mayCaptureGetSubcolumn() const;

    /// Whether another default may refer to a callable alias `getSubcolumn` of this one, which shares the scope of
    /// aliases with them: by an identifier or by a call that is not bound in that default itself (a lambda parameter,
    /// an alias in the body of a lambda, or a callable alias of a lambda around the call), or by an alias with this name.
    bool refersToGetSubcolumn() const
    {
        computeCallableAliases();
        return computed_refers_to_get_subcolumn;
    }

private:
    void computeOwnNames() const
    {
        if (computed_own_names)
            return;
        if (auto expression = defaults.tryGetCalculatedDefault(defined_column))
        {
            collectLambdaBodyAliases(expression, own_aliases);
            collectIdentifierNames(expression, own_used_names);
        }
        computed_own_names = true;
    }

    void computeCallableAliases() const
    {
        if (computed_callable_aliases_done)
            return;

        /// An alias of another default may refer to a callable alias of a third one.
        size_t previous_size = 0;
        do
        {
            previous_size = computed_callable_aliases.size();
            const NameSet outer_callable_names = computed_callable_aliases;
            for (const auto & column : columns)
                if (column.name != defined_column && defaults.isCalculated(column.name))
                    collectLambdaBodyLambdaAliases(column.default_desc.expression, computed_callable_aliases, outer_callable_names);
        } while (computed_callable_aliases.size() != previous_size);

        for (const auto & column : columns)
        {
            if (column.name == defined_column || !defaults.isCalculated(column.name))
                continue;
            const auto & expression = column.default_desc.expression;
            if (hasFreeReference(expression, "getSubcolumn", {}) || isCalledInScope(expression, {"getSubcolumn"}, {}))
                computed_refers_to_get_subcolumn = true;
        }
        if (hasAlias("getSubcolumn"))
            computed_refers_to_get_subcolumn = true;

        computed_callable_aliases_done = true;
    }

    const DefaultsOfBlock & defaults;
    const ColumnsDescription & columns;
    const String & defined_column;
    const bool prefer_column_name_to_alias;
    mutable bool computed_own_names = false;
    mutable NameSet own_aliases;
    mutable NameSet own_used_names;
    mutable bool computed_callable_aliases_done = false;
    mutable NameSet computed_callable_aliases;
    mutable bool computed_refers_to_get_subcolumn = false;
};

/// Whether the callable alias `getSubcolumn` of a default expression outside of the lambdas, if there is one, can be
/// renamed, so that it does not capture the calls of the function `getSubcolumn` that the replacement of a reference
/// to a subcolumn brings, in this default or in another one (they share the scope of aliases, see `OtherDefaultsScope`).
/// It cannot if another default may refer to it (see `OtherDefaultsScope::refersToGetSubcolumn`), or if an alias of
/// an identifier `getSubcolumn` that is not renamed refers to it as well (see `renameKeepsValueAliases`).
/// With `prefer_column_name_to_alias`, the identifiers `getSubcolumn` refer to the column of the table with this name,
/// if there is one, rather than to the alias: only the calls are renamed then.
bool canRenameGetSubcolumnAlias(
    const ASTPtr & expression, const ColumnsDescription & columns, const OtherDefaultsScope & other_defaults, bool prefer_column_name_to_alias)
{
    NameSet callable_aliases;
    collectLambdaBodyLambdaAliases(expression, callable_aliases);
    if (!callable_aliases.contains("getSubcolumn"))
        return true;
    if (other_defaults.refersToGetSubcolumn())
        return false;
    const bool rename_identifiers = !(prefer_column_name_to_alias && columns.has("getSubcolumn"));
    if (!rename_identifiers && areValueAliasesCalled(expression, "getSubcolumn", {}))
        return false;
    return renameKeepsValueAliases(expression, "getSubcolumn", /*rename_calls=*/ true, callable_aliases, rename_identifiers);
}

/// Renames the callable alias `getSubcolumn` of a default expression outside of the lambdas, if there is one.
/// It must be possible, see `canRenameGetSubcolumnAlias`.
void renameGetSubcolumnAlias(
    ASTPtr & expression, const ColumnsDescription & columns, const OtherDefaultsScope & other_defaults, bool prefer_column_name_to_alias)
{
    NameSet callable_aliases;
    collectLambdaBodyLambdaAliases(expression, callable_aliases);
    if (!callable_aliases.contains("getSubcolumn"))
        return;

    if (!canRenameGetSubcolumnAlias(expression, columns, other_defaults, prefer_column_name_to_alias))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot rename the callable alias `getSubcolumn` of the default expression {}",
            expression->formatForErrorMessage());

    NameSet used_names;
    collectIdentifierNames(expression, used_names);
    String new_name = makeFreshName("__alias_getSubcolumn", used_names, other_defaults.reservedNames());
    const bool rename_identifiers = !(prefer_column_name_to_alias && columns.has("getSubcolumn"));
    renameLambdaParameterReferences(
        expression, "getSubcolumn", new_name, {}, /*rename_calls=*/ true, callable_aliases, {}, rename_identifiers);
    renameLambdaBodyAliases(expression, "getSubcolumn", new_name);
}

bool OtherDefaultsScope::mayCaptureGetSubcolumn() const
{
    /// A callable alias is an alias outside of the lambdas, see `collectCallableAliasCandidates`.
    if (!hasAlias("getSubcolumn"))
        return false;

    computeCallableAliases();
    if (!computed_callable_aliases.contains("getSubcolumn"))
        return false;

    for (const auto & column : columns)
    {
        if (column.name == defined_column || !defaults.isCalculated(column.name))
            continue;

        const auto & expression = column.default_desc.expression;
        NameSet callable_aliases;
        collectLambdaBodyLambdaAliases(expression, callable_aliases, computed_callable_aliases);
        if (!callable_aliases.contains("getSubcolumn"))
            continue;

        /// The alias is callable only through another default, so it is not renamed with that default.
        NameSet own_callable_aliases;
        collectLambdaBodyLambdaAliases(expression, own_callable_aliases);
        if (!own_callable_aliases.contains("getSubcolumn"))
            return true;

        const OtherDefaultsScope scope_of_other(defaults, column.name, prefer_column_name_to_alias);
        if (!canRenameGetSubcolumnAlias(expression, columns, scope_of_other, prefer_column_name_to_alias))
            return true;
    }
    return false;
}


/// Replace the identifiers `name` with `getSubcolumn(column_name, 'subcolumn_name')`.
/// Only the free references are replaced: a parameter of a lambda stays an identifier, and the body of a lambda
/// that binds `name` (`arrayMap(`a.x` -> `a.x` + 1, arr)`) refers to the parameter, not to the subcolumn.
/// The identifier `column_name` that the replacement brings must refer to the column as well: a parameter with
/// this name of a lambda around the replacement (`arrayMap(a -> `a.x`, arr)`), or an alias with this name in its body
/// (`arrayMap(y -> length(([1] AS a)) + `a.x`, arr)`), is renamed, so it does not capture it.
/// `callable_names` are the callable names visible at `ast`, see `collectLambdaBodyLambdaAliases`.
/// `reserved_names` are the names that a fresh name must not collide with besides the names of `ast`.
void replaceIdentifierWithSubcolumnExtraction(
    ASTPtr & ast,
    const String & name,
    const String & column_name,
    const String & subcolumn_name,
    const NameSet & lambda_parameters,
    const NameSet & callable_names,
    const NameSet & reserved_names)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->name() == name && !isLambdaParameterReference(*identifier, lambda_parameters))
        {
            auto alias = ast->tryGetAlias();
            ast = makeASTFunction("getSubcolumn", make_intrusive<ASTIdentifier>(column_name), make_intrusive<ASTLiteral>(subcolumn_name));
            if (!alias.empty())
                ast->setAlias(alias);
        }
        return;
    }

    if (auto * lambda = tryGetLambda(ast))
    {
        auto & body = lambda->arguments->children[1];
        auto lambda_parameters_asts = getLambdaParameters(*lambda);

        auto bound_names = getLambdaBoundNames(*lambda);
        NameSet parameters = lambda_parameters;
        parameters.insert(bound_names.begin(), bound_names.end());

        if (!hasFreeReference(body, name, parameters))
            return;

        NameSet lambda_aliases;
        collectLambdaBodyLambdaAliases(body, lambda_aliases, callable_names);
        auto body_callable_names = getCallableNamesInLambdaBody(callable_names, lambda_aliases);

        /// Give another name to the parameter or the alias `old_name` of this lambda.
        auto rename_binding = [&](const String & old_name)
        {
            NameSet used_names;
            collectIdentifierNames(ast, used_names);
            String new_name = makeFreshName("__lambda_parameter_" + old_name, used_names, reserved_names);

            NameSet sibling_parameters = bound_names;
            sibling_parameters.erase(old_name);

            /// The calls `old_name(...)` refer to the alias, if it is a callable alias in the body.
            bool rename_calls = lambda_aliases.contains(old_name);

            parameters.erase(old_name);
            checkRenameKeepsValueAliases(body, old_name, rename_calls, body_callable_names, /*rename_identifiers=*/ true);
            renameLambdaParameterReferences(body, old_name, new_name, sibling_parameters, rename_calls, body_callable_names);
            for (auto * parameter : lambda_parameters_asts)
                if ((*parameter)->as<ASTIdentifier &>().name() == old_name)
                    replaceIdentifier(*parameter, {new_name});
            renameLambdaBodyAliases(body, old_name, new_name);
            parameters.insert(new_name);
            bound_names.erase(old_name);
            bound_names.insert(new_name);
            if (rename_calls)
            {
                lambda_aliases.erase(old_name);
                lambda_aliases.insert(new_name);
                /// A callable name `old_name` around the lambda is not hidden by the alias any more.
                if (!callable_names.contains(old_name))
                    body_callable_names.erase(old_name);
                body_callable_names.insert(new_name);
            }
        };

        /// The lambdas are visited from the outer to the inner one, so `column_name` may only be bound by this one.
        if (parameters.contains(column_name))
            rename_binding(column_name);

        /// The function `getSubcolumn` of the replacement must not call a callable alias with its name.
        if (lambda_aliases.contains("getSubcolumn"))
            rename_binding("getSubcolumn");

        replaceIdentifierWithSubcolumnExtraction(body, name, column_name, subcolumn_name, parameters, body_callable_names, reserved_names);
        return;
    }

    for (auto & child : ast->children)
        replaceIdentifierWithSubcolumnExtraction(child, name, column_name, subcolumn_name, lambda_parameters, callable_names, reserved_names);
}

/// Replace the references `name` to a subcolumn in a default expression with `getSubcolumn(column_name, 'subcolumn_name')`,
/// keeping the bindings of the other identifiers and function calls, see `replaceIdentifierWithSubcolumnExtraction`.
/// Returns false if the expression has an alias `name`: the identifiers refer to it then, and nothing is replaced.
/// Nothing is replaced either if the replacement would change the meaning of the defaults of the other columns, which
/// share the scope of aliases with this one (see `OtherDefaultsScope`), or would be captured by an alias there:
/// the reference is left as it is written then, as it was before the replacement was introduced.
/// `prefer_column_name_to_alias` is the setting of the same name: with it, an identifier outside of the lambdas
/// refers to a column of the table rather than to an alias of the expression with the same name.
/// `columns` are the columns of the table, `other_defaults` are the defaults of its other columns.
bool replaceReferencesToSubcolumn(
    ASTPtr & expression,
    const String & name,
    const String & column_name,
    const String & subcolumn_name,
    const ColumnsDescription & columns,
    const OtherDefaultsScope & other_defaults,
    bool prefer_column_name_to_alias)
{
    /// An alias with this name in the expression (`plus(p.size0, 9 AS p.size0)`) is found before the columns,
    /// also in the bodies of the lambdas that do not bind the name themselves, so the identifiers refer to it.
    NameSet expression_aliases;
    collectLambdaBodyAliases(expression, expression_aliases);
    if (expression_aliases.contains(name))
        return false;

    if (!hasFreeReference(expression, name, {}))
        return true;

    /// An alias of another default with the name of the reference or of the owning column, or a callable alias with
    /// the name of the function `getSubcolumn`, is visible here as well: the reference refers to it, or it would capture
    /// the replacement. An alias of a value is not found by the name of a function call.
    if (other_defaults.hasAlias(name) || other_defaults.hasAlias(column_name) || other_defaults.mayCaptureGetSubcolumn())
        return false;

    /// An alias of this expression that has to be renamed may be referred to by another default.
    const bool rename_column_name_alias = !prefer_column_name_to_alias && expression_aliases.contains(column_name);
    NameSet callable_aliases;
    collectLambdaBodyLambdaAliases(expression, callable_aliases);
    const auto & other_used_names = other_defaults.reservedNames();
    if ((rename_column_name_alias && other_defaults.isUsedName(column_name))
        || !canRenameGetSubcolumnAlias(expression, columns, other_defaults, prefer_column_name_to_alias))
        return false;

    /// The identifier `column_name` that the replacement brings must refer to the column: an alias with this name
    /// outside of the lambdas (`` tupleElement((tuple(7) AS a), 1) + `a.x` ``) would capture it, so it is renamed.
    /// The lambdas that bind the name are handled by `replaceIdentifierWithSubcolumnExtraction`.
    /// With `prefer_column_name_to_alias`, the identifier `column_name` refers to the column anyway, and so do the other
    /// identifiers `column_name` of the expression, which must not be renamed to refer to the alias.
    if (rename_column_name_alias)
    {
        NameSet used_names;
        collectIdentifierNames(expression, used_names);
        String new_name = makeFreshName("__alias_" + column_name, used_names, other_used_names);
        const bool rename_calls = callable_aliases.contains(column_name);
        checkRenameKeepsValueAliases(expression, column_name, rename_calls, callable_aliases, /*rename_identifiers=*/ true);
        renameLambdaParameterReferences(expression, column_name, new_name, {}, rename_calls, callable_aliases);
        renameLambdaBodyAliases(expression, column_name, new_name);
    }

    /// The function `getSubcolumn` of the replacement must not call a callable alias with its name
    /// outside of the lambdas, see `collectLambdaBodyLambdaAliases`. The renaming above may have changed the callable
    /// aliases, so it is checked again.
    if (!canRenameGetSubcolumnAlias(expression, columns, other_defaults, prefer_column_name_to_alias))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot rewrite the default expression that reads a subcolumn of a calculated column: "
            "the callable alias `getSubcolumn` of the expression cannot be renamed");
    renameGetSubcolumnAlias(expression, columns, other_defaults, prefer_column_name_to_alias);

    NameSet callable_names;
    collectLambdaBodyLambdaAliases(expression, callable_names);
    replaceIdentifierWithSubcolumnExtraction(expression, name, column_name, subcolumn_name, {}, callable_names, other_used_names);
    return true;
}

/// A default expression may reference a subcolumn of another column, e.g. `c.n.x` of the column `c.n`.
/// When that column is missing from the block, it is computed by its own default expression under its
/// name as an alias. An identifier is bound to an alias by its first part, so `c.n.x` cannot be bound to
/// the alias `c.n`. Rewrite such a reference as an explicit `getSubcolumn` of its column, which then is
/// a required column of the default expression as well.
/// A reference whose owning column without a default expression is in the block is rewritten too: the column may
/// be in the block only because the caller generated it, e.g. `addMissingDefaults` fills an omitted column without
/// a default with the default value of its type before it evaluates the defaults. The analyzer would bind `c.n.x`
/// to an input subcolumn, which the caller can extract only from the columns it was given, not from a generated one.
/// Only a reference which is itself a column of the block is left as is.
/// Identifiers bound to aliases or lambda parameters of the expression itself are not references to columns.
/// The replacement keeps the bindings of the other names, e.g. a lambda parameter named like the owning column
/// is renamed, so that it does not capture the column (see `replaceReferencesToSubcolumn`).
/// `defined_column` is the column whose default expression it is: it does not own the references (see `tryGetColumnOwningSubcolumn`).
/// `other_defaults` are the defaults of the other columns, which share the scope of aliases with this one.
void replaceReferencesToSubcolumnsOfMissingColumns(
    ASTPtr & ast,
    const Block & block,
    const ColumnsDescription & columns,
    const OtherDefaultsScope & other_defaults,
    const String & defined_column,
    bool prefer_column_name_to_alias)
{
    /// The references to replace: the name of the subcolumn, the owning column and the name of the subcolumn in it.
    MapWithMemoryTracking<String, std::pair<String, String>> references;
    forEachUnboundIdentifier(ast, [&](ASTPtr &, const ASTIdentifier & identifier)
    {
        const String & name = identifier.name();
        if (references.contains(name) || block.has(name) || columns.has(name))
            return;

        auto owner = tryGetColumnOwningSubcolumn(columns, name, defined_column);
        /// A reference to a subcolumn of the defined column itself can never be evaluated: leave it as is.
        if (!owner || owner->first == defined_column)
            return;

        /// A column with a default expression is never generated by the caller (see `addMissingDefaults`), so if it is
        /// in the block, it was supplied, and the analyzer extracts the subcolumn from it, unless several columns own
        /// the subcolumn: the analyzer may choose another one from the columns of the block then, and the reference
        /// would read different columns depending on the columns supplied by the insert.
        if (block.has(owner->first) && columns.hasDefault(owner->first)
            && !isSubcolumnOwnedBySeveralColumns(columns, name, defined_column))
            return;

        references.emplace(name, std::move(*owner));
    });

    for (const auto & [name, owner] : references)
        replaceReferencesToSubcolumn(ast, name, owner.first, owner.second, columns, other_defaults, prefer_column_name_to_alias);
}

ASTPtr makeNestedMemberDefault(const DataTypeArray & type, const String & sizes_source)
{
    auto default_value = makeASTFunction("defaultValueOfTypeName", make_intrusive<ASTLiteral>(type.getNestedType()->getName()));
    auto replicate = makeASTFunction("replicate", std::move(default_value), make_intrusive<ASTIdentifier>(sizes_source));
    return makeASTFunction("_CAST", std::move(replicate), make_intrusive<ASTLiteral>(type.getName()));
}

/// Add all required expressions for missing columns calculation
void addDefaultRequiredExpressionsRecursively(
    const Block & block,
    const String & required_column_name,
    DataTypePtr required_column_type,
    const ColumnsDescription & columns,
    const DefaultsOfBlock & defaults_of_block,
    ASTPtr default_expr_list_accum,
    NameSet & added_columns,
    bool null_as_default,
    bool prefer_column_name_to_alias,
    const NameToNameMap & nested_sizes_sources)
{
    checkStackSize();

    bool is_column_in_query = block.has(required_column_name);
    bool convert_null_to_default = convertsNullToDefault(block, required_column_name, required_column_type, null_as_default);

    if ((is_column_in_query && !convert_null_to_default) || added_columns.contains(required_column_name))
        return;

    auto column_default = columns.getDefault(required_column_name);

    if (column_default)
    {
        /// expressions must be cloned to prevent modification by the ExpressionAnalyzer
        auto column_default_expr = column_default->expression->clone();
        const OtherDefaultsScope other_defaults(defaults_of_block, required_column_name, prefer_column_name_to_alias);
        /// A callable alias `getSubcolumn` of this default would capture the calls of the function `getSubcolumn` that
        /// the replacement of a reference to a subcolumn brings to another default, which shares the scope of aliases
        /// with this one. Rename it, if possible, whether this default is rewritten or not, see `mayCaptureGetSubcolumn`.
        if (canRenameGetSubcolumnAlias(column_default_expr, columns, other_defaults, prefer_column_name_to_alias))
            renameGetSubcolumnAlias(column_default_expr, columns, other_defaults, prefer_column_name_to_alias);
        replaceReferencesToSubcolumnsOfMissingColumns(column_default_expr, block, columns, other_defaults, required_column_name, prefer_column_name_to_alias);

        /// Our default may depend on columns with default expr which not present in block
        /// we have to add them to block too
        RequiredSourceColumnsVisitor::Data columns_context;
        RequiredSourceColumnsVisitor(columns_context).visit(column_default_expr);
        NameSet required_columns_names = columns_context.requiredColumns();

        /// The expression may read a subcolumn of a column that is not in the block and is calculated here as well
        /// (`d DEFAULT a.x.y` next to an omitted `a.x`), or of a column of the block whose NULLs are replaced by its
        /// default here. The subcolumn is taken from that calculated column:
        /// left as it is, the name would be looked up in the block, where another column may offer a subcolumn with
        /// the same name (the path `x.y` of a `JSON` column `a`).
        for (const auto & name : columns_context.requiredColumns())
        {
            if (block.has(name) || columns.has(name))
                continue;

            /// The owner is chosen as in `replaceReferencesToSubcolumnsOfMissingColumns`, so that the reference does not
            /// read another column when several columns own the subcolumn.
            auto owner = tryGetColumnOwningSubcolumn(columns, name, required_column_name);
            if (!owner)
                continue;

            const auto & [column_name, subcolumn_name] = *owner;
            if (block.has(column_name) && !convertsNullToDefault(block, column_name, columns.get(column_name).type, null_as_default))
                continue;

            if (!replaceReferencesToSubcolumn(
                    column_default_expr, name, column_name, subcolumn_name, columns, other_defaults, prefer_column_name_to_alias))
                continue;

            required_columns_names.erase(name);
            required_columns_names.insert(column_name);
        }

        auto required_type = make_intrusive<ASTLiteral>(columns.get(required_column_name).type->getName());

        auto expr = makeASTFunction("_CAST", column_default_expr, required_type);

        if (is_column_in_query && convert_null_to_default)
        {
            expr = makeASTFunction("ifNull", make_intrusive<ASTIdentifier>(required_column_name), std::move(expr));
            /// ifNull does not respect LowCardinality.
            /// It may be fixed later or re-implemented properly for identical types.
            expr = makeASTFunction("_CAST", std::move(expr), required_type);
        }
        default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));

        added_columns.emplace(required_column_name);

        for (const auto & next_required_column_name : required_columns_names)
        {
            /// Checked against its own type, so a `Nullable` column keeps its NULLs. An `EPHEMERAL` column is converted
            /// only here: it is never among the required columns of the caller.
            const auto * next_column = columns.tryGet(next_required_column_name);
            addDefaultRequiredExpressionsRecursively(block,
                next_required_column_name, next_column ? next_column->type : required_column_type,
                columns, defaults_of_block, default_expr_list_accum, added_columns,
                null_as_default && next_column, prefer_column_name_to_alias, nested_sizes_sources);
        }
    }
    else if (columns.has(required_column_name))
    {
        /// In case of dictGet function we allow to use it with identifier dictGet(identifier, 'column_name', key_expression)
        /// and this identifier will be in required columns. If such column is not in ColumnsDescription we ignore it.

        const auto & column = columns.get(required_column_name);

        /// A member of a `Nested` structure takes the sizes of the arrays from a member that has a default expression.
        String nested_name = Nested::extractTableName(required_column_name);
        const auto * array_type = typeid_cast<const DataTypeArray *>(column.type.get());
        auto sizes_source_it = nested_sizes_sources.find(nested_name);
        if (!is_column_in_query && array_type && nested_name != required_column_name && sizes_source_it != nested_sizes_sources.end())
        {
            const auto & sizes_source = sizes_source_it->second;
            auto expr = makeNestedMemberDefault(*array_type, sizes_source);
            default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));
            added_columns.emplace(required_column_name);

            addDefaultRequiredExpressionsRecursively(block,
                sizes_source, columns.get(sizes_source).type,
                columns, defaults_of_block, default_expr_list_accum, added_columns,
                null_as_default, prefer_column_name_to_alias, nested_sizes_sources);
            return;
        }

        /// This column is required, but doesn't have default expression, so lets use "default default"
        auto default_value = column.type->getDefault();
        /// CAST the default value to the type of the column: the type of a literal is deduced from its value, which loses
        /// what the value does not carry, such as the element names of a `Tuple` (another default may read `c.a` of it),
        /// and the result of ifNull function can be of a different type otherwise.
        ASTPtr expr = makeASTFunction("_CAST", make_intrusive<ASTLiteral>(default_value), make_intrusive<ASTLiteral>(column.type->getName()));
        if (is_column_in_query && convert_null_to_default)
            expr = makeASTFunction("ifNull", make_intrusive<ASTIdentifier>(required_column_name), std::move(expr));
        default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));
        added_columns.emplace(required_column_name);
    }
}


ASTPtr defaultRequiredExpressions(
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default,
    ContextPtr context, const NameToNameMap & nested_sizes_sources)
{
    ASTPtr default_expr_list = make_intrusive<ASTExpressionList>();

    bool prefer_column_name_to_alias = context->getSettingsRef()[Setting::prefer_column_name_to_alias];
    NameSet added_columns;
    const DefaultsOfBlock defaults_of_block(block, required_columns, columns, null_as_default, nested_sizes_sources);
    for (const auto & column : required_columns)
        addDefaultRequiredExpressionsRecursively(
            block, column.name, column.type, columns, defaults_of_block, default_expr_list, added_columns, null_as_default, prefer_column_name_to_alias,
            nested_sizes_sources);

    if (default_expr_list->children.empty())
        return nullptr;

    return default_expr_list;
}

ASTPtr convertRequiredExpressions(Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool forbid_default_defaults)
{
    ASTPtr conversion_expr_list = make_intrusive<ASTExpressionList>();
    for (const auto & required_column : required_columns)
    {
        if (!block.has(required_column.name))
            continue;

        const auto & column_in_block = block.getByName(required_column.name);
        if (column_in_block.type->equals(*required_column.type))
            continue;

        /// Converting a column from nullable to non-nullable may cause 'Cannot convert column' error when NULL values exist.
        /// Users should specify DEFAULT expression in ALTER MODIFY COLUMN statement to replace NULL values.
        if (isNullableOrLowCardinalityNullable(column_in_block.type) && !isNullableOrLowCardinalityNullable(required_column.type))
        {
            /// Before executing ALTER we explicitly check that user provided DEFAULT value to make it a conscious decision.
            /// However, we may still need to use type's default value in some cases
            /// (e.g. if a second ALTER removes the DEFAULT, but first is not completed).
            ASTPtr default_value;
            if (auto column_default = columns.getDefault(required_column.name))
                default_value = column_default->expression;
            else if (!forbid_default_defaults)
                default_value = make_intrusive<ASTLiteral>(required_column.type->getDefault());
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot convert column '{}' from nullable type {} to non-nullable type {}. "
                    "Please specify `DEFAULT` expression in ALTER MODIFY COLUMN statement",
                    required_column.name, column_in_block.type->getName(), required_column.type->getName());

            /// _CAST(if(isNull(col), _CAST(default, 'T'), _CAST(assumeNotNull(col), 'T')), 'T')
            auto is_null = makeASTFunction("isNull", make_intrusive<ASTIdentifier>(required_column.name));
            auto cast_default = makeASTFunction("_CAST", default_value, make_intrusive<ASTLiteral>(required_column.type->getName()));
            auto cast_value = makeASTFunction("_CAST", makeASTFunction("assumeNotNull", make_intrusive<ASTIdentifier>(required_column.name)), make_intrusive<ASTLiteral>(required_column.type->getName()));
            auto filled = makeASTFunction("if", std::move(is_null), std::move(cast_default), std::move(cast_value));
            auto convert_func = makeASTFunction("_CAST", std::move(filled), make_intrusive<ASTLiteral>(required_column.type->getName()));
            conversion_expr_list->children.emplace_back(setAlias(convert_func, required_column.name));

            continue;
        }

        auto cast_func = makeASTFunction(
            "_CAST", make_intrusive<ASTIdentifier>(required_column.name), make_intrusive<ASTLiteral>(required_column.type->getName()));

        conversion_expr_list->children.emplace_back(setAlias(cast_func, required_column.name));

    }
    return conversion_expr_list;
}

/// The expression list resolved against a table made of `header`'s columns, with the context the resolution ran in
/// (the planner needs the same one afterwards) and the table itself: the column nodes of the expression point at it
/// and it has to outlive them.
struct ResolvedExpressionList
{
    QueryTreeNodePtr expression;
    ContextMutablePtr context;
    std::shared_ptr<TableNode> table;
};

ResolvedExpressionList resolveExpressionList(const Block & header, const ASTPtr & expr_list, ContextPtr context, const ColumnsDescription & columns)
{
    auto execution_context = Context::createCopy(context);
    /// Column defaults are stored SQL: read table names in them as written.
    execution_context->setAllowCompoundTableIdentifierQualification(false);
    if (execution_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        execution_context->setSetting("enable_case_insensitive_syntax", false);
    auto expression = buildQueryTree(expr_list, execution_context);

    ColumnsDescription fake_column_descriptions{};
    /// The analyzer builds a `Nested` prefix (`n` for `n.a`, `n.b`) from these columns in their order, which must be the table's.
    for (const auto & column : columns)
        if (const auto * in_header = header.findByName(column.name))
            fake_column_descriptions.add(ColumnDescription(column.name, in_header->type), /*after_column=*/ "", /*first=*/false, /*add_subcolumns=*/false);
    for (const auto & column : header)
        if (!fake_column_descriptions.has(column.name))
            fake_column_descriptions.add(ColumnDescription(column.name, column.type), /*after_column=*/ "", /*first=*/false, /*add_subcolumns=*/false);
    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, fake_column_descriptions);
    auto fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    QueryAnalyzer analyzer(false);
    analyzer.resolve(expression, fake_table_expression, execution_context);

    return {std::move(expression), std::move(execution_context), std::move(fake_table_expression)};
}

std::optional<ActionsDAG> createExpressionsAnalyzer(
    const Block & header,
    ASTPtr expr_list,
    bool save_unneeded_columns,
    ContextPtr context,
    const ColumnsDescription & columns)
{
    if (!expr_list)
        return {};

    auto resolved = resolveExpressionList(header, expr_list, context, columns);
    auto & expression = resolved.expression;
    auto & execution_context = resolved.context;

    GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

    collectSetsAndSourceColumns(expression, planner_context, true /*keep_alias_columns*/);

    auto actions = buildActionsDAGFromExpressionNode(expression, header.getColumnsWithTypeAndName(), planner_context, {}).first;
    chassert(expression->getChildren().size() == actions.getOutputs().size());

    NamesWithAliases result_columns;
    for (size_t i = 0; i < expression->getChildren().size(); ++i)
        result_columns.emplace_back(actions.getOutputs()[i]->result_name, expr_list->children[i]->getAliasOrColumnName());

    if (!save_unneeded_columns)
        actions.addAliases(result_columns);
    else
        actions.project(result_columns);

    // Output columns without expression as-is
    NameSet outputs;
    for (const auto & output : actions.getOutputs())
        outputs.insert(output->result_name);
    for (const auto & input : actions.getInputs())
        if (!outputs.contains(input->result_name))
            actions.getOutputs().push_back(input);

    return actions;
}
}

void performRequiredConversions(Block & block, const NamesAndTypesList & required_columns, ContextPtr context, const ColumnsDescription & columns, bool forbid_default_defaults)
{
    ASTPtr conversion_expr_list = convertRequiredExpressions(block, required_columns, columns, forbid_default_defaults);
    if (conversion_expr_list->children.empty())
        return;

    std::optional<ActionsDAG> dag = createExpressionsAnalyzer(block, conversion_expr_list, true, context, columns);

    if (dag)
    {
        auto expression = std::make_shared<ExpressionActions>(std::move(*dag), ExpressionActionsSettings(context));
        expression->execute(block);
    }
}

static bool needConvertAnyNullToDefault(const Block & header, const NamesAndTypesList & required_columns, const ColumnsDescription & columns)
{
    for (const auto & required_column : required_columns)
    {
        if (columns.has(required_column.name) && isNullableOrLowCardinalityNullable(header.findByName(required_column.name)->type) && !isNullableOrLowCardinalityNullable(required_column.type))
            return true;
    }
    return false;
}

QueryTreeNodePtr resolveMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool null_as_default)
{
    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default, context, /*nested_sizes_sources=*/ {});
    if (!expr_list)
        return nullptr;
    return resolveExpressionList(header, expr_list, context, columns).expression;
}

std::optional<ActionsDAG> evaluateMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool save_unneeded_columns,
    bool null_as_default,
    const NameToNameMap & nested_sizes_sources)
{
    if (!columns.hasDefaults() && (!null_as_default || !needConvertAnyNullToDefault(header, required_columns, columns)))
        return {};

    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default, context, nested_sizes_sources);
    return createExpressionsAnalyzer(header, expr_list, save_unneeded_columns, context, columns);
}

/// The column of `columns` or `available_columns` that `name` is or is a subcolumn of, exact names first.
/// A name is resolved as the table resolves it: next to a `JSON` column `a` and a `Tuple` column `a.x`, the subcolumn
/// `a.x.y` belongs to `a.x`, not to `a`. Only a name the table does not know is matched against `available_columns`.
static String getColumnOfSubcolumn(const ColumnsDescription & columns, const Block & available_columns, const String & name)
{
    if (columns.has(name) || available_columns.has(name))
        return name;

    if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
        return column->getNameInStorage();

    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        if (const auto * available = available_columns.findByName(column_name);
            available && available->type->tryGetSubcolumnType(subcolumn_name))
            return String(column_name);
    }
    return name;
}

NameSet getColumnsReadByDefault(
    const String & column_name, const ColumnsDescription & columns, const ColumnDefaults & column_defaults, const Block & available_columns)
{
    NameSet result;
    NameSet visited{column_name};
    VectorWithMemoryTracking<ASTPtr> expressions{column_defaults.at(column_name).expression};
    while (!expressions.empty())
    {
        auto expression = expressions.back()->clone();
        expressions.pop_back();

        RequiredSourceColumnsVisitor::Data data;
        RequiredSourceColumnsVisitor(data).visit(expression);
        for (const auto & required : data.requiredColumns())
        {
            auto name = getColumnOfSubcolumn(columns, available_columns, required);
            if (!visited.insert(name).second)
                continue;

            result.insert(name);
            if (available_columns.has(name))
                continue;
            if (auto it = column_defaults.find(name); it != column_defaults.end())
                expressions.push_back(it->second.expression);
        }
    }
    return result;
}

NameToNameMap getNestedSizesSources(
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default)
{
    NameSet nested_names_in_block;
    for (const auto & column : block)
        if (typeid_cast<const DataTypeArray *>(column.type.get()))
            nested_names_in_block.insert(Nested::extractTableName(column.name));

    NameSet required_names = required_columns.getNameSet();
    MapWithMemoryTracking<String, Names> sources;
    /// The missing members without a default of all nested structures, which may get sizes from a source as well.
    NameSet members_without_default;
    NameSet nested_names_without_default;
    for (const auto & member : columns)
    {
        String nested_name = Nested::extractTableName(member.name);
        if (!typeid_cast<const DataTypeArray *>(member.type.get()) || nested_name == member.name
            || nested_names_in_block.contains(nested_name))
            continue;

        if (!member.default_desc.expression)
        {
            members_without_default.insert(member.name);
            nested_names_without_default.insert(nested_name);
        }
        else if (required_names.contains(member.name)
            && (member.default_desc.kind == ColumnDefaultKind::Default || member.default_desc.kind == ColumnDefaultKind::Materialized))
            sources[nested_name].push_back(member.name);
    }

    if (sources.empty())
        return {};

    /// The analyzer builds a structure read as a whole, like `getSubcolumn(n, 'b')`, only from its physical members, not
    /// from the aliases that the filled members become. So a structure that any default reads as a whole gets no source.
    auto column_defaults = columns.getDefaults();
    NameSet nested_names_read_whole;
    for (const auto & [_, column_default] : column_defaults)
    {
        RequiredSourceColumnsVisitor::Data data;
        RequiredSourceColumnsVisitor(data).visit(column_default.expression->clone());
        for (const auto & name : data.requiredColumns())
            if (nested_names_without_default.contains(name))
                nested_names_read_whole.insert(name);
    }

    /// The members without a default get their sizes from the source, so the source must not read them. The default of
    /// a column in `block` is followed only if `null_as_default` evaluates it for a `Nullable` input.
    Block available_columns;
    for (const auto & column : block)
        if (const auto * column_in_table = columns.tryGet(column.name);
            !column_in_table || !convertsNullToDefault(block, column.name, column_in_table->type, null_as_default))
            available_columns.insert(column);

    NameToNameMap result;
    for (const auto & [nested_name, nested_sources] : sources)
    {
        if (!nested_names_without_default.contains(nested_name) || nested_names_read_whole.contains(nested_name))
            continue;

        for (const auto & source : nested_sources)
        {
            auto read_columns = getColumnsReadByDefault(source, columns, column_defaults, available_columns);
            if (std::ranges::none_of(read_columns, [&](const String & name) { return members_without_default.contains(name); }))
            {
                result.emplace(nested_name, source);
                break;
            }
        }
    }
    return result;
}

void addNestedSizesDefaults(ColumnsDescription & columns, const Block & header)
{
    if (!columns.hasDefaults())
        return;

    auto sizes_sources = getNestedSizesSources(/*block=*/ {}, header.getNamesAndTypesList(), columns, /*null_as_default=*/ false);
    if (sizes_sources.empty())
        return;

    for (const auto & name : header.getNames())
    {
        String nested_name = Nested::extractTableName(name);
        auto sizes_source_it = sizes_sources.find(nested_name);
        if (nested_name == name || sizes_source_it == sizes_sources.end())
            continue;

        const auto * column = columns.tryGet(name);
        const auto * array_type = column ? typeid_cast<const DataTypeArray *>(column->type.get()) : nullptr;
        if (!array_type || column->default_desc.expression)
            continue;

        columns.modify(name, [&](ColumnDescription & member)
        {
            member.default_desc.kind = ColumnDefaultKind::Default;
            member.default_desc.expression = makeNestedMemberDefault(*array_type, sizes_source_it->second);
        });
    }
}

/// Checks that a type-directed `enumerateStreams` walk over `column` cannot meet a column class
/// it does not expect. It descends exactly the levels whose serializations `assert_cast` the
/// column (`Array`, `Nullable`, `Tuple`, `Map`, `Variant`, the typed paths of `Object`, and the
/// class-only `Dynamic`) and accepts everything else: serializations of scalars do not type-check
/// the column, and leaf divergence (e.g. a part storing `UInt32` for a column widened to
/// `UInt64`) is legitimate.
/// A wrapper mismatch means the type and the column were resolved from different sources
/// (the table's metadata vs a data part with an older type), which the walk itself would report
/// only as a `Bad cast` between two column classes, with no indication of which column it was.
static bool columnMatchesTypeStructure(const IColumn & column, const IDataType & type)
{
    /// A lazily replicated column describes data of its nested column.
    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(&column))
        return columnMatchesTypeStructure(*column_replicated->getNestedColumn(), type);

    /// A column may be stored sparse at any nesting level (e.g. an element of a `Tuple`):
    /// the serialization is built from the column's own serialization info, so
    /// `SerializationSparse::enumerateStreams` pairs the same type with the values column.
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(&column))
        return columnMatchesTypeStructure(column_sparse->getValuesColumn(), type);

    if (const auto * type_array = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto * column_array = typeid_cast<const ColumnArray *>(&column);
        return column_array && columnMatchesTypeStructure(column_array->getData(), *type_array->getNestedType());
    }

    if (const auto * type_nullable = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column);
        return column_nullable && columnMatchesTypeStructure(column_nullable->getNestedColumn(), *type_nullable->getNestedType());
    }

    /// `SerializationLowCardinality::enumerateStreams` descends into the dictionary's nested
    /// column using the type's dictionary type.
    if (const auto * type_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column);
        return column_low_cardinality && columnMatchesTypeStructure(
            *column_low_cardinality->getDictionary().getNestedColumn(), *type_low_cardinality->getDictionaryType());
    }

    if (const auto * type_tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
        if (!column_tuple || column_tuple->tupleSize() != type_tuple->getElements().size())
            return false;

        for (size_t i = 0; i < column_tuple->tupleSize(); ++i)
            if (!columnMatchesTypeStructure(column_tuple->getColumn(i), *type_tuple->getElement(i)))
                return false;

        return true;
    }

    if (const auto * type_map = typeid_cast<const DataTypeMap *>(&type))
    {
        const auto * column_map = typeid_cast<const ColumnMap *>(&column);
        return column_map && columnMatchesTypeStructure(column_map->getNestedColumn(), *type_map->getNestedType());
    }

    /// `SerializationVariant::enumerateStreams` walks every alternative declared by the type and
    /// pairs it with the column's variant of the same global discriminator, so the whole
    /// alternative list has to match, not only the outer class.
    if (const auto * type_variant = typeid_cast<const DataTypeVariant *>(&type))
    {
        const auto * column_variant = typeid_cast<const ColumnVariant *>(&column);
        if (!column_variant || column_variant->getNumVariants() != type_variant->getVariants().size())
            return false;

        for (size_t i = 0; i < type_variant->getVariants().size(); ++i)
            if (!columnMatchesTypeStructure(column_variant->getVariantByGlobalDiscriminator(i), *type_variant->getVariant(i)))
                return false;

        return true;
    }

    /// `SerializationObject::enumerateStreams` walks every typed path declared by the type and
    /// looks it up in the column, so the typed paths have to match. Dynamic paths and shared data
    /// are taken from the column itself, hence they need no check.
    if (const auto * type_object = typeid_cast<const DataTypeObject *>(&type))
    {
        const auto * column_object = typeid_cast<const ColumnObject *>(&column);
        if (!column_object || column_object->getTypedPaths().size() != type_object->getTypedPaths().size())
            return false;

        for (const auto & [path, path_type] : type_object->getTypedPaths())
        {
            auto it = column_object->getTypedPaths().find(path);
            if (it == column_object->getTypedPaths().end() || !columnMatchesTypeStructure(*it->second, *path_type))
                return false;
        }

        return true;
    }

    /// `SerializationQBit::enumerateStreams` pairs the type's nested tuple with the column's
    /// nested tuple, so they have to match structurally.
    if (const auto * type_qbit = typeid_cast<const DataTypeQBit *>(&type))
    {
        const auto * column_qbit = typeid_cast<const ColumnQBit *>(&column);
        return column_qbit && columnMatchesTypeStructure(*column_qbit->getTuple(), *type_qbit->getNestedType());
    }

    /// The internal structure of a `Dynamic` column is data-dependent: `enumerateStreams` takes
    /// both the type and the column of its variant from the column itself, so only the class is
    /// checked here.
    if (typeid_cast<const DataTypeDynamic *>(&type))
        return typeid_cast<const ColumnDynamic *>(&column) != nullptr;

    return true;
}

static std::unordered_map<String, ColumnPtr> collectOffsetsColumns(
    const NamesAndTypesList & available_columns, const Columns & res_columns, bool share_nested_offsets)
{
    std::unordered_map<String, ColumnPtr> offsets_columns;

    ISerialization::StreamFileNameSettings stream_settings;
    stream_settings.share_nested_offsets = share_nested_offsets;

    auto available_column = available_columns.begin();
    for (size_t i = 0; i < available_columns.size(); ++i, ++available_column)
    {
        if (res_columns[i] == nullptr || isColumnConst(*res_columns[i]))
            continue;

        /// Small hack. Currently sparse serialization is not supported with Arrays.
        if (res_columns[i]->isSparse())
            continue;

        if (!columnMatchesTypeStructure(*res_columns[i], *available_column->type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} is listed with type {} among available columns, but its data has "
                "incompatible structure {}. It is likely that a type resolved from the table's "
                "metadata was combined with a column read from a data part with an older type",
                backQuote(available_column->name), available_column->type->getName(), res_columns[i]->dumpStructure());

        auto serialization = available_column->type->getSerialization(*available_column->type->getSerializationInfo(*res_columns[i]));
        serialization->enumerateStreams([&](const auto & subpath)
        {
            if (subpath.empty() || subpath.back().type != ISerialization::Substream::ArraySizes)
                return;

            auto stream_name = ISerialization::getFileNameForStream(*available_column, subpath, stream_settings);
            const auto & current_offsets_column = subpath.back().data.column;

            /// If for some reason multiple offsets columns are present
            /// for the same nested data structure, choose the one that is not empty.
            if (current_offsets_column && !current_offsets_column->empty())
            {
                auto & offsets_column = offsets_columns[stream_name];
                if (!offsets_column)
                {
                    offsets_column = current_offsets_column;
                }
                else
                {
                    /// If we are inside Variant element, it may happen that
                    /// offsets are different, because when we read Variant
                    /// element as a subcolumn, we expand this column according
                    /// to the discriminators, so, offsets column can be changed.
                    /// In this case we should select the original offsets column
                    /// of this stream, which is the smallest one.
                    bool inside_variant_element = false;
                    for (const auto & elem : subpath)
                        inside_variant_element |= elem.type == ISerialization::Substream::VariantElement;

                    if (offsets_column->size() != current_offsets_column->size() && inside_variant_element)
                        offsets_column = offsets_column->size() < current_offsets_column->size() ? offsets_column : current_offsets_column;
                }
            }
        }, available_column->type, res_columns[i]);
    }

    return offsets_columns;
}

static ColumnPtr createColumnWithDefaultValue(const IDataType & data_type, const String & subcolumn_name, size_t num_rows)
{
    auto const_column = data_type.createColumnConstWithDefaultValue(num_rows);

    /// We must turn a constant column into a full column because the interpreter could infer
    /// that it is constant everywhere but in some blocks (from other parts) it can be a full column.

    if (subcolumn_name.empty())
        return const_column->convertToFullColumnIfConst();

    /// Firstly get subcolumn from const column and then replicate.
    ColumnPtr data_column = const_column->getDataColumnPtr();
    data_column = data_type.getSubcolumn(subcolumn_name, data_column);

    return ColumnConst::create(std::move(data_column), num_rows)->convertToFullColumnIfConst();
}

/// `column` may have come from `Nested::convertToSubcolumns`, which moves the subcolumn delimiter,
/// so only its full `name` still describes the metadata shape. Returns nothing without a snapshot.
static std::optional<NameAndTypePair> tryGetColumnInStorage(
    const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    if (!storage_snapshot)
        return {};

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
    return storage_snapshot->tryGetColumn(options, column.name);
}

static bool hasDefault(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    if (!storage_snapshot)
        return false;

    if (storage_snapshot->getDefault(column.name).has_value())
        return true;

    auto column_in_storage = tryGetColumnInStorage(storage_snapshot, column);
    auto name_in_storage = column_in_storage ? column_in_storage->getNameInStorage() : column.getNameInStorage();
    return storage_snapshot->getDefault(name_in_storage).has_value();
}

static bool isSubcolumnOfAvailableColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const NameAndTypePair & column,
    const NamesAndTypesList & requested_columns,
    const NameSet & additional_available_columns)
{
    if (!column.isSubcolumn())
        return false;

    auto column_in_storage = tryGetColumnInStorage(storage_snapshot, column);

    /// Not a subcolumn according to the metadata: a plain column missing from the part,
    /// which the offsets branch below legitimately owns.
    if (!column_in_storage || !column_in_storage->isSubcolumn())
        return false;

    /// Both names must come from the table's metadata: a part's own column list can still hold the
    /// pre-rename name, while evaluateMissingDefaults looks the parent up by its metadata name.
    auto parent_name = column_in_storage->getNameInStorage();
    return requested_columns.contains(parent_name) || additional_available_columns.contains(parent_name);
}

bool mayLeaveColumnToMissingDefaults(const StorageSnapshotPtr & storage_snapshot, const NameAndTypePair & column)
{
    /// A superset of the two cases in which `fillMissingColumns` leaves a column unfilled.
    return hasDefault(storage_snapshot, column) || (storage_snapshot && column.isSubcolumn());
}

static String removeTupleElementsFromSubcolumn(String subcolumn_name, const Names & tuple_elements)
{
    /// Add a dot to the end of name for convenience.
    subcolumn_name += ".";
    for (const auto & elem : tuple_elements)
    {
        auto pos = subcolumn_name.find(elem + ".");
        if (pos != std::string::npos)
            subcolumn_name.erase(pos, elem.size() + 1);
    }

    if (subcolumn_name.ends_with("."))
        subcolumn_name.pop_back();

    return subcolumn_name;
}

void fillMissingColumns(
    Columns & res_columns,
    size_t num_rows,
    const NamesAndTypesList & requested_columns,
    const NamesAndTypesList & available_columns,
    const NameSet & partially_read_columns,
    StorageSnapshotPtr storage_snapshot,
    const NameSet & missing_columns,
    bool share_nested_offsets,
    const NameSet & additional_available_columns,
    const NameSet & columns_without_sizes)
{
    size_t num_columns = requested_columns.size();
    if (num_columns != res_columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid number of columns passed to fillMissingColumns. Expected {}, got {}",
            num_columns, res_columns.size());

    /// For a missing column of a nested data structure
    /// we must create not a column of empty arrays,
    /// but a column of arrays of correct length.

    /// First, collect offset columns for all arrays in the block.
    auto offsets_columns = collectOffsetsColumns(available_columns, res_columns, share_nested_offsets);

    ISerialization::StreamFileNameSettings stream_settings;
    stream_settings.share_nested_offsets = share_nested_offsets;

    /// Insert default values only for columns without default expressions.
    auto requested_column = requested_columns.begin();
    for (size_t i = 0; i < num_columns; ++i, ++requested_column)
    {
        if (res_columns[i] && partially_read_columns.contains(requested_column->name))
            res_columns[i] = nullptr;

        /// Nothing to fill or default should be filled in evaluateMissingDefaults.
        /// But if the column was explicitly marked as missing (frozen default at
        /// write time), fill with type-defaults even if a DEFAULT expression exists.
        if (res_columns[i] || (hasDefault(storage_snapshot, *requested_column) && !missing_columns.contains(requested_column->getNameInStorage())))
            continue;

        /// Subcolumn missing from the part's (older) type but whose parent is available (read here
        /// or produced by an earlier step): defer to evaluateMissingDefaults instead of default-
        /// filling. Needs a storage_snapshot, i.e. a caller that runs that pass (not Memory engine).
        if (isSubcolumnOfAvailableColumn(storage_snapshot, *requested_column, requested_columns, additional_available_columns))
            continue;

        std::vector<ColumnPtr> current_offsets;
        size_t num_dimensions = 0;

        const auto * array_type = typeid_cast<const DataTypeArray *>(requested_column->type.get());
        if (array_type && !offsets_columns.empty() && !columns_without_sizes.contains(requested_column->name))
        {
            num_dimensions = array_type->getNumberOfDimensions();
            current_offsets.resize(num_dimensions);

            SerializationPtr serialization = IDataType::getSerialization(*requested_column);
            serialization->enumerateStreams([&](const auto & subpath)
            {
                if (subpath.empty() || subpath.back().type != ISerialization::Substream::ArraySizes)
                    return;

                size_t level = ISerialization::getArrayLevel(subpath);
                /// It can happen if element of Array is Map.
                if (level >= num_dimensions)
                    return;

                auto stream_name = ISerialization::getFileNameForStream(*requested_column, subpath, stream_settings);
                auto it = offsets_columns.find(stream_name);
                if (it != offsets_columns.end())
                    current_offsets[level] = it->second;
            });

            for (size_t j = 0; j < num_dimensions; ++j)
            {
                if (!current_offsets[j])
                {
                    current_offsets.resize(j);
                    break;
                }
            }
        }

        if (!current_offsets.empty())
        {
            /// The subcolumn path and the storage type must come from the metadata shape, not from
            /// the possibly remapped pair: `getBaseTypeOfArray` silently stops descending when a
            /// name does not resolve, so a mismatched pair yields a column of the wrong type.
            auto column_in_storage = tryGetColumnInStorage(storage_snapshot, *requested_column);
            const auto & column_for_type = column_in_storage ? *column_in_storage : *requested_column;

            /// Subcolumn names count arrays from the root of the column (`sizeN`, a JSON path below an array),
            /// so a subcolumn is taken from the whole column when the shared offsets are its outer arrays.
            const auto & type_in_storage = column_for_type.getTypeInStorage();
            const auto * array_in_storage = typeid_cast<const DataTypeArray *>(type_in_storage.get());
            if (column_for_type.isSubcolumn() && array_in_storage
                && array_in_storage->getNumberOfDimensions() >= current_offsets.size())
            {
                DataTypePtr element_type = type_in_storage;
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    element_type = assert_cast<const DataTypeArray &>(*element_type).getNestedType();

                /// Every element is the default, so the subcolumn of one element is replicated.
                ColumnPtr column = createColumnWithDefaultValue(*element_type, "", 1);
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    column = ColumnArray::create(column, ColumnUInt64::create(1, 1));

                column = type_in_storage->getSubcolumn(column_for_type.getSubcolumnName(), column);
                for (size_t level = 0; level < current_offsets.size(); ++level)
                    column = assert_cast<const ColumnArray &>(*column).getDataPtr();

                size_t data_size = assert_cast<const ColumnUInt64 &>(*current_offsets.back()).getData().back();
                column = ColumnConst::create(column, data_size)->convertToFullColumnIfConst();
                for (auto it = current_offsets.rbegin(); it != current_offsets.rend(); ++it)
                    column = ColumnArray::create(column, *it);

                res_columns[i] = std::move(column);
                continue;
            }

            Names tuple_elements;
            SerializationPtr serialization = IDataType::getSerialization(column_for_type);

            /// Collect names of tuple elements on the path to the requested subcolumn, so they are skipped while
            /// getting the base type of array. Elements below the requested subcolumn belong to its own value type
            /// and must be kept, otherwise the Tuple wrapper is lost.
            const auto & requested_subcolumn_name = column_for_type.getSubcolumnName();
            /// Substreams rather than subcolumns: an element shadowed in the subcolumn namespace still
            /// contributes a dimension here. One element is shared by many paths, hence the dedup.
            NameSet visited_elements;
            serialization->enumerateStreams([&](const auto & path)
            {
                for (size_t j = 0; j < path.size(); ++j)
                {
                    if (path[j].type != ISerialization::Substream::TupleElement)
                        continue;

                    auto subcolumn_name = ISerialization::getSubcolumnNameForStream(path, j + 1);
                    if (subcolumn_name != requested_subcolumn_name
                        && !requested_subcolumn_name.starts_with(subcolumn_name + "."))
                        continue;

                    if (visited_elements.emplace(subcolumn_name).second)
                        tuple_elements.push_back(path[j].name_of_substream);
                }
            }, column_for_type.type);

            /// The number of dimensions that belongs to the array itself but not shared in Nested column.
            /// For example for column "n Nested(a UInt64, b Array(UInt64))" this value is 0 for `n.a` and 1 for `n.b`.
            size_t num_empty_dimensions = num_dimensions - current_offsets.size();

            auto base_type = getBaseTypeOfArray(column_for_type.getTypeInStorage(), tuple_elements);
            auto scalar_type = createArrayOfType(base_type, num_empty_dimensions);
            size_t data_size = assert_cast<const ColumnUInt64 &>(*current_offsets.back()).getData().back();

            /// Remove names of tuple elements because they are already processed by 'getBaseTypeOfArray'.
            auto subcolumn_name = removeTupleElementsFromSubcolumn(requested_subcolumn_name, tuple_elements);
            res_columns[i] = createColumnWithDefaultValue(*scalar_type, subcolumn_name, data_size);

            for (auto it = current_offsets.rbegin(); it != current_offsets.rend(); ++it)
                res_columns[i] = ColumnArray::create(res_columns[i], *it);
        }
        else
        {
            res_columns[i] = createColumnWithDefaultValue(*requested_column->getTypeInStorage(), requested_column->getSubcolumnName(), num_rows);
        }
    }
}

/// Whether `ast` calls a function whose result its arguments do not determine. A function that is not known here, such
/// as a user-defined one, is taken as one, and a subquery and an `IN` with a set read from a table as well.
static bool callsNonDeterministicFunction(const IAST & ast, const ContextPtr & context)
{
    if (ast.as<ASTSubquery>())
        return true;

    if (const auto * function = ast.as<ASTFunction>(); function && function->name != "lambda")
    {
        /// The set of `IN` is constant only when it is written in the expression, such as in `k IN (1, 2)`. A set
        /// read from a table, such as one of the `Set` engine, can change between two reads.
        if (functionIsInOrGlobalInOperator(function->name))
        {
            const auto * arguments = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
            if (!arguments || arguments->children.size() != 2)
                return true;

            const auto & set = arguments->children[1];
            const auto * set_function = set->as<ASTFunction>();
            if (!set->as<ASTLiteral>() && !(set_function && set_function->name == "tuple"))
                return true;
        }

        /// These are as deterministic as the aggregate function their arguments name, such as an unseeded
        /// `groupArraySample`, which is known only with the types of its arguments.
        static const NameSet functions_of_aggregate_functions{"arrayReduce", "arrayReduceInRanges", "initializeAggregation"};
        const auto resolver = FunctionFactory::instance().tryGet(function->name, context);
        if (!resolver || !resolver->isDeterministic() || functions_of_aggregate_functions.contains(resolver->getName()))
            return true;
    }

    return std::ranges::any_of(ast.children, [&](const ASTPtr & child) { return callsNonDeterministicFunction(*child, context); });
}

NameSet getNonDeterministicDefaults(
    const Names & column_names,
    const ColumnsDescription & columns,
    const std::function<bool(const String &)> & is_filled_from_default_in_some_part,
    ContextPtr context)
{
    const auto defaults = columns.getDefaults();

    /// The functions of a default are made as a reader makes them to fill a column, with the settings of the features they
    /// can use turned on (see `IMergeTreeReader::createContextForDefaultExpressions`): the query can have the settings the
    /// default was created with off.
    ContextMutablePtr context_for_defaults;

    /// For each column with a default visited, whether its default is non-deterministic. A subcolumn, which a default
    /// can read as well, is filled together with its column.
    std::unordered_map<String, bool> visited;
    std::function<bool(const String &)> is_non_deterministic = [&](const String & name)
    {
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (!column)
            return false;

        const auto it = defaults.find(column->getNameInStorage());
        if (it == defaults.end() || !is_filled_from_default_in_some_part(it->first))
            return false;

        if (const auto visited_it = visited.find(it->first); visited_it != visited.end())
            return visited_it->second;

        RequiredSourceColumnsVisitor::Data required_columns;
        auto expression = it->second.expression->clone();
        RequiredSourceColumnsVisitor(required_columns).visit(expression);

        if (!context_for_defaults)
        {
            context_for_defaults = Context::createCopy(context);
            enableAllExperimentalSettings(context_for_defaults);
        }

        const bool result = callsNonDeterministicFunction(*it->second.expression, context_for_defaults)
            || std::ranges::any_of(required_columns.requiredColumns(), is_non_deterministic);
        visited.emplace(it->first, result);
        return result;
    };

    NameSet result;
    for (const auto & name : column_names)
    {
        if (is_non_deterministic(name))
            result.insert(name);
    }
    return result;
}

}
