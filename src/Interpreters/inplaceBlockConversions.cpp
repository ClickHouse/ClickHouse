#include <Interpreters/inplaceBlockConversions.h>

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
#include <DataTypes/NullableUtils.h>
#include <DataTypes/hasNullable.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionFactory.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageDummy.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/re2.h>
#include <Common/typeid_cast.h>
#include <Common/quoteString.h>

#include <Planner/CollectTableExpressionData.h>
#include <Planner/Utils.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>

#include <boost/container_hash/hash.hpp>

namespace DB
{

namespace Setting
{
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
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
        {
            /// The alias `g` of the short identifier `old_name` (`(old_name AS g) + g(-2)`) refers to the binding of
            /// `old_name` in the nested lambda as a value, but to the callable alias `old_name` of the outer lambda
            /// as a function, see `QueryExpressionsAliasVisitor::updateAliasesIfNeeded`. Only the second one is
            /// renamed, and one alias cannot keep both, so refuse instead of calling another function.
            if (rename_calls && !identifier->compound() && identifier->name() == old_name && !ast->tryGetAlias().empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot rewrite the default expression that reads a subcolumn of a calculated column: "
                    "the alias {} of the identifier {} refers to both a value and the callable alias {} of an outer lambda",
                    backQuote(ast->tryGetAlias()), backQuote(old_name), backQuote(old_name));
            return;
        }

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
            body, old_name, new_name, sibling_parameters, nested_rename_calls, nested_callable_names, nested, nested_rename_identifiers);
        return;
    }

    if (auto * function = ast->as<ASTFunction>(); function && rename_calls && function->name == old_name)
        function->name = new_name;

    for (auto & child : ast->children)
        renameLambdaParameterReferences(child, old_name, new_name, sibling_parameters, rename_calls, callable_names, nested_parameters, rename_identifiers);
}

/// Replace the identifiers `name` with `getSubcolumn(column_name, 'subcolumn_name')`.
/// Only the free references are replaced: a parameter of a lambda stays an identifier, and the body of a lambda
/// that binds `name` (`arrayMap(`a.x` -> `a.x` + 1, arr)`) refers to the parameter, not to the subcolumn.
/// The identifier `column_name` that the replacement brings must refer to the column as well: a parameter with
/// this name of a lambda around the replacement (`arrayMap(a -> `a.x`, arr)`), or an alias with this name in its body
/// (`arrayMap(y -> length(([1] AS a)) + `a.x`, arr)`), is renamed, so it does not capture it.
/// `callable_names` are the callable names visible at `ast`, see `collectLambdaBodyLambdaAliases`.
void replaceIdentifierWithSubcolumnExtraction(
    ASTPtr & ast,
    const String & name,
    const String & column_name,
    const String & subcolumn_name,
    const NameSet & lambda_parameters,
    const NameSet & callable_names)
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
            String new_name = "__lambda_parameter_" + old_name;
            while (used_names.contains(new_name))
                new_name += "_";

            NameSet sibling_parameters = bound_names;
            sibling_parameters.erase(old_name);

            /// The calls `old_name(...)` refer to the alias, if it is a callable alias in the body.
            bool rename_calls = lambda_aliases.contains(old_name);

            parameters.erase(old_name);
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

        replaceIdentifierWithSubcolumnExtraction(body, name, column_name, subcolumn_name, parameters, body_callable_names);
        return;
    }

    for (auto & child : ast->children)
        replaceIdentifierWithSubcolumnExtraction(child, name, column_name, subcolumn_name, lambda_parameters, callable_names);
}

/// Whether the NULLs of the column `name` of the block are replaced by the default of the column of type `type`.
bool convertsNullToDefault(const Block & block, const String & name, const DataTypePtr & type, bool null_as_default)
{
    const auto * column = block.findByName(name);
    return null_as_default && column && isNullableOrLowCardinalityNullable(column->type) && !isNullableOrLowCardinalityNullable(type);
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
    ASTPtr default_expr_list_accum,
    NameSet & added_columns,
    bool null_as_default,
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

            /// An `EPHEMERAL` column is an input of a default expression as well.
            auto subcolumn = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, name);
            if (!subcolumn || !subcolumn->isSubcolumn())
                continue;

            auto column_name = subcolumn->getNameInStorage();
            if (block.has(column_name) && !convertsNullToDefault(block, column_name, subcolumn->getTypeInStorage(), null_as_default))
                continue;

            /// An alias with this name in the expression (`plus(p.size0, 9 AS p.size0)`) is found before the columns,
            /// also in the bodies of the lambdas that do not bind the name themselves, so the identifiers refer to it.
            NameSet expression_aliases;
            collectLambdaBodyAliases(column_default_expr, expression_aliases);
            if (expression_aliases.contains(name))
                continue;

            /// The function `getSubcolumn` of the replacement must not call a callable alias with its name
            /// outside of the lambdas, see `collectLambdaBodyLambdaAliases`.
            if (hasFreeReference(column_default_expr, name, {}))
            {
                NameSet callable_aliases;
                collectLambdaBodyLambdaAliases(column_default_expr, callable_aliases);
                if (callable_aliases.contains("getSubcolumn"))
                {
                    NameSet used_names;
                    collectIdentifierNames(column_default_expr, used_names);
                    String new_name = "__alias_getSubcolumn";
                    while (used_names.contains(new_name))
                        new_name += "_";
                    renameLambdaParameterReferences(column_default_expr, "getSubcolumn", new_name, {}, /*rename_calls=*/ true, callable_aliases);
                    renameLambdaBodyAliases(column_default_expr, "getSubcolumn", new_name);
                }
            }

            NameSet callable_names;
            collectLambdaBodyLambdaAliases(column_default_expr, callable_names);
            replaceIdentifierWithSubcolumnExtraction(column_default_expr, name, column_name, subcolumn->getSubcolumnName(), {}, callable_names);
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
                columns, default_expr_list_accum, added_columns,
                null_as_default && next_column, nested_sizes_sources);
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
                columns, default_expr_list_accum, added_columns,
                null_as_default, nested_sizes_sources);
            return;
        }

        /// This column is required, but doesn't have default expression, so lets use "default default"
        auto default_value = column.type->getDefault();
        ASTPtr expr = make_intrusive<ASTLiteral>(default_value);
        if (is_column_in_query && convert_null_to_default)
        {
            /// We should CAST default value to required type, otherwise the result of ifNull function can be different type.
            auto cast_expr = makeASTFunction("_CAST", std::move(expr), make_intrusive<ASTLiteral>(columns.get(required_column_name).type->getName()));
            expr = makeASTFunction("ifNull", make_intrusive<ASTIdentifier>(required_column_name), std::move(cast_expr));
        }
        default_expr_list_accum->children.emplace_back(setAlias(expr, required_column_name));
        added_columns.emplace(required_column_name);
    }
}


ASTPtr defaultRequiredExpressions(
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default,
    const NameToNameMap & nested_sizes_sources)
{
    ASTPtr default_expr_list = make_intrusive<ASTExpressionList>();

    NameSet added_columns;
    for (const auto & column : required_columns)
        addDefaultRequiredExpressionsRecursively(block, column.name, column.type, columns, default_expr_list, added_columns, null_as_default, nested_sizes_sources);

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
        if (conversionReplacesNullsWithDefault(column_in_block.type, required_column.type))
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

bool conversionReplacesNullsWithDefault(const DataTypePtr & type_from, const DataTypePtr & type_to)
{
    return isNullableOrLowCardinalityNullable(type_from) && !isNullableOrLowCardinalityNullable(type_to);
}

bool conversionReplacesNullsWithDefault(const DataTypePtr & type_from, const DataTypePtr & type_to, std::string_view subcolumn_name)
{
    if (conversionReplacesNullsWithDefault(type_from, type_to))
        return true;

    /// A `Nullable` around a part of the name hides in the type of the subcolumn that the rest of the name loses its own NULLs.
    auto get_type_without_parent_nullable = [&](const DataTypePtr & type, size_t size) -> DataTypePtr
    {
        auto parent = size ? type->tryGetSubcolumnType(subcolumn_name.substr(0, size)) : type;
        while (parent && isArray(parent))
            parent = assert_cast<const DataTypeArray &>(*parent).getNestedType();
        return parent ? removeNullable(parent)->tryGetSubcolumnType(subcolumn_name.substr(size ? size + 1 : 0)) : nullptr;
    };

    for (size_t size = 0; size < subcolumn_name.size(); size = subcolumn_name.find('.', size + 1))
    {
        auto from = get_type_without_parent_nullable(type_from, size);
        auto to = get_type_without_parent_nullable(type_to, size);
        if (from && to && conversionReplacesNullsWithDefault(from, to))
            return true;
    }
    return false;
}

namespace
{

/// `IDataType::equals`, remembered for the pairs of types compared last. An entry holds its types, so that their addresses are
/// not taken by other types while it is in the cache.
bool equalsCached(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    if (lhs == rhs)
        return true;

    struct Entry
    {
        DataTypePtr lhs;
        DataTypePtr rhs;
        bool equal = false;
    };
    using Key = std::pair<const IDataType *, const IDataType *>;
    static constexpr size_t max_entries = 256;
    thread_local std::unordered_map<Key, Entry, boost::hash<Key>> cache;

    Key key{lhs.get(), rhs.get()};
    if (auto it = cache.find(key); it != cache.end())
        return it->second.equal;

    if (cache.size() >= max_entries)
        cache.clear();

    bool equal = lhs->equals(*rhs);
    cache.emplace(key, Entry{lhs, rhs, equal});
    return equal;
}

bool isPathUnder(std::string_view path, std::string_view prefix)
{
    return path.size() > prefix.size() && path.starts_with(prefix) && path[prefix.size()] == '.';
}

/// A component of `name` that is one of `names` (the longest one), followed by the end of the name or a dot.
std::optional<size_t> findLongestComponent(std::string_view name, const Strings & names)
{
    std::optional<size_t> result;
    for (size_t i = 0; i < names.size(); ++i)
    {
        const auto & component = names[i];
        if ((name == component || isPathUnder(name, component)) && (!result || component.size() > names[*result].size()))
            result = i;
    }
    return result;
}

/// Whether a name of `names` other than the one at `position` is under it or it is under that name.
bool hasOverlappingName(const Strings & names, size_t position)
{
    for (size_t i = 0; i < names.size(); ++i)
        if (i != position && (isPathUnder(names[i], names[position]) || isPathUnder(names[position], names[i])))
            return true;
    return false;
}

/// Whether `name` resolves to a substream of `kind` in `type`: a declared name (a `Tuple` element) takes the place of a generated one.
bool resolvesToSubstream(const IDataType & type, std::string_view name, ISerialization::Substream::Type kind)
{
    auto info = type.tryGetSubcolumnInfo(name);
    return info && !info->substreams_path.empty() && info->substreams_path.back().type == kind;
}

bool canHoldJSONObject(const DataTypePtr & type)
{
    auto nested = removeNullable(removeLowCardinality(type));
    if (DataTypeObject::canParseObjectValue(nested) || nested->getTypeId() == TypeIndex::Dynamic)
        return true;
    if (const auto * variant = typeid_cast<const DataTypeVariant *>(nested.get()))
        return std::ranges::any_of(variant->getVariants(), canHoldJSONObject);
    return false;
}

/// Whether the types have the same typed paths under `prefix` (and `prefix` itself if `with_prefix`).
bool haveSameTypedPathsUnder(const DataTypeObject & lhs, const DataTypeObject & rhs, std::string_view prefix, bool with_prefix)
{
    auto is_subset = [&](const DataTypeObject & from, const DataTypeObject & to)
    {
        for (const auto & [path, type] : from.getTypedPaths())
        {
            if (!isPathUnder(path, prefix) && !(with_prefix && path == prefix))
                continue;
            auto it = to.getTypedPaths().find(path);
            if (it == to.getTypedPaths().end() || !it->second->equals(*type))
                return false;
        }
        return true;
    };
    return is_subset(lhs, rhs) && is_subset(rhs, lhs);
}

/// Whether a typed path of `type` is `path`, is under it, or `path` is under it.
bool hasTypedPathOverlapping(const DataTypeObject & type, std::string_view path)
{
    return std::ranges::any_of(type.getTypedPaths(), [&](const auto & typed_path)
    {
        return typed_path.first == path || isPathUnder(path, typed_path.first) || isPathUnder(typed_path.first, path);
    });
}

/// Whether a value of `from` can have a NULL where `to` has no NULL. A `Variant` or a `Dynamic` counts as one when the types differ.
bool castCanDropNull(const DataTypePtr & from, const DataTypePtr & to)
{
    if (!hasTypeThatCanContainNulls(from) || from->equals(*to))
        return false;
    if (canContainNull(*from) && !canContainNull(*to))
        return true;

    auto from_nested = removeLowCardinalityAndNullable(from);
    auto to_nested = removeLowCardinalityAndNullable(to);

    const auto * from_array = typeid_cast<const DataTypeArray *>(from_nested.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_nested.get());
    if (from_array && to_array)
        return castCanDropNull(from_array->getNestedType(), to_array->getNestedType());

    const auto * from_map = typeid_cast<const DataTypeMap *>(from_nested.get());
    const auto * to_map = typeid_cast<const DataTypeMap *>(to_nested.get());
    if (from_map && to_map)
        return castCanDropNull(from_map->getNestedType(), to_map->getNestedType());

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_nested.get());
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to_nested.get());
    if (from_tuple && to_tuple)
    {
        auto positions = tryGetTupleCastElementPositions(*from_tuple, *to_tuple);
        if (!positions)
            return true;
        for (size_t i = 0; i < positions->size(); ++i)
            if ((*positions)[i] && castCanDropNull(from_tuple->getElement(*(*positions)[i]), to_tuple->getElement(i)))
                return true;
        return false;
    }

    return isVariant(*from_nested) || isDynamic(*from_nested);
}

/// Whether a component of type `type` inside a `Nullable`, read as a subcolumn, is NULL where the `Nullable` is NULL.
bool keepsNullsOfParent(const DataTypePtr & type)
{
    return canContainNull(*makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(type));
}

/// Whether a `SKIP REGEXP` of `type` removes `path` under any match mode: `CAST` tests the root path and every ancestor of the path.
bool canBeSkippedByRegexp(const DataTypeObject & type, std::string_view path)
{
    for (const auto & regexp_string : type.getPathRegexpsToSkip())
    {
        re2::RE2 regexp(regexp_string);
        if (!regexp.ok())
            return true;

        /// A full match is a partial match as well.
        auto matches = [&](std::string_view prefix) { return RE2::PartialMatch(re2::StringPiece(prefix.data(), prefix.size()), regexp); };
        if (matches({}))
            return true;

        for (size_t pos = 0;;)
        {
            size_t dot = path.find('.', pos);
            if (matches(path.substr(0, dot)))
                return true;
            if (dot == std::string_view::npos)
                break;
            pos = dot + 1;
        }
    }
    return false;
}

}

ConvertibleSubcolumnPrefix getConvertibleSubcolumnPrefix(
    const DataTypePtr & type_in_part,
    const DataTypePtr & type_in_table,
    std::string_view subcolumn_name,
    std::optional<size_t> max_prefix_size)
{
    /// A prefix of the name that is read from the part and converted: its size in the name in the table, the name in the part,
    /// and the subcolumn extracted after it when it is not the rest of the name.
    struct Boundary
    {
        size_t size = 0;
        String in_part;
        std::optional<String> rest;
        DataTypePtr part;
        DataTypePtr table;
        bool inside_nullable = false;
    };

    std::vector<Boundary> boundaries{Boundary{}};
    /// The boundary from which the rest of the name is read as it is: the types are equal there, or the rest is readable as is.
    std::optional<Boundary> accepted;

    DataTypePtr part = type_in_part;
    DataTypePtr table = type_in_table;
    size_t array_level = 0;
    /// The arrays around the current types since the start of the name: an object names the subcolumns of its typed paths after them.
    size_t object_array_level = 0;
    bool inside_nullable = false;

    auto rest_of_name = [&](size_t size)
    {
        if (size == 0)
            return subcolumn_name;
        if (size >= subcolumn_name.size())
            return std::string_view{};
        return subcolumn_name.substr(size + 1);
    };

    auto join = [](const String & prefix, std::string_view component)
    {
        return prefix.empty() ? String(component) : prefix + "." + String(component);
    };

    auto consume = [&](size_t component_size, std::string_view component_in_part, DataTypePtr new_part, DataTypePtr new_table, std::optional<String> rest = {})
    {
        const auto & last = boundaries.back();
        size_t size = last.size == 0 ? component_size : last.size + 1 + component_size;
        boundaries.push_back(Boundary{size, join(last.in_part, component_in_part), std::move(rest), new_part, new_table, inside_nullable});
        part = std::move(new_part);
        table = std::move(new_table);
        array_level = 0;
    };

    while (true)
    {
        const auto & current = boundaries.back();
        auto rest = rest_of_name(current.size);

        if (equalsCached(part, table))
        {
            accepted = current;
            break;
        }

        if (rest.empty())
            break;

        auto is_substream_in_both = [&](ISerialization::Substream::Type kind)
        {
            String name_in_part = current.in_part.empty() ? String(rest) : current.in_part + "." + String(rest);
            return resolvesToSubstream(*type_in_part, name_in_part, kind) && resolvesToSubstream(*type_in_table, subcolumn_name, kind);
        };

        if (const auto * part_array = typeid_cast<const DataTypeArray *>(part.get()))
        {
            const auto * table_array = typeid_cast<const DataTypeArray *>(table.get());
            if (!table_array)
                break;
            if (rest == "size" + std::to_string(array_level) && is_substream_in_both(ISerialization::Substream::ArraySizes))
            {
                accepted = current;
                break;
            }
            part = part_array->getNestedType();
            table = table_array->getNestedType();
            ++array_level;
            ++object_array_level;
            continue;
        }

        if (const auto * part_nullable = typeid_cast<const DataTypeNullable *>(part.get()))
        {
            const auto * table_nullable = typeid_cast<const DataTypeNullable *>(table.get());
            if (!table_nullable)
                break;
            if (rest == "null" && is_substream_in_both(ISerialization::Substream::NullMap))
            {
                accepted = current;
                break;
            }
            part = part_nullable->getNestedType();
            table = table_nullable->getNestedType();
            inside_nullable = true;
            continue;
        }

        if (const auto * part_tuple = typeid_cast<const DataTypeTuple *>(part.get()))
        {
            const auto * table_tuple = typeid_cast<const DataTypeTuple *>(table.get());
            if (!table_tuple)
                break;
            /// A name through elements whose names are under one another resolves to one of them by the type's own rule.
            auto element = findLongestComponent(rest, table_tuple->getElementNames());
            if (!element || hasOverlappingName(table_tuple->getElementNames(), *element))
                break;
            auto positions = tryGetTupleCastElementPositions(*part_tuple, *table_tuple);
            if (!positions || !(*positions)[*element])
                break;
            size_t part_element = *(*positions)[*element];
            if (hasOverlappingName(part_tuple->getElementNames(), part_element))
                break;
            /// An element read alone has its own NULLs and those of the `Nullable` in one null map. The conversion of the whole column
            /// gives a default or an error for the first ones, if the new type of the element has no NULL, and never throws on the others.
            const auto & type_of_part_element = part_tuple->getElement(part_element);
            const auto & type_of_table_element = table_tuple->getElement(*element);
            if (inside_nullable
                && (castCanDropNull(type_of_part_element, type_of_table_element)
                    || (keepsNullsOfParent(type_of_part_element) && !keepsNullsOfParent(type_of_table_element))))
                break;
            consume(
                table_tuple->getElementNames()[*element].size(),
                part_tuple->getElementNames()[part_element],
                part_tuple->getElement(part_element),
                table_tuple->getElement(*element));
            continue;
        }

        if (const auto * part_map = typeid_cast<const DataTypeMap *>(part.get()))
        {
            const auto * table_map = typeid_cast<const DataTypeMap *>(table.get());
            if (!table_map || !part_map->getKeyType()->equals(*table_map->getKeyType()))
                break;
            /// The keys, the values and the sizes are the elements of the nested `Array(Tuple(keys, values))`; a key subcolumn is
            /// not one of them, so it is extracted from the whole column.
            part = part_map->getNestedType();
            table = table_map->getNestedType();
            continue;
        }

        if (const auto * part_variant = typeid_cast<const DataTypeVariant *>(part.get()))
        {
            const auto * table_variant = typeid_cast<const DataTypeVariant *>(table.get());
            if (!table_variant)
                break;

            Strings table_variant_names;
            for (const auto & variant : table_variant->getVariants())
                table_variant_names.push_back(variant->getName());

            auto variant_in_table = findLongestComponent(rest, table_variant_names);
            bool part_variants_in_table = std::ranges::all_of(part_variant->getVariants(), [&](const auto & variant)
            {
                return table_variant->tryGetVariantDiscriminator(variant->getName()).has_value();
            });

            if (variant_in_table && part_variants_in_table && part_variant->tryGetVariantDiscriminator(table_variant_names[*variant_in_table]))
                accepted = current;
            break;
        }

        if (const auto * part_object = typeid_cast<const DataTypeObject *>(part.get()))
        {
            const auto * table_object = typeid_cast<const DataTypeObject *>(table.get());
            /// The other parameters change only by a mutation, while it is pending the whole column is read.
            if (!table_object || part_object->getSchemaFormat() != table_object->getSchemaFormat()
                || part_object->getMaxDynamicPaths() != table_object->getMaxDynamicPaths()
                || part_object->getMaxDynamicTypes() != table_object->getMaxDynamicTypes()
                || part_object->getPathsToSkip() != table_object->getPathsToSkip()
                || part_object->getPathRegexpsToSkip() != table_object->getPathRegexpsToSkip())
                break;

            if (rest == DataTypeObject::SPECIAL_SUBCOLUMN_NAME_FOR_DISTINCT_PATHS_CALCULATION)
                break;

            /// A typed path takes the place of a sub-object or a combined subcolumn whose prefixed name coincides with it.
            auto path = table_object->getSubcolumnPath(rest, object_array_level);
            auto sub_object = DataTypeObject::tryGetPrefixedSubcolumn(rest, DataTypeObject::SUB_OBJECT_SUBCOLUMN_PREFIX);
            auto combined = DataTypeObject::tryGetPrefixedSubcolumn(rest, DataTypeObject::COMBINED_SUBCOLUMN_PREFIX);
            const bool prefixed = sub_object || combined;
            if (prefixed && !path.is_typed)
            {
                if (!part_object->getSubcolumnPath(rest, object_array_level).is_typed && table_object->getPathRegexpsToSkip().empty()
                    && haveSameTypedPathsUnder(*part_object, *table_object, sub_object ? *sub_object : *combined, combined.has_value()))
                    accepted = current;
                break;
            }

            if (canBeSkippedByRegexp(*table_object, path.path))
                break;

            if (!path.is_typed)
            {
                /// A dynamic path of the table is read as the same dynamic path of the part, unless one of the types has a typed path there.
                if (!hasTypedPathOverlapping(*table_object, path.path) && !hasTypedPathOverlapping(*part_object, path.path))
                    accepted = current;
                break;
            }

            if (!haveSameTypedPathsUnder(*part_object, *table_object, path.path, /*with_prefix=*/ false))
                break;

            const auto & type_in_table_of_path = table_object->getTypedPaths().at(path.path);
            auto part_path = part_object->getTypedPaths().find(path.path);
            if (part_path != part_object->getTypedPaths().end())
            {
                if (part_path->second->equals(*type_in_table_of_path))
                {
                    accepted = current;
                    break;
                }
                /// The conversion of an object turns a NULL that the new type of a typed path cannot hold into a default,
                /// while a CAST throws on it.
                if (castCanDropNull(part_path->second, type_in_table_of_path))
                    break;
                consume(path.path.size(), path.path, part_path->second, type_in_table_of_path, path.rest);
                break;
            }

            /// A type hint on a dynamic path of the part: the path is read as `Dynamic` and cast to the hinted type, unless the part
            /// keeps a part of the value elsewhere (in a typed path around it) or the hinted type takes an object, which the path
            /// does not hold. The part reads a prefixed name as a sub-object or a combined subcolumn.
            if (prefixed || hasTypedPathOverlapping(*part_object, path.path) || canHoldJSONObject(type_in_table_of_path))
                break;
            consume(path.path.size(), path.path, part_object->getDynamicType(), type_in_table_of_path, path.rest);
            break;
        }

        break;
    }

    auto make_result = [&](size_t size, String in_part, std::optional<String> rest)
    {
        ConvertibleSubcolumnPrefix result;
        result.in_table = String(subcolumn_name.substr(0, size));
        result.in_part = std::move(in_part);
        result.rest = rest ? std::move(*rest) : String(rest_of_name(size));
        return result;
    };

    /// Whether the subcolumn read through the prefix has the value of the whole column where a `Nullable` around the prefix is NULL.
    auto has_nulls_of_whole_column = [&](const Boundary & boundary)
    {
        if (!boundary.inside_nullable)
            return true;
        bool is_whole_name = boundary.size == subcolumn_name.size();
        /// A prefix that cannot be NULL has a default there: an empty array or map stays empty, a CAST of others may give another value.
        if (!keepsNullsOfParent(boundary.part))
            return is_whole_name
                && ((isArray(boundary.part) && isArray(boundary.table)) || (isMap(boundary.part) && isMap(boundary.table)));
        if (is_whole_name)
            return true;
        if (!keepsNullsOfParent(boundary.table))
            return false;

        /// `null` of the prefix is a null map that already includes these NULLs, `null` of the whole column is NULL there.
        std::string_view rest = boundary.rest ? std::string_view(*boundary.rest) : rest_of_name(boundary.size);
        auto prefix_type = type_in_table->tryGetSubcolumnType(subcolumn_name.substr(0, boundary.size));
        auto rest_type = prefix_type ? prefix_type->tryGetSubcolumnType(rest) : nullptr;
        auto subcolumn_type = type_in_table->tryGetSubcolumnType(subcolumn_name);
        return rest_type && subcolumn_type && rest_type->equals(*subcolumn_type);
    };

    size_t max_size = max_prefix_size.value_or(subcolumn_name.size());

    /// From the accepted boundary on, every component boundary of the name can be read: the rest is the same in both types.
    if (accepted && max_size >= accepted->size)
    {
        size_t size = std::min(max_size, subcolumn_name.size());
        if (size > accepted->size)
        {
            /// The cap comes from the same table type and name, so it is a component boundary.
            auto in_part = accepted->size == 0
                ? String(subcolumn_name.substr(0, size))
                : accepted->in_part + String(subcolumn_name.substr(accepted->size, size - accepted->size));
            return make_result(size, std::move(in_part), {});
        }
        return make_result(accepted->size, accepted->in_part, accepted->rest);
    }

    for (auto it = boundaries.rbegin(); it != boundaries.rend(); ++it)
        if (it->size <= max_size && has_nulls_of_whole_column(*it))
            return make_result(it->size, it->in_part, it->rest);

    return {};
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
    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default, /*nested_sizes_sources=*/ {});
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

    ASTPtr expr_list = defaultRequiredExpressions(header, required_columns, columns, null_as_default, nested_sizes_sources);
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
    const NameSet & columns_extracted_from_source)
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
        if (columns_extracted_from_source.contains(requested_column->name)
            || isSubcolumnOfAvailableColumn(storage_snapshot, *requested_column, requested_columns, additional_available_columns))
            continue;

        std::vector<ColumnPtr> current_offsets;
        size_t num_dimensions = 0;

        const auto * array_type = typeid_cast<const DataTypeArray *>(requested_column->type.get());
        if (array_type && !offsets_columns.empty())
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
