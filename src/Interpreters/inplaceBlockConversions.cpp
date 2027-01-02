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
#include <Parsers/ASTCreateSQLFunctionQuery.h>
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
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageDummy.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>

#include <fmt/format.h>

#include <Planner/CollectTableExpressionData.h>
#include <Planner/Utils.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_IDENTIFIER;
}

namespace Setting
{
    extern const SettingsBool prefer_column_name_to_alias;
}

namespace
{
/// The parameters of `lambda(tuple(x, y), body)`, see `RequiredSourceColumnsMatcher`.
void collectLambdaParameters(const ASTFunction & lambda, NameSet & names)
{
    const auto & parameters = lambda.arguments->children[0];
    if (const auto * parameters_tuple = parameters->as<ASTFunction>(); parameters_tuple && parameters_tuple->arguments)
    {
        for (const auto & parameter : parameters_tuple->arguments->children)
            if (const auto * identifier = parameter->as<ASTIdentifier>())
                names.insert(identifier->name());
    }
    else if (const auto * identifier = parameters->as<ASTIdentifier>())
        names.insert(identifier->name());
}

ASTFunction * tryGetLambda(const ASTPtr & ast)
{
    auto * function = ast->as<ASTFunction>();
    if (function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        return function;
    return nullptr;
}

/// The aliases of the values in an expression. The analyzer resolves an identifier to such an alias before the columns,
/// wherever the alias is in the expression. An alias of a lambda is not a value, and the aliases in the body of a lambda
/// are visible only in that lambda, see `QueryExpressionsAliasVisitor`.
void collectValueAliases(const ASTPtr & ast, NameSet & aliases)
{
    checkStackSize();

    if (tryGetLambda(ast))
        return;

    if (auto alias = ast->tryGetAlias(); !alias.empty())
        aliases.insert(alias);

    for (const auto & child : ast->children)
        collectValueAliases(child, aliases);
}

/// A subcolumn that a default expression reads: `subcolumn_name` of the column that the table gives the name to.
struct SubcolumnReference
{
    String column_name;
    String subcolumn_name;
};

using SubcolumnReferences = MapWithMemoryTracking<String, SubcolumnReference>;

/// The names of the identifiers and the aliases of an expression.
void collectNames(const ASTPtr & ast, NameSet & names)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
        names.insert(identifier->name());
    if (auto alias = ast->tryGetAlias(); !alias.empty())
        names.insert(alias);

    for (const auto & child : ast->children)
        collectNames(child, names);
}

/// Calls `func` for the identifiers that no parameter of an enclosing lambda binds. The second argument tells that there is
/// an alias with the name, or with the name of its first part. `aliases` are the ones of the scope of `ast`. In its own
/// expression the name of an alias is looked up further out.
template <typename Func>
void forEachIdentifier(
    ASTPtr & ast, const NameSet & parameters, const NameSet & outer_aliases, const NameSet & aliases, const Func & func)
{
    checkStackSize();

    if (auto alias = ast->tryGetAlias(); !alias.empty() && aliases.contains(alias))
    {
        NameSet other_aliases = aliases;
        other_aliases.erase(alias);
        forEachIdentifier(ast, parameters, outer_aliases, other_aliases, func);
        return;
    }

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const auto & first_part = identifier->name_parts.front();
        const bool has_alias = aliases.contains(first_part) || outer_aliases.contains(first_part);
        if (!parameters.contains(identifier->name()) && !parameters.contains(first_part))
            func(ast, has_alias);
        return;
    }

    if (auto * lambda = tryGetLambda(ast))
    {
        auto & body = lambda->arguments->children[1];
        NameSet body_parameters = parameters;
        collectLambdaParameters(*lambda, body_parameters);
        NameSet body_outer_aliases = outer_aliases;
        body_outer_aliases.insert(aliases.begin(), aliases.end());
        NameSet body_aliases;
        collectValueAliases(body, body_aliases);
        forEachIdentifier(body, body_parameters, body_outer_aliases, body_aliases, func);
        return;
    }

    for (auto & child : ast->children)
        forEachIdentifier(child, parameters, outer_aliases, aliases, func);
}

/// The defaults are resolved in one scope, where the calculated columns are aliases too. So `p.size0` or the `a` of
/// `a.key_x.y` could be an alias from another default, which is there only if that default is calculated. A subcolumn
/// that its own default does not bind gets a new name. Another one keeps its name, and the analyzer decides what it is.
void renameSubcolumnsInDefaults(ASTs & default_expressions, SubcolumnReferences & subcolumns, const Block & block)
{
    NameSet used_names = block.getNameSet();
    for (const auto & expression : default_expressions)
        collectNames(expression, used_names);
    for (const auto & [_, subcolumn] : subcolumns)
        used_names.insert(subcolumn.column_name);

    NameToNameMap new_names;
    SubcolumnReferences renamed_subcolumns;
    size_t index = 0;
    for (const auto & [name, subcolumn] : subcolumns)
    {
        String new_name;
        do
        {
            new_name = fmt::format("__subcolumn_{}", index);
            ++index;
        } while (used_names.contains(new_name));

        new_names.emplace(name, new_name);
        renamed_subcolumns.emplace(new_name, subcolumn);
    }

    auto rename = [&](ASTPtr & identifier, bool has_alias)
    {
        if (has_alias)
            return;

        auto it = new_names.find(identifier->as<ASTIdentifier &>().name());
        if (it == new_names.end())
            return;

        auto alias = identifier->tryGetAlias();
        identifier = make_intrusive<ASTIdentifier>(it->second);
        if (!alias.empty())
            identifier->setAlias(alias);
    };

    for (auto & expression : default_expressions)
    {
        /// The alias of the expression itself is the name of the column.
        NameSet aliases;
        for (const auto & child : expression->children)
            collectValueAliases(child, aliases);
        for (auto & child : expression->children)
            forEachIdentifier(child, /*parameters=*/ {}, /*outer_aliases=*/ {}, aliases, rename);
    }

    subcolumns.merge(renamed_subcolumns);
}

void collectLambdaAliases(const ASTPtr & ast, NameSet & aliases)
{
    checkStackSize();

    if (auto alias = ast->tryGetAlias(); !alias.empty() && tryGetLambda(ast))
        aliases.insert(alias);

    for (const auto & child : ast->children)
        collectLambdaAliases(child, aliases);
}

/// Removes the aliases of the identifiers that are lambdas and not values: such an alias does not bind the name of a value.
/// Returns the names of the lambdas.
NameSet removeAliasesOfLambdaIdentifiers(ASTPtr & expression, const ColumnsDescription & columns)
{
    NameSet lambdas;
    collectLambdaAliases(expression, lambdas);

    /// The removed alias can be the name of the next identifier.
    bool removed = !lambdas.empty();
    while (removed)
    {
        removed = false;
        NameSet aliases;
        collectValueAliases(expression, aliases);
        forEachIdentifier(expression, /*parameters=*/ {}, /*outer_aliases=*/ {}, aliases, [&](const ASTPtr & identifier, bool has_alias)
        {
            const auto & name = identifier->as<ASTIdentifier &>().name();
            auto alias = identifier->tryGetAlias();
            if (alias.empty() || has_alias || !lambdas.contains(name)
                || columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, name))
                return;

            lambdas.insert(alias);
            identifier->setAlias({});
            removed = true;
        });
    }
    return lambdas;
}

/// The names of the columns and the subcolumns that a default expression reads. `requiredColumns` does not follow the scopes
/// of the lambdas and the aliases, so it is not used for the subcolumns. With `prefer_column_name_to_alias` only an alias
/// in the body of a lambda binds a name. A compound name is the column if the alias has no such subcolumn.
NameSet getNamesReadByDefault(const ASTPtr & default_expression, const ColumnsDescription & columns, bool prefer_column_name_to_alias)
{
    auto expression = default_expression->clone();
    RequiredSourceColumnsVisitor::Data data;
    RequiredSourceColumnsVisitor(data).visit(expression);
    NameSet names = data.requiredColumns();

    auto is_subcolumn = [&](const String & name)
    {
        return !columns.has(name) && columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, name);
    };
    std::erase_if(names, is_subcolumn);

    removeAliasesOfLambdaIdentifiers(expression, columns);
    NameSet aliases;
    if (!prefer_column_name_to_alias)
        collectValueAliases(expression, aliases);
    forEachIdentifier(expression, /*parameters=*/ {}, /*outer_aliases=*/ {}, aliases, [&](const ASTPtr & node, bool has_alias)
    {
        const auto & identifier = node->as<ASTIdentifier &>();
        const auto & name = identifier.name();
        if (is_subcolumn(name) && (!has_alias || identifier.compound()))
            names.insert(name);
    });
    return names;
}

void collectFunctionNames(const ASTPtr & ast, NameSet & names)
{
    checkStackSize();

    if (const auto * function = ast->as<ASTFunction>())
        names.insert(function->name);

    for (const auto & child : ast->children)
        collectFunctionNames(child, names);
}

/// Collects the bodies of the SQL functions that an expression calls or passes by name. Only the analyzer expands the functions
/// in the structure of a table function.
void collectBodiesOfSQLFunctions(const ASTPtr & ast, const ColumnsDescription & columns, NameSet & visited_functions, ASTs & bodies)
{
    checkStackSize();

    auto expression = ast->clone();
    NameSet aliases = removeAliasesOfLambdaIdentifiers(expression, columns);

    NameSet names;
    collectFunctionNames(expression, names);
    std::erase_if(names, [&](const String & name) { return aliases.contains(name); });

    collectValueAliases(expression, aliases);
    forEachIdentifier(expression, /*parameters=*/ {}, /*outer_aliases=*/ {}, aliases, [&](const ASTPtr & identifier, bool has_alias)
    {
        const auto & name = identifier->as<ASTIdentifier &>().name();
        if (!has_alias && !columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, name))
            names.insert(name);
    });

    for (const auto & name : names)
    {
        if (!visited_functions.insert(name).second)
            continue;

        auto definition = UserDefinedSQLFunctionFactory::instance().tryGet(name);
        if (const auto * sql_function = definition ? definition->as<ASTCreateSQLFunctionQuery>() : nullptr; sql_function && sql_function->function_core)
        {
            bodies.push_back(sql_function->function_core);
            collectBodiesOfSQLFunctions(sql_function->function_core, columns, visited_functions, bodies);
        }
    }
}

ASTs getBodiesOfSQLFunctions(const ASTPtr & expression, const ColumnsDescription & columns)
{
    ASTs bodies;
    NameSet visited_functions;
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        collectBodiesOfSQLFunctions(expression, columns, visited_functions, bodies);
    return bodies;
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
    SubcolumnReferences & subcolumns,
    bool null_as_default,
    const NameToNameMap & nested_sizes_sources,
    bool prefer_column_name_to_alias)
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
        NameSet required_columns_names = getNamesReadByDefault(column_default_expr, columns, prefer_column_name_to_alias);

        for (const auto & body : getBodiesOfSQLFunctions(column_default_expr, columns))
            RequiredSourceColumnsVisitor(columns_context).visit(body);

        auto required_type = make_intrusive<ASTLiteral>(columns.get(required_column_name).type->getName());

        auto expr = makeASTFunction("_CAST", column_default_expr, required_type);

        /// The expression may read a subcolumn of another column (`d DEFAULT a.x.y` next to `a.x`), supplied or calculated
        /// here as well. The subcolumn is taken from the column that the table gives it: looked up in the block, the name
        /// could be a subcolumn of another column (the path `x.y` of a `JSON` column `a`).
        for (const auto & [name, _] : columns_context.required_names)
        {
            if (block.has(name) || columns.has(name))
                continue;

            /// An `EPHEMERAL` column is an input of a default expression as well.
            auto subcolumn = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, name);
            if (!subcolumn || !subcolumn->isSubcolumn())
                continue;

            subcolumns.try_emplace(name, subcolumn->getNameInStorage(), subcolumn->getSubcolumnName());
            if (required_columns_names.erase(name))
                required_columns_names.insert(subcolumn->getNameInStorage());
        }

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
                columns, default_expr_list_accum, added_columns, subcolumns,
                null_as_default && next_column, nested_sizes_sources, prefer_column_name_to_alias);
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
                columns, default_expr_list_accum, added_columns, subcolumns,
                null_as_default, nested_sizes_sources, prefer_column_name_to_alias);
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


struct DefaultRequiredExpressions
{
    ASTPtr expression_list;
    SubcolumnReferences subcolumns;
};

DefaultRequiredExpressions defaultRequiredExpressions(
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default,
    const NameToNameMap & nested_sizes_sources, ContextPtr context)
{
    const bool prefer_column_name_to_alias = context->getSettingsRef()[Setting::prefer_column_name_to_alias];
    ASTPtr default_expr_list = make_intrusive<ASTExpressionList>();

    NameSet added_columns;
    SubcolumnReferences subcolumns;
    for (const auto & column : required_columns)
        addDefaultRequiredExpressionsRecursively(
            block, column.name, column.type, columns, default_expr_list, added_columns, subcolumns, null_as_default, nested_sizes_sources,
            prefer_column_name_to_alias);

    if (default_expr_list->children.empty())
        return {};

    if (!subcolumns.empty())
        renameSubcolumnsInDefaults(default_expr_list->children, subcolumns, block);

    return {.expression_list = std::move(default_expr_list), .subcolumns = std::move(subcolumns)};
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
    /// The columns whose subcolumns the expression reads, and which are neither in `header` nor calculated by it.
    NameSet missing_columns;
};

/// The expression that replaces a column of the table that is not in the header. It may contain other such columns until it is ready.
struct ColumnReplacement
{
    /// The column of the table that the expression is made from.
    String column_name;
    QueryTreeNodePtr node;
    bool in_progress = false;
    bool ready = false;
};

void replaceColumns(
    QueryTreeNodePtr & node, const QueryTreeNodePtr & table, UnorderedMapWithMemoryTracking<String, ColumnReplacement> & replacements, NameSet & missing_columns)
{
    checkStackSize();

    if (const auto * column = node->as<ColumnNode>())
    {
        auto it = replacements.find(column->getColumnName());
        if (it == replacements.end() || column->getColumnSourceOrNull() != table)
            return;

        auto & replacement = it->second;
        if (!replacement.node)
        {
            missing_columns.insert(replacement.column_name);
            return;
        }
        if (replacement.in_progress)
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Default expressions of columns depend on each other through a subcolumn");

        if (!replacement.ready)
        {
            replacement.in_progress = true;
            replacement.node = replacement.node->clone();
            for (auto & child : replacement.node->getChildren())
                if (child)
                    replaceColumns(child, table, replacements, missing_columns);
            replacement.in_progress = false;
            replacement.ready = true;
        }
        node = replacement.node;
        return;
    }

    for (auto & child : node->getChildren())
        if (child)
            replaceColumns(child, table, replacements, missing_columns);
}

/// The analyzer looks for a column with the whole name before it looks for a subcolumn. So the table that the expressions
/// are resolved against has a column for each of `subcolumns`, which is then replaced with `getSubcolumn` of its column.
ResolvedExpressionList resolveExpressionList(
    const Block & header, const ASTPtr & expr_list, ContextPtr context, const ColumnsDescription & columns, const SubcolumnReferences & subcolumns = {})
{
    auto execution_context = Context::createCopy(context);
    /// Column defaults are stored SQL: read table names in them as written.
    execution_context->setAllowCompoundTableIdentifierQualification(false);
    if (execution_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        execution_context->setSetting("enable_case_insensitive_syntax", false);
    auto expression = buildQueryTree(expr_list, execution_context);

    UnorderedMapWithMemoryTracking<String, size_t> calculated_columns;
    if (!subcolumns.empty())
        for (size_t i = 0; i < expr_list->children.size(); ++i)
            calculated_columns.emplace(expr_list->children[i]->tryGetAlias(), i);

    NameSet columns_of_subcolumns;
    /// The alias of a calculated column `a` would take the name `a.b.c` of a subcolumn of `a.b`, so such an `a` is not an alias.
    NameSet calculated_columns_without_alias;
    for (const auto & [name, subcolumn] : subcolumns)
    {
        columns_of_subcolumns.insert(subcolumn.column_name);

        auto first_part = name.substr(0, name.find('.'));
        if (auto it = calculated_columns.find(first_part);
            it != calculated_columns.end() && first_part != subcolumn.column_name && !header.has(first_part))
        {
            expression->as<ListNode &>().getNodes().at(it->second)->removeAlias();
            calculated_columns_without_alias.insert(first_part);
        }
    }

    ColumnsDescription fake_column_descriptions{};
    auto add_column = [&](const String & name, const DataTypePtr & type)
    {
        /// The analyzer does not take a column with the name of a known subcolumn for a member of a `Nested`.
        fake_column_descriptions.add(
            ColumnDescription(name, type), /*after_column=*/ "", /*first=*/false, /*add_subcolumns=*/columns_of_subcolumns.contains(name));
    };

    /// The analyzer builds a `Nested` prefix (`n` for `n.a`, `n.b`) from these columns in their order, which must be the table's.
    for (const auto & column : columns)
    {
        if (const auto * in_header = header.findByName(column.name))
            add_column(column.name, in_header->type);
        else if (columns_of_subcolumns.contains(column.name) || calculated_columns_without_alias.contains(column.name))
            add_column(column.name, column.type);
    }
    for (const auto & column : header)
        if (!fake_column_descriptions.has(column.name))
            add_column(column.name, column.type);
    for (const auto & [name, subcolumn] : subcolumns)
    {
        const auto & type = calculated_columns.contains(subcolumn.column_name)
            ? columns.get(subcolumn.column_name).type
            : fake_column_descriptions.get(subcolumn.column_name).type;
        add_column(name, type->getSubcolumnType(subcolumn.subcolumn_name));
    }

    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, fake_column_descriptions);
    auto fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    QueryAnalyzer analyzer(false);
    analyzer.resolve(expression, fake_table_expression, execution_context);

    NameSet missing_columns;
    if (!subcolumns.empty())
    {
        /// The names are resolved now, so no alias or lambda parameter in the expressions can take the names used here.
        UnorderedMapWithMemoryTracking<String, ColumnReplacement> replacements;
        auto get_calculated_column = [&](const String & name) -> QueryTreeNodePtr
        {
            auto it = calculated_columns.find(name);
            if (it == calculated_columns.end())
                return nullptr;

            auto column = expression->as<ListNode &>().getNodes().at(it->second);
            /// The default value of a type is a literal, its type is not the one of the column.
            if (const auto & type = columns.get(name).type; !column->getResultType()->equals(*type))
                column = createCastFunction(column, type, execution_context);
            return column;
        };

        for (const auto & name : calculated_columns_without_alias)
            replacements.try_emplace(name, name, get_calculated_column(name));

        for (const auto & [name, subcolumn] : subcolumns)
        {
            const auto & column_name = subcolumn.column_name;
            auto column = get_calculated_column(column_name);
            if (!column && header.has(column_name))
                column = std::make_shared<ColumnNode>(
                    NameAndTypePair{column_name, header.getByName(column_name).type}, fake_table_expression);

            if (!header.has(column_name))
                replacements.try_emplace(column_name, column_name, column);
            replacements.try_emplace(name, column_name, column
                ? createResolvedFunction(execution_context, "getSubcolumn", {column, std::make_shared<ConstantNode>(subcolumn.subcolumn_name)})
                : nullptr);
        }

        replaceColumns(expression, fake_table_expression, replacements, missing_columns);
    }

    return {std::move(expression), std::move(execution_context), std::move(fake_table_expression), std::move(missing_columns)};
}

struct ResolvedDefaults
{
    ASTPtr expression_list;
    ResolvedExpressionList resolved;
};

/// Only the analyzer knows whether a name in a default is a subcolumn: the name can be the alias of a lambda from another
/// default, or be in the body of a SQL function. So a parent that it finds missing is added to the calculated columns.
std::optional<ResolvedDefaults> resolveDefaults(
    const Block & header, NamesAndTypesList required_columns, const ColumnsDescription & columns, ContextPtr context,
    bool null_as_default, const NameToNameMap & nested_sizes_sources)
{
    while (true)
    {
        auto defaults = defaultRequiredExpressions(header, required_columns, columns, null_as_default, nested_sizes_sources, context);
        if (!defaults.expression_list)
            return {};

        auto resolved = resolveExpressionList(header, defaults.expression_list, context, columns, defaults.subcolumns);
        if (resolved.missing_columns.empty())
            return ResolvedDefaults{std::move(defaults.expression_list), std::move(resolved)};

        for (const auto & name : resolved.missing_columns)
            required_columns.emplace_back(name, columns.get(name).type);
    }
}

ActionsDAG createExpressionsAnalyzer(const Block & header, const ASTPtr & expr_list, bool save_unneeded_columns, ResolvedExpressionList resolved)
{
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

    auto dag = createExpressionsAnalyzer(block, conversion_expr_list, true, resolveExpressionList(block, conversion_expr_list, context, columns));
    auto expression = std::make_shared<ExpressionActions>(std::move(dag), ExpressionActionsSettings(context));
    expression->execute(block);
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
    auto defaults = resolveDefaults(header, required_columns, columns, context, null_as_default, /*nested_sizes_sources=*/ {});
    return defaults ? defaults->resolved.expression : nullptr;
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

    auto defaults = resolveDefaults(header, required_columns, columns, context, null_as_default, nested_sizes_sources);
    if (!defaults)
        return {};
    return createExpressionsAnalyzer(header, defaults->expression_list, save_unneeded_columns, std::move(defaults->resolved));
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
    const String & column_name,
    const ColumnsDescription & columns,
    const ColumnDefaults & column_defaults,
    const Block & available_columns,
    bool prefer_column_name_to_alias)
{
    NameSet result;
    NameSet visited{column_name};
    VectorWithMemoryTracking<ASTPtr> expressions{column_defaults.at(column_name).expression};
    while (!expressions.empty())
    {
        auto expression = expressions.back();
        expressions.pop_back();

        auto names = getNamesReadByDefault(expression, columns, prefer_column_name_to_alias);
        for (const auto & body : getBodiesOfSQLFunctions(expression, columns))
            names.merge(getNamesReadByDefault(body, columns, prefer_column_name_to_alias));

        for (const auto & required : names)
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
    const Block & block, const NamesAndTypesList & required_columns, const ColumnsDescription & columns, bool null_as_default,
    ContextPtr context)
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
            auto read_columns = getColumnsReadByDefault(
                source, columns, column_defaults, available_columns, context->getSettingsRef()[Setting::prefer_column_name_to_alias]);
            if (std::ranges::none_of(read_columns, [&](const String & name) { return members_without_default.contains(name); }))
            {
                result.emplace(nested_name, source);
                break;
            }
        }
    }
    return result;
}

void addNestedSizesDefaults(ColumnsDescription & columns, const Block & header, ContextPtr context)
{
    if (!columns.hasDefaults())
        return;

    auto sizes_sources = getNestedSizesSources(/*block=*/ {}, header.getNamesAndTypesList(), columns, /*null_as_default=*/ false, context);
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

    /// A reader resolves the names in a default with the settings of the server, not of the query.
    const bool prefer_column_name_to_alias = context->getGlobalContext()->getSettingsRef()[Setting::prefer_column_name_to_alias];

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

        if (!context_for_defaults)
        {
            context_for_defaults = Context::createCopy(context);
            enableAllExperimentalSettings(context_for_defaults);
        }

        auto expressions = getBodiesOfSQLFunctions(it->second.expression, columns);
        expressions.push_back(it->second.expression);
        const bool result = std::ranges::any_of(expressions, [&](const ASTPtr & expression)
        {
            return callsNonDeterministicFunction(*expression, context_for_defaults)
                || std::ranges::any_of(
                    getNamesReadByDefault(expression, columns, prefer_column_name_to_alias), is_non_deterministic);
        });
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
