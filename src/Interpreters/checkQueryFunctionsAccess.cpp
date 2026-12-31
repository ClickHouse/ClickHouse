#include <Interpreters/checkQueryFunctionsAccess.h>

#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/FieldToDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTTableOverrides.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <base/scope_guard.h>

#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

void checkExpression(const IAST * ast, const ContextPtr & context);

/// Make the arguments for `checkArgumentsAccessOnBuild`, which checks the privileges that depend on them,
/// e.g. the name of a macro of `getMacro` or of a dictionary of `dictGet`: a constant column for a literal,
/// no column and type `Nothing` for another argument, which the checks treat as a value not known yet.
ColumnsWithTypeAndName getArgumentsForAccessCheck(const IAST & arguments)
{
    ColumnsWithTypeAndName result;
    for (const auto & argument : arguments.children)
    {
        if (const auto * literal = argument->as<ASTLiteral>())
        {
            auto type = applyVisitor(FieldToDataType(), literal->value);
            result.emplace_back(type->createColumnConst(1, literal->value), type, "");
        }
        else
            result.emplace_back(ColumnPtr{}, make_intrusive<DataTypeNothing>(), "");
    }
    return result;
}

/// Check the body of the SQL UDF `name`, with the UDFs it calls expanded.
void checkSQLFunctionBody(const String & name, const ContextPtr & context)
{
    auto definition = UserDefinedSQLFunctionFactory::instance().tryGet(name);
    const auto * create_function_query = definition ? definition->as<ASTCreateSQLFunctionQuery>() : nullptr;
    if (!create_function_query || !create_function_query->function_core)
        return;

    /// Check each body once per check: bodies can apply other functions several times each.
    /// Forget the checked bodies when the outermost check ends.
    thread_local std::unordered_set<String> functions_checked;
    if (functions_checked.contains(name))
        return;

    /// Reject a body that applies the function itself with `APPLY`: UDF expansion does not reach it.
    thread_local std::unordered_set<String> functions_in_check;
    if (!functions_in_check.insert(name).second)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Recursive function call detected during function call {}", name);
    SCOPE_EXIT({
        functions_in_check.erase(name);
        if (functions_in_check.empty())
            functions_checked.clear();
    });

    ASTPtr body = create_function_query->function_core->clone();
    UserDefinedSQLFunctionVisitor::visit(body, context);
    checkExpression(body.get(), context);
    functions_checked.insert(name);
}

/// Check the function that a single-part identifier names, if any, as a call of it.
void checkFunctionReference(const IAST & argument, const ContextPtr & context)
{
    const auto * identifier = argument.as<ASTIdentifier>();
    if (!identifier || identifier->compound())
        return;

    if (auto resolver = FunctionFactory::instance().tryGet(identifier->name(), context))
    {
        resolver->checkAccessOnBuild();
        /// Its arguments are not known before execution, e.g. the name of a macro of `getMacro`.
        resolver->checkArgumentsAccessOnBuild({});
    }
    checkSQLFunctionBody(identifier->name(), context);
}

void checkExpression(const IAST * ast, const ContextPtr & context)
{
    if (!ast)
        return;

    const String * function_name = nullptr;
    if (const auto * function = ast->as<ASTFunction>())
        function_name = &function->name;
    /// Check the function of `APPLY(f)` too: its name is not a node of the tree, so UDF expansion does not reach it.
    else if (const auto * apply = ast->as<ASTColumnsApplyTransformer>())
    {
        function_name = &apply->func_name;
        checkSQLFunctionBody(apply->func_name, context);
    }

    FunctionOverloadResolverPtr resolver = function_name ? FunctionFactory::instance().tryGet(*function_name, context) : nullptr;
    if (resolver)
    {
        resolver->checkAccessOnBuild();
        if (const auto * function = ast->as<ASTFunction>())
        {
            if (function->arguments)
                resolver->checkArgumentsAccessOnBuild(getArgumentsForAccessCheck(*function->arguments));
        }
        /// The arguments of the function of `APPLY(f)` are known only at execution.
        else
            resolver->checkArgumentsAccessOnBuild({});
    }

    /// Check a function passed by name: the analyzer makes a call of it from the first argument of a higher-order function,
    /// as in `arrayMap(demangle, arr)`, and from each operand of `f | g`.
    if (const auto * function = ast->as<ASTFunction>(); function && function->arguments)
    {
        const auto & arguments = function->arguments->children;
        if (isFunctionComposition(*function))
        {
            for (const auto & argument : arguments)
                checkFunctionReference(*argument, context);
        }
        else if (arguments.size() >= 2 && resolver && resolver->isHigherOrderFunction())
            checkFunctionReference(*arguments[0], context);
    }

    for (const auto & child : ast->children)
        checkExpression(child.get(), context);

    /// Walk the `GROUP BY` keys and `SET` assignments of a TTL: older versions do not keep them in `children`.
    if (const auto * ttl_element = ast->as<ASTTTLElement>())
    {
        for (const auto & key : ttl_element->group_by_key)
            checkExpression(key.get(), context);
        for (const auto & assignment : ttl_element->group_by_assignments)
            checkExpression(assignment.get(), context);
    }
}

/// Skip the type, codec and settings of a column: they are not expressions.
void checkColumnDeclaration(const IAST * ast, const ContextPtr & context)
{
    const auto * column = ast ? ast->as<ASTColumnDeclaration>() : nullptr;
    if (!column)
        return;

    checkExpression(column->getDefaultExpression().get(), context);
    checkExpression(column->getTTL().get(), context);
}

/// Skip the index type name, check its arguments: text index `preprocessor` and `postprocessor` are expressions.
void checkIndexDeclaration(const IAST * ast, const ContextPtr & context)
{
    const auto * index = ast ? ast->as<ASTIndexDeclaration>() : nullptr;
    if (!index)
        return;

    checkExpression(index->getExpression().get(), context);
    if (auto type = index->getType())
        checkExpression(type->arguments.get(), context);
}

void checkConstraintDeclaration(const IAST * ast, const ContextPtr & context)
{
    if (const auto * constraint = ast ? ast->as<ASTConstraintDeclaration>() : nullptr)
        checkExpression(constraint->expr, context);
}

void checkProjectionDeclaration(const IAST * ast, const ContextPtr & context)
{
    const auto * projection = ast ? ast->as<ASTProjectionDeclaration>() : nullptr;
    if (!projection)
        return;

    checkExpression(projection->query, context);
    checkExpression(projection->index, context);
}

void checkColumns(const ASTColumns * columns, const ContextPtr & context)
{
    if (!columns)
        return;

    if (columns->columns)
        for (const auto & column : columns->columns->children)
            checkColumnDeclaration(column.get(), context);

    if (columns->indices)
        for (const auto & index : columns->indices->children)
            checkIndexDeclaration(index.get(), context);

    if (columns->constraints)
        for (const auto & constraint : columns->constraints->children)
            checkConstraintDeclaration(constraint.get(), context);

    if (columns->projections)
        for (const auto & projection : columns->projections->children)
            checkProjectionDeclaration(projection.get(), context);

    checkExpression(columns->primary_key, context);
}

/// Skip the engine name, check its arguments: e.g. the sharding key of `Distributed`.
void checkStorage(const ASTStorage * storage, const ContextPtr & context)
{
    if (!storage)
        return;

    if (storage->engine)
        checkExpression(storage->engine->arguments.get(), context);

    checkExpression(storage->partition_by, context);
    checkExpression(storage->primary_key, context);
    checkExpression(storage->order_by, context);
    checkExpression(storage->sample_by, context);
    checkExpression(storage->ttl_table, context);
    checkExpression(storage->unique_key, context);
}

/// Expand UDFs in a copy, then check all the expressions: the hosts receive the query as written.
void checkExpandedQuery(const IAST & query, const ContextPtr & context)
{
    ASTPtr expanded = query.clone();
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(expanded, context);
    checkExpression(expanded.get(), context);
}

}

void checkQueryFunctionsAccess(const ASTCreateQuery & create, const ContextPtr & context)
{
    checkColumns(create.columns_list, context);
    checkStorage(create.storage, context);

    if (create.targets)
    {
        for (const auto & target : create.targets->targets)
        {
            checkColumns(target.inner_columns ? target.inner_columns->as<ASTColumns>() : nullptr, context);
            checkStorage(target.inner_engine ? target.inner_engine->as<ASTStorage>() : nullptr, context);
        }
    }

    /// Check the table overrides of `CREATE DATABASE`: the database creates its tables from them with the global context.
    if (create.table_overrides)
    {
        for (const auto & child : create.table_overrides->children)
        {
            if (const auto * table_override = child->as<ASTTableOverride>())
            {
                checkColumns(table_override->columns, context);
                checkStorage(table_override->storage, context);
            }
        }
    }
}

void checkQueryFunctionsAccess(const ASTAlterQuery & alter, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        checkColumnDeclaration(command.col_decl, context);
        checkIndexDeclaration(command.index_decl, context);
        checkConstraintDeclaration(command.constraint_decl, context);
        checkProjectionDeclaration(command.projection_decl, context);
        checkExpression(command.order_by, context);
        checkExpression(command.sample_by, context);
        checkExpression(command.ttl, context);
        checkExpression(command.predicate, context);
        checkExpression(command.update_assignments, context);
        checkExpression(command.partition, context);
        checkExpression(command.partitions, context);
    }
}

void checkQueryFunctionsAccess(const ASTDeleteQuery & query, const ContextPtr & context)
{
    checkExpandedQuery(query, context);
}

void checkQueryFunctionsAccess(const ASTUpdateQuery & query, const ContextPtr & context)
{
    checkExpandedQuery(query, context);
}

void checkQueryFunctionsAccess(const ASTSelectWithUnionQuery & query, const ContextPtr & context)
{
    checkExpression(&query, context);
}

}
