#include <Interpreters/checkDefinitionFunctionsAccess.h>

#include <Access/Common/AccessFlags.h>
#include <Core/QualifiedTableName.h>
#include <Common/quoteString.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTViewTargets.h>
#include <Storages/checkAndGetLiteralArgument.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Some funcs (`joinGet`, `predictXGBoost` and `assignCentroid`) are stored with the name as written, which leads to
/// ambiguous resolution later depending on the context. Forbid unqualified names in such scenarios.
void checkNameIsQualified(const String & object_name, const String & name, const ContextPtr & context)
{
    if (context->isDDLOrOnClusterInternal())
        return;

    if (QualifiedTableName::parseFromString(object_name).database.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The name {} in function {} of a table definition must be qualified with a database", backQuote(object_name), name);
}

/// A name computed by an expression is replaced with its value, so that the stored definition names the object that was
/// checked: this makes context-dependent expressions like `currentDatabase()` consistent.
void persistName(ASTPtr & argument, const String & object_name)
{
    if (argument->as<ASTFunction>())
        argument = make_intrusive<ASTLiteral>(object_name);
}

/// The grants of the dictionary functions and `joinGet` depend on the object named by an argument.
/// `checkAccessOnBuild` does not see the arguments.
void checkObjectArgumentAccess(ASTFunction & function, const String & name, const ContextPtr & context)
{
    if (!function.arguments)
        return;

    /// The second argument is the centroids, or the name of a dictionary with them. It is always constant.
    /// The dictionary is resolved only when the function is executed, not when it is built.
    if (name == "assignCentroid")
    {
        if (function.arguments->children.size() < 2)
            return;
        const auto centroids = evaluateConstantExpressionAsLiteral(function.arguments->children[1]->clone(), context);
        const auto & value = centroids->as<const ASTLiteral &>().value;
        if (value.getType() == Field::Types::String)
        {
            const auto & dictionary_name = value.safeGet<String>();
            checkNameIsQualified(dictionary_name, name, context);
            std::ignore = context->getExternalDictionariesLoader().resolveDictionaryCheckingAccess(dictionary_name, context);
            persistName(function.arguments->children[1], dictionary_name);
        }
        return;
    }

    const bool is_dictionary_function = functionIsDictGet(name) || name == "predictXGBoost";
    const bool is_join_get = functionIsJoinGet(name);
    if (!is_dictionary_function && !is_join_get)
        return;

    if (function.arguments->children.empty())
        return;

    /// The function requires a constant name. It is evaluated with the user's context, so the functions computing it are checked too.
    const auto object_name = checkAndGetLiteralArgument<String>(
        evaluateConstantExpressionOrIdentifierAsLiteral(function.arguments->children[0]->clone(), context),
        fmt::format("first argument of {}", name));
    persistName(function.arguments->children[0], object_name);

    if (is_dictionary_function)
    {
        if (name == "predictXGBoost")
            checkNameIsQualified(object_name, name, context);
        std::ignore = context->getExternalDictionariesLoader().resolveDictionaryCheckingAccess(object_name, context);
        return;
    }

    /// `joinGet` reads the key columns of the `Join` table, which can differ between the hosts of `ON CLUSTER`.
    /// `SELECT` on the whole table covers any of them.
    /// Check by name: the database may exist only on the hosts.
    checkNameIsQualified(object_name, name, context);
    const auto qualified_name = QualifiedTableName::parseFromString(object_name);
    context->checkAccess(AccessType::SELECT, context->resolveDatabase(qualified_name.database), qualified_name.table);
}

void checkExpression(IAST * ast, const ContextPtr & context)
{
    if (!ast)
        return;

    if (auto * function = ast->as<ASTFunction>())
    {
        if (auto resolver = FunctionFactory::instance().tryGet(function->name, context))
        {
            resolver->checkAccessOnBuild();
            checkObjectArgumentAccess(*function, resolver->getName(), context);
        }
    }

    for (const auto & child : ast->children)
        checkExpression(child.get(), context);

    /// Not in `children`.
    if (auto * ttl_element = ast->as<ASTTTLElement>())
    {
        for (const auto & key : ttl_element->group_by_key)
            checkExpression(key.get(), context);
        for (const auto & assignment : ttl_element->group_by_assignments)
            checkExpression(assignment.get(), context);
    }
}

/// The type, codec and settings of a column are skipped: they are not expressions.
void checkColumnDeclaration(IAST * ast, const ContextPtr & context)
{
    auto * column = ast ? ast->as<ASTColumnDeclaration>() : nullptr;
    if (!column)
        return;

    checkExpression(column->getDefaultExpression().get(), context);
    checkExpression(column->getTTL().get(), context);
}

/// The index type name is skipped, its arguments are checked: text index `preprocessor` and `postprocessor` are expressions.
void checkIndexDeclaration(IAST * ast, const ContextPtr & context)
{
    auto * index = ast ? ast->as<ASTIndexDeclaration>() : nullptr;
    if (!index)
        return;

    checkExpression(index->getExpression().get(), context);
    if (auto type = index->getType())
        checkExpression(type->arguments.get(), context);
}

void checkConstraintDeclaration(IAST * ast, const ContextPtr & context)
{
    if (auto * constraint = ast ? ast->as<ASTConstraintDeclaration>() : nullptr)
        checkExpression(constraint->expr, context);
}

void checkProjectionDeclaration(IAST * ast, const ContextPtr & context)
{
    if (auto * projection = ast ? ast->as<ASTProjectionDeclaration>() : nullptr)
        checkExpression(projection->query, context);
}

void checkColumns(ASTColumns * columns, const ContextPtr & context)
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

/// The engine name is skipped, its arguments are checked: e.g. the sharding key of `Distributed`.
void checkStorage(ASTStorage * storage, const ContextPtr & context)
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

}

void checkDefinitionFunctionsAccess(ASTCreateQuery & create, const ContextPtr & context)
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
}

void checkDefinitionFunctionsAccess(ASTAlterQuery & alter, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        auto & command = child->as<ASTAlterCommand &>();
        checkColumnDeclaration(command.col_decl, context);
        checkIndexDeclaration(command.index_decl, context);
        checkConstraintDeclaration(command.constraint_decl, context);
        checkProjectionDeclaration(command.projection_decl, context);
        checkExpression(command.order_by, context);
        checkExpression(command.sample_by, context);
        checkExpression(command.ttl, context);
    }
}

}
