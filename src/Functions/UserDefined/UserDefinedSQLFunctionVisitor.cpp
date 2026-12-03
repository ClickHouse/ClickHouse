#include <Common/StackWithMemoryTracking.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <memory>
#include <stack>
#include <unordered_set>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTTTLElement.h>
#include <Core/Settings.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/QueryNormalizer.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool skip_redundant_aliases_in_udf;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int UNSUPPORTED_METHOD;
}

void UserDefinedSQLFunctionVisitor::visit(ASTPtr & ast, ContextPtr context_)
{
    chassert(ast);

    /// The codec of `TTL ... RECOMPRESS` is not an expression, and a codec might have the same name as a function.
    const auto * ttl_element = ast->template as<ASTTTLElement>();

    for (auto & child : ast->children)
    {
        if (!child)
            return;

        if (ttl_element && child == ttl_element->recompression_codec)
            continue;

        auto * old_ptr = child.get();
        visit(child, context_);
        auto * new_ptr = child.get();

        /// Some AST classes have naked pointers to children elements as members.
        /// We have to replace them if the child was replaced.
        if (new_ptr != old_ptr)
            ast->updatePointerToChild(old_ptr, new_ptr);
    }

    if (const auto * function = ast->template as<ASTFunction>())
    {
        UnorderedSetWithMemoryTracking<std::string> udf_in_replace_process;
        auto replace_result = tryToReplaceFunction(*function, udf_in_replace_process, context_);
        if (replace_result)
            ast = replace_result;
    }
}

namespace
{
bool isVariadic(const ASTPtr & arg)
{
    return arg->as<ASTAsterisk>() || arg->as<ASTQualifiedAsterisk>() || arg->as<ASTColumnsRegexpMatcher>()
        || arg->as<ASTColumnsListMatcher>() || arg->as<ASTQualifiedColumnsRegexpMatcher>() || arg->as<ASTQualifiedColumnsListMatcher>();
}

using ParameterToArgument = UnorderedMapWithMemoryTracking<std::string, ASTPtr>;

/// The parameters of a SQL function whose names mean something else in a part of its body.
using HiddenParameters = std::shared_ptr<const UnorderedSetWithMemoryTracking<std::string>>;

/// A lambda in the body of a SQL function can have an argument with the name of a parameter of the function:
/// `x -> arrayMap(x -> x + 1, [x])`. Inside this lambda, in the list of its arguments as well as in its body,
/// the name is the argument of the lambda, so it is not replaced with the argument of the function.
/// Returns the parameters that are hidden inside `node`, given the ones that are hidden where `node` is.
HiddenParameters getParametersHiddenInside(const IAST & node, const HiddenParameters & hidden_outside, const ParameterToArgument & parameters)
{
    const auto * lambda = node.as<ASTFunction>();
    if (!lambda || !isASTLambdaFunction(*lambda))
        return hidden_outside;

    /// `isASTLambdaFunction` has established that the first argument is a `tuple` function with arguments.
    const auto & lambda_arguments = lambda->arguments->children[0]->as<ASTFunction &>().arguments->children;

    std::shared_ptr<UnorderedSetWithMemoryTracking<std::string>> hidden_inside;
    for (const auto & lambda_argument : lambda_arguments)
    {
        auto name = tryGetIdentifierName(lambda_argument);
        if (!name || !parameters.contains(*name) || (hidden_outside && hidden_outside->contains(*name)))
            continue;

        if (!hidden_inside)
        {
            hidden_inside = hidden_outside
                ? std::make_shared<UnorderedSetWithMemoryTracking<std::string>>(*hidden_outside)
                : std::make_shared<UnorderedSetWithMemoryTracking<std::string>>();
        }
        hidden_inside->insert(*name);
    }

    if (hidden_inside)
        return hidden_inside;
    return hidden_outside;
}
}

struct UserDefinedSQLFunctionVisitor::Scope
{
    /// The arguments to put instead of the parameters.
    const ParameterToArgument & arguments;
    /// The parameters whose names are arguments of a lambda here.
    HiddenParameters hidden_parameters;
};

ASTPtr UserDefinedSQLFunctionVisitor::tryToReplaceFunction(
    const ASTFunction & function,
    UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
    ContextPtr context_,
    const Scope * outer_scope)
{
    if (udf_in_replace_process.contains(function.name))
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Recursive function call detected during function call {}",
            function.name);

    auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(function.name);
    if (!user_defined_function)
        return nullptr;

    const auto & function_arguments_list = function.children.at(0)->as<ASTExpressionList>();
    auto & function_arguments = function_arguments_list->children;

    auto * create_function_query = user_defined_function->as<ASTCreateSQLFunctionQuery>();

    if (!create_function_query && user_defined_function->as<ASTCreateWasmFunctionQuery>())
        return nullptr;

    /// Driver-created executable functions are resolved through `UserDefinedExecutableFunctionFactory`.
    if (!create_function_query && user_defined_function->as<ASTCreateFunctionWithDriverQuery>())
        return nullptr;

    if (!create_function_query)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "The function '{}' is not a SQL defined function", function.formatForErrorMessage());

    auto & function_core_expression = create_function_query->function_core->children.at(0);

    const auto & identifiers_expression_list = function_core_expression->children.at(0)->children.at(0)->as<ASTExpressionList>();
    const auto & identifiers_raw = identifiers_expression_list->children;

    if (function_arguments.size() != identifiers_raw.size())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Function {} expects {} arguments actual arguments {}",
            create_function_query->getFunctionName(),
            identifiers_raw.size(),
            function_arguments.size());

    for (const auto & arg : function_arguments)
    {
        if (isVariadic(arg))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "It is not possible to replace a variadic argument '{}' in UDF {}",
                arg->getColumnName(),
                function.name);
    }

    if (isVariadic(function_core_expression->children.at(1)))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "It is not possible to replace a variadic argument '{}' in UDF {}",
            function_core_expression->children.at(1)->getColumnName(),
            function.name);

    ParameterToArgument identifier_name_to_function_argument;

    /// The call can be in the body of another SQL function. A name of the body of this function that is not
    /// its parameter means what it means at the place of the call: it can be a parameter of the other function.
    if (outer_scope)
    {
        for (const auto & [outer_name, outer_argument] : outer_scope->arguments)
        {
            if (!outer_scope->hidden_parameters || !outer_scope->hidden_parameters->contains(outer_name))
                identifier_name_to_function_argument.emplace(outer_name, outer_argument);
        }
    }

    for (size_t parameter_index = 0; parameter_index < identifiers_raw.size(); ++parameter_index)
    {
        const auto & identifier = identifiers_raw[parameter_index]->as<ASTIdentifier>();
        const auto & function_argument = function_arguments[parameter_index];
        const auto & identifier_name = identifier->name();

        identifier_name_to_function_argument.insert_or_assign(identifier_name, function_argument);
    }

    auto [it, _] = udf_in_replace_process.emplace(function.name);

    auto function_body_to_update = function_core_expression->children.at(1)->clone();

    if (context_->getSettingsRef()[Setting::skip_redundant_aliases_in_udf])
    {
        Aliases aliases;
        QueryAliasesVisitor(aliases).visit(function_body_to_update);

        /// Mark table ASTIdentifiers with not a column marker
        MarkTableIdentifiersVisitor::Data identifiers_data{aliases};
        MarkTableIdentifiersVisitor(identifiers_data).visit(function_body_to_update);

        /// Common subexpression elimination. Rewrite rules.
        /// `source_columns` must be a named local: `QueryNormalizer::Data` stores `source_columns_set`
        /// by reference, so a `{}` temporary would dangle once this statement ends.
        NameSet source_columns;
        QueryNormalizer::Data normalizer_data(aliases, source_columns, true, QueryNormalizer::ExtractedSettings(context_->getSettingsRef()), true, false);
        QueryNormalizer(normalizer_data).visit(function_body_to_update);
    }

    auto expression_list = make_intrusive<ASTExpressionList>();
    expression_list->children.emplace_back(std::move(function_body_to_update));

    replaceInChildren(expression_list, Scope{identifier_name_to_function_argument, nullptr}, udf_in_replace_process, context_);

    udf_in_replace_process.erase(it);

    function_body_to_update = expression_list->children[0];

    auto function_alias = function.tryGetAlias();

    if (!function_alias.empty())
        function_body_to_update->setAlias(function_alias);

    return function_body_to_update;
}

void UserDefinedSQLFunctionVisitor::replaceInChildren(
    const ASTPtr & node,
    const Scope & scope,
    UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
    ContextPtr context_)
{
    /// Calls itself for the arguments of every call of a SQL function, so the depth is the depth of these calls.
    checkStackSize();

    /// A node whose children are to be visited, and the parameters that are hidden in these children.
    struct NodeToUpdate
    {
        ASTPtr node;
        HiddenParameters hidden_parameters;
    };

    StackWithMemoryTracking<NodeToUpdate> ast_nodes_to_update;
    ast_nodes_to_update.push({node, scope.hidden_parameters});

    while (!ast_nodes_to_update.empty())
    {
        auto [ast_node_to_update, hidden_parameters] = std::move(ast_nodes_to_update.top());
        ast_nodes_to_update.pop();

        for (auto & child : ast_node_to_update->children)
        {
            auto identifier_name_opt = tryGetIdentifierName(child);
            if (identifier_name_opt)
            {
                if (hidden_parameters && hidden_parameters->contains(*identifier_name_opt))
                    continue;

                auto function_argument_it = scope.arguments.find(*identifier_name_opt);

                if (function_argument_it == scope.arguments.end())
                    continue;

                auto child_alias = child->tryGetAlias();
                child = function_argument_it->second->clone();

                if (!child_alias.empty())
                    child->setAlias(child_alias);

                continue;
            }

            auto hidden_parameters_inside = getParametersHiddenInside(*child, hidden_parameters, scope.arguments);

            if (const auto * inner_function = child->as<ASTFunction>();
                inner_function && UserDefinedSQLFunctionFactory::instance().has(inner_function->name))
            {
                /// A call of another SQL function. Its arguments are a part of this body, so they are visited
                /// before its body is put instead of the call: a parameter of this function in an argument of
                /// the call is replaced where it is written, and not inside the body of the other function,
                /// where a lambda can have an argument with the same name.
                /// The body that is put is complete, so it is not visited again: an argument of this function
                /// can contain a name of a parameter, which would be replaced once more.
                Scope scope_of_call{scope.arguments, std::move(hidden_parameters_inside)};
                replaceInChildren(child, scope_of_call, udf_in_replace_process, context_);

                if (auto replace_result = tryToReplaceFunction(*inner_function, udf_in_replace_process, context_, &scope_of_call))
                    child = replace_result;

                continue;
            }

            ast_nodes_to_update.push({child, std::move(hidden_parameters_inside)});
        }
    }
}

}
