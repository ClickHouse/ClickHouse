#include <Common/StackWithMemoryTracking.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <stack>
#include <unordered_set>

#include <fmt/format.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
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
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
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

using UniqueNames = UnorderedSetWithMemoryTracking<std::string>;
using ParameterToArgument = UnorderedMapWithMemoryTracking<std::string, ASTPtr>;

/// The names that are used in a tree.
struct NamesInTree
{
    /// The first parts of the names of the identifiers: `x` for `x` and for `x.y`.
    UniqueNames identifiers;
    UniqueNames aliases;
    UniqueNames functions;
};

void collectNames(const IAST & tree, NamesInTree & names)
{
    StackWithMemoryTracking<const IAST *> nodes;
    nodes.push(&tree);

    while (!nodes.empty())
    {
        const IAST * node = nodes.top();
        nodes.pop();

        if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(node))
        {
            /// A part of a name is empty if it is a query parameter.
            if (!identifier->name_parts.empty() && !identifier->name_parts.front().empty())
                names.identifiers.insert(identifier->name_parts.front());
        }
        else if (const auto * function = node->as<ASTFunction>())
        {
            names.functions.insert(function->name);
        }

        if (auto alias = node->tryGetAlias(); !alias.empty())
            names.aliases.insert(std::move(alias));

        for (const auto & child : node->children)
        {
            if (child)
                nodes.push(child.get());
        }
    }
}

/// Adds the names in the bodies of the SQL functions `functions` and of the SQL functions that they call.
void collectNamesInBodiesOfSQLFunctions(const UniqueNames & functions, NamesInTree & names)
{
    UniqueNames visited;
    VectorWithMemoryTracking<std::string> to_visit(functions.begin(), functions.end());

    while (!to_visit.empty())
    {
        auto name = std::move(to_visit.back());
        to_visit.pop_back();

        if (!visited.insert(name).second)
            continue;

        auto definition = UserDefinedSQLFunctionFactory::instance().tryGet(name);
        const auto * create_function_query = definition ? definition->as<ASTCreateSQLFunctionQuery>() : nullptr;
        if (!create_function_query || !create_function_query->function_core)
            continue;

        NamesInTree names_in_body;
        collectNames(*create_function_query->function_core, names_in_body);
        names.identifiers.insert(names_in_body.identifiers.begin(), names_in_body.identifiers.end());
        names.aliases.insert(names_in_body.aliases.begin(), names_in_body.aliases.end());
        to_visit.insert(to_visit.end(), names_in_body.functions.begin(), names_in_body.functions.end());
    }
}

VectorWithMemoryTracking<std::string> getNamesOfLambdaArguments(const ASTFunction & lambda)
{
    /// `isASTLambdaFunction` has established that the first argument is a `tuple` function with arguments.
    const auto & declared_arguments = lambda.arguments->children[0]->as<ASTFunction &>().arguments->children;

    VectorWithMemoryTracking<std::string> names;
    for (const auto & declared_argument : declared_arguments)
    {
        if (auto name = tryGetIdentifierName(declared_argument))
            names.push_back(std::move(*name));
    }
    return names;
}

/// Adds the names in an argument of a call that an argument of a lambda around the argument would give another
/// meaning to: the first parts of the identifiers that are not arguments of a lambda of the argument itself,
/// and the aliases. `lambda_arguments` are the arguments of the lambdas around `node` inside the argument.
void collectNamesToProtect(const IAST & node, VectorWithMemoryTracking<std::string> & lambda_arguments, UniqueNames & names)
{
    checkStackSize();

    if (auto alias = node.tryGetAlias(); !alias.empty())
        names.insert(std::move(alias));

    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&node))
    {
        /// A part of a name is empty if it is a query parameter.
        if (!identifier->name_parts.empty() && !identifier->name_parts.front().empty())
        {
            const auto & first_part = identifier->name_parts.front();
            if (std::find(lambda_arguments.begin(), lambda_arguments.end(), first_part) == lambda_arguments.end())
                names.insert(first_part);
        }
        return;
    }

    const size_t number_of_lambda_arguments_around = lambda_arguments.size();

    if (const auto * function = node.as<ASTFunction>(); function && isASTLambdaFunction(*function))
    {
        for (auto & name : getNamesOfLambdaArguments(*function))
            lambda_arguments.push_back(std::move(name));
    }

    for (const auto & child : node.children)
    {
        if (child)
            collectNamesToProtect(*child, lambda_arguments, names);
    }

    lambda_arguments.erase(lambda_arguments.begin() + number_of_lambda_arguments_around, lambda_arguments.end());
}

/// The names in an argument of a call.
struct NamesInArgument
{
    /// Every name, for the choice of a new name.
    NamesInTree all;
    /// The names that must not become the argument of a lambda of the body.
    UniqueNames to_protect;
};

/// The replacement of the parameters of a SQL function with the arguments of a call.
struct Substitution
{
    ParameterToArgument arguments;

    const NamesInArgument & getNamesInArgument(const std::string & parameter) const
    {
        auto it = names_in_arguments.find(parameter);
        if (it == names_in_arguments.end())
        {
            it = names_in_arguments.emplace(parameter, NamesInArgument{}).first;

            const auto & argument = *arguments.at(parameter);
            collectNames(argument, it->second.all);

            /// A lambda as an argument is not an expression of the place of the call. A query that calls the function
            /// resolves the names of such a lambda where the parameter is used in the body, so an argument of
            /// a lambda around that place is what a name in it means, and the name is not protected.
            const auto * function = argument.as<ASTFunction>();
            if (!function || !isASTLambdaFunction(*function))
            {
                VectorWithMemoryTracking<std::string> lambda_arguments;
                collectNamesToProtect(argument, lambda_arguments, it->second.to_protect);
            }
        }
        return it->second;
    }

private:
    mutable UnorderedMapWithMemoryTracking<std::string, NamesInArgument> names_in_arguments;
};

/// The arguments of the lambdas that a node of the body is inside of, by name.
/// The value is the identifier that the argument is renamed to, or nullptr if the argument keeps its name.
using LambdaArguments = UnorderedMapWithMemoryTracking<std::string, ASTPtr>;
using LambdaArgumentsPtr = std::shared_ptr<const LambdaArguments>;

/// A subquery inside a lambda does not see the arguments of the lambda: a name in the subquery is a column or
/// a table of the subquery. So an argument of a lambda that is renamed keeps its name inside the subquery.
/// The name is not replaced as a parameter there either.
LambdaArgumentsPtr getLambdaArgumentsInsideSubquery(const LambdaArgumentsPtr & outside)
{
    if (!outside)
        return outside;

    const bool has_new_names = std::any_of(outside->begin(), outside->end(), [](const auto & name_and_renamed)
    {
        return name_and_renamed.second != nullptr;
    });

    if (!has_new_names)
        return outside;

    auto inside = std::make_shared<LambdaArguments>();
    for (const auto & name_and_renamed : *outside)
        inside->emplace(name_and_renamed.first, nullptr);
    return inside;
}

/// A lambda in the body of a SQL function has arguments of its own. Inside the lambda, in the list of its arguments
/// as well as in its body, the name of its argument is this argument:
/// - It is not replaced with the argument of the call, if a parameter of the function has the same name:
///   `x -> arrayMap(x -> x + 1, [x])`.
/// - A name in an argument of the call must not become the argument of the lambda. If a parameter is used
///   inside the lambda, and the argument of the call for this parameter has such a name, the argument of
///   the lambda is renamed: `y -> arrayMap(x -> x + y, [1])`, called as `f(x)`, is `arrayMap(x_1 -> x_1 + x, [1])`.
/// Returns the arguments of the lambdas for the children of `node`, given the ones for `node` itself.
LambdaArgumentsPtr getLambdaArgumentsInside(const IAST & node, const LambdaArgumentsPtr & outside, const Substitution & substitution)
{
    if (node.as<ASTSubquery>() || node.as<ASTSelectWithUnionQuery>())
        return getLambdaArgumentsInsideSubquery(outside);

    const auto * lambda = node.as<ASTFunction>();
    if (!lambda || !isASTLambdaFunction(*lambda))
        return outside;

    const auto declared_names = getNamesOfLambdaArguments(*lambda);

    /// The names in the lambda are needed only if an argument of the call has the name of an argument of
    /// the lambda, which is rare.
    std::optional<NamesInTree> names_in_lambda;
    auto get_names_in_lambda = [&]() -> const NamesInTree &
    {
        if (!names_in_lambda)
        {
            names_in_lambda.emplace();
            collectNames(*lambda, *names_in_lambda);
        }
        return *names_in_lambda;
    };

    /// A name in the body of a SQL function that is called inside the lambda, if it is not a parameter of
    /// that function, means what it means at the place of the call, so it can be a parameter of this function.
    std::optional<NamesInTree> names_in_called_functions;
    auto get_names_in_called_functions = [&]() -> const NamesInTree &
    {
        if (!names_in_called_functions)
        {
            names_in_called_functions.emplace();
            collectNamesInBodiesOfSQLFunctions(get_names_in_lambda().functions, *names_in_called_functions);
        }
        return *names_in_called_functions;
    };

    /// Whether the argument of the call for a parameter can be put inside the lambda.
    auto is_replaced_inside = [&](const std::string & parameter)
    {
        /// The name is an argument of this lambda or of a lambda around it.
        if (std::find(declared_names.begin(), declared_names.end(), parameter) != declared_names.end()
            || (outside && outside->contains(parameter)))
            return false;

        return get_names_in_lambda().identifiers.contains(parameter)
            || get_names_in_called_functions().identifiers.contains(parameter);
    };

    auto is_captured = [&](const std::string & declared_name)
    {
        return std::any_of(substitution.arguments.begin(), substitution.arguments.end(), [&](const auto & parameter_and_argument)
        {
            const auto & parameter = parameter_and_argument.first;
            return substitution.getNamesInArgument(parameter).to_protect.contains(declared_name) && is_replaced_inside(parameter);
        });
    };

    /// A new name must not be the name of anything that is inside the lambda or can be put there.
    std::optional<UniqueNames> names_to_avoid;
    auto get_new_name = [&](const std::string & declared_name)
    {
        if (!names_to_avoid)
        {
            names_to_avoid.emplace();

            auto avoid = [&](const NamesInTree & names)
            {
                names_to_avoid->insert(names.identifiers.begin(), names.identifiers.end());
                names_to_avoid->insert(names.aliases.begin(), names.aliases.end());
            };

            avoid(get_names_in_lambda());
            avoid(get_names_in_called_functions());

            for (const auto & parameter_and_argument : substitution.arguments)
            {
                const auto & parameter = parameter_and_argument.first;
                names_to_avoid->insert(parameter);
                avoid(substitution.getNamesInArgument(parameter).all);
            }

            if (outside)
            {
                for (const auto & [name, renamed] : *outside)
                {
                    names_to_avoid->insert(name);
                    if (renamed)
                        names_to_avoid->insert(getIdentifierName(renamed));
                }
            }
        }

        for (size_t i = 1;; ++i)
        {
            auto new_name = fmt::format("{}_{}", declared_name, i);
            if (names_to_avoid->insert(new_name).second)
                return new_name;
        }
    };

    std::shared_ptr<LambdaArguments> inside;

    for (const auto & declared_name : declared_names)
    {
        /// A function with the name of the argument that is called inside the lambda is not renamed:
        /// `length -> length(arr) + length` calls the function `length`.
        ASTPtr renamed;
        if (is_captured(declared_name))
            renamed = make_intrusive<ASTIdentifier>(get_new_name(declared_name));

        if (!renamed)
        {
            /// The name stays as it is. It has to be remembered only if it would be replaced otherwise:
            /// it is a parameter, or an argument of a lambda around this one that is renamed.
            bool is_replaced_outside = substitution.arguments.contains(declared_name);
            if (outside)
            {
                if (auto it = outside->find(declared_name); it != outside->end())
                    is_replaced_outside = it->second != nullptr;
            }

            if (!is_replaced_outside)
                continue;
        }

        if (!inside)
            inside = outside ? std::make_shared<LambdaArguments>(*outside) : std::make_shared<LambdaArguments>();
        inside->insert_or_assign(declared_name, std::move(renamed));
    }

    if (inside)
        return inside;
    return outside;
}

/// Returns what to put instead of an identifier of the body, or nullptr if the identifier stays as it is.
ASTPtr getReplacement(const ASTIdentifier & identifier, const LambdaArgumentsPtr & lambda_arguments, const Substitution & substitution)
{
    const auto & name = identifier.name();

    if (lambda_arguments)
    {
        /// `x.y` is an element of the argument `x` of a lambda.
        auto it = lambda_arguments->find(name);
        const bool is_element = it == lambda_arguments->end() && identifier.compound() && !identifier.isParam();
        if (is_element)
            it = lambda_arguments->find(identifier.name_parts.front());

        if (it != lambda_arguments->end())
        {
            /// The name of a table is not replaced with a new name: a table is not an argument of a lambda.
            const auto & renamed = it->second;
            if (!renamed || identifier.as<ASTTableIdentifier>())
                return nullptr;

            if (!is_element)
                return renamed->clone();

            auto name_parts = identifier.name_parts;
            name_parts.front() = getIdentifierName(renamed);
            return make_intrusive<ASTIdentifier>(std::move(name_parts));
        }
    }

    auto it = substitution.arguments.find(name);
    if (it == substitution.arguments.end())
        return nullptr;
    return it->second->clone();
}

/// Some classes have separate pointers to their children, and these pointers have to follow the replacement of a child.
void replaceChild(IAST & parent, ASTPtr & child, ASTPtr replacement)
{
    ASTPtr old_child = std::move(child);
    child = std::move(replacement);
    parent.updatePointerToChild(old_child.get(), child);
}
}

struct UserDefinedSQLFunctionVisitor::Scope
{
    /// The arguments to put instead of the parameters.
    const Substitution & substitution;
    /// The arguments of the lambdas around this place.
    LambdaArgumentsPtr lambda_arguments;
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

    Substitution substitution;

    /// The call can be in the body of another SQL function. A name of the body of this function that is not
    /// its parameter means what it means at the place of the call: it can be a parameter of the other function,
    /// or an argument of a lambda around the call.
    if (outer_scope)
    {
        const auto & outer_lambda_arguments = outer_scope->lambda_arguments;

        for (const auto & [outer_name, outer_argument] : outer_scope->substitution.arguments)
        {
            if (!outer_lambda_arguments || !outer_lambda_arguments->contains(outer_name))
                substitution.arguments.emplace(outer_name, outer_argument);
        }

        if (outer_lambda_arguments)
        {
            for (const auto & [outer_name, renamed] : *outer_lambda_arguments)
            {
                if (renamed)
                    substitution.arguments.emplace(outer_name, renamed);
            }
        }
    }

    for (size_t parameter_index = 0; parameter_index < identifiers_raw.size(); ++parameter_index)
    {
        const auto & identifier = identifiers_raw[parameter_index]->as<ASTIdentifier>();
        const auto & function_argument = function_arguments[parameter_index];
        const auto & identifier_name = identifier->name();

        substitution.arguments.insert_or_assign(identifier_name, function_argument);
    }

    udf_in_replace_process.emplace(function.name);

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

    replaceInChildren(expression_list, Scope{substitution, nullptr}, udf_in_replace_process, context_);

    /// Not by an iterator: the calls of other SQL functions in the body have inserted their names in between,
    /// and an insertion can invalidate the iterators.
    udf_in_replace_process.erase(function.name);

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

    /// A node whose children are to be visited, and the arguments of the lambdas around these children.
    struct NodeToUpdate
    {
        ASTPtr node;
        LambdaArgumentsPtr lambda_arguments;
    };

    StackWithMemoryTracking<NodeToUpdate> ast_nodes_to_update;
    ast_nodes_to_update.push({node, scope.lambda_arguments});

    while (!ast_nodes_to_update.empty())
    {
        auto [ast_node_to_update, lambda_arguments] = std::move(ast_nodes_to_update.top());
        ast_nodes_to_update.pop();

        for (auto & child : ast_node_to_update->children)
        {
            if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(child.get()))
            {
                if (auto replacement = getReplacement(*identifier, lambda_arguments, scope.substitution))
                {
                    auto child_alias = child->tryGetAlias();
                    if (!child_alias.empty())
                        replacement->setAlias(child_alias);

                    replaceChild(*ast_node_to_update, child, std::move(replacement));

                    /// A lambda as an argument. A query that calls the function resolves the names of such a lambda
                    /// here, where the parameter is used, so a name in it can be an argument of a lambda around
                    /// this place, and it follows the new name of that argument. Nothing else is replaced in it.
                    if (const auto * lambda = child->as<ASTFunction>(); lambda && lambda_arguments && isASTLambdaFunction(*lambda))
                    {
                        const Substitution no_parameters;
                        Scope scope_of_lambda{no_parameters, getLambdaArgumentsInside(*child, lambda_arguments, no_parameters)};
                        replaceInChildren(child, scope_of_lambda, udf_in_replace_process, context_);
                    }
                }

                continue;
            }

            auto lambda_arguments_inside = getLambdaArgumentsInside(*child, lambda_arguments, scope.substitution);

            if (const auto * inner_function = child->as<ASTFunction>();
                inner_function && UserDefinedSQLFunctionFactory::instance().has(inner_function->name))
            {
                /// A call of another SQL function. Its arguments are a part of this body, so they are visited
                /// before its body is put instead of the call: a parameter of this function in an argument of
                /// the call is replaced where it is written, and not inside the body of the other function,
                /// where a lambda can have an argument with the same name.
                /// The body that is put is complete, so it is not visited again: an argument of this function
                /// can contain a name of a parameter, which would be replaced once more.
                Scope scope_of_call{scope.substitution, std::move(lambda_arguments_inside)};
                replaceInChildren(child, scope_of_call, udf_in_replace_process, context_);

                if (auto replace_result = tryToReplaceFunction(*inner_function, udf_in_replace_process, context_, &scope_of_call))
                    replaceChild(*ast_node_to_update, child, std::move(replace_result));

                continue;
            }

            ast_nodes_to_update.push({child, std::move(lambda_arguments_inside)});
        }
    }
}

}
