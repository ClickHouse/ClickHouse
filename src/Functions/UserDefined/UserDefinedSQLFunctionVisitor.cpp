#include <Common/StackWithMemoryTracking.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <stack>

#include <fmt/format.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTTLElement.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Core/Settings.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/QueryNormalizer.h>

#include <Common/StringUtils.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool skip_redundant_aliases_in_udf;
    extern const SettingsUUIDTypeVersion uuid_type_version;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// Whether `name` occurs as a whole word (a maximal run of the characters of a bare identifier) in `text`.
bool containsWord(std::string_view text, std::string_view name)
{
    size_t pos = 0;
    while ((pos = text.find(name, pos)) != std::string_view::npos)
    {
        const bool starts_word = pos == 0 || !isWordCharASCII(text[pos - 1]);
        const bool ends_word = pos + name.size() == text.size() || !isWordCharASCII(text[pos + name.size()]);
        if (starts_word && ends_word)
            return true;
        ++pos;
    }
    return false;
}

/// The argument of the lambda `APPLY(x -> f(x))` that replaces `APPLY f` must not capture a free identifier of the
/// body of `f`, as `x` in `y -> y + x`. `expansion` is the expansion of `f` called with a literal argument, so the
/// identifiers in it are exactly the ones the argument of the lambda would meet. A word of its text that is not an
/// identifier (as in a string literal) only makes the chosen name longer.
String makeFreshLambdaArgument(const IAST & expansion, const auto & reserved_names)
{
    const String text = expansion.formatWithSecretsOneLine();
    String lambda_argument = "x";
    while (containsWord(text, lambda_argument) || reserved_names.contains(lambda_argument))
        lambda_argument += "_";
    return lambda_argument;
}

/// `APPLY f` with a SQL function `f` is rewritten to `APPLY(x -> f(x))` only when it is needed to materialize
/// `uuid_type_version` into the body of `f` (a bare `UUID` in the body of a SQL function means `UUID2` with version 2):
/// the analyzer expands the SQL functions of `APPLY f` by itself and names the resulting columns after the original
/// expression (`f(a)`), while the lambda makes it name them after the expanded body.
/// Not if a lambda named `f` takes precedence over the SQL function in the analyzer.
bool needsRewriteOfApplyOfSQLFunction(const ASTColumnsApplyTransformer & apply_transformer, const ContextPtr & context, const UnorderedSetWithMemoryTracking<String> & shadowed_names)
{
    if (apply_transformer.lambda || apply_transformer.parameters || apply_transformer.func_name.empty())
        return false;
    if (context->getSettingsRef()[Setting::uuid_type_version] != 2 || shadowed_names.contains(apply_transformer.func_name))
        return false;
    const auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(apply_transformer.func_name);
    return user_defined_function && user_defined_function->as<ASTCreateSQLFunctionQuery>();
}

ASTPtr makeLambdaCallingFunction(const String & function_name, const String & lambda_argument)
{
    return makeASTFunction("lambda",
        makeASTFunction("tuple", make_intrusive<ASTIdentifier>(lambda_argument)),
        makeASTFunction(function_name, make_intrusive<ASTIdentifier>(lambda_argument)));
}

/// Puts the expanded lambda instead of `APPLY f` if the materialization of `uuid_type_version` changes it.
void setExpandedLambdaOfApply(ASTColumnsApplyTransformer & apply_transformer, const ASTPtr & expanded_lambda, const UnorderedSetWithMemoryTracking<String> & shadowed_names)
{
    /// The lambdas declared in the rest of the query shadow the functions of the same name in the body.
    if (!applyUUIDTypeVersionInPlace(*expanded_lambda->clone(), 2, shadowed_names))
        return;

    apply_transformer.set(apply_transformer.lambda, expanded_lambda);
    apply_transformer.func_name.clear();
}

}

void UserDefinedSQLFunctionVisitor::visit(ASTPtr & ast, ContextPtr context_)
{
    chassert(ast);

    /// The budget refers to the root, and the root is replaced if it is a call of a SQL function itself.
    ASTPtr root = ast;
    const auto & settings = context_->getSettingsRef();
    ExpandedASTBudget budget(settings[Setting::max_expanded_ast_elements].value, *root, "SQL user-defined functions");

    LambdaNames lambda_names;
    collectLambdaNames(*ast, lambda_names);

    /// The depth was checked when the query was parsed, and a replacement makes the query deeper.
    /// A query without a replacement is not checked: it can be a stored definition that was created with other settings.
    const size_t max_depth = settings[Setting::max_ast_depth];
    if (visitImpl(ast, context_, lambda_names, /*inside_apply=*/false, budget) && max_depth)
        ast->checkDepth(max_depth);
}

bool UserDefinedSQLFunctionVisitor::visitApplyTransformer(
    ASTColumnsApplyTransformer & apply_transformer, ContextPtr context_, const LambdaNames & lambda_names, ExpandedASTBudget & budget)
{
    /// The analyzer expands the SQL functions in the expressions of `APPLY` by itself and names the resulting columns
    /// after the original expression (`quantile(f())(a)` for `APPLY(quantile(f()))`), while an expansion here makes it
    /// name them after the expanded body (`quantile(0.5)(a)`), so `CREATE TABLE ... AS SELECT` would not find a column
    /// that the query refers to by the original name. So the expressions of `APPLY` are expanded here only when it is
    /// needed to materialize `uuid_type_version` into the bodies of the SQL functions (a bare `UUID` in the body of
    /// a SQL function means `UUID2` with version 2).
    if (context_->getSettingsRef()[Setting::uuid_type_version] != 2)
        return false;

    bool has_replacement = false;

    for (auto & child : apply_transformer.children)
    {
        if (!child)
            continue;

        ASTPtr expanded = child->clone();
        if (!visitImpl(expanded, context_, lambda_names, /*inside_apply=*/true, budget))
            continue;

        /// The lambdas declared in the rest of the query shadow the functions of the same name in the body.
        if (!applyUUIDTypeVersionInPlace(*expanded->clone(), 2, lambda_names))
            continue;

        auto * old_ptr = child.get();
        child = expanded;
        apply_transformer.updatePointerToChild(old_ptr, child);
        has_replacement = true;
    }

    /// The function `f` of `APPLY f` is not a node of the tree: `APPLY f` is rewritten to `APPLY(x -> f(x))`.
    if (needsRewriteOfApplyOfSQLFunction(apply_transformer, context_, lambda_names))
    {
        ASTPtr probe = makeASTFunction(apply_transformer.func_name, make_intrusive<ASTLiteral>(Field()));
        visitImpl(probe, context_, lambda_names, /*inside_apply=*/true, budget);

        ASTPtr expanded_lambda = makeLambdaCallingFunction(apply_transformer.func_name, makeFreshLambdaArgument(*probe, lambda_names));
        visitImpl(expanded_lambda, context_, lambda_names, /*inside_apply=*/true, budget);

        const auto * old_lambda = apply_transformer.lambda.get();
        setExpandedLambdaOfApply(apply_transformer, expanded_lambda, lambda_names);
        has_replacement |= apply_transformer.lambda.get() != old_lambda;
    }

    return has_replacement;
}

bool UserDefinedSQLFunctionVisitor::visitImpl(
    ASTPtr & ast, ContextPtr context_, const LambdaNames & lambda_names, bool inside_apply, ExpandedASTBudget & budget, bool keep_root)
{
    chassert(ast);

    /// The root of a dictionary attribute `EXPRESSION` is kept as written: it is text for the dictionary source,
    /// where a string literal at the root is SQL text.
    if (auto * attribute = ast->as<ASTDictionaryAttributeDeclaration>())
        return attribute->expression
            && visitImpl(attribute->expression, context_, lambda_names, inside_apply, budget, /*keep_root=*/ true);

    /// The codec of `TTL ... RECOMPRESS` is not an expression, and a codec might have the same name as a function.
    const auto * ttl_element = ast->template as<ASTTTLElement>();

    if (auto * apply_transformer = ast->template as<ASTColumnsApplyTransformer>())
        return visitApplyTransformer(*apply_transformer, context_, lambda_names, budget);

    bool has_replacement = false;

    for (auto & child : ast->children)
    {
        if (!child)
            return has_replacement;

        if (ttl_element && child == ttl_element->recompression_codec)
            continue;

        auto * old_ptr = child.get();
        has_replacement |= visitImpl(child, context_, lambda_names, inside_apply, budget);
        auto * new_ptr = child.get();

        /// Some AST classes have naked pointers to children elements as members.
        /// We have to replace them if the child was replaced.
        if (new_ptr != old_ptr)
            ast->updatePointerToChild(old_ptr, new_ptr);
    }

    if (keep_root)
        return has_replacement;

    if (const auto * function = ast->template as<ASTFunction>(); function && canBeUserDefinedSQLFunctionCall(*function))
    {
        /// The expressions of `APPLY` used not to be expanded here, so the analyzer resolved a lambda of the same name
        /// before the SQL function. Keep that precedence for them. Elsewhere, the expansion is unchanged.
        if (inside_apply && lambda_names.contains(function->name))
            return has_replacement;

        UnorderedSetWithMemoryTracking<std::string> udf_in_replace_process;
        LambdaPrecedence precedence{lambda_names, inside_apply ? &lambda_names : nullptr, lambda_names};
        auto replace_result = tryToReplaceFunction(*function, udf_in_replace_process, context_, precedence, budget);
        if (replace_result)
        {
            ast = replace_result;
            has_replacement = true;
        }
    }

    return has_replacement;
}

namespace
{
bool isVariadic(const ASTPtr & arg)
{
    return arg->as<ASTAsterisk>() || arg->as<ASTQualifiedAsterisk>() || arg->as<ASTColumnsRegexpMatcher>()
        || arg->as<ASTColumnsListMatcher>() || arg->as<ASTQualifiedColumnsRegexpMatcher>() || arg->as<ASTQualifiedColumnsListMatcher>();
}

bool isLambda(const IAST & node)
{
    const auto * function = node.as<ASTFunction>();
    return function && isASTLambdaFunction(*function);
}

using UniqueNames = UnorderedSetWithMemoryTracking<std::string>;

/// The arguments of the lambdas that a node of the body is inside of, by name.
/// The value is the identifier that the argument is renamed to, or nullptr if the argument keeps its name.
using LambdaArguments = UnorderedMapWithMemoryTracking<std::string, ASTPtr>;
using LambdaArgumentsPtr = std::shared_ptr<const LambdaArguments>;

/// The arguments of the lambdas around a place: the ones of `outer` and, closer to the place, the ones of `inner`.
LambdaArgumentsPtr combineLambdaArguments(const LambdaArgumentsPtr & outer, const LambdaArgumentsPtr & inner)
{
    if (!outer)
        return inner;
    if (!inner)
        return outer;

    auto combined = std::make_shared<LambdaArguments>(*outer);
    for (const auto & [name, renamed] : *inner)
        combined->insert_or_assign(name, renamed);
    return combined;
}

struct Substitution;

/// An argument of a call of a SQL function.
struct Argument
{
    explicit Argument(ASTPtr node_)
        : node(std::move(node_))
    {
    }

    ASTPtr node;

    /// A lambda as an argument is not an expression of the place of the call. A query that calls the function
    /// resolves the names of such a lambda where the parameter is used in the body: a name in it is an argument of
    /// a lambda around that place, if there is one with this name, and only otherwise it is what it is at the place
    /// where the lambda is written. So the lambda is kept as it is written, and its names are replaced where
    /// the parameter is used. The rest is for such a lambda, and it tells what its names are at the place where
    /// it is written, and on the way from there to the function, if the lambda is passed from a function to a function.

    /// The arguments of the lambdas around the lambda, and around the calls that it is passed through.
    LambdaArgumentsPtr lambda_arguments;
    /// If the lambda is written in the body of a SQL function, the arguments of the call of that function.
    const Substitution * substitution = nullptr;
    /// If the lambda is written in the body of a SQL function, the functions whose bodies were being put at that place.
    std::shared_ptr<const UniqueNames> functions_in_replace_process;
};

using ParameterToArgument = UnorderedMapWithMemoryTracking<std::string, Argument>;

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
        else if (const auto * function = node->as<ASTFunction>(); function && canBeUserDefinedSQLFunctionCall(*function))
        {
            if (!isFunctionComposition(*function))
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
        if (it != names_in_arguments.end())
            return it->second;

        const auto & argument = arguments.at(parameter);

        NamesInArgument names;
        collectNames(*argument.node, names.all);

        if (isLambda(*argument.node))
        {
            /// A name in a lambda as an argument is an argument of a lambda around the place where the parameter
            /// is used, if there is one with this name, so the names of the lambda itself are not protected.
            /// What is put instead of these names is.
            addNamesPutInsideLambda(argument, names);
        }
        else
        {
            VectorWithMemoryTracking<std::string> lambda_arguments;
            collectNamesToProtect(*argument.node, lambda_arguments, names.to_protect);
        }

        return names_in_arguments.emplace(parameter, std::move(names)).first->second;
    }

private:
    /// A lambda as an argument that is written in the body of another SQL function. Where the parameter is used,
    /// the names in the lambda are replaced: a parameter of that function with the argument of its call, and
    /// an argument of a lambda around the lambda with its new name. And a call of a SQL function in the lambda
    /// is replaced with the body of that function. Adds the names that can be put this way.
    static void addNamesPutInsideLambda(const Argument & lambda, NamesInArgument & names)
    {
        NamesInArgument put_inside;

        if (lambda.lambda_arguments)
        {
            for (const auto & name_and_renamed : *lambda.lambda_arguments)
            {
                if (name_and_renamed.second)
                    put_inside.all.identifiers.insert(getIdentifierName(name_and_renamed.second));
            }
        }

        /// The names of the bodies of the SQL functions that are called inside the lambda are not protected, as
        /// the names of the lambda itself are not. But a new name of an argument of a lambda must not be one of them.
        NamesInTree names_in_called_functions;
        collectNamesInBodiesOfSQLFunctions(names.all.functions, names_in_called_functions);
        put_inside.all.identifiers.insert(names_in_called_functions.identifiers.begin(), names_in_called_functions.identifiers.end());
        put_inside.all.aliases.insert(names_in_called_functions.aliases.begin(), names_in_called_functions.aliases.end());

        if (lambda.substitution)
        {
            /// A name in the body of a SQL function that is called inside the lambda can be a parameter as well.
            for (const auto & parameter_and_argument : lambda.substitution->arguments)
            {
                const auto & parameter = parameter_and_argument.first;
                if (!names.all.identifiers.contains(parameter) && !names_in_called_functions.identifiers.contains(parameter))
                    continue;

                /// It is the substitution of a call around this one, and never this one.
                const auto & names_in_argument = lambda.substitution->getNamesInArgument(parameter);
                put_inside.all.identifiers.insert(names_in_argument.all.identifiers.begin(), names_in_argument.all.identifiers.end());
                put_inside.all.aliases.insert(names_in_argument.all.aliases.begin(), names_in_argument.all.aliases.end());
                put_inside.all.functions.insert(names_in_argument.all.functions.begin(), names_in_argument.all.functions.end());
                put_inside.to_protect.insert(names_in_argument.to_protect.begin(), names_in_argument.to_protect.end());
            }
        }

        names.all.identifiers.insert(put_inside.all.identifiers.begin(), put_inside.all.identifiers.end());
        names.all.aliases.insert(put_inside.all.aliases.begin(), put_inside.all.aliases.end());
        names.all.functions.insert(put_inside.all.functions.begin(), put_inside.all.functions.end());
        names.to_protect.insert(put_inside.to_protect.begin(), put_inside.to_protect.end());
    }

    mutable UnorderedMapWithMemoryTracking<std::string, NamesInArgument> names_in_arguments;
};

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

/// What to put instead of an identifier of the body.
struct Replacement
{
    /// nullptr if the identifier stays as it is.
    ASTPtr node;
    /// The argument of the call, if the identifier is a parameter.
    const Argument * argument = nullptr;
};

/// Returns the argument of a lambda that an identifier is, or is an element of: `x.y` is an element of the argument `x`.
LambdaArguments::const_iterator findLambdaArgument(const ASTIdentifier & identifier, const LambdaArguments & lambda_arguments)
{
    auto it = lambda_arguments.find(identifier.name());
    if (it == lambda_arguments.end() && identifier.compound() && !identifier.isParam())
        it = lambda_arguments.find(identifier.name_parts.front());
    return it;
}

Replacement getReplacement(
    const ASTIdentifier & identifier, const LambdaArgumentsPtr & lambda_arguments, const Substitution & substitution, ExpandedASTBudget & budget)
{
    const auto & name = identifier.name();

    if (lambda_arguments)
    {
        auto it = findLambdaArgument(identifier, *lambda_arguments);
        if (it != lambda_arguments->end())
        {
            /// The name of a table is not replaced with a new name: a table is not an argument of a lambda.
            const auto & renamed = it->second;
            if (!renamed || identifier.as<ASTTableIdentifier>())
                return {};

            const bool is_element = it->first != name;
            if (!is_element)
                return {renamed->clone()};

            auto name_parts = identifier.name_parts;
            name_parts.front() = getIdentifierName(renamed);
            return {make_intrusive<ASTIdentifier>(std::move(name_parts))};
        }
    }

    auto it = substitution.arguments.find(name);
    if (it == substitution.arguments.end())
        return {};
    return {budget.clone(it->second.node), &it->second};
}

/// An argument of a call in the body of a SQL function that is a parameter of this function, whose argument is a lambda:
/// the lambda is passed on to the function that is called. Returns that lambda, or nullptr if `node` is something else.
const Argument * tryGetLambdaPassedOn(const IAST & node, const LambdaArgumentsPtr & lambda_arguments, const Substitution & substitution)
{
    const auto * identifier = dynamic_cast<const ASTIdentifier *>(&node);
    if (!identifier)
        return nullptr;

    if (lambda_arguments && findLambdaArgument(*identifier, *lambda_arguments) != lambda_arguments->end())
        return nullptr;

    auto it = substitution.arguments.find(identifier->name());
    if (it == substitution.arguments.end() || !isLambda(*it->second.node))
        return nullptr;
    return &it->second;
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
    const LambdaPrecedence & precedence,
    ExpandedASTBudget & budget,
    const Scope * outer_scope)
{
    /// The `f | g` operator is not a call of a SQL function named `__compose`.
    if (isFunctionComposition(function))
        return nullptr;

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

    /// The call can be in the body of another SQL function. Its arguments are a part of that body, so they are
    /// visited before the body of this function is put instead of the call: a parameter of the other function in
    /// an argument is replaced where it is written, and not inside the body of this function, where a lambda can
    /// have an argument with the same name. A lambda as an argument is not an expression of the place of the call,
    /// and it is left as it is written: its names are replaced where the parameter is used. Such a lambda is
    /// written in the body of the other function, or it is an argument of the call of that function, passed on.
    ///
    /// What an argument is, is decided by what is written, before the arguments are visited. An expression that
    /// is put instead of a parameter is not a parameter, even if it is a name that a parameter has. And a lambda
    /// that is put instead of a call of a SQL function has its names replaced already.
    struct LambdaAsArgument
    {
        bool is_written_here = false;
        const Argument * passed_on = nullptr;
    };

    VectorWithMemoryTracking<LambdaAsArgument> lambdas_as_arguments(function_arguments.size());

    if (outer_scope)
    {
        auto arguments_of_place_of_call = make_intrusive<ASTExpressionList>();
        VectorWithMemoryTracking<size_t> positions;

        for (size_t i = 0; i < function_arguments.size(); ++i)
        {
            const auto & argument = *function_arguments[i];
            auto & lambda_as_argument = lambdas_as_arguments[i];

            lambda_as_argument.is_written_here = isLambda(argument);
            if (!lambda_as_argument.is_written_here)
                lambda_as_argument.passed_on = tryGetLambdaPassedOn(argument, outer_scope->lambda_arguments, outer_scope->substitution);

            if (lambda_as_argument.is_written_here || lambda_as_argument.passed_on)
                continue;

            arguments_of_place_of_call->children.push_back(function_arguments[i]);
            positions.push_back(i);
        }

        replaceInChildren(arguments_of_place_of_call, *outer_scope, udf_in_replace_process, context_, precedence, budget);

        for (size_t i = 0; i < positions.size(); ++i)
            function_arguments[positions[i]] = arguments_of_place_of_call->children[i];
    }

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
            if (outer_lambda_arguments && outer_lambda_arguments->contains(outer_name))
                continue;

            auto [it, inserted] = substitution.arguments.emplace(outer_name, outer_argument);

            /// A lambda as an argument of the other function, which the body of this function can use by the name of
            /// its parameter: the lambdas around the call are around the place where it is used.
            if (inserted && isLambda(*outer_argument.node))
                it->second.lambda_arguments = combineLambdaArguments(outer_argument.lambda_arguments, outer_lambda_arguments);
        }

        if (outer_lambda_arguments)
        {
            for (const auto & [outer_name, renamed] : *outer_lambda_arguments)
            {
                if (renamed)
                    substitution.arguments.emplace(outer_name, Argument{renamed});
            }
        }
    }

    /// For the lambdas that are written in the body of the other function.
    std::shared_ptr<const UniqueNames> functions_in_replace_process_at_place_of_call;

    for (size_t parameter_index = 0; parameter_index < identifiers_raw.size(); ++parameter_index)
    {
        const auto & identifier = identifiers_raw[parameter_index]->as<ASTIdentifier>();
        const auto & function_argument = function_arguments[parameter_index];
        const auto & identifier_name = identifier->name();

        Argument argument{function_argument};

        if (outer_scope)
        {
            const auto & lambda_as_argument = lambdas_as_arguments[parameter_index];

            if (lambda_as_argument.is_written_here)
            {
                if (!functions_in_replace_process_at_place_of_call)
                    functions_in_replace_process_at_place_of_call = std::make_shared<const UniqueNames>(udf_in_replace_process);

                argument.lambda_arguments = outer_scope->lambda_arguments;
                argument.substitution = &outer_scope->substitution;
                argument.functions_in_replace_process = functions_in_replace_process_at_place_of_call;
            }
            else if (const auto * passed_on = lambda_as_argument.passed_on)
            {
                /// The lambdas around this call are around the place where the lambda is used.
                argument = *passed_on;
                argument.lambda_arguments = combineLambdaArguments(passed_on->lambda_arguments, outer_scope->lambda_arguments);

                if (auto alias = function_argument->tryGetAlias(); !alias.empty())
                {
                    argument.node = budget.clone(argument.node);
                    argument.node->setAlias(alias);
                }
            }
        }

        substitution.arguments.insert_or_assign(identifier_name, std::move(argument));
    }

    udf_in_replace_process.emplace(function.name);

    const bool skip_redundant_aliases = context_->getSettingsRef()[Setting::skip_redundant_aliases_in_udf];
    const auto & function_body = function_core_expression->children.at(1);

    /// The normalization puts copies of the aliased expressions into the body, so the body is counted after it.
    auto function_body_to_update = skip_redundant_aliases ? function_body->clone() : budget.clone(function_body);

    if (skip_redundant_aliases)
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

        budget.add(*function_body_to_update);
    }

    /// The lambdas declared in the body itself, as in `x -> (WITH (y -> y * 3) AS g SELECT g(x))`, shadow the SQL
    /// functions of the same name in the body as well.
    LambdaNames body_shadowed_names;
    const LambdaNames * shadowed_names = nullptr;
    if (precedence.shadowed_names)
    {
        body_shadowed_names = *precedence.shadowed_names;
        collectLambdaNames(*function_body_to_update, body_shadowed_names);
        shadowed_names = &body_shadowed_names;
    }

    /// The expressions of `APPLY` in the body are expanded like the ones in the query (see `visitImpl`): a lambda
    /// declared in the query or in the body takes precedence over a SQL function of the same name there.
    LambdaNames apply_shadowed_names;
    if (shadowed_names)
    {
        apply_shadowed_names = *shadowed_names;
    }
    else
    {
        apply_shadowed_names = precedence.query_lambda_names;
        collectLambdaNames(*function_body_to_update, apply_shadowed_names);
    }

    const LambdaPrecedence body_precedence{precedence.query_lambda_names, shadowed_names, apply_shadowed_names};

    auto expression_list = make_intrusive<ASTExpressionList>();
    expression_list->children.emplace_back(std::move(function_body_to_update));

    replaceInChildren(expression_list, Scope{substitution, nullptr}, udf_in_replace_process, context_, body_precedence, budget);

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
    ContextPtr context_,
    const LambdaPrecedence & precedence,
    ExpandedASTBudget & budget)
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
                auto [replacement, argument] = getReplacement(*identifier, lambda_arguments, scope.substitution, budget);
                if (!replacement)
                    continue;

                auto child_alias = child->tryGetAlias();
                if (!child_alias.empty())
                    replacement->setAlias(child_alias);

                replaceChild(*ast_node_to_update, child, std::move(replacement));

                if (!argument || !isLambda(*argument->node))
                    continue;

                /// A lambda as an argument. A query that calls the function resolves the names of such a lambda
                /// here, where the parameter is used: a name in it is an argument of a lambda around this place,
                /// if there is one with this name, and it follows the new name of that argument. Otherwise
                /// the name is what it is at the place where the lambda is written: an argument of a lambda
                /// around that place, or a parameter of the SQL function whose body the lambda is written in.
                const auto & lambda = *argument;
                auto lambda_arguments_around = combineLambdaArguments(lambda.lambda_arguments, lambda_arguments);

                if (!lambda.substitution && !lambda_arguments_around)
                    continue;

                const Substitution no_parameters;
                const auto & substitution_of_lambda = lambda.substitution ? *lambda.substitution : no_parameters;

                Scope scope_of_lambda{
                    substitution_of_lambda, getLambdaArgumentsInside(*child, lambda_arguments_around, substitution_of_lambda)};

                if (lambda.functions_in_replace_process)
                {
                    /// A call of a SQL function in the lambda is a call of the place where the lambda is written.
                    auto functions_in_replace_process = *lambda.functions_in_replace_process;
                    replaceInChildren(child, scope_of_lambda, functions_in_replace_process, context_, precedence, budget);
                }
                else
                    replaceInChildren(child, scope_of_lambda, udf_in_replace_process, context_, precedence, budget);

                continue;
            }

            auto lambda_arguments_inside = getLambdaArgumentsInside(*child, lambda_arguments, scope.substitution);

            if (auto * apply_transformer = child->as<ASTColumnsApplyTransformer>())
            {
                /// The expressions of `APPLY` in the body: a lambda takes precedence over a SQL function of the same name.
                const LambdaPrecedence apply_precedence{
                    precedence.query_lambda_names, &precedence.apply_shadowed_names, precedence.apply_shadowed_names};
                const Scope scope_of_apply{scope.substitution, lambda_arguments_inside};

                /// The function `f` of `APPLY f` is not a node of the tree, see `visitImpl`.
                if (needsRewriteOfApplyOfSQLFunction(*apply_transformer, context_, precedence.apply_shadowed_names))
                {
                    auto probe = make_intrusive<ASTExpressionList>();
                    probe->children.push_back(makeASTFunction(apply_transformer->func_name, make_intrusive<ASTLiteral>(Field())));
                    replaceInChildren(probe, scope_of_apply, udf_in_replace_process, context_, apply_precedence, budget);

                    /// The argument must not be the name of a parameter of this function either: it would be replaced then.
                    const String lambda_argument = makeFreshLambdaArgument(*probe->children[0], scope.substitution.arguments);

                    auto lambda = make_intrusive<ASTExpressionList>();
                    lambda->children.push_back(makeLambdaCallingFunction(apply_transformer->func_name, lambda_argument));
                    replaceInChildren(lambda, scope_of_apply, udf_in_replace_process, context_, apply_precedence, budget);

                    setExpandedLambdaOfApply(*apply_transformer, lambda->children[0], precedence.apply_shadowed_names);
                    continue;
                }

                replaceInChildren(child, scope_of_apply, udf_in_replace_process, context_, apply_precedence, budget);
                continue;
            }

            if (const auto * inner_function = child->as<ASTFunction>(); inner_function
                && canBeUserDefinedSQLFunctionCall(*inner_function)
                && UserDefinedSQLFunctionFactory::instance().has(inner_function->name)
                && !(precedence.shadowed_names && precedence.shadowed_names->contains(inner_function->name)))
            {
                /// A call of another SQL function: its body is put instead of the call, with the arguments
                /// of the call, which are a part of this body, replaced before that.
                /// The body that is put is complete, so it is not visited again: an argument of this function
                /// can contain a name of a parameter, which would be replaced once more.
                Scope scope_of_call{scope.substitution, lambda_arguments_inside};

                if (auto replace_result = tryToReplaceFunction(*inner_function, udf_in_replace_process, context_, precedence, budget, &scope_of_call))
                {
                    replaceChild(*ast_node_to_update, child, std::move(replace_result));
                    continue;
                }

                /// It is not a SQL function, so its arguments are the arguments of a usual function.
            }

            ast_nodes_to_update.push({child, std::move(lambda_arguments_inside)});
        }
    }
}

}
