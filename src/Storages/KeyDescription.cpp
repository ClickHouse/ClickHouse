#include <Storages/KeyDescription.h>
#include <Storages/VirtualColumnUtils.h>
#include <DataTypes/TypeTree.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <DataTypes/FieldToDataType.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/ExpressionActions.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/extractKeyExpressionList.h>
#include <Common/quoteString.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>


namespace DB
{

namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int DATA_TYPE_CANNOT_BE_USED_IN_KEY;
}

namespace
{

using NodesByName = UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *>;

NodesByName getNodesByName(const ActionsDAG & dag)
{
    NodesByName nodes;
    for (const auto & node : dag.getNodes())
        nodes.emplace(node.result_name, &node);
    return nodes;
}

/// The body of the lambda that `node`, an argument of a higher-order function, stands for: a `FunctionCapture`, or a
/// `ColumnFunction` if constant folding turned it into one.
const ActionsDAG * tryGetLambdaBody(const ActionsDAG::Node & node)
{
    const IFunctionBase * function = nullptr;
    if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        function = node.function_base.get();
    }
    else if (node.type == ActionsDAG::ActionType::COLUMN && node.column)
    {
        const IColumn * column = node.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
            column = &column_const->getDataColumn();
        if (const auto * column_function = typeid_cast<const ColumnFunction *>(column))
            function = column_function->getFunction().get();
    }

    /// As built, before compiled expressions replace its calls.
    if (const auto * capture = typeid_cast<const FunctionCapture *>(function))
        return &capture->getActionsDAGForSemanticAnalysis();
    if (const auto * expression = typeid_cast<const FunctionExpression *>(function))
        return &expression->getActionsDAGForSemanticAnalysis();
    return nullptr;
}

/// `function` built for the types of its arguments if there are some and all of them are literals, e.g. `toString(1)`, otherwise
/// nullptr.
FunctionBasePtr tryBuildCallOfLiterals(const ASTFunction & function, const ContextPtr & context)
{
    if (!function.arguments || function.arguments->children.empty())
        return nullptr;
    ColumnsWithTypeAndName arguments;
    for (const auto & argument : function.arguments->children)
    {
        const auto * literal = argument->as<ASTLiteral>();
        if (!literal)
            return nullptr;
        switch (literal->value.getType())
        {
            case Field::Types::Null:
            case Field::Types::Object:
            case Field::Types::AggregateFunctionState:
            case Field::Types::CustomType:
                return nullptr;
            default:
                break;
        }
        /// Typed as the analyzer types a literal.
        auto type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Variant>(), literal->value);
        /// An alias names the element, e.g. of `tuple(1 AS one)`.
        arguments.emplace_back(type->createColumnConst(1, convertFieldToType(literal->value, *type)), type, literal->tryGetAlias());
    }
    return FunctionFactory::instance().get(function.name, context)->build(arguments);
}

}

void collectResultSettings(
    const IAST & ast, const ActionsDAG & dag, const ContextPtr & context, std::vector<ResultSettingsOfExpression> & result_settings)
{
    const NodesByName nodes = getNodesByName(dag);

    VectorWithMemoryTracking<const ActionsDAG::Node *> enclosing;
    size_t conditional_depth = 0;
    /// The depth in branches of folded conditionals, which can be unreachable. The UDFs called there are not inlined.
    size_t folded_branch_depth = 0;
    /// The depth in bodies of UDFs passed by name without nodes, e.g. to a folded call, which can be unreachable and invalid.
    size_t body_without_nodes_depth = 0;
    /// The UDFs passed by name whose bodies were visited for an expression, visited once, e.g. a UDF that passes another twice.
    SetWithMemoryTracking<std::pair<String, String>> udfs_visited_by_name;
    /// Keeps the definitions of the SQL UDFs passed by name alive while their lambdas are visited.
    VectorWithMemoryTracking<ASTPtr> udf_definitions;

    /// Adds the settings of `registered` that apply to `built`, or all of them without it, to those of `expression`.
    auto add_settings = [&](const auto & registered, const IFunctionBase * built, const String & expression, bool with_time_zone = true)
    {
        auto entry = std::ranges::find(result_settings, expression, &ResultSettingsOfExpression::expression);
        for (size_t i = 0; i < registered.settings.size(); ++i)
        {
            if (built && !built->resultDependsOnSetting(registered.settings[i]))
                continue;
            if (!with_time_zone && registered.settings[i] == FunctionResultSetting(Setting::session_timezone))
                continue;
            if (entry == result_settings.end())
            {
                result_settings.push_back({expression, {}});
                entry = std::prev(result_settings.end());
            }
            /// A folded `JSONExtract` and its enclosing function can read `session_timezone` from different contexts.
            SettingChange change(Settings::getNameOfBuiltin(registered.indices[i]), registered.getValue(i, *context));
            if (!std::ranges::contains(entry->settings, change))
                entry->settings.push_back(std::move(change));
        }
    };

    /// Adds the settings of the calls in the body of a lambda that is not written as one, e.g. `toString` in `arrayMap(toString, a)`.
    auto add_settings_of_body = [&](this auto & self, const ActionsDAG & body, const String & expression) -> void
    {
        for (const auto & body_node : body.getNodes())
        {
            if (const auto * nested = tryGetLambdaBody(body_node))
                self(*nested, expression);
            if (body_node.type != ActionsDAG::ActionType::FUNCTION || !body_node.function_base)
                continue;
            if (const auto * registered = FunctionFactory::instance().tryGetResultSettings(body_node.function_base->getName()))
                add_settings(*registered, body_node.function_base.get(), expression);
        }
    };
    /// The lambda of the definition of the SQL UDF `name`. The UDFs called in its body are inlined when visited, as the analyzer
    /// inlines them, so a call in a branch that the analyzer eliminates is not checked.
    auto try_get_udf_lambda = [&](const String & name) -> const ASTFunction *
    {
        ASTPtr definition = UserDefinedSQLFunctionFactory::instance().tryGet(name);
        const auto * create_function = definition ? definition->as<ASTCreateSQLFunctionQuery>() : nullptr;
        const auto * lambda = create_function && create_function->function_core ? create_function->function_core->as<ASTFunction>() : nullptr;
        if (!lambda || lambda->name != "lambda" || !lambda->arguments || lambda->arguments->children.size() != 2)
            return nullptr;
        udf_definitions.push_back(definition);
        return lambda;
    };
    auto parameters_of = [](const ASTFunction & lambda)
    {
        VectorWithMemoryTracking<String> names;
        if (const auto * tuple = lambda.arguments->children[0]->as<ASTFunction>(); tuple && tuple->arguments)
        {
            for (const auto & parameter : tuple->arguments->children)
            {
                if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                    names.push_back(parameter_identifier->name());
            }
        }
        return names;
    };
    /// The body of `lambda` with its parameters replaced by `arguments`, as the analyzer inlines a call of a SQL UDF.
    auto inline_call = [&](const ASTFunction & lambda, const ASTs & arguments) -> ASTPtr
    {
        const auto parameters = parameters_of(lambda);
        if (parameters.size() != arguments.size())
            return nullptr;
        ASTPtr body = lambda.arguments->children[1]->clone();
        VectorWithMemoryTracking<String> nested_parameters;
        auto substitute = [&](this auto & substitute_self, ASTPtr & node) -> void
        {
            /// A nested lambda binds its own parameters. Substitute only free references in its body.
            if (auto * nested = node->as<ASTFunction>(); nested && isASTLambdaFunction(*nested))
            {
                const auto names = parameters_of(*nested);
                nested_parameters.insert(nested_parameters.end(), names.begin(), names.end());
                substitute_self(nested->arguments->children[1]);
                nested_parameters.resize(nested_parameters.size() - names.size());
                return;
            }
            if (const auto * node_identifier = node->as<ASTIdentifier>())
            {
                if (std::ranges::contains(nested_parameters, node_identifier->name()))
                    return;
                if (auto it = std::ranges::find(parameters, node_identifier->name()); it != parameters.end())
                {
                    /// An alias names the element, e.g. `x AS one` in `tuple(x AS one)`.
                    const String alias = node_identifier->tryGetAlias();
                    node = arguments[it - parameters.begin()]->clone();
                    if (!alias.empty())
                        node->setAlias(alias);
                }
                return;
            }
            for (auto & child : node->children)
                substitute_self(child);
        };
        substitute(body);
        udf_definitions.push_back(body);
        return body;
    };
    static const NodesByName no_nodes;
    /// The UDFs whose bodies are being visited, e.g. of `f` for `CREATE FUNCTION f AS x -> arrayMap(g, x)`.
    VectorWithMemoryTracking<String> visited_udfs;
    /// The parameters of the lambdas around the visited node, which are not UDFs passed by name.
    VectorWithMemoryTracking<String> lambda_parameters;

    /// `lambda_body`: the nodes of the body of the lambda around `ast_node`, if any. A call there has no node in `dag`.
    /// `at_position`: the node in the same position under the node of the parent, for a call whose name differs from the AST, e.g. of
    /// `toString` for `concat` of one argument, or of a call with a constant inside, which the analyzer names by its type.
    auto visit = [&](this auto & self, const IAST & ast_node, const NodesByName * lambda_body, const ActionsDAG::Node * at_position) -> void
    {
        const auto * function = ast_node.as<ASTFunction>();
        /// A call of a SQL UDF is its body, not in a branch of a folded conditional, which can be unreachable.
        if (function && folded_branch_depth == 0 && !std::ranges::contains(visited_udfs, function->name) && function->arguments)
        {
            const auto * lambda = FunctionFactory::instance().hasNameOrAlias(function->name) ? nullptr : try_get_udf_lambda(function->name);
            if (ASTPtr body = lambda ? inline_call(*lambda, function->arguments->children) : nullptr)
            {
                visited_udfs.push_back(function->name);
                self(*body, lambda_body, at_position);
                visited_udfs.pop_back();
                return;
            }
        }
        const ActionsDAG::Node * call = nullptr;
        /// An output is renamed to its name in the AST by an alias.
        auto skip_aliases = [](const ActionsDAG::Node * dag_node)
        {
            while (dag_node && dag_node->type == ActionsDAG::ActionType::ALIAS)
                dag_node = dag_node->children.front();
            return dag_node;
        };
        at_position = skip_aliases(at_position);
        if (function)
        {
            const NodesByName & scope = lambda_body ? *lambda_body : nodes;
            if (auto it = scope.find(function->getColumnName()); it != scope.end())
                call = skip_aliases(it->second);
            else if (at_position && at_position->type == ActionsDAG::ActionType::FUNCTION && at_position->function_base)
                call = at_position;
        }
        const ActionsDAG::Node * node = lambda_body ? nullptr : call;
        if (node)
            enclosing.push_back(node);

        const bool conditional = function && (function->name == "if" || function->name == "multiIf");
        /// A conditional without a node was folded, and its result has the common type of its branches. The zone counts only for a
        /// result with a time in it, if known, so that keys such as `if(1 = 1, s, '')` are used.
        const bool folded_conditional = conditional && (!call || call->type != ActionsDAG::ActionType::FUNCTION);
        if (folded_conditional && !enclosing.empty())
        {
            const ActionsDAG::Node * result = call ? call : at_position;
            const bool with_time_zone = !result || anyInTypeTree(*result->result_type, hasImplicitTimeZone);
            if (const auto * registered = FunctionFactory::instance().tryGetResultSettings(function->name))
                add_settings(*registered, nullptr, enclosing.back()->result_name, with_time_zone);
        }
        if (function && !enclosing.empty() && !folded_conditional)
        {
            const IFunctionBase * built = call && call->type == ActionsDAG::ActionType::FUNCTION ? call->function_base.get() : nullptr;
            const auto * registered_by_name = FunctionFactory::instance().tryGetResultSettings(function->name);
            /// A call folded into a constant has no node to ask. With only literal arguments it is built again, as the analyzer
            /// built it to fold it, and otherwise all its declared settings count. Not in a branch of a conditional or in the body of
            /// a UDF passed by name without nodes, which can be unreachable and invalid, e.g. `if(1, 'a', toDateTime())`.
            FunctionBasePtr folded;
            if (!built && registered_by_name && conditional_depth == 0 && body_without_nodes_depth == 0)
            {
                folded = tryBuildCallOfLiterals(*function, context);
                built = folded.get();
            }
            /// The settings of the function that computes the result count too, e.g. of `toString` for `concat` of one argument.
            const auto * registered_by_built = built ? FunctionFactory::instance().tryGetResultSettings(built->getName()) : nullptr;
            for (const auto * registered : {registered_by_name, registered_by_built == registered_by_name ? nullptr : registered_by_built})
            {
                if (registered)
                    add_settings(*registered, built, enclosing.back()->result_name);
            }
        }

        if (function && function->arguments)
        {
            const auto & arguments = function->arguments->children;
            const bool same_arity = call && call->type == ActionsDAG::ActionType::FUNCTION && call->children.size() == arguments.size();
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                /// The first condition always runs.
                const bool in_branch = conditional && i > 0;
                conditional_depth += in_branch;
                folded_branch_depth += in_branch && folded_conditional;
                const auto * argument = arguments[i]->as<ASTFunction>();
                /// A SQL UDF passed by name is the lambda of its definition, e.g. `arrayMap(f, a)` for `CREATE FUNCTION f AS x -> toString(x)`.
                /// Only where a lambda is passed, so a column with the name of a UDF stays a column.
                const auto * identifier = arguments[i]->as<ASTIdentifier>();
                if (identifier && !argument && same_arity && tryGetLambdaBody(*call->children[i]))
                    argument = try_get_udf_lambda(identifier->name());
                if (argument && argument->name == "lambda")
                {
                    /// The body of each lambda is in the node of the higher-order function's argument, e.g. `x -> toString(x)` in
                    /// two calls of `arrayMap` with arguments of other types are different functions. Without it all settings count.
                    const ActionsDAG * body = call && call->type == ActionsDAG::ActionType::FUNCTION && i < call->children.size()
                        ? tryGetLambdaBody(*call->children[i])
                        : nullptr;
                    const NodesByName body_nodes = body ? getNodesByName(*body) : NodesByName{};
                    const ActionsDAG::Node * body_result = body && body->getOutputs().size() == 1 ? body->getOutputs().front() : nullptr;
                    if (argument->arguments && argument->arguments->children.size() == 2)
                    {
                        const auto parameters = parameters_of(*argument);
                        lambda_parameters.insert(lambda_parameters.end(), parameters.begin(), parameters.end());
                        self(*argument->arguments->children[1], &body_nodes, body_result);
                        lambda_parameters.resize(lambda_parameters.size() - parameters.size());
                    }
                }
                else
                {
                    const ActionsDAG * body = same_arity ? tryGetLambdaBody(*call->children[i]) : nullptr;
                    if (body && !enclosing.empty())
                        add_settings_of_body(*body, enclosing.back()->result_name);
                    /// A function passed by name without a node to ask, e.g. folded, counts all its declared settings, and the calls in
                    /// the body of a SQL UDF count theirs. Not a column, e.g. of the same name as a UDF.
                    /// Not a column or a parameter of a lambda, e.g. of the same name as a UDF.
                    const bool folded_by_name = !body && !call && identifier && !enclosing.empty() && !nodes.contains(identifier->name())
                        && !std::ranges::contains(lambda_parameters, identifier->name());
                    const auto * registered = folded_by_name ? FunctionFactory::instance().tryGetResultSettings(identifier->name()) : nullptr;
                    const auto * udf = folded_by_name && !registered ? try_get_udf_lambda(identifier->name()) : nullptr;
                    if (registered)
                        add_settings(*registered, nullptr, enclosing.back()->result_name);
                    else if (udf && !std::ranges::contains(visited_udfs, identifier->name())
                        && udfs_visited_by_name.emplace(identifier->name(), enclosing.back()->result_name).second)
                    {
                        const auto parameters = parameters_of(*udf);
                        visited_udfs.push_back(identifier->name());
                        lambda_parameters.insert(lambda_parameters.end(), parameters.begin(), parameters.end());
                        ++body_without_nodes_depth;
                        self(*udf->arguments->children[1], &no_nodes, nullptr);
                        --body_without_nodes_depth;
                        lambda_parameters.resize(lambda_parameters.size() - parameters.size());
                        visited_udfs.pop_back();
                    }
                    self(*arguments[i], lambda_body, same_arity ? call->children[i] : nullptr);
                }
                conditional_depth -= in_branch;
                folded_branch_depth -= in_branch && folded_conditional;
            }
        }
        else
        {
            for (const auto & child : ast_node.children)
                self(*child, lambda_body, nullptr);
        }

        if (node)
            enclosing.pop_back();
    };
    visit(ast, nullptr, nullptr);
}

void collectResultSettings(const IAST & ast, const ActionsDAG & dag, const ContextPtr & context, SettingsChanges & result_settings)
{
    std::vector<ResultSettingsOfExpression> of_expressions;
    collectResultSettings(ast, dag, context, of_expressions);
    for (const auto & entry : of_expressions)
        for (const auto & change : entry.settings)
            if (!std::ranges::contains(result_settings, change))
                result_settings.push_back(change);
}

bool resultSettingsChanged(const SettingsChanges & result_settings, const Settings & settings)
{
    return std::ranges::any_of(result_settings, [&](const auto & change) { return settings.get(change.name) != change.value; });
}

KeyDescription::KeyDescription(const KeyDescription & other)
    : definition_ast(other.definition_ast ? other.definition_ast->clone() : nullptr)
    , expression_list_ast(other.expression_list_ast ? other.expression_list_ast->clone() : nullptr)
    , sample_block(other.sample_block)
    , column_names(other.column_names)
    , reverse_flags(other.reverse_flags)
    , data_types(other.data_types)
    , additional_columns(other.additional_columns)
    , result_settings(other.result_settings ? std::make_unique<std::vector<ResultSettingsOfExpression>>(*other.result_settings) : nullptr)
    , sort_order_id(other.sort_order_id)
{
    if (other.expression)
        expression = other.expression->clone();
}

KeyDescription & KeyDescription::operator=(const KeyDescription & other)
{
    if (&other == this)
        return *this;

    if (other.definition_ast)
        definition_ast = other.definition_ast->clone();
    else
        definition_ast.reset();

    if (other.expression_list_ast)
        expression_list_ast = other.expression_list_ast->clone();
    else
        expression_list_ast.reset();

    if (other.expression)
        expression = other.expression->clone();
    else
        expression.reset();

    sample_block = other.sample_block;
    column_names = other.column_names;
    reverse_flags = other.reverse_flags;
    data_types = other.data_types;

    if (!additional_columns.empty() && other.additional_columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong key assignment, losing additional_columns");

    additional_columns = other.additional_columns;
    result_settings = other.result_settings ? std::make_unique<std::vector<ResultSettingsOfExpression>>(*other.result_settings) : nullptr;
    sort_order_id = other.sort_order_id;
    return *this;
}

void KeyDescription::recalculateWithNewAST(
    const ASTPtr & new_ast,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    const std::optional<Names> & hint_columns)
{
    *this = getKeyFromAST(new_ast, columns, virtuals, context, additional_columns, hint_columns);
}

void KeyDescription::recalculateWithNewColumns(
    const ColumnsDescription & new_columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context)
{
    *this = getKeyFromAST(definition_ast, new_columns, virtuals, context, additional_columns);
}

bool KeyDescription::moduloToModuloLegacyRecursive(ASTPtr node_expr)
{
    if (!node_expr)
        return false;

    auto * function_expr = node_expr->as<ASTFunction>();
    bool modulo_in_ast = false;
    if (function_expr)
    {
        if (function_expr->name == "modulo")
        {
            function_expr->name = "moduloLegacy";
            modulo_in_ast = true;
        }
        if (function_expr->arguments)
        {
            auto children = function_expr->arguments->children;
            for (const auto & child : children)
                modulo_in_ast |= moduloToModuloLegacyRecursive(child);
        }
    }

    return modulo_in_ast;
}

/// Build expression_list_ast, column_names, and reverse_flags from key children and additional columns.
static std::tuple<ASTPtr, Names, std::vector<bool>> buildKeyColumns(
    const ASTPtr & key_expression_list,
    const NamesAndTypesList & additional_columns)
{
    auto expression_list_ast = make_intrusive<ASTExpressionList>();
    Names column_names;
    std::vector<bool> reverse_flags;

    for (const auto & child : key_expression_list->children)
    {
        auto real_key = child;
        if (auto * elem = child->as<ASTStorageOrderByElement>())
        {
            real_key = elem->children.front();
            reverse_flags.emplace_back(elem->direction < 0);
        }

        expression_list_ast->children.push_back(real_key);
        column_names.emplace_back(real_key->getColumnName());
    }

    for (const auto & col : additional_columns)
    {
        if (std::ranges::contains(column_names, col.name))
            continue;

        ASTPtr column_identifier = make_intrusive<ASTIdentifier>(col.name);
        column_names.emplace_back(column_identifier->getColumnName());
        expression_list_ast->children.push_back(column_identifier);

        if (!reverse_flags.empty())
            reverse_flags.emplace_back(false);
    }

    return {expression_list_ast, std::move(column_names), std::move(reverse_flags)};
}

KeyDescription KeyDescription::getKeyFromAST(
    const ASTPtr & definition_ast,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    const NamesAndTypesList & additional_columns,
    const std::optional<Names> & hint_columns)
{
    KeyDescription result;
    result.definition_ast = definition_ast;
    result.additional_columns = additional_columns;
    auto key_expression_list = extractKeyExpressionList(definition_ast);
    checkExpressionDoesntContainSubqueries(*key_expression_list);
    checkExpressionDoesntContainMatchers(*key_expression_list);

    std::tie(result.expression_list_ast, result.column_names, result.reverse_flags) = buildKeyColumns(key_expression_list, additional_columns);
    if (!result.reverse_flags.empty() && result.reverse_flags.size() != result.expression_list_ast->children.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The size of reverse_flags ({}) does not match the size of KeyDescription {}",
            result.reverse_flags.size(), result.expression_list_ast->children.size());

    {
        auto expr = result.expression_list_ast->clone();
        auto all_columns = VirtualColumnUtils::getColumnsWithVirtualsForAnalysis(columns, virtuals);
        /// Build the analyzer DAG once: `analyzeExpressionToActionsDAG` runs
        /// `buildSetInplace` for any `IN (subquery)` set, so calling it twice
        /// would execute the subquery twice and could pick up inconsistent rows.
        ///
        /// Subcolumns and virtual columns are legal in a key wherever the caller has put them into
        /// `columns` and `virtuals`, so by default a typo may be resolved to any of them; a caller
        /// that accepts less narrows the suggestions down.
        auto analyzed = analyzeExpressionToActionsAndSampleBlock(
            expr, all_columns, context, CompileExpressions::no, hint_columns);
        /// In expression we also need to store source columns
        result.expression = std::move(analyzed.expression);
        /// In sample block we use just key columns
        result.sample_block = std::move(analyzed.sample_block);

        /// No call is erased by constant folding in the AST yet.
        std::vector<ResultSettingsOfExpression> result_settings;
        collectResultSettings(*expr, result.expression->getActionsDAG(), context, result_settings);
        if (!result_settings.empty())
            result.result_settings = std::make_unique<std::vector<ResultSettingsOfExpression>>(std::move(result_settings));
    }

    /// Reject wildcards / column matchers in key expressions: the Analyzer expands
    /// `*` or `COLUMNS(...)` into multiple columns, which would desync `column_names`
    /// (one per AST child) from `sample_block` (one per resolved output) and crash
    /// downstream code that indexes both arrays in lockstep.
    if (result.sample_block.columns() != result.column_names.size())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Key expression cannot contain wildcards or column matchers; "
            "got {} resolved column(s) for {} key element(s)",
            result.sample_block.columns(), result.column_names.size());

    for (size_t i = 0; i < result.sample_block.columns(); ++i)
    {
        result.data_types.emplace_back(result.sample_block.getByPosition(i).type);
        if (!result.data_types.back()->isComparable())
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY,
                            "Column {} with type {} is not allowed in key expression, it's not comparable",
                            backQuote(result.sample_block.getByPosition(i).name), result.data_types.back()->getName());

        auto check = [&](const IDataType & type)
        {
            if (isDynamic(type) || isVariant(type) || isObject(type))
                throw Exception(
                    ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY,
                    "Column with type Variant/Dynamic/JSON is not allowed in key expression. Consider using a subcolumn with a specific data "
                    "type instead (for example 'column.Int64' or 'json.some.path.:Int64' if its a JSON path subcolumn) or casting this column to a specific data type");
        };

        forEachInTypeTree(*result.data_types.back(), check);
    }

    return result;
}

NameSet KeyDescription::getExpressionsWithChangedResultSettings(const Settings & settings) const
{
    if (!result_settings)
        return {};
    NameSet changed;
    for (const auto & entry : *result_settings)
        if (resultSettingsChanged(entry.settings, settings))
            changed.insert(entry.expression);
    if (changed.empty())
        return {};

    /// The expressions computed from a changed one are changed too.
    const auto & dag = expression->getActionsDAG();
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, VectorWithMemoryTracking<const ActionsDAG::Node *>> parents;
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack;
    for (const auto & node : dag.getNodes())
    {
        for (const auto * child : node.children)
            parents[child].push_back(&node);
        if (changed.contains(node.result_name))
            stack.push_back(&node);
    }

    NameSet result;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;
        if (node->type != ActionsDAG::ActionType::INPUT)
            result.insert(node->result_name);
        if (auto it = parents.find(node); it != parents.end())
            stack.insert(stack.end(), it->second.begin(), it->second.end());
    }
    return result;
}

ASTPtr KeyDescription::getOriginalExpressionList() const
{
    if (!expression_list_ast || reverse_flags.empty())
        return expression_list_ast;

    auto expr_list = make_intrusive<ASTExpressionList>();
    size_t size = expression_list_ast->children.size();
    for (size_t i = 0; i < size; ++i)
    {
        auto column_ast = make_intrusive<ASTStorageOrderByElement>();
        column_ast->children.push_back(expression_list_ast->children[i]);
        column_ast->direction = (!reverse_flags.empty() && reverse_flags[i]) ? -1 : 1;
        expr_list->children.push_back(std::move(column_ast));
    }

    return expr_list;
}

KeyDescription KeyDescription::getPrimaryKeyFromAST(
    const ASTPtr & definition_ast,
    const KeyDescription & sorting_key,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context)
{
    KeyDescription result = getKeyFromAST(definition_ast, columns, virtuals, context);

    /// The primary key is a prefix of the sorting key (validated in MergeTreeData::checkProperties),
    /// so its per-column directions are the corresponding prefix of the sorting key's.
    if (!sorting_key.reverse_flags.empty())
        result.reverse_flags.assign(
            sorting_key.reverse_flags.begin(),
            sorting_key.reverse_flags.begin() + std::min(result.column_names.size(), sorting_key.reverse_flags.size()));

    return result;
}

KeyDescription KeyDescription::buildEmptyKey()
{
    KeyDescription result;
    result.expression_list_ast = make_intrusive<ASTExpressionList>();
    result.expression = std::make_shared<ExpressionActions>(ActionsDAG(), ExpressionActionsSettings{});
    return result;
}

void KeyDescription::checkNoAlias(const IAST * definition_ast, std::string_view clause)
{
    if (!definition_ast)
        return;

    if (const String alias = definition_ast->tryGetAlias(); !alias.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Alias '{}' is not allowed in {}", alias, clause);

    /// Aliases inside a subquery are local to it.
    if (definition_ast->as<ASTSubquery>())
        return;

    for (const auto & child : definition_ast->children)
        checkNoAlias(child.get(), clause);
}

KeyDescription KeyDescription::parse(
    const String & str,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    bool allow_order)
{
    KeyDescription result;
    if (str.empty())
        return result;

    ParserStorageOrderByClause parser(allow_order);
    ASTPtr ast = parseQuery(parser, "(" + str + ")", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    FunctionNameNormalizer::visit(ast.get());

    /// The artificial "(" + str + ")" wrapping above causes the parser to mark
    /// the resulting expression as parenthesized when there is exactly one element.
    /// Strip that flag so the formatter does not produce spurious parentheses
    /// (e.g. `x` round-tripping as `(x)` in metadata comparisons).
    if (ast)
        ast->setParenthesized(false);

    return getKeyFromAST(ast, columns, virtuals, context);
}

}
