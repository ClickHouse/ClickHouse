#include <unordered_set>
#include <utility>
#include <ranges>
#include <Planner/PlannerActionsVisitor.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/FunctionSecretArgumentsFinderTreeNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/StreamColumnsUtils.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowNode.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/FieldToDataType.h>

#include <Common/FieldVisitorToString.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <base/scope_guard.h>

#include <Columns/ColumnSet.h>
#include <Columns/ColumnConst.h>

#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>

#include <Interpreters/ExpressionActionsSettings.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Interpreters/Context.h>
#include <Interpreters/Set.h>

#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Planner/TableExpressionData.h>
#include <Planner/Utils.h>

#include <Core/Settings.h>
#include <fmt/format.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_named_columns_in_function_tuple;
    extern const SettingsBool transform_null_in;
    extern const SettingsInt64 optimize_const_name_size;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int ILLEGAL_STREAM;
}

namespace
{

/* Calculates Action node name for ConstantNode.
 *
 * If converting to AST will add a '_CAST' function call,
 * the result action name will also include it.
 */
String calculateActionNodeNameWithCastIfNeeded(const ConstantNode & constant_node, Int64 optimize_const_name_size)
{
    const auto & name = constant_node.getValueName({.optimize_const_name_size = optimize_const_name_size});
    bool requires_cast_call = constant_node.hasSourceExpression();
    if (!requires_cast_call)
        requires_cast_call = ConstantNode::requiresCastCall(
            ConstantNode::getTypeOfFormattedLiteral(constant_node.getValue()), constant_node.getResultType());

    WriteBufferFromOwnString buffer;
    if (requires_cast_call)
        buffer << "_CAST(";

    buffer << name << "_" << constant_node.getResultType()->getName();

    if (requires_cast_call)
    {
        /// Projection name for constants is <value>_<type> so for _cast(1, 'String') we will have _cast(1_Uint8, 'String'_String)
        buffer << ", '" << constant_node.getResultType()->getName() << "'_String)";
    }

    return buffer.str();
}

bool containsQueryOrUnionInSourceExpression(const QueryTreeNodePtr & node)
{
    checkStackSize();

    if (node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION)
        return true;

    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression()
        && containsQueryOrUnionInSourceExpression(constant->getSourceExpression()))
        return true;

    for (const auto & child : node->getChildren())
        if (child && containsQueryOrUnionInSourceExpression(child))
            return true;

    return false;
}

/** Calculates the names of action nodes.
  *
  * The name of a column depends on the lambdas it is used in. Inside the body of a lambda, a name that one of the
  * enclosing lambdas declares as an argument is that argument, so a column of the same name (possible when column
  * identifiers are not used as names, e.g. in `PREWHERE`, for the synthetic column of an `INTERPOLATE` expression,
  * and for a lambda argument written as a quoted column identifier) is named differently there:
  * `__shadowed_<n>.<name>`, with the smallest `n` that is not an argument of an enclosing lambda either.
  * A column whose own name contains `__shadowed_` is escaped the same way inside lambdas, so its name coincides
  * neither with the name of another column nor with the name of a function that uses an escaped column,
  * e.g. a column named `plus(__shadowed_0.value, value)` and `t.value + value` in the body of `value -> ...`.
  * Constants and the results of functions calculated outside of the body (e.g. an aggregate function), which are
  * passed into the body of a lambda as inputs too, are named by the same policy. Any other function or lambda is
  * renamed only if its name is spelled as an argument or starts with `__shadowed_` (a lambda is named after its
  * arguments, e.g. `__shadowed_0.x UInt8 -> x`), to `__shadowed_function_<n>.<name>`: the prefix differs, so it
  * coincides neither with an escaped input nor with an input that is not renamed, whose name does not contain
  * `__shadowed_`, and a function that is not renamed does not start with `__shadowed_`, so it does not coincide
  * with an escaped input either. Outside of lambdas no node is renamed.
  *
  * The policy depends only on the node and on the lambdas that enclose it, so `PlannerActionsVisitorImpl`,
  * which builds the actions, and the standalone `calculateActionNodeName`, which names aggregate function arguments,
  * sort keys, etc., produce identical names.
  */
class ActionNodeNameHelper
{
public:
    ActionNodeNameHelper(QueryTreeNodeToName & node_to_name_,
        const PlannerContext & planner_context_,
        bool use_column_identifier_as_action_node_name_)
        : node_to_name(node_to_name_)
        , planner_context(planner_context_)
        , use_column_identifier_as_action_node_name(use_column_identifier_as_action_node_name_)
    {
    }

    /// The nodes named between `enterLambda` and `exitLambda` are in the body of the lambda.
    void enterLambda(const LambdaNode & lambda_node)
    {
        lambda_scopes.emplace_back(&lambda_node);
    }

    void exitLambda()
    {
        lambda_scopes.pop_back();
    }

    /// The name of a column outside of lambdas.
    [[nodiscard]] String calculateColumnNodeName(const QueryTreeNodePtr & node) const
    {
        const ColumnIdentifier * column_identifier = nullptr;
        if (use_column_identifier_as_action_node_name)
            column_identifier = planner_context.getColumnNodeIdentifierOrNull(node);

        if (column_identifier)
            return *column_identifier;

        return node->as<ColumnNode &>().getColumnName();
    }

    /// The name of a column in the body of the lambdas entered.
    /// It differs from `column_node_name`, the name outside of lambdas, if a lambda argument shadows the column.
    [[nodiscard]] String calculateColumnNodeNameInLambdas(const QueryTreeNodePtr & node, const String & column_node_name) const
    {
        if (lambda_scopes.empty())
            return column_node_name;

        /// A lambda argument cannot be shadowed: the analyzer resolves the name to the innermost lambda declaring it.
        auto column_source = node->as<ColumnNode &>().getColumnSourceOrNull();
        if (column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
            return column_node_name;

        return calculateInputNameInLambdas(column_node_name);
    }

    /// Whether a column shadowed by a lambda argument has been named while naming this node.
    [[nodiscard]] bool hasShadowedColumns(const QueryTreeNodePtr & node) const
    {
        return nodes_with_shadowed_columns.contains(node);
    }

    /// The name of a node in the body of the lambdas entered.
    String calculateActionNodeName(const QueryTreeNodePtr & node)
    {
        checkStackSize();

        /// The arguments of aggregate and window functions are calculated before the lambda is,
        /// and the function itself is an input of the actions, named by the standalone calculator.
        if (!lambda_scopes.empty())
        {
            const auto * function_node = node->as<FunctionNode>();
            if (function_node && (function_node->isAggregationCall() || function_node->isWindowCall()))
            {
                /// It is passed into the body as an input, like a captured column, so it is named differently
                /// from a lambda argument with the same name, e.g. the argument `count()` of a lambda with `count()`.
                String result = calculateActionNodeNameOutsideLambdas(node);
                String result_in_lambdas = calculateInputNameInLambdas(result);
                if (result_in_lambdas != result)
                    ++shadowed_columns_named;
                return result_in_lambdas;
            }
        }

        const auto & names = getNodeToName();
        auto it = names.find(node);
        if (it != names.end())
        {
            if (nodes_with_shadowed_columns.contains(node))
                ++shadowed_columns_named;
            return it->second;
        }

        size_t shadowed_columns_named_before = shadowed_columns_named;
        String result = calculateActionNodeNameImpl(node);

        if (shadowed_columns_named != shadowed_columns_named_before)
            nodes_with_shadowed_columns.insert(node);

        getNodeToName().emplace(node, result);
        return result;
    }

    /// The name the node has outside of lambdas, regardless of the lambdas entered.
    String calculateActionNodeNameOutsideLambdas(const QueryTreeNodePtr & node)
    {
        LambdaScopes outer_lambda_scopes;
        outer_lambda_scopes.swap(lambda_scopes);
        SCOPE_EXIT({ lambda_scopes.swap(outer_lambda_scopes); });

        return calculateActionNodeName(node);
    }

private:
    static constexpr std::string_view shadowed_column_name_prefix = "__shadowed_";
    static constexpr std::string_view shadowed_function_name_prefix = "__shadowed_function_";

    /// The names calculated in the body of a lambda are valid only there.
    struct LambdaScope
    {
        explicit LambdaScope(const LambdaNode * lambda_node_) : lambda_node(lambda_node_) {}

        const LambdaNode * lambda_node;
        QueryTreeNodeToName node_to_name;
    };

    using LambdaScopes = VectorWithMemoryTracking<LambdaScope>;

    QueryTreeNodeToName & getNodeToName()
    {
        return lambda_scopes.empty() ? node_to_name : lambda_scopes.back().node_to_name;
    }

    /// Whether one of the lambdas entered declares an argument with this name.
    [[nodiscard]] bool isLambdaArgumentName(const String & name) const
    {
        for (const auto & lambda_scope : lambda_scopes)
        {
            const auto & argument_names = lambda_scope.lambda_node->getArguments().getNames();
            if (std::find(argument_names.begin(), argument_names.end(), name) != argument_names.end())
                return true;
        }

        return false;
    }

    /// `<prefix><n>.<name>` with the smallest `n` that is not an argument of the lambdas entered.
    [[nodiscard]] String escapeNameInLambdas(std::string_view prefix, const String & name) const
    {
        for (size_t i = 0;; ++i)
        {
            String name_in_lambdas = fmt::format("{}{}.{}", prefix, i, name);
            if (!isLambdaArgumentName(name_in_lambdas))
                return name_in_lambdas;
        }
    }

    /// The name in the body of the lambdas entered of an input of the body that is not a lambda argument (a column,
    /// a constant, or a result calculated outside of the body) and is named `name` outside of lambdas: it differs from
    /// `name` if one of the lambdas declares an argument with this name, or if `name` contains `__shadowed_`.
    [[nodiscard]] String calculateInputNameInLambdas(const String & name) const
    {
        if (lambda_scopes.empty())
            return name;

        if (!isLambdaArgumentName(name) && !name.contains(shadowed_column_name_prefix))
            return name;

        return escapeNameInLambdas(shadowed_column_name_prefix, name);
    }

    /// The name in the body of the lambdas entered of a function or a lambda calculated in the body and named `name`:
    /// it differs from `name` if one of the lambdas declares an argument with this name, or if `name` starts with
    /// `__shadowed_`, as the name of a lambda with such an argument does, so it does not coincide with an escaped input.
    [[nodiscard]] String calculateFunctionNameInLambdas(const String & name) const
    {
        if (lambda_scopes.empty())
            return name;

        if (!isLambdaArgumentName(name) && !name.starts_with(shadowed_column_name_prefix))
            return name;

        return escapeNameInLambdas(shadowed_function_name_prefix, name);
    }

    String calculateActionNodeNameImpl(const QueryTreeNodePtr & node)
    {
        String result;
        auto node_type = node->getNodeType();

        switch (node_type)
        {
            case QueryTreeNodeType::COLUMN:
            {
                String column_node_name = calculateColumnNodeName(node);

                /// A column shadowed by a lambda argument is named differently from that argument,
                /// otherwise e.g. `plus(value, value)` would name two different functions of one lambda.
                result = calculateColumnNodeNameInLambdas(node, column_node_name);
                if (result != column_node_name)
                    ++shadowed_columns_named;

                break;
            }
            case QueryTreeNodeType::CONSTANT:
            {
                const auto & constant_node = node->as<ConstantNode &>();
                /// A masked secret must be named by its placeholder, never by its value or source expression,
                /// identically on initiator and secondary servers so distributed headers still match.
                if (constant_node.isMasked())
                {
                    result = calculateActionNodeNameWithCastIfNeeded(constant_node, planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size]);
                    break;
                }
                /* To ensure that headers match during distributed query we need to simulate action node naming on
                * secondary servers. If we don't do that headers will mismatch due to constant folding.
                *
                *                                +--------+
                *               -----------------| Server |----------------
                *              /                 +--------+                \
                *             /                                             \
                *            v                                               v
                *      +-----------+                                   +-----------+
                *      | Initiator |                            ------ | Secondary |------
                *      +-----------+                           /       +-----------+      \
                *            |                                /                            \
                *            |                               /                              \
                *            v                              /                                \
                *    +---------------+                     v                                  v
                *    | Wrap in _CAST |      +----------------------------+        +----------------------+
                *    | if needed     |      | Constant folded from _CAST |        | Constant folded from |
                *    +---------------+      +----------------------------+        | another expression   |
                *                                          |                      +----------------------+
                *                                          v                                  |
                *                           +----------------------------+                    v
                *                           | Name ConstantNode the same |      +--------------------------+
                *                           | as on initiator server     |      | Generate action name for |
                *                           | (wrap in _CAST if needed)  |      | original expression      |
                *                           +----------------------------+      +--------------------------+
                */
                if (planner_context.isASTLevelOptimizationAllowed())
                {
                    result = calculateActionNodeNameWithCastIfNeeded(constant_node, planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size]);
                }
                else
                {
                    // Need to check if constant folded from QueryNode/UnionNode until https://github.com/ClickHouse/ClickHouse/issues/60847 is fixed.
                    if (constant_node.hasSourceExpression()
                        && !containsQueryOrUnionInSourceExpression(constant_node.getSourceExpression()))
                    {
                        if (constant_node.receivedFromInitiatorServer())
                            result = calculateActionNodeNameWithCastIfNeeded(constant_node, planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size]);
                        else
                            result = calculateActionNodeName(constant_node.getSourceExpression());
                    }
                    else if (!constant_node.hasSourceExpression())
                    {
                        /** The constant did not come from the query text: a query tree pass built it the
                          * same way on this server as on the initiator (for example the index mask that
                          * `GroupingFunctionsResolvePass` adds as a trailing argument of
                          * `__groupingOrdinary`). There is no initiator naming to simulate, so name it
                          * exactly as the initiator does, or a header the initiator expects from this shard
                          * would not match. A constant that does come from the query text is unaffected:
                          * the initiator writes the ones that need a cast as `_CAST(...)`, which arrive here
                          * with a source expression, and the rest need no cast, so their name is the same
                          * either way.
                          */
                        result = calculateActionNodeNameWithCastIfNeeded(constant_node, planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size]);
                    }
                    else
                        result = calculateConstantActionNodeName(constant_node, planner_context.getQueryContext()->getSettingsRef()[Setting::optimize_const_name_size]);
                }
                break;
            }
            case QueryTreeNodeType::FUNCTION:
            {
                const auto & function_node = node->as<FunctionNode &>();
                if (const auto stream_column = tryGetStreamColumnOfFunctionNode(node))
                {
                    result = getStreamColumnName(*stream_column);
                    break;
                }
                if (function_node.getFunctionName() == "__actionName")
                {
                    /// Perform sanity check, because user may call this function with unexpected arguments
                    const auto & function_argument_nodes = function_node.getArguments().getNodes();
                    if (function_argument_nodes.size() == 2)
                    {
                        if (const auto * second_argument = function_argument_nodes.at(1)->as<ConstantNode>())
                            result = fieldToString(second_argument->getValue());
                    }

                    /// Empty node name is not allowed and leads to logical errors
                    if (result.empty())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function __actionName is internal nad should not be used directly");
                    break;
                }
                else if (function_node.getFunctionName() == "exists")
                {
                    const auto & arguments = function_node.getArguments().getNodes();
                    chassert(arguments.size() == 1);

                    const auto & exists_argument = arguments.front();
                    chassert(exists_argument != nullptr);

                    const auto & table_alias = exists_argument->getAlias();
                    if (!table_alias.empty())
                    {
                        result = fmt::format("exists({})", table_alias);
                    }
                    else
                    {
                        /// The alias may be empty when EXISTS was constant-folded into a ConstantNode
                        /// and its source expression is being traversed to reconstruct the action node name.
                        /// In this case, createUniqueAliasesIfNecessary did not visit the subquery argument
                        /// because it is not a child of ConstantNode. Use the tree hash as a stable identifier.
                        auto hash = exists_argument->getTreeHash();
                        result = fmt::format("exists({}_{})", hash.low64, hash.high64);
                    }
                    break;
                }
                else if (function_node.getFunctionName() == "__getScalar")
                {
                    const auto & arguments = function_node.getArguments().getNodes();
                    chassert(arguments.size() == 1);

                    const auto & argument = arguments.front();
                    chassert(argument != nullptr);

                    const auto * argument_node = argument->as<ConstantNode>();
                    if (!argument_node || !isString(argument_node->getResultType()))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function __getScalar is internal and should not be used directly");

                    result = fmt::format("__getScalar('{}'_String)", argument_node->getValue().safeGet<String>());
                    break;
                }

                /// Function tuple with enable_named_columns_in_function_tuple generates a named tuple
                /// with element names taken from the argument aliases. The element names must be part
                /// of the action node name in addition to the argument names appended below: the same
                /// arguments with different aliases produce different result types, and different
                /// arguments can have the same aliases (e.g. SELECT tuple(1 AS x), tuple(2 AS x)),
                /// so neither the element names alone nor the argument names alone identify the action,
                /// and actions with equal names are collapsed into one.
                String named_tuple_element_names;
                if (function_node.getFunctionName() == "tuple"
                    && planner_context.getQueryContext()->getSettingsRef()[Setting::enable_named_columns_in_function_tuple])
                {
                    if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(function_node.getResultType().get()))
                    {
                        if (type_tuple->hasExplicitNames())
                        {
                            const auto & names = type_tuple->getElementNames();
                            size_t size = names.size();
                            WriteBufferFromOwnString s;
                            for (size_t i = 0; i < size; ++i)
                            {
                                if (i != 0)
                                    s << ", ";
                                s << backQuoteIfNeed(names[i]);
                            }
                            named_tuple_element_names = s.str();
                        }
                    }
                }

                String in_function_second_argument_node_name;

                if (isNameOfInFunction(function_node.getFunctionName()))
                {
                    const auto & in_first_argument_node = function_node.getArguments().getNodes().at(0);
                    const auto & in_second_argument_node = function_node.getArguments().getNodes().at(1);
                    in_function_second_argument_node_name = planner_context.createSetKey(in_first_argument_node->getResultType(), in_second_argument_node);
                }

                WriteBufferFromOwnString buffer;
                buffer << function_node.getFunctionName();

                /// The names of the elements of a named tuple, written like function parameters:
                /// tuple(`x`, `y`)(1_UInt8, 2_UInt8). Function tuple has no real parameters.
                if (!named_tuple_element_names.empty())
                    buffer << '(' << named_tuple_element_names << ')';

                const auto & function_parameters_nodes = function_node.getParameters().getNodes();

                if (!function_parameters_nodes.empty())
                {
                    buffer << '(';

                    size_t function_parameters_nodes_size = function_parameters_nodes.size();
                    for (size_t i = 0; i < function_parameters_nodes_size; ++i)
                    {
                        const auto & function_parameter_node = function_parameters_nodes[i];
                        buffer << calculateActionNodeName(function_parameter_node);

                        if (i + 1 != function_parameters_nodes_size)
                            buffer << ", ";
                    }

                    buffer << ')';
                }

                const auto & function_arguments_nodes = function_node.getArguments().getNodes();
                String function_argument_name;

                buffer << '(';

                size_t function_arguments_nodes_size = function_arguments_nodes.size();
                for (size_t i = 0; i < function_arguments_nodes_size; ++i)
                {
                    if (i == 1 && !in_function_second_argument_node_name.empty())
                    {
                        function_argument_name = in_function_second_argument_node_name;
                    }
                    else
                    {
                        const auto & function_argument_node = function_arguments_nodes[i];
                        function_argument_name = calculateActionNodeName(function_argument_node);
                    }

                    buffer << function_argument_name;

                    if (i + 1 != function_arguments_nodes_size)
                        buffer << ", ";
                }

                buffer << ')';

                if (function_node.hasWindow())
                {
                    buffer << " OVER (";
                    buffer << calculateWindowNodeActionName(function_node.getWindowNode());
                    buffer << ')';
                }

                result = buffer.str();
                break;
            }
            case QueryTreeNodeType::LAMBDA:
            {
                /// Initially, the action name was `"__lambda_" + toString(node->getTreeHash());`.
                /// This is not a good idea because:
                ///   * hash is different on initiator and shard if the default database is changed in cluster
                ///   * hash is reliable only within one node; any change will break queries in between versions
                ///
                /// Now, we calculate execution name as (names + types) for lambda arguments + action name (expression)
                /// and this should be more reliable (as long as we trust the calculation of action name for functions)

                WriteBufferFromOwnString buffer;

                const auto & lambda_node = node->as<LambdaNode &>();
                const auto & lambda_argument_names = lambda_node.getArguments().getNames();
                const auto & lambda_argument_types = lambda_node.getArguments().getTypes();

                size_t lambda_arguments_nodes_size = lambda_argument_names.size();
                for (size_t i = 0; i < lambda_arguments_nodes_size; ++i)
                {
                    buffer << lambda_argument_names[i];
                    buffer << ' ';
                    buffer << lambda_argument_types[i]->getName();

                    if (i + 1 != lambda_arguments_nodes_size)
                        buffer << ", ";
                }

                enterLambda(lambda_node);
                SCOPE_EXIT({ exitLambda(); });
                buffer << " -> " << calculateActionNodeName(lambda_node.getExpression());

                result = buffer.str();
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                auto & query_node = node->as<QueryNode &>();
                if (query_node.isCorrelated())
                    result = query_node.getAlias();
                else
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Only correlated QueryNode can be used as action query tree node, but got {}",
                        node->formatASTForErrorMessage());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid action query tree node {}", node->formatASTForErrorMessage());
            }
        }

        /// A constant is passed into the body of a lambda as an input, like a captured column, so it is named
        /// differently from a lambda argument with the same name, e.g. the argument `1_UInt8` of a lambda with the literal `1`.
        /// So is a function that does not depend on the arguments of the lambda, which is calculated outside of the body,
        /// e.g. the argument `plus(__table1.number, 1_UInt8)` of a lambda with `number + 1`, and any other function
        /// or lambda: otherwise its node in the body would be the argument.
        if (node_type == QueryTreeNodeType::CONSTANT || node_type == QueryTreeNodeType::FUNCTION || node_type == QueryTreeNodeType::LAMBDA)
        {
            String result_in_lambdas = node_type == QueryTreeNodeType::CONSTANT
                ? calculateInputNameInLambdas(result) : calculateFunctionNameInLambdas(result);
            if (result_in_lambdas != result)
            {
                ++shadowed_columns_named;
                result = std::move(result_in_lambdas);
            }
        }

        return result;
    }

public:
    static String calculateConstantActionNodeName(const Field & constant_literal, const DataTypePtr & constant_type)
    {
        auto constant_name = applyVisitor(FieldVisitorToString(), constant_literal);
        return constant_name + "_" + constant_type->getName();
    }

    static String calculateConstantActionNodeName(const Field & constant_literal)
    {
        return calculateConstantActionNodeName(constant_literal, applyVisitor(FieldToDataType(), constant_literal));
    }

    static String calculateConstantActionNodeName(const ConstantNode & constant_node, Int64 optimize_const_name_size)
    {
        const auto & name = constant_node.getValueName({.optimize_const_name_size = optimize_const_name_size});
        return name + "_" + constant_node.getResultType()->getName();
    }

    String calculateWindowNodeActionName(const QueryTreeNodePtr & window_node_)
    {
        const auto & window_node = window_node_->as<const WindowNode &>();
        WriteBufferFromOwnString buffer;

        if (window_node.hasPartitionBy())
        {
            buffer << "PARTITION BY ";

            const auto & partition_by_nodes = window_node.getPartitionBy().getNodes();
            size_t partition_by_nodes_size = partition_by_nodes.size();

            for (size_t i = 0; i < partition_by_nodes_size; ++i)
            {
                const auto & partition_by_node = partition_by_nodes[i];
                buffer << calculateActionNodeName(partition_by_node);
                if (i + 1 != partition_by_nodes_size)
                    buffer << ", ";
            }
        }

        if (window_node.hasOrderBy())
        {
            if (window_node.hasPartitionBy())
                buffer << ' ';

            buffer << "ORDER BY ";

            const auto & order_by_nodes = window_node.getOrderBy().getNodes();
            size_t order_by_nodes_size = order_by_nodes.size();

            for (size_t i = 0; i < order_by_nodes_size; ++i)
            {
                auto & sort_node = order_by_nodes[i]->as<SortNode &>();
                buffer << calculateActionNodeName(sort_node.getExpression());

                auto sort_direction = sort_node.getSortDirection();
                buffer << (sort_direction == SortDirection::ASCENDING ? " ASC" : " DESC");

                auto nulls_sort_direction = sort_node.getNullsSortDirection();

                if (nulls_sort_direction)
                    buffer << " NULLS " << (nulls_sort_direction == sort_direction ? "LAST" : "FIRST");

                if (auto collator = sort_node.getCollator())
                    buffer << " COLLATE " << collator->getLocale();

                if (sort_node.withFill())
                {
                    buffer << " WITH FILL";

                    if (sort_node.hasFillFrom())
                        buffer << " FROM " << calculateActionNodeName(sort_node.getFillFrom());

                    if (sort_node.hasFillTo())
                        buffer << " TO " << calculateActionNodeName(sort_node.getFillTo());

                    if (sort_node.hasFillStep())
                        buffer << " STEP " << calculateActionNodeName(sort_node.getFillStep());

                    if (sort_node.hasFillStaleness())
                        buffer << " STALENESS " << calculateActionNodeName(sort_node.getFillStaleness());
                }

                if (i + 1 != order_by_nodes_size)
                    buffer << ", ";
            }
        }

        const WindowFrame & window_frame = window_node.getWindowFrame();
        if (!window_frame.is_default)
        {
            if (window_node.hasPartitionBy() || window_node.hasOrderBy())
                buffer << ' ';

            window_frame.toString(buffer);
        }

        return buffer.str();
    }
private:
    /// The names of the nodes outside of lambdas.
    QueryTreeNodeToName & node_to_name;
    const PlannerContext & planner_context;
    bool use_column_identifier_as_action_node_name = true;
    /// The lambdas whose bodies are being named, outermost first.
    LambdaScopes lambda_scopes;
    /// The nodes that have a column shadowed by a lambda argument, in the body of some lambdas at least.
    std::unordered_set<QueryTreeNodePtr> nodes_with_shadowed_columns;
    /// How many columns shadowed by a lambda argument have been named.
    size_t shadowed_columns_named = 0;
};

class ActionsScopeNode
{
public:
    explicit ActionsScopeNode(ActionsDAG & actions_dag_, QueryTreeNodePtr scope_node_, bool is_owner_lazily_executed_ = true)
        : actions_dag(actions_dag_)
        , scope_node(std::move(scope_node_))
        , is_owner_lazily_executed(is_owner_lazily_executed_)
    {
        for (const auto & node : actions_dag.getNodes())
        {
            /// A header can have several columns of one name. A reference to the name reads the first of them,
            /// as the analyzer resolves it, so an input does not replace an earlier node of its name.
            if (node.type == ActionsDAG::ActionType::INPUT)
                node_name_to_node.emplace(node.result_name, &node);
            else
                node_name_to_node[node.result_name] = &node;
        }
    }

    ActionsScopeNode(const ActionsScopeNode &) = delete;
    ActionsScopeNode(ActionsScopeNode &&) = default;

    ActionsScopeNode & operator=(const ActionsScopeNode &) = delete;
    ActionsScopeNode & operator=(ActionsScopeNode &&) = delete;

    [[nodiscard]] const QueryTreeNodePtr & getScopeNode() const
    {
        return scope_node;
    }

    /// Whether the function that takes this lambda is lazily executed even if none of its arguments is.
    [[nodiscard]] bool isOwnerLazilyExecuted() const { return is_owner_lazily_executed; }

    [[nodiscard]] bool containsNode(const std::string & node_name) const
    {
        return node_name_to_node.contains(node_name);
    }

    [[maybe_unused]] bool containsInputNode(const std::string & node_name)
    {
        const auto * node = tryGetNode(node_name);
        if (node && node->type == ActionsDAG::ActionType::INPUT)
            return true;

        return false;
    }

    /// Returns true if the node exists and is a source node: an INPUT, or a constant COLUMN
    /// (for example, a constant input duplicated as a COLUMN node by the ActionsDAG constructor).
    [[maybe_unused]] bool containsInputOrConstantNode(const std::string & node_name)
    {
        const auto * node = tryGetNode(node_name);
        if (node && (node->type == ActionsDAG::ActionType::INPUT || node->type == ActionsDAG::ActionType::COLUMN))
            return true;

        return false;
    }

    [[maybe_unused]] const ActionsDAG::Node * tryGetNode(const std::string & node_name)
    {
        auto it = node_name_to_node.find(node_name);
        if (it == node_name_to_node.end())
            return {};

        return it->second;
    }

    const ActionsDAG::Node * getNodeOrThrow(const std::string & node_name)
    {
        auto it = node_name_to_node.find(node_name);
        if (it == node_name_to_node.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "No node with name {}. There are only nodes {}",
                node_name,
                actions_dag.dumpNames());

        return it->second;
    }

    const ActionsDAG::Node * addInputColumnIfNecessary(const std::string & node_name, const DataTypePtr & column_type)
    {
        auto it = node_name_to_node.find(node_name);
        if (it != node_name_to_node.end())
            return it->second;

        const auto * node = &actions_dag.addInput(node_name, column_type);
        node_name_to_node[node->result_name] = node;

        return node;
    }

    const ActionsDAG::Node * addPlaceholderColumnIfNecessary(const std::string & node_name, const DataTypePtr & column_type)
    {
        auto it = node_name_to_node.find(node_name);
        if (it != node_name_to_node.end())
            return it->second;

        const auto * node = &actions_dag.addPlaceholder(node_name, column_type);
        node_name_to_node[node->result_name] = node;

        return node;
    }

    const ActionsDAG::Node * addInputConstantColumnIfNecessary(const std::string & node_name, const ColumnWithTypeAndName & column)
    {
        auto it = node_name_to_node.find(node_name);
        if (it != node_name_to_node.end())
            return it->second;

        const auto * node = &actions_dag.addInput(column);
        node_name_to_node[node->result_name] = node;

        return node;
    }

    const ActionsDAG::Node * addConstantIfNecessary(
        const std::string & node_name, ColumnConstPtr column, DataTypePtr type, std::string name, bool is_deterministic, bool is_masked_secret = false)
    {
        auto it = node_name_to_node.find(node_name);
        if (it != node_name_to_node.end())
        {
            /// It is possible that ActionsDAG already has an input with the same name as constant.
            /// In this case, prefer constant to input.
            /// Constants affect function return type, which should be consistent with QueryTree.
            /// Query example:
            /// SELECT materialize(toLowCardinality('b')) || 'a' FROM remote('127.0.0.{1,2}', system, one) GROUP BY 'a'
            bool materialized_input = it->second->type == ActionsDAG::ActionType::INPUT && !it->second->column;
            if (!materialized_input)
                return it->second;
        }

        const auto * node = &actions_dag.addColumn(std::move(column), std::move(type), std::move(name), is_deterministic, is_masked_secret);
        node_name_to_node[node->result_name] = node;

        return node;
    }

    template <typename FunctionOrOverloadResolver>
    const ActionsDAG::Node * addFunctionIfNecessary(const std::string & node_name, ActionsDAG::NodeRawConstPtrs children, const FunctionOrOverloadResolver & function)
    {
        auto it = node_name_to_node.find(node_name);
        if (it != node_name_to_node.end())
            return it->second;

        const auto * node = &actions_dag.addFunction(function, std::move(children), node_name);
        node_name_to_node[node->result_name] = node;

        return node;
    }

private:
    std::unordered_map<std::string_view, const ActionsDAG::Node *> node_name_to_node;
    ActionsDAG & actions_dag;
    QueryTreeNodePtr scope_node;
    bool is_owner_lazily_executed;
};

DataTypesWithConstInfo getTypesWithConstInfo(const ColumnsWithTypeAndName & arguments)
{
    DataTypesWithConstInfo types;
    for (const auto & argument : arguments)
        types.push_back({argument.type, argument.column != nullptr});
    return types;
}

/// Only numbers are accepted: a string or an array copied for every array element can take too much memory.
bool canBeCalculatedPerArrayElement(const FunctionNode & function_node, const ColumnsWithTypeAndName & arguments)
{
    const auto function = function_node.getFunction();
    if (!function || !function->isDeterministic() || function->isStateful() || function->hasObservableSideEffects())
        return false;

    auto is_number = [](const DataTypePtr & type) { return removeLowCardinalityAndNullable(type)->isValueRepresentedByNumber(); };
    return is_number(function_node.getResultType())
        && std::ranges::all_of(arguments, [&](const auto & argument) { return argument.column || is_number(argument.type); });
}

bool isThrowingAndLazilyExecuted(const IFunctionBase & function, const ColumnsWithTypeAndName & arguments, ShortCircuitFunctionEvaluation mode)
{
    const auto types = getTypesWithConstInfo(arguments);
    return function.canThrow(types)
        && (mode == ShortCircuitFunctionEvaluation::FORCE_ENABLE || function.isSuitableForShortCircuitArgumentsExecution(types));
}

class PlannerActionsVisitorImpl
{
public:
    PlannerActionsVisitorImpl(
        ActionsDAG & actions_dag,
        const PlannerContextPtr & planner_context_,
        const ColumnNodePtrWithLocalHashSet & correlated_columns_set_,
        bool use_column_identifier_as_action_node_name_,
        bool expand_unregistered_alias_columns_ = false);

    std::pair<ActionsDAG::NodeRawConstPtrs, CorrelatedSubtrees> visit(QueryTreeNodePtr expression_node);

private:

    class Levels
    {
    public:
        explicit Levels(size_t level) { set(level); }

        void set(size_t level)
        {
            check(level);
            if (level)
                mask |= (uint64_t(1) << (level - 1));
        }

        void reset(size_t level)
        {
            check(level);
            if (level)
                mask &= ~(uint64_t(1) << (level - 1));
        }

        void add(Levels levels) { mask |= levels.mask; }

        [[nodiscard]] size_t max() const { return 64 - getLeadingZeroBits(mask); }

    private:
        uint64_t mask = 0;

        void check(size_t level)
        {
            if (level > 64)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Maximum lambda depth exceeded. Maximum 64.");
        }
    };

    using NodeNameAndNodeMinLevel = std::pair<std::string, Levels>;

    NodeNameAndNodeMinLevel visitImpl(QueryTreeNodePtr node);

    NodeNameAndNodeMinLevel visitColumn(const QueryTreeNodePtr & node);

    NodeNameAndNodeMinLevel visitCorrelatedColumn(const ColumnNodePtr & node);

    /// Remembers that a node which lambda scopes have under `node_name` is `outer_node_name` in the outermost scope.
    void addOuterNodeName(const String & node_name, const String & outer_node_name);

    /// The node of the scope by the name it has in lambda scopes.
    const ActionsDAG::Node * getNodeByNameInLambdas(size_t level, const String & node_name);

    /// `override_column_name` is the name of the constant in the outermost scope, and `override_column_name_in_lambdas`
    /// is its name in lambda scopes. They are set for a column with a constant expression, and they differ
    /// if a lambda argument shadows the column.
    NodeNameAndNodeMinLevel visitConstant(const QueryTreeNodePtr & node,
        const std::string & override_column_name = {},
        const std::string & override_column_name_in_lambdas = {});

    /// The innermost scope on the actions stack whose lambda arguments the expression refers to, 0 if there is none.
    [[nodiscard]] size_t getLambdaArgumentsLevel(const QueryTreeNodePtr & node) const;

    NodeNameAndNodeMinLevel visitLambda(const QueryTreeNodePtr & node, bool is_owner_lazily_executed);

    NodeNameAndNodeMinLevel makeSetForInFunction(const QueryTreeNodePtr & node);

    NodeNameAndNodeMinLevel visitIndexHintFunction(const QueryTreeNodePtr & node);

    /// An ALIAS column (a column with an expression) of a table or a table function that has no column identifier in the planner context.
    [[nodiscard]] bool isUnregisteredTableAliasColumn(const ColumnNodePtr & column_node) const
    {
        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            return false;
        auto column_source_type = column_source->getNodeType();
        if (column_source_type != QueryTreeNodeType::TABLE && column_source_type != QueryTreeNodeType::TABLE_FUNCTION)
            return false;
        return column_node->hasExpression() && !planner_context->getColumnNodeIdentifierOrNull(column_node);
    }

    NodeNameAndNodeMinLevel visitExistsFunction(const QueryTreeNodePtr & node);

    NodeNameAndNodeMinLevel visitStreamColumnAccessorFunction(const QueryTreeNodePtr & node, StreamColumn stream_column);

    NodeNameAndNodeMinLevel visitFunction(const QueryTreeNodePtr & node);

    NodeNameAndNodeMinLevel visitQuery(const QueryTreeNodePtr & node);

    std::vector<ActionsScopeNode> actions_stack;
    /// The scope of the short-circuit function whose lazily executed argument is being visited, 0 outside of such arguments.
    size_t guard_level = 0;
    std::unordered_map<QueryTreeNodePtr, std::string> node_to_node_name;
    /// A node that uses a column shadowed by a lambda argument, and such a column itself, are named differently
    /// in lambda scopes and in the outermost scope, which has no lambda arguments (see `ActionNodeNameHelper`).
    /// The outermost scope keeps the names the standalone `calculateActionNodeName` gives, because its nodes
    /// are what the actions export. This is the name in the outermost scope by the name in lambda scopes.
    std::unordered_map<std::string, std::string> outer_node_names;
    CorrelatedSubtrees correlated_subtrees;
    const PlannerContextPtr planner_context;
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set;
    ActionNodeNameHelper action_node_name_helper;
    bool use_column_identifier_as_action_node_name;
    /// Calculate an ALIAS column of a table that has no column identifier from its expression instead of making it
    /// an input named by the column name, which can be the identifier of another column (see `visitIndexHintFunction`).
    bool expand_unregistered_alias_columns;
};

PlannerActionsVisitorImpl::PlannerActionsVisitorImpl(
    ActionsDAG & actions_dag,
    const PlannerContextPtr & planner_context_,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set_,
    bool use_column_identifier_as_action_node_name_,
    bool expand_unregistered_alias_columns_
)
    : planner_context(planner_context_)
    , correlated_columns_set(correlated_columns_set_)
    , action_node_name_helper(node_to_node_name, *planner_context, use_column_identifier_as_action_node_name_)
    , use_column_identifier_as_action_node_name(use_column_identifier_as_action_node_name_)
    , expand_unregistered_alias_columns(expand_unregistered_alias_columns_)
{
    actions_stack.emplace_back(actions_dag, nullptr);
}

std::pair<ActionsDAG::NodeRawConstPtrs, CorrelatedSubtrees> PlannerActionsVisitorImpl::visit(QueryTreeNodePtr expression_node)
{
    ActionsDAG::NodeRawConstPtrs result;

    if (auto * expression_list_node = expression_node->as<ListNode>())
    {
        for (auto & node : expression_list_node->getNodes())
        {
            auto [node_name, _] = visitImpl(node);
            result.push_back(actions_stack.front().getNodeOrThrow(node_name));
        }
    }
    else
    {
        auto [node_name, _] = visitImpl(expression_node);
        result.push_back(actions_stack.front().getNodeOrThrow(node_name));
    }

    return std::make_pair(result, correlated_subtrees);
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitImpl(QueryTreeNodePtr node)
{
    auto node_type = node->getNodeType();

    switch (node_type)
    {
    case QueryTreeNodeType::COLUMN:
        return visitColumn(node);
    case QueryTreeNodeType::CONSTANT:
        return visitConstant(node);
    case QueryTreeNodeType::FUNCTION:
        return visitFunction(node);
    case QueryTreeNodeType::QUERY:
        return visitQuery(node);
    default:
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Expected column, constant, function. Actual {} with type: {}",
            node->formatASTForErrorMessage(), node_type);
    }
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitColumn(const QueryTreeNodePtr & node)
{
    const auto & column_node = node->as<ColumnNode &>();

    const auto & column_node_ptr = static_pointer_cast<ColumnNode>(node);
    if (!correlated_columns_set.empty() && correlated_columns_set.contains(column_node_ptr))
        return visitCorrelatedColumn(column_node_ptr);

    auto column_node_name = action_node_name_helper.calculateColumnNodeName(node);
    if (column_node.hasExpression())
    {
        auto expression = column_node.getExpression();
        /// In case of constant expression, prefer constant value from QueryTree vs. re-calculating the expression.
        /// It is possible that during the execution of distributed queries
        /// source columns from constant expression are removed, so that the attempt to recalculate it fails.
        /// The constant is named after the column, so, as any other column, it is named differently
        /// in lambda scopes if a lambda argument shadows it.
        if (expression->getNodeType() == QueryTreeNodeType::CONSTANT)
            return visitConstant(expression, column_node_name,
                action_node_name_helper.calculateColumnNodeNameInLambdas(node, column_node_name));
        else if (!use_column_identifier_as_action_node_name)
            return visitImpl(expression);
        else if (expand_unregistered_alias_columns && isUnregisteredTableAliasColumn(column_node_ptr))
            return visitImpl(expression);
    }

    auto column_source = column_node.getColumnSourceOrNull();
    Int64 actions_stack_size = static_cast<Int64>(actions_stack.size() - 1);

    /// A lambda argument is registered at every scope from the innermost one down to its own lambda.
    /// A lambda argument cannot be shadowed: the analyzer resolves the name to the innermost lambda declaring it.
    if (column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
    {
        for (Int64 i = actions_stack_size; i >= 0; --i)
        {
            actions_stack[i].addInputColumnIfNecessary(column_node_name, column_node.getColumnType());

            /// Lambda argument columns are sourced from the lambda's arguments node,
            /// while the scope node on the actions stack is the owning lambda itself.
            const auto & scope_node = actions_stack[i].getScopeNode();
            if (scope_node && scope_node->getNodeType() == QueryTreeNodeType::LAMBDA
                && &scope_node->as<LambdaNode &>().getArguments() == column_source.get())
                return {column_node_name, Levels(i)};
        }

        return {column_node_name, Levels(0)};
    }

    String column_node_name_in_lambdas = action_node_name_helper.calculateColumnNodeNameInLambdas(node, column_node_name);
    if (column_node_name_in_lambdas == column_node_name)
    {
        for (Int64 i = actions_stack_size; i >= 0; --i)
            actions_stack[i].addInputColumnIfNecessary(column_node_name, column_node.getColumnType());

        return {column_node_name, Levels(0)};
    }

    /// The name of this column collides with an argument of a lambda on the stack (possible when
    /// use_column_identifier_as_action_node_name = false, e.g. in PREWHERE, and for the
    /// synthetic column of an `INTERPOLATE` expression).
    ///
    /// Inside a lambda body, an INPUT named after one of the lambda's arguments is that argument:
    /// that is how the capture loop of `visitLambda` tells arguments apart from captured columns.
    /// The same holds for every lambda nested in it, which captures the argument under its name.
    /// Lambda arguments are created on demand, by the first reference to the name, so registering the
    /// column under its own name in any of these scopes would either reuse the argument node or create
    /// the argument with the column's type, and the body would be built for the wrong source and type.
    ///
    /// Therefore pass the column through every lambda scope under the name it has in lambdas, which the
    /// capture loop of `visitLambda` resolves scope by scope down to the real INPUT in the outermost scope,
    /// which is not a lambda.
    actions_stack[0].addInputColumnIfNecessary(column_node_name, column_node.getColumnType());
    for (Int64 i = actions_stack_size; i > 0; --i)
        actions_stack[i].addInputColumnIfNecessary(column_node_name_in_lambdas, column_node.getColumnType());

    addOuterNodeName(column_node_name_in_lambdas, column_node_name);
    return {column_node_name_in_lambdas, Levels(0)};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitCorrelatedColumn(const ColumnNodePtr & node)
{
    auto column_node_name = action_node_name_helper.calculateColumnNodeName(node);

    /// Add PLACEHOLDER only to the outermost scope (will be decorrelated later).
    /// Inner scopes (e.g. lambda scopes) get INPUT so the lambda capture mechanism
    /// can properly capture the correlated column value from the outer scope.
    actions_stack[0].addPlaceholderColumnIfNecessary(column_node_name, node->getColumnType());

    /// Inside a lambda body, an INPUT named after one of the lambda's arguments is that argument
    /// (see `visitColumn`), so the correlated column must not be registered under a name that a lambda
    /// scope on the stack declares as an argument. It is passed through every inner scope under the name
    /// it has in lambdas, which the capture loop of `visitLambda` resolves down to the placeholder
    /// in the outermost scope.
    String column_node_name_in_lambdas = action_node_name_helper.calculateColumnNodeNameInLambdas(node, column_node_name);

    for (size_t i = 1; i < actions_stack.size(); ++i)
        actions_stack[i].addInputColumnIfNecessary(column_node_name_in_lambdas, node->getColumnType());

    addOuterNodeName(column_node_name_in_lambdas, column_node_name);
    return {column_node_name_in_lambdas, Levels(0)};
}

void PlannerActionsVisitorImpl::addOuterNodeName(const String & node_name, const String & outer_node_name)
{
    if (node_name != outer_node_name)
        outer_node_names.emplace(node_name, outer_node_name);
}

const ActionsDAG::Node * PlannerActionsVisitorImpl::getNodeByNameInLambdas(size_t level, const String & node_name)
{
    if (level == 0)
    {
        auto it = outer_node_names.find(node_name);
        if (it != outer_node_names.end())
            return actions_stack[0].getNodeOrThrow(it->second);
    }

    return actions_stack[level].getNodeOrThrow(node_name);
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitConstant(
    const QueryTreeNodePtr & node, const std::string & override_column_name, const std::string & override_column_name_in_lambdas)
{
    const auto & constant_node = node->as<ConstantNode &>();
    const auto & constant_type = constant_node.getResultType();

    String constant_node_name = override_column_name;
    String constant_node_name_in_lambdas = override_column_name_in_lambdas.empty() ? override_column_name : override_column_name_in_lambdas;
    if (constant_node_name.empty())
    {
        /// A constant is named differently in lambda scopes if a lambda argument shadows its name (see `ActionNodeNameHelper`).
        constant_node_name_in_lambdas = action_node_name_helper.calculateActionNodeName(node);
        constant_node_name = constant_node_name_in_lambdas;
        if (actions_stack.size() > 1 && action_node_name_helper.hasShadowedColumns(node))
            constant_node_name = action_node_name_helper.calculateActionNodeNameOutsideLambdas(node);
    }

    actions_stack[0].addConstantIfNecessary(
        constant_node_name, constant_node.getColumn(), constant_type, constant_node_name, constant_node.isDeterministic(),
        /* is_masked_secret= */ constant_node.isMasked());

    size_t actions_stack_size = actions_stack.size();
    if (actions_stack_size > 1)
    {
        /// Inside a lambda body, an INPUT named after one of the lambda's arguments is that argument (see `visitColumn`),
        /// so the constant is passed through the lambda scopes under the name it has in lambdas.
        ColumnWithTypeAndName column{constant_node.getColumn(), constant_type, constant_node_name_in_lambdas};
        for (size_t i = 1; i < actions_stack_size; ++i)
            actions_stack[i].addInputConstantColumnIfNecessary(constant_node_name_in_lambdas, column);
    }

    addOuterNodeName(constant_node_name_in_lambdas, constant_node_name);
    return {constant_node_name_in_lambdas, Levels(0)};
}

size_t PlannerActionsVisitorImpl::getLambdaArgumentsLevel(const QueryTreeNodePtr & node) const
{
    size_t level = 0;
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes_to_visit{node.get()};
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_nodes;
    while (!nodes_to_visit.empty())
    {
        const auto * current_node = nodes_to_visit.back();
        nodes_to_visit.pop_back();

        /// Subtrees are shared in the query tree, e.g. the expressions of aliases.
        if (!visited_nodes.insert(current_node).second)
            continue;

        if (const auto * column_node = current_node->as<ColumnNode>())
        {
            auto column_source = column_node->getColumnSourceOrNull();
            if (column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
            {
                /// The arguments of a lambda inside of the expression are not on the stack.
                for (size_t i = 1; i < actions_stack.size(); ++i)
                {
                    const auto & scope_node = actions_stack[i].getScopeNode();
                    if (scope_node && scope_node->getNodeType() == QueryTreeNodeType::LAMBDA
                        && &scope_node->as<LambdaNode &>().getArguments() == column_source.get())
                        level = std::max(level, i);
                }
            }
        }

        for (const auto & child : current_node->getChildren())
        {
            if (child)
                nodes_to_visit.push_back(child.get());
        }
    }

    return level;
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitLambda(const QueryTreeNodePtr & node, bool is_owner_lazily_executed)
{
    auto & lambda_node = node->as<LambdaNode &>();
    auto result_type = lambda_node.getResultType();
    if (!result_type)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Lambda {} is not resolved during query analysis",
            lambda_node.formatASTForErrorMessage());

    const auto & lambda_argument_names = lambda_node.getArguments().getNames();
    const auto & lambda_argument_types = lambda_node.getArguments().getTypes();
    size_t lambda_arguments_nodes_size = lambda_argument_names.size();

    NamesAndTypesList lambda_arguments_names_and_types;

    for (size_t i = 0; i < lambda_arguments_nodes_size; ++i)
        lambda_arguments_names_and_types.emplace_back(lambda_argument_names[i], lambda_argument_types[i]);

    ActionsDAG lambda_actions_dag;
    actions_stack.emplace_back(lambda_actions_dag, node, is_owner_lazily_executed);
    action_node_name_helper.enterLambda(lambda_node);

    auto [lambda_expression_node_name, levels] = visitImpl(lambda_node.getExpression());
    lambda_actions_dag.getOutputs().push_back(actions_stack.back().getNodeOrThrow(lambda_expression_node_name));
    lambda_actions_dag.removeUnusedActions(Names(1, lambda_expression_node_name));

    Names captured_column_names;
    ActionsDAG::NodeRawConstPtrs lambda_children;
    Names required_column_names = lambda_actions_dag.getRequiredColumnsNames();

    actions_stack.pop_back();
    action_node_name_helper.exitLambda();
    levels.reset(actions_stack.size());
    size_t level = levels.max();

    for (const auto & required_column_name : required_column_names)
    {
        auto it = std::find(lambda_argument_names.begin(), lambda_argument_names.end(), required_column_name);

        if (it == lambda_argument_names.end())
        {
            lambda_children.push_back(getNodeByNameInLambdas(level, required_column_name));
            captured_column_names.push_back(required_column_name);
        }
    }

    /// A lambda's `ExpressionActions` is built here, while planning, so its DAG is the very one that
    /// gets serialized when this plan is shipped to another node. A JIT-compiled node cannot be
    /// serialized: its `getName` is a dump of the compiled expression, not a name `FunctionFactory`
    /// knows, and the receiving node fails with `UNKNOWN_FUNCTION and(UInt8, less(UInt64, 1000 :
    /// UInt16))`. Leave the body uncompiled in a plan that may be shipped - the receiving node compiles
    /// it itself when it rebuilds the lambda from the serialized plan.
    auto compile_lambda_expression = planner_context->mayBeSerializedForRemoteExecution() ? CompileExpressions::no : CompileExpressions::yes;
    auto expression_actions_settings = ExpressionActionsSettings(planner_context->getQueryContext(), compile_lambda_expression);
    /// With a column shadowed by a lambda argument, only the name that tells the column from the argument identifies the lambda.
    auto lambda_node_name = action_node_name_helper.calculateActionNodeName(node);
    auto outer_lambda_node_name = lambda_node_name;
    if (!action_node_name_helper.hasShadowedColumns(node))
    {
        lambda_node_name = calculateActionNodeName(node, *planner_context);
        outer_lambda_node_name = lambda_node_name;
    }
    else if (actions_stack.size() > 1)
    {
        outer_lambda_node_name = action_node_name_helper.calculateActionNodeNameOutsideLambdas(node);
    }
    auto function_capture = std::make_shared<FunctionCaptureOverloadResolver>(
        std::move(lambda_actions_dag), expression_actions_settings, captured_column_names, lambda_arguments_names_and_types, lambda_node.getExpression()->getResultType(), lambda_expression_node_name, true);

    // TODO: Pass IFunctionBase here not FunctionCaptureOverloadResolver.
    const auto * actions_node = actions_stack[level].addFunctionIfNecessary(
        level == 0 ? outer_lambda_node_name : lambda_node_name, std::move(lambda_children), function_capture);

    if (level == 0)
        addOuterNodeName(lambda_node_name, outer_lambda_node_name);

    if (!result_type->equals(*actions_node->result_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Lambda resolved type {} is not equal to type from actions DAG {}",
            result_type, actions_node->result_type);

    size_t actions_stack_size = actions_stack.size();
    for (size_t i = level + 1; i < actions_stack_size; ++i)
    {
        auto & actions_stack_node = actions_stack[i];
        actions_stack_node.addInputColumnIfNecessary(lambda_node_name, result_type);
    }

    return {lambda_node_name, levels};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::makeSetForInFunction(const QueryTreeNodePtr & node)
{
    const auto & function_node = node->as<FunctionNode &>();
    auto in_first_argument = function_node.getArguments().getNodes().at(0);
    auto in_second_argument = function_node.getArguments().getNodes().at(1);

    DataTypes set_element_types;

    auto in_second_argument_node_type = in_second_argument->getNodeType();

    bool subquery_or_table =
        in_second_argument_node_type == QueryTreeNodeType::QUERY ||
        in_second_argument_node_type == QueryTreeNodeType::UNION ||
        in_second_argument_node_type == QueryTreeNodeType::TABLE;

    bool in_second_is_deterministic = false;
    if (const auto * const_node = in_second_argument->as<const ConstantNode>())
        in_second_is_deterministic = const_node->isDeterministic();

    FutureSetPtr set;
    auto set_key = in_second_argument->getTreeHash({ .ignore_cte = true });

    if (!subquery_or_table)
    {
        set_element_types = {in_first_argument->getResultType()};
        const auto * left_tuple_type = typeid_cast<const DataTypeTuple *>(set_element_types.front().get());

        /// Do not unpack if empty tuple or single element tuple
        if (left_tuple_type && left_tuple_type->getElements().size() > 1)
            set_element_types = left_tuple_type->getElements();

        set_element_types
            = Set::getElementTypes(std::move(set_element_types), planner_context->getQueryContext()->getSettingsRef()[Setting::transform_null_in]);
        set = planner_context->getPreparedSets().findTuple(set_key, set_element_types);
    }
    else
    {
        set = planner_context->getPreparedSets().findSubquery(set_key);
        if (!set)
            set = planner_context->getPreparedSets().findStorage(set_key);
    }

    if (!set)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "No set is registered for key {}",
            PreparedSets::toString(set_key, set_element_types));

    auto name = planner_context->createSetKey(in_first_argument->getResultType(), in_second_argument);
    auto type = make_intrusive<DataTypeSet>();
    ColumnConstPtr column = ColumnConst::create(ColumnSet::create(1, std::move(set)), 0);

    actions_stack[0].addConstantIfNecessary(name, column, type, name, in_second_is_deterministic);

    size_t actions_stack_size = actions_stack.size();
    if (actions_stack_size > 1)
    {
        ColumnWithTypeAndName column_with_name_and_type{column, type, name};
        for (size_t i = 1; i < actions_stack_size; ++i)
            actions_stack[i].addInputConstantColumnIfNecessary(name, column_with_name_and_type);
    }

    return {name, Levels(0)};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitIndexHintFunction(const QueryTreeNodePtr & node)
{
    const auto & function_node = node->as<FunctionNode &>();
    auto function_node_name = action_node_name_helper.calculateActionNodeName(node);

    const auto * query_tree_index_hint = FunctionIndexHint::tryGet(function_node.getFunction());
    bool implied = query_tree_index_hint && query_tree_index_hint->isImplied();

    size_t index_hint_function_level = actions_stack.size() - 1;
    if (const auto * existing_node = actions_stack[index_hint_function_level].tryGetNode(function_node_name))
    {
        /// Equal hints share one node, so a user-written one makes it not implied.
        auto * existing_index_hint = FunctionIndexHint::tryGet(existing_node->function_base);
        if (existing_index_hint && !implied)
            existing_index_hint->setImplied(false);

        return {function_node_name, Levels(index_hint_function_level)};
    }

    ActionsDAG index_hint_actions_dag;
    auto & index_hint_actions_dag_outputs = index_hint_actions_dag.getOutputs();
    std::unordered_set<std::string_view> index_hint_actions_dag_output_node_names;
    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    /// Name the columns of the hint as those around it: in `PREWHERE` they are the columns of the table, not identifiers. A
    /// hint reads them from the same columns, and its inputs are compared with those of the same hint in another analysis,
    /// whose identifiers can be numbered otherwise.
    /// An ALIAS column has no identifier if only `indexHint` uses it, or if the other uses were replaced with its expression. An
    /// input with its name would be taken for the column whose identifier is equal to that name, so calculate the expression.
    PlannerActionsVisitor actions_visitor(
        planner_context, empty_correlated_columns_set, use_column_identifier_as_action_node_name, /*expand_unregistered_alias_columns=*/ true);

    for (const auto & argument : function_node.getArguments())
    {
        auto [index_hint_argument_expression_dag_nodes, subqueries] = actions_visitor.visit(index_hint_actions_dag, argument);
        subqueries.assertEmpty("in 'indexHint' function arguments");

        for (auto & expression_dag_node : index_hint_argument_expression_dag_nodes)
        {
            if (index_hint_actions_dag_output_node_names.contains(expression_dag_node->result_name))
                continue;

            index_hint_actions_dag_output_node_names.insert(expression_dag_node->result_name);
            index_hint_actions_dag_outputs.push_back(expression_dag_node);
        }
    }

    auto index_hint_function = std::make_shared<FunctionIndexHint>();
    index_hint_function->setActions(std::move(index_hint_actions_dag));
    index_hint_function->setImplied(implied);
    index_hint_function->setRebound(!use_column_identifier_as_action_node_name);
    auto index_hint_function_overload_resolver = std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(index_hint_function));

    actions_stack[index_hint_function_level].addFunctionIfNecessary(function_node_name, {}, index_hint_function_overload_resolver);

    return {function_node_name, Levels(index_hint_function_level)};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitExistsFunction(const QueryTreeNodePtr & node)
{
    const auto & function_node = node->as<FunctionNode &>();
    auto function_node_name = action_node_name_helper.calculateActionNodeName(node);

    /// The outermost scope has the node under the name it has outside of lambdas, see `outer_node_names`.
    auto outer_function_node_name = actions_stack.size() > 1
        ? action_node_name_helper.calculateActionNodeNameOutsideLambdas(node)
        : function_node_name;

    size_t exists_function_level = actions_stack.size() - 1;
    actions_stack.front().addInputColumnIfNecessary(outer_function_node_name, function_node.getResultType());
    for (size_t i = 1; i < actions_stack.size(); ++i)
        actions_stack[i].addInputColumnIfNecessary(function_node_name, function_node.getResultType());
    addOuterNodeName(function_node_name, outer_function_node_name);

    auto subquery_argument = function_node.getArguments().getNodes().front();
    auto * query_node = subquery_argument->as<QueryNode>();
    auto * union_node = subquery_argument->as<UnionNode>();
    chassert(query_node != nullptr || union_node != nullptr);
    const QueryTreeNodes & correlated_columns = query_node ? query_node->getCorrelatedColumns().getNodes() : union_node->getCorrelatedColumns().getNodes();

    ColumnIdentifiers correlated_column_identifiers;
    correlated_column_identifiers.reserve(correlated_columns.size());
    for (const auto & column : correlated_columns)
    {
        /// An ALIAS column can be already replaced by its expression here, e.g. in PREWHERE.
        correlated_column_identifiers.push_back(action_node_name_helper.calculateActionNodeNameOutsideLambdas(column));
    }

    correlated_subtrees.subqueries.emplace_back(
        function_node.getArguments().getNodes().front(),
        CorrelatedSubqueryKind::EXISTS,
        outer_function_node_name,
        std::move(correlated_column_identifiers));
    return { function_node_name, Levels(exists_function_level) };
}

/// A secret function argument can be a constant that the planner folds in from a column or subquery
/// after the query-tree masking ran, so it is not flagged as a secret in the tree (e.g. the key of
/// `encrypt(..., k)` where `k` is `'secret' AS k` in a subquery). Flag such constant argument nodes so
/// plan dumps render them as `[HIDDEN]`. The finder runs only when secrets are hidden (the caller
/// gates on the setting).
void markFoldedSecretConstants(const FunctionNode & function_node, const ActionsDAG::NodeRawConstPtrs & children)
{
    const auto secret_arguments = findSecretArguments(function_node);
    if (!secret_arguments.hasSecrets())
        return;

    auto mark = [&](size_t index)
    {
        /// Any node carrying a constant column is a folded secret value, whether it is a plain COLUMN
        /// node or a FUNCTION node folded to a constant (e.g. `concat(k1, k2)`); flag either.
        if (index < children.size() && children[index]->column && !children[index]->is_masked_secret)
            const_cast<ActionsDAG::Node *>(children[index])->is_masked_secret = true;
    };

    for (size_t i = secret_arguments.start; i < secret_arguments.start + secret_arguments.count; ++i)
        mark(i);
    for (const auto & [index, _] : secret_arguments.masked_arguments)
        mark(index);
    for (const auto & [index, _] : secret_arguments.replaced_arguments)
        mark(index);
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitStreamColumnAccessorFunction(const QueryTreeNodePtr & node, StreamColumn stream_column)
{
    const auto & function_node = node->as<FunctionNode &>();
    const auto function_node_name = action_node_name_helper.calculateActionNodeName(node);

    /// The outermost scope has the node under the name it has outside of lambdas, see `outer_node_names`.
    const auto outer_function_node_name = actions_stack.size() > 1
        ? action_node_name_helper.calculateActionNodeNameOutsideLambdas(node)
        : function_node_name;

    if (!actions_stack.front().containsInputOrConstantNode(outer_function_node_name))
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "Function {} can't be evaluated at this point of the query.",
            getStreamColumnAccessorName(stream_column));

    actions_stack.front().addInputColumnIfNecessary(outer_function_node_name, function_node.getResultType());
    for (size_t i = 1; i < actions_stack.size(); ++i)
        actions_stack[i].addInputColumnIfNecessary(function_node_name, function_node.getResultType());

    addOuterNodeName(function_node_name, outer_function_node_name);
    return {function_node_name, Levels(0)};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitFunction(const QueryTreeNodePtr & node)
{
    const auto & function_node = node->as<FunctionNode &>();

    if (function_node.getFunctionName() == "indexHint")
        return visitIndexHintFunction(node);
    if (function_node.getFunctionName() == "exists")
        return visitExistsFunction(node);
    if (const auto stream_column = tryGetStreamColumnOfFunctionNode(node))
        return visitStreamColumnAccessorFunction(node, *stream_column);

    auto function_node_name = action_node_name_helper.calculateActionNodeName(node);

    /// The outermost scope has the node under the name it has outside of lambdas, see `outer_node_names`.
    auto outer_function_node_name = actions_stack.size() > 1
        ? action_node_name_helper.calculateActionNodeNameOutsideLambdas(node)
        : function_node_name;

    /// Fast path for the no-lambda case: when there is a single actions scope, an expression that
    /// has already been built can be reused as-is instead of re-traversing it. With the analyzer,
    /// WITH-aliases are shared by pointer in the query tree (a DAG), so without this we would
    /// re-visit shared subtrees once per reference, which is exponential for deeply nested aliases.
    /// Keying on the action node name also reuses identical repeated subexpressions that are not
    /// aliased. Lambda scopes (actions_stack.size() > 1) are intentionally excluded, because the
    /// captured Levels must be recomputed per scope.
    if (actions_stack.size() == 1 && actions_stack.front().containsNode(function_node_name))
        return {function_node_name, Levels(0)};

    const bool is_in_function = isNameOfInFunction(function_node.getFunctionName());

    /// The `IgnoreSet` variants resolve types without a set: no set is registered for them, and they
    /// take the left operand alone, which `FunctionIn`'s variadic arity accepts.
    const bool ignore_set = is_in_function && function_node.getFunctionName().ends_with("IgnoreSet");

    std::optional<NodeNameAndNodeMinLevel> in_function_second_argument_node_name_with_level;

    if (is_in_function && !ignore_set)
        in_function_second_argument_node_name_with_level = makeSetForInFunction(node);

    /* Aggregate functions, window functions, and GROUP BY expressions were already analyzed in the previous steps.
     * If we have already visited some expression, we don't need to revisit it or its arguments again.
     * For example, the expression from the aggregation step is also present in the projection:
     *    SELECT foo(a, b, c) as x FROM table GROUP BY foo(a, b, c)
     * In this case we should not analyze `a`, `b`, `c` again.
     * Moreover, it can lead to an error if we have arrayJoin in the arguments because it will be calculated twice.
     *
     * The expression can also be present as a constant COLUMN node: when a GROUP BY key expression
     * is constant-foldable, the aggregation step exposes it as a constant column, and the ActionsDAG
     * constructor duplicates constant inputs as COLUMN nodes. Visiting the arguments in this case can
     * lead to an error: for example, after aggregation with group_by_use_nulls, GROUP BY key constants
     * are wrapped into Nullable but keep their names, and a lambda capture built over such a constant
     * fails with a type mismatch.
     *
     * In the body of a lambda, the name the function has outside of lambdas does not identify it:
     * a lambda argument may be spelled as the identifier of a table column, and then a function of
     * the argument has the name of a function of the column, e.g. of a GROUP BY key. A function that
     * depends on an argument of an enclosing lambda is never calculated outside of the lambda.
     */
    bool is_input_node = function_node.isAggregationCall() || function_node.isWindowCall()
        || (actions_stack.front().containsInputOrConstantNode(outer_function_node_name)
            && (actions_stack.size() == 1 || getLambdaArgumentsLevel(node) == 0));
    if (is_input_node)
    {
        size_t actions_stack_size = actions_stack.size();

        actions_stack.front().addInputColumnIfNecessary(outer_function_node_name, function_node.getResultType());
        for (size_t i = 1; i < actions_stack_size; ++i)
        {
            auto & actions_stack_node = actions_stack[i];
            actions_stack_node.addInputColumnIfNecessary(function_node_name, function_node.getResultType());
        }

        addOuterNodeName(function_node_name, outer_function_node_name);
        return {function_node_name, Levels(0)};
    }

    const auto & function_arguments = function_node.getArguments().getNodes();
    /// An in-function is resolved with exactly two arguments, so the left operand alone remains.
    size_t function_arguments_size = ignore_set ? 1 : function_arguments.size();

    /// A short-circuit function in a lambda protects only what is calculated in the lambda.
    auto short_circuit_mode = ShortCircuitFunctionEvaluation::DISABLE;
    if (actions_stack.size() > 1)
        short_circuit_mode = planner_context->getQueryContext()->getSettingsRef()[Setting::short_circuit_function_evaluation];
    const auto function_base = function_node.getFunction();
    IFunctionBase::ShortCircuitSettings short_circuit_settings;
    const bool is_short_circuit = short_circuit_mode != ShortCircuitFunctionEvaluation::DISABLE && function_base
        && function_base->isShortCircuit(short_circuit_settings, function_arguments_size);

    const size_t outer_guard_level = guard_level;
    const size_t lambda_level = is_short_circuit || outer_guard_level ? getLambdaArgumentsLevel(node) : 0;
    const bool is_below_guard = lambda_level < outer_guard_level;
    const auto argument_columns = is_below_guard ? function_node.getArgumentColumns() : ColumnsWithTypeAndName{};
    /// A function like `mapExists` is lazily executed only while its lambda captures a lazily executed function.
    const bool is_movable = is_below_guard && !is_short_circuit && canBeCalculatedPerArrayElement(function_node, argument_columns)
        && (short_circuit_mode == ShortCircuitFunctionEvaluation::FORCE_ENABLE
            || std::all_of(actions_stack.begin() + lambda_level + 1, actions_stack.begin() + outer_guard_level + 1,
                [](const auto & scope) { return scope.isOwnerLazilyExecuted(); }));
    const size_t arguments_guard_level = is_below_guard && !is_movable ? 0 : outer_guard_level;

    Names function_arguments_node_names;
    function_arguments_node_names.reserve(function_arguments_size);

    Levels levels(0);
    for (size_t function_argument_index = 0; function_argument_index < function_arguments_size; ++function_argument_index)
    {
        if (in_function_second_argument_node_name_with_level && function_argument_index == 1)
        {
            auto & [node_name, node_levels] = *in_function_second_argument_node_name_with_level;
            function_arguments_node_names.push_back(std::move(node_name));
            levels.add(node_levels);
            continue;
        }

        const auto & argument = function_arguments[function_argument_index];
        guard_level = arguments_guard_level;
        if (is_short_circuit && !short_circuit_settings.arguments_with_disabled_lazy_execution.contains(function_argument_index))
            guard_level = std::max(arguments_guard_level, lambda_level);

        if (argument->getNodeType() == QueryTreeNodeType::LAMBDA)
        {
            const bool is_lazily_executed = function_base
                && function_base->isSuitableForShortCircuitArgumentsExecution(getTypesWithConstInfo(function_node.getArgumentColumns()));
            auto [node_name, node_levels] = visitLambda(argument, is_lazily_executed);
            function_arguments_node_names.push_back(std::move(node_name));
            levels.add(node_levels);
            continue;
        }

        auto [node_name, node_levels] = visitImpl(argument);
        function_arguments_node_names.push_back(std::move(node_name));
        levels.add(node_levels);
    }

    guard_level = outer_guard_level;
    if (is_movable && isThrowingAndLazilyExecuted(*function_base, argument_columns, short_circuit_mode))
        levels.set(outer_guard_level);

    ActionsDAG::NodeRawConstPtrs children;
    children.reserve(function_arguments_size);

    size_t level = levels.max();
    const bool is_inside_lambda = actions_stack.size() > 1;
    for (auto & function_argument_node_name : function_arguments_node_names)
    {
        children.push_back(is_inside_lambda
            ? getNodeByNameInLambdas(level, function_argument_node_name)
            : actions_stack[level].getNodeOrThrow(function_argument_node_name));
    }

    /// A function of a lambda body that does not depend on lambda arguments is calculated in the outermost scope.
    const auto & result_node_name = level == 0 ? outer_function_node_name : function_node_name;
    if (level == 0)
        addOuterNodeName(function_node_name, outer_function_node_name);

    if (!canDisplaySecrets(planner_context->getQueryContext()))
        markFoldedSecretConstants(function_node, children);

    if (function_node.getFunctionName() == "arrayJoin" && level != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Expression in arrayJoin cannot depend on lambda argument: {} ",
            function_arguments_node_names.at(0));

    /// When group_by_use_nulls wraps GROUP BY key constants in Nullable after aggregation,
    /// the ActionsDAG may contain Nullable nodes where the query tree function expects
    /// non-Nullable arguments (because the function was resolved with pre-aggregation types).
    /// In this case, rebuild the function via FunctionFactory with the actual argument types
    /// so that the result type is correct.
    /// An `IgnoreSet` node has one child against two expected types, so the loop below cannot see the mismatch.
    bool argument_types_match = !ignore_set;
    if (function_base && argument_types_match)
    {
        const auto & expected_types = function_base->getArgumentTypes();
        for (size_t i = 0; argument_types_match && i < children.size() && i < expected_types.size(); ++i)
            argument_types_match = children[i]->result_type->equals(*expected_types[i]);
    }

    if (!argument_types_match)
    {
        if (auto resolver = FunctionFactory::instance().tryGet(
                function_node.getFunctionName(), planner_context->getQueryContext()))
            actions_stack[level].addFunctionIfNecessary(result_node_name, children, resolver);
        else
            actions_stack[level].addFunctionIfNecessary(result_node_name, children, function_node);
    }
    else
    {
        actions_stack[level].addFunctionIfNecessary(result_node_name, children, function_node);
    }

    size_t actions_stack_size = actions_stack.size();
    for (size_t i = level + 1; i < actions_stack_size; ++i)
    {
        auto & actions_stack_node = actions_stack[i];
        actions_stack_node.addInputColumnIfNecessary(function_node_name, function_node.getResultType());
    }

    return {function_node_name, levels};
}

PlannerActionsVisitorImpl::NodeNameAndNodeMinLevel PlannerActionsVisitorImpl::visitQuery(const QueryTreeNodePtr & node)
{
    auto & query_node = node->as<QueryNode &>();
    if (!query_node.isCorrelated())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Only correlated QueryNode can be used as an action node, but got: {}",
            node->formatASTForErrorMessage());

    Levels levels(0);

    auto correlated_subquery_name = action_node_name_helper.calculateActionNodeName(node);

    size_t actions_stack_size = actions_stack.size();
    for (size_t i = 0; i < actions_stack_size; ++i)
    {
        auto & actions_stack_node = actions_stack[i];
        actions_stack_node.addInputColumnIfNecessary(correlated_subquery_name, query_node.getResultType());
    }

    /// The same correlated subquery can be referenced multiple times in the projection,
    /// for example when `untuple` expands into multiple `tupleElement` calls sharing
    /// the same argument.
    for (const auto & existing : correlated_subtrees.subqueries)
    {
        if (existing.action_node_name == correlated_subquery_name)
            return {correlated_subquery_name, levels};
    }

    const auto & correlated_columns = query_node.getCorrelatedColumns().getNodes();

    ColumnIdentifiers correlated_column_identifiers;
    correlated_column_identifiers.reserve(correlated_columns.size());
    for (const auto & column : correlated_columns)
    {
        correlated_column_identifiers.push_back(action_node_name_helper.calculateActionNodeNameOutsideLambdas(column));
    }

    correlated_subtrees.subqueries.emplace_back(
        node,
        CorrelatedSubqueryKind::SCALAR,
        correlated_subquery_name,
        std::move(correlated_column_identifiers));

    return { correlated_subquery_name, levels };
}

}

PlannerActionsVisitor::PlannerActionsVisitor(
    const PlannerContextPtr & planner_context_,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set_,
    bool use_column_identifier_as_action_node_name_,
    bool expand_unregistered_alias_columns_)
    : planner_context(planner_context_)
    , correlated_columns_set(correlated_columns_set_)
    , use_column_identifier_as_action_node_name(use_column_identifier_as_action_node_name_)
    , expand_unregistered_alias_columns(expand_unregistered_alias_columns_)
{}

std::pair<ActionsDAG::NodeRawConstPtrs, CorrelatedSubtrees> PlannerActionsVisitor::visit(ActionsDAG & actions_dag, QueryTreeNodePtr expression_node)
{
    PlannerActionsVisitorImpl actions_visitor_impl(
        actions_dag,
        planner_context,
        correlated_columns_set,
        use_column_identifier_as_action_node_name,
        expand_unregistered_alias_columns);
    return actions_visitor_impl.visit(expression_node);
}

String calculateActionNodeName(const QueryTreeNodePtr & node,
    const PlannerContext & planner_context,
    QueryTreeNodeToName & node_to_name,
    bool use_column_identifier_as_action_node_name)
{
    ActionNodeNameHelper helper(node_to_name, planner_context, use_column_identifier_as_action_node_name);
    return helper.calculateActionNodeName(node);
}

String calculateActionNodeName(const QueryTreeNodePtr & node, const PlannerContext & planner_context, bool use_column_identifier_as_action_node_name)
{
    QueryTreeNodeToName empty_map;
    ActionNodeNameHelper helper(empty_map, planner_context, use_column_identifier_as_action_node_name);
    return helper.calculateActionNodeName(node);
}

String calculateConstantActionNodeName(const Field & constant_literal, const DataTypePtr & constant_type)
{
    return ActionNodeNameHelper::calculateConstantActionNodeName(constant_literal, constant_type);
}

String calculateConstantActionNodeName(const ConstantNode & constant_node, Int64 optimize_const_name_size)
{
    return ActionNodeNameHelper::calculateConstantActionNodeName(constant_node, optimize_const_name_size);
}

String calculateConstantActionNodeName(const Field & constant_literal)
{
    return ActionNodeNameHelper::calculateConstantActionNodeName(constant_literal);
}

String calculateWindowNodeActionName(const QueryTreeNodePtr & window_node, const PlannerContext & planner_context, bool use_column_identifier_as_action_node_name)
{
    QueryTreeNodeToName empty_map;
    ActionNodeNameHelper helper(empty_map, planner_context, use_column_identifier_as_action_node_name);
    return helper.calculateWindowNodeActionName(window_node);
}

}
