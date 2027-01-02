#include <Analyzer/Passes/LogicalExpressionOptimizerPass.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/Utils.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/iota.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/AccurateComparison.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <Functions/ComparisonOrderDomain.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/convertFieldToType.h>

#include <algorithm>
#include <base/sanitizer_defs.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 optimize_min_equality_disjunction_chain_length;
    extern const SettingsUInt64 optimize_min_inequality_conjunction_chain_length;
    extern const SettingsBool optimize_extract_common_expressions;
    extern const SettingsBool optimize_and_compare_chain;
    extern const SettingsUInt64 optimize_and_compare_chain_max_hash_work;
    extern const SettingsBool optimize_redundant_comparisons;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY;
}

using namespace std::literals;

/// Defined in IQueryTreeNode.cpp: thread-local count of nodes visited by getTreeHash. Used as the
/// work budget for tryOptimizeAndCompareChain (forward-declared here to avoid touching the header).
size_t & getTreeHashWorkCounter();

static std::optional<UInt64> tryGetBooleanConstant(const QueryTreeNodePtr & node)
{
    const auto * constant = node->as<ConstantNode>();
    if (!constant || isNullableOrLowCardinalityNullable(constant->getResultType()))
        return {};
    UInt64 value = 0;
    if (!constant->getValue().tryGet<UInt64>(value) || value > 1)
        return {};
    return value;
}

/// Only a column is a key: a JOIN computes a key expression for every row, without the short-circuit `f` may apply to it.
static const IQueryTreeNode * getTableOfKeyColumn(const IQueryTreeNode & node)
{
    const auto * column = node.as<ColumnNode>();
    if (!column)
        return nullptr;
    const auto source = column->getColumnSourceOrNull();
    if (!source || !isTableExpressionNodeType(source->getNodeType()))
        return nullptr;
    return source.get();
}

/// `x = y`, or an `and`/`or` of such, over columns of two tables, on one type where a JOIN key matches exactly the pairs `equals` matches.
static bool isJoinKeyCondition(const FunctionNode & function)
{
    const auto & arguments = function.getArguments().getNodes();
    const auto & function_name = function.getFunctionName();
    if (function_name == "and" || function_name == "or")
        return std::ranges::all_of(arguments, [](const QueryTreeNodePtr & argument)
        {
            const auto * argument_function = argument->as<FunctionNode>();
            return argument_function && isJoinKeyCondition(*argument_function);
        });
    if (function_name != "equals" || arguments.size() != 2)
        return false;
    const auto * lhs_table = getTableOfKeyColumn(*arguments[0]);
    const auto * rhs_table = getTableOfKeyColumn(*arguments[1]);
    const auto & lhs_type = arguments[0]->getResultType();
    const auto & rhs_type = arguments[1]->getResultType();
    return lhs_table && rhs_table && lhs_table != rhs_table
        && removeLowCardinalityAndNullable(lhs_type)->equals(*removeLowCardinalityAndNullable(rhs_type))
        && !hasDynamicType(lhs_type) && !hasDynamicType(rhs_type)
        && !JoinCommon::keyMatchesValuesEqualsRejects(lhs_type) && !JoinCommon::keyMatchesValuesEqualsRejects(rhs_type);
}

/// Matches a comparison of `f` with 0 or 1 that returns the same value as `f` or `NOT f`: returns `f` and whether it is negated.
static std::optional<std::pair<QueryTreeNodePtr, bool>> matchRedundantBooleanComparison(const FunctionNode & function_node)
{
    const auto & name = function_node.getFunctionName();
    const bool is_in = name == "in" || name == "globalIn" || name == "nullIn" || name == "globalNullIn";
    if (!is_in && name != "equals" && name != "notEquals" && name != "isNotDistinctFrom")
        return {};
    const auto & arguments = function_node.getArguments().getNodes();
    if (arguments.size() != 2)
        return {};
    size_t function_index = 0;
    auto constant = tryGetBooleanConstant(arguments[1]);
    if (!constant && !is_in)
    {
        constant = tryGetBooleanConstant(arguments[0]);
        function_index = 1;
    }
    if (!constant)
        return {};
    const auto * child = arguments[function_index]->as<FunctionNode>();
    if (!child)
        return {};
    const auto child_function = child->getFunction();
    if (!child_function || !child_function->isBooleanValued())
        return {};
    /// A Nullable `f` keeps its wrapper: `IS TRUE` and `nullIn` turn NULL into 0, and text index direct read drops the NULLs of a bare `f`.
    /// `f = 0/1` loses it when `f` is JOIN keys of two tables, which no index answers.
    if (isNullableOrLowCardinalityNullable(child->getResultType()) && (name != "equals" || !isJoinKeyCondition(*child)))
        return {};
    /// `RPNBuilder` splits `and`/`or`/`not`, which hides an index on the whole expression, and a `Bool` `f` would turn
    /// the UInt8 result into `Bool`: only `f = 0/1` is removed around them.
    const auto & child_name = child->getFunctionName();
    if (name != "equals"
        && (child_name == "and" || child_name == "or" || child_name == "not" || isBool(removeLowCardinality(child->getResultType()))))
        return {};
    return std::pair{arguments[function_index], (*constant == 0) != (name == "notEquals")};
}

/// ROLLUP, CUBE, GROUPING SETS, WITH TOTALS and WITH FILL fill in key values, and an expression equal to a key reads the
/// filled-in value: for such a query, returns the nodes of the clauses other than FROM, PREWHERE and WHERE, and copies
/// PREWHERE or WHERE when it shares a node with those clauses.
static UnorderedSetWithMemoryTracking<const IQueryTreeNode *> collectNodesReadingFilledInKeys(QueryNode & query_node)
{
    const auto with_fill = [](const QueryTreeNodePtr & sort_node) { return sort_node->as<const SortNode &>().withFill(); };
    if (!query_node.isGroupByWithRollup() && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets()
        && !query_node.isGroupByWithTotals() && !std::ranges::any_of(query_node.getOrderBy().getNodes(), with_fill))
        return {};

    return copyFiltersSharingNodes(query_node, /*keep_subqueries=*/ false);
}

/// Does an expression that the query fills in have an `and` function, also inside a subquery? The expressions are
/// the `GROUP BY` keys (for `ROLLUP`, `CUBE`, `GROUPING SETS` and `WITH TOTALS`), and for `WITH FILL` every expression
/// of `ORDER BY` and of `INTERPOLATE`: in the rows that are added, the expressions before the one that is filled keep
/// their values (`use_with_fill_by_sorting_prefix`), and the ones of `INTERPOLATE` are calculated.
static bool filledInExpressionsHaveAnd(QueryNode & query_node)
{
    QueryTreeNodes nodes_to_process = getGroupByKeys(query_node);
    const auto & sort_nodes = query_node.getOrderBy().getNodes();
    if (std::ranges::any_of(sort_nodes, [](const auto & sort_node) { return sort_node->template as<const SortNode &>().withFill(); }))
    {
        for (const auto & sort_node : sort_nodes)
            nodes_to_process.push_back(sort_node->as<const SortNode &>().getExpression());
        if (query_node.hasInterpolate())
            nodes_to_process.push_back(query_node.getInterpolate());
    }

    while (!nodes_to_process.empty())
    {
        const auto current = std::move(nodes_to_process.back());
        nodes_to_process.pop_back();

        if (const auto * function_node = current->as<FunctionNode>(); function_node && function_node->getFunctionName() == "and")
            return true;

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_process.push_back(child);
    }
    return false;
}


static QueryTreeNodePtr findEqualsFunction(const QueryTreeNodes & nodes)
{
    for (const auto & node : nodes)
    {
        const auto * function_node = node->as<FunctionNode>();
        if (function_node && function_node->getFunctionName() == "equals" &&
            function_node->getArguments().getNodes().size() == 2)
        {
            return node;
        }
    }
    return nullptr;
}

/// Whether the join's null-key map excludes every value of `type` that `isNotNull` reports as NULL.
/// `extractNestedColumnsAndNullMap` reads a top-level `ColumnNullable` only, so a `Variant`/`Dynamic`
/// NULL stays an ordinary key value and matches another such NULL, while `isNotNull` sees it as NULL.
static bool joinExcludesNullKeysOf(const DataTypePtr & type)
{
    return !canContainNull(*type) || isNullableOrLowCardinalityNullable(type);
}

/// Checks if the node is combination of isNull and notEquals functions of two the same arguments:
/// [ (a <> b AND) ] (a IS NULL) AND (b IS NULL)
static bool matchIsNullOfTwoArgs(const QueryTreeNodes & nodes, QueryTreeNodePtr & lhs, QueryTreeNodePtr & rhs)
{
    QueryTreeNodePtrWithLocalHashSet all_arguments;
    QueryTreeNodePtrWithLocalHashSet is_null_arguments;

    for (const auto & node : nodes)
    {
        const auto * func_node = node->as<FunctionNode>();
        if (!func_node)
            return false;

        const auto & arguments = func_node->getArguments().getNodes();
        if (func_node->getFunctionName() == "isNull" && arguments.size() == 1)
        {
            all_arguments.insert(QueryTreeNodePtrWithLocalHash(arguments[0]));
            is_null_arguments.insert(QueryTreeNodePtrWithLocalHash(arguments[0]));
        }

        else if (func_node->getFunctionName() == "notEquals" && arguments.size() == 2)
        {
            if (arguments[0]->isEqualLocal(*arguments[1]))
                return false;
            all_arguments.insert(QueryTreeNodePtrWithLocalHash(arguments[0]));
            all_arguments.insert(QueryTreeNodePtrWithLocalHash(arguments[1]));
        }
        else
            return false;

        if (all_arguments.size() > 2)
            return false;
    }

    if (all_arguments.size() != 2 || is_null_arguments.size() != 2)
        return false;

    lhs = all_arguments.begin()->node;
    rhs = std::next(all_arguments.begin())->node;
    return true;
}

static bool isBooleanConstant(const QueryTreeNodePtr & node, bool expected_value)
{
    const auto * constant_node = node->as<ConstantNode>();
    if (!constant_node || !constant_node->getResultType()->equals(DataTypeUInt8()))
        return false;

    UInt64 constant_value = 0;
    return (constant_node->getValue().tryGet<UInt64>(constant_value) && constant_value == expected_value);
}

/// Returns true if expression consists of only conjunctions of functions with the specified name or true constants
static bool isOnlyConjunctionOfFunctions(
    const QueryTreeNodePtr & node,
    const String & func_name,
    const QueryTreeNodePtrWithLocalHashSet & allowed_arguments)
{
    if (isBooleanConstant(node, true))
        return true;

    const auto * node_function = node->as<FunctionNode>();
    if (!node_function)
        return false;

    if (node_function->getFunctionName() == func_name
        && allowed_arguments.contains(node_function->getArgumentsNode()))
        return true;

    if (node_function->getFunctionName() == "and")
    {
        for (const auto & and_argument : node_function->getArguments().getNodes())
        {
            if (!isOnlyConjunctionOfFunctions(and_argument, func_name, allowed_arguments))
                return false;
        }
        return true;
    }
    return false;
}

/// We can rewrite to a <=> b only if we are joining on a and b,
/// because the function is not yet implemented for other cases.
static bool isTwoArgumentsFromDifferentSides(const FunctionNode & node_function, const JoinNode & join_node)
{
    const auto & argument_nodes = node_function.getArguments().getNodes();
    if (argument_nodes.size() != 2)
        return false;

    auto first_src = getExpressionSource(argument_nodes[0]).first;
    auto second_src = getExpressionSource(argument_nodes[1]).first;
    if (!first_src || !second_src)
        return false;

    const auto & lhs_join = join_node.getLeftTableExpression();
    const auto & rhs_join = join_node.getRightTableExpression();
    return (first_src->isEqual(lhs_join) && second_src->isEqual(rhs_join)) ||
           (first_src->isEqual(rhs_join) && second_src->isEqual(lhs_join));
}

/// Keys of one common-expression extraction, each computed once: the hash of a key is the hash of the whole expression.
class CommonExpressionKeys
{
public:
    const QueryTreeNodePtrWithLocalHash & operator()(const QueryTreeNodePtr & node)
    {
        auto it = keys.find(node);
        if (it == keys.end())
            it = keys.emplace(node, QueryTreeNodePtrWithLocalHash(node)).first;
        return it->second;
    }

private:
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtrWithLocalHash> keys;
};

static void insertIfNotPresentInSet(QueryTreeNodePtrWithLocalHashSet & set, QueryTreeNodes & nodes, const QueryTreeNodePtrWithLocalHash & key)
{
    if (set.insert(key).second)
        nodes.push_back(key.node);
}

static bool isImpliedIndexHint(const QueryTreeNodePtr & node)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || function_node->getFunctionName() != "indexHint")
        return false;
    const auto * index_hint = FunctionIndexHint::tryGet(function_node->getFunction());
    return index_hint && index_hint->isImplied();
}

/// The comparison rewrites decide by the order of the constants as `Field` values. For the plain types it is the order
/// of the comparison functions. For the composite ones it is not: a `NULL` inside an array is the greatest element for
/// the functions and the least one for `Field`, a `String` inside a tuple is compared with a `FixedString` after padding
/// with zero bytes, and the type of a value inside a `Dynamic` is not in its `Field`.
static bool isComparedInTheOrderOfFields(const DataTypePtr & type)
{
    const WhichDataType which(removeNullable(removeLowCardinality(type)));
    return which.isInteger() || which.isFloat() || which.isDecimal() || which.isDateOrDate32() || which.isDateTimeOrDateTime64()
        || which.isStringOrFixedString() || which.isEnum() || which.isUUID() || which.isIPv4() || which.isIPv6();
}

/// The comparison rewrites convert the constant to the type of the expression and compare the values of this type.
/// The comparison functions do something else for some pairs of types: a `FixedString` is padded with zero bytes to the
/// length of the other `FixedString` or `String` (`'a' < toFixedString('a', 2)` is false, and so is `'a' >= 'a\0'`),
/// the name of an `Enum` is compared with a `FixedString` without its padding, and a `String` is converted to the `Enum`
/// it is compared with. A `Date` compared with a `DateTime` is converted to the time point of its midnight, and two dates
/// can have the same one in a time zone that skipped a day (`2011-12-30` and `2011-12-31` in `Pacific/Apia`), so a date
/// converted from the time point does not stand for every date equal to it. A comparison of such a pair decides nothing
/// in the rewrites.
static bool isConstantComparedInTypeOfExpression(const DataTypePtr & expression_type, const DataTypePtr & constant_type)
{
    const auto expression = removeNullable(removeLowCardinality(expression_type));
    const auto constant = removeNullable(removeLowCardinality(constant_type));
    const WhichDataType which_expression(expression);
    const WhichDataType which_constant(constant);
    if (which_expression.isFixedString() || which_constant.isFixedString() || which_constant.isEnum())
        return expression->equals(*constant);
    if (which_expression.isString())
        return which_constant.isString();
    if (which_expression.isDateOrDate32())
        return !which_constant.isDateTimeOrDateTime64();
    return true;
}

/// A `DateTime` compared with a `Date` or a `Date32` can be compared in a time zone other than the one of the `DateTime`
/// (a `Date32` makes the comparison use `DateTime64` in the session time zone), while the rewrites convert the date to the
/// midnight in the time zone of the `DateTime`. So two bounds that the rewrites find equal can be different time points.
static bool isDateComparedWithDateTime(const DataTypePtr & expression_type, const DataTypePtr & constant_type)
{
    const WhichDataType which_expression(removeNullable(removeLowCardinality(expression_type)));
    const WhichDataType which_constant(removeNullable(removeLowCardinality(constant_type)));
    return which_expression.isDateTimeOrDateTime64() && which_constant.isDateOrDate32();
}

/// Appends the arguments of `node`, lifting those of nested functions with the same name, recursively.
static void collectFlattenedLogicalArguments(const FunctionNode & node, const String & function_name, QueryTreeNodes & result)
{
    for (const auto & argument : node.getArguments().getNodes())
    {
        auto * maybe_function = argument->as<FunctionNode>();
        if (maybe_function && maybe_function->getFunctionName() == function_name)
            collectFlattenedLogicalArguments(*maybe_function, function_name, result);
        else
            result.push_back(argument);
    }
}

// Returns the flattened AND/OR node if the passed-in node can be flattened. Doesn't modify the passed-in node.
static std::shared_ptr<FunctionNode> getFlattenedLogicalExpression(const FunctionNode & node, const ContextPtr & context)
{
    const auto & function_name = node.getFunctionName();
    if (function_name != "or" && function_name != "and")
        return nullptr;

    const auto & arguments = node.getArguments().getNodes();
    bool flattened_anything = std::ranges::any_of(arguments, [&](const QueryTreeNodePtr & argument)
    {
        const auto * maybe_function = argument->as<FunctionNode>();
        return maybe_function && maybe_function->getFunctionName() == function_name;
    });

    // Nothing has changed, let's no create a flattened node
    if (!flattened_anything)
        return {};

    QueryTreeNodes new_arguments;
    collectFlattenedLogicalArguments(node, function_name, new_arguments);

    auto flattened = std::make_shared<FunctionNode>(function_name);

    flattened->getArguments().getNodes() = std::move(new_arguments);

    resolveOrdinaryFunctionNodeByName(*flattened, function_name, context);

    return flattened;
}

/// Helper types and functions for comparison chain pruning in `tryOptimizeAndCompareNotEqualsChain`.

/// Comparison pruning groups operands by structural equality of the compared expression. By the
/// documented common subexpression elimination rule, syntactically identical expressions in a query
/// are considered to have identical values and executed once, so grouping several occurrences of a
/// non-deterministic expression such as `rand() % 2` would in fact be well-defined. Even so, we
/// conservatively exclude any operand containing a non-deterministic function from pruning, conflict
/// detection and NOT IN conversion, rather than letting these rewrites depend on that folding.
static bool hasNonDeterministicFunction(const QueryTreeNodePtr & node)
{
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(node.get());

    while (!nodes_to_process.empty())
    {
        const auto * current = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (const auto * function_node = current->as<FunctionNode>())
        {
            /// Only ordinary functions can be non-deterministic here (e.g. `rand`); aggregate and
            /// window functions are deterministic within the scope of the query.
            if (function_node->isOrdinaryCall() && !function_node->getFunctionOrThrow()->isDeterministicInScopeOfQuery())
                return true;
        }

        for (const auto & child : current->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }

    return false;
}

enum class ComparisonFunction : uint8_t
{
    EQUALS,
    NOT_EQUALS,
    LESS,
    LESS_OR_EQUALS,
    GREATER,
    GREATER_OR_EQUALS
};

static std::optional<ComparisonFunction> toComparisonFunction(const String & name)
{
    static const std::unordered_map<std::string_view, ComparisonFunction> name_to_function =
    {
        {"equals", ComparisonFunction::EQUALS},
        {"notEquals", ComparisonFunction::NOT_EQUALS},
        {"less", ComparisonFunction::LESS},
        {"lessOrEquals", ComparisonFunction::LESS_OR_EQUALS},
        {"greater", ComparisonFunction::GREATER},
        {"greaterOrEquals", ComparisonFunction::GREATER_OR_EQUALS},
    };

    auto it = name_to_function.find(name);
    if (it == name_to_function.end())
        return std::nullopt;
    return it->second;
}

static bool isLessThanCompare(ComparisonFunction f)
{
    return f == ComparisonFunction::LESS || f == ComparisonFunction::LESS_OR_EQUALS;
}

static bool isGreaterThanCompare(ComparisonFunction f)
{
    return f == ComparisonFunction::GREATER || f == ComparisonFunction::GREATER_OR_EQUALS;
}

/// Types whose every pair of values is ordered by the comparison functions, so `NOT (a < b)` is `a >= b`.
/// A float is not one of them because of NaN, and a composite type can hold a float or a NULL.
static bool isTotallyOrderedType(const DataTypePtr & type)
{
    const WhichDataType which(removeLowCardinality(type));
    return which.isInteger() || which.isDecimal() || which.isDateOrDate32() || which.isDateTimeOrDateTime64()
        || which.isStringOrFixedString() || which.isEnum() || which.isUUID() || which.isIPv4() || which.isIPv6();
}

static ComparisonFunction flipComparisonFunction(ComparisonFunction f)
{
    switch (f)
    {
    case ComparisonFunction::LESS:
        return ComparisonFunction::GREATER;
    case ComparisonFunction::GREATER:
        return ComparisonFunction::LESS;
    case ComparisonFunction::LESS_OR_EQUALS:
        return ComparisonFunction::GREATER_OR_EQUALS;
    case ComparisonFunction::GREATER_OR_EQUALS:
        return ComparisonFunction::LESS_OR_EQUALS;
    case ComparisonFunction::EQUALS:
        return ComparisonFunction::EQUALS;
    case ComparisonFunction::NOT_EQUALS:
        return ComparisonFunction::NOT_EQUALS;
    }
    UNREACHABLE();
}

static String comparisonFunctionToName(ComparisonFunction f)
{
    switch (f)
    {
    case ComparisonFunction::EQUALS:
        return "equals";
    case ComparisonFunction::NOT_EQUALS:
        return "notEquals";
    case ComparisonFunction::LESS:
        return "less";
    case ComparisonFunction::LESS_OR_EQUALS:
        return "lessOrEquals";
    case ComparisonFunction::GREATER:
        return "greater";
    case ComparisonFunction::GREATER_OR_EQUALS:
        return "greaterOrEquals";
    }
    UNREACHABLE();
}

static ComparisonFunction strengthenComparison(ComparisonFunction f)
{
    switch (f)
    {
    case ComparisonFunction::LESS_OR_EQUALS:
        return ComparisonFunction::LESS;
    case ComparisonFunction::GREATER_OR_EQUALS:
        return ComparisonFunction::GREATER;
    default:
        UNREACHABLE();
    }
}

/// The comparison that is true exactly where `f` is not, for values that are ordered and are not NULL or NaN.
static ComparisonFunction negateComparisonFunction(ComparisonFunction f)
{
    switch (f)
    {
    case ComparisonFunction::EQUALS:
        return ComparisonFunction::NOT_EQUALS;
    case ComparisonFunction::NOT_EQUALS:
        return ComparisonFunction::EQUALS;
    case ComparisonFunction::LESS:
        return ComparisonFunction::GREATER_OR_EQUALS;
    case ComparisonFunction::GREATER_OR_EQUALS:
        return ComparisonFunction::LESS;
    case ComparisonFunction::GREATER:
        return ComparisonFunction::LESS_OR_EQUALS;
    case ComparisonFunction::LESS_OR_EQUALS:
        return ComparisonFunction::GREATER;
    }
    UNREACHABLE();
}

/// Result of comparing two filters on the same expression.
enum class ValueComparisonResult
{
    PRUNE_LEFT,        /// The left (existing) filter is weaker and can be removed.
    PRUNE_RIGHT,       /// The right (new) filter is weaker and can be discarded.
    STRENGTHEN_LEFT,   /// Left's inclusive comparison is tightened to strict (e.g. <= → <); right is pruned.
    STRENGTHEN_RIGHT,  /// Right's inclusive comparison is tightened to strict (e.g. <= → <); left is pruned.
    ALWAYS_FALSE,      /// The two filters are contradictory — the AND is always false.
    NONE               /// Filters are independent, both must be kept.
};

/// Result of inserting a new filter into the per-expression filter list.
enum class AddComparisonFilterResult
{
    ALWAYS_FALSE, /// Contradiction detected — the whole AND is always false.
    ALWAYS_TRUE,  /// The new filter always holds: for the column type (boundary folding) or given
                  /// the existing filters (pruning), so it can be discarded.
    ADDED         /// The filter was added (possibly after pruning weaker existing filters).
};

/// Per-condition state kept in `ComparisonFilterMap` for one `expr op constant` operand.
struct ComparisonFilterInfo
{
    const ConstantNode * constant_node;
    ComparisonFunction function;
    QueryTreeNodePtr original_node;          /// Original query tree node of this comparison.
    std::optional<Field> converted_value;    /// Constant converted to the column type.
    size_t original_index = 0;               /// Slot in the AND argument list: its own position, or the earliest one of the filters it replaced.
    /// (e.g. for an Int32 column, `i < 3.5` is internally rewritten to `i <= 3`, with
    /// `function = LESS_OR_EQUALS` and `converted_value = 3`).  In that case `original_node`
    /// still references the old literal (3.5) and any later rebuild must substitute it with
    /// `converted_value`, otherwise the AST goes out of sync with the analysis state.
    bool constant_rewritten = false;
    /// Set when folding changed `function` or the constant: the node must be rebuilt on emission,
    /// so that the tightened predicate reaches downstream analysis.
    bool modified = false;
};

/// Use a single `Field` type per expression so map lookups agree with `accurateEquals` and `accurateLess`.
static Field canonicalizeNotEqualsKey(const Field & value, const DataTypePtr & expr_type)
{
    /// A `Bool` constant may come from strict conversion or integer boundary folding.
    if (value.getType() == Field::Types::Bool)
        return Field(static_cast<UInt64>(value.safeGet<bool>()));

    /// A `DateTime` literal stores unsigned seconds, while converting a `Date` to midnight gives
    /// signed seconds. All `DateTime` values fit in `Int64`, which also preserves pre-epoch bounds.
    if (value.getType() == Field::Types::UInt64 && isDateTime(removeNullable(expr_type)))
        return Field(static_cast<Int64>(value.safeGet<UInt64>()));

    return value;
}

/// Filters of one expression, split so that long `x != c1 AND x != c2 AND ...` chains stay linear:
/// notEquals interact only through exact duplicates (one map lookup), a range erases exactly the
/// values it excludes, and the pairwise scan is confined to the small `range_filters`.
struct ExpressionFilters
{
    /// Convertible equals/range filters: at most one lower and one upper bound, or one equals.
    std::vector<ComparisonFilterInfo> range_filters;
    /// Convertible notEquals filters, keyed by their canonicalized converted value.
    std::map<Field, ComparisonFilterInfo> not_equals_filters;
    /// Excluded from the analysis: non-lossless conversions (they also veto the fold-to-false
    /// collapse), NaN constants, and everything when pruning is disabled.
    std::vector<ComparisonFilterInfo> opaque_filters;
    /// Index in `opaque_filters` of the first `equals` on this expression; set only when pruning is disabled.
    std::optional<size_t> first_equals_position;
};

using ComparisonFilterMap = QueryTreeNodePtrWithLocalHashMap<ExpressionFilters>;

static ValueComparisonResult invertComparisonResult(ValueComparisonResult result)
{
    switch (result)
    {
    case ValueComparisonResult::PRUNE_LEFT:
        return ValueComparisonResult::PRUNE_RIGHT;
    case ValueComparisonResult::PRUNE_RIGHT:
        return ValueComparisonResult::PRUNE_LEFT;
    case ValueComparisonResult::STRENGTHEN_LEFT:
        return ValueComparisonResult::STRENGTHEN_RIGHT;
    case ValueComparisonResult::STRENGTHEN_RIGHT:
        return ValueComparisonResult::STRENGTHEN_LEFT;
    default:
        return result;
    }
}

/// A comparison parses a string as `DateTime` or `DateTime64` according to `cast_string_to_date_time_mode`, also inside a
/// tuple, but a set and the conversion below use the basic parser: e.g. `'20260102'` is a date for the former and a Unix
/// timestamp for the latter.
static bool isParsedDifferentlyByComparison(
    const ConstantNode * constant_node, const DataTypePtr & expr_type, const Field & converted_value, const ContextPtr & context)
{
    const auto & constant_type = constant_node->getResultType();
    if (!anyInTypeTree(*constant_type, [](const IDataType & type) { return isStringOrFixedString(type); })
        || !anyInTypeTree(*expr_type, [](const IDataType & type) { return isDateTimeOrDateTime64(type); }))
        return false;

    auto format_settings = getFormatSettings(context);
    format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];
    return tryConvertFieldToType(constant_node->getValue(), *expr_type, constant_type.get(), format_settings) != converted_value;
}

/// Try to convert a constant to the expression's (column) type using strict (lossless) conversion.
/// Returns the converted Field if successful, or std::nullopt if the conversion is lossy or fails.
static std::optional<Field> tryConvertToColumnType(const ConstantNode * constant_node, const DataTypePtr & expr_type, const ContextPtr & context)
{
    const auto & from_type = constant_node->getResultType();

    if (from_type->equals(*expr_type))
        return constant_node->getValue();

    /// The constant becomes a bound the fold compares exactly, so a lossy conversion forgoes the fold.
    auto converted = tryConvertFieldToTypeExact(constant_node->getValue(), *expr_type, from_type.get());
    if (converted.isNull() || isParsedDifferentlyByComparison(constant_node, expr_type, converted, context))
        return std::nullopt;

    return converted;
}

/// A comparison of `DateTime` or a lower-scale `DateTime64` with a `DateTime64` widens the former to the latter's scale.
static bool isLowerScaleTimePoint(const DataTypePtr & from, const DataTypePtr & to)
{
    const auto * to_date_time64 = typeid_cast<const DataTypeDateTime64 *>(to.get());
    if (!to_date_time64)
        return false;
    if (isDateTime(from))
        return true;
    const auto * from_date_time64 = typeid_cast<const DataTypeDateTime64 *>(from.get());
    return from_date_time64 && from_date_time64->getScale() < to_date_time64->getScale();
}

enum class BoundaryCheckResult : uint8_t
{
    ABOVE_MAX,
    BELOW_MIN,
    AT_MAX,
    AT_MIN,
    IN_RANGE
};

template <typename T>
static BoundaryCheckResult checkBoundaryImpl(const Field & value)
{
    auto check = [](const auto & v) -> BoundaryCheckResult
    {
        if (accurate::greaterOp(v, std::numeric_limits<T>::max()))
            return BoundaryCheckResult::ABOVE_MAX;
        if (accurate::lessOp(v, std::numeric_limits<T>::lowest()))
            return BoundaryCheckResult::BELOW_MIN;
        if (accurate::equalsOp(v, std::numeric_limits<T>::max()))
            return BoundaryCheckResult::AT_MAX;
        if (accurate::equalsOp(v, std::numeric_limits<T>::lowest()))
            return BoundaryCheckResult::AT_MIN;
        return BoundaryCheckResult::IN_RANGE;
    };

    switch (value.getType())
    {
    case Field::Types::UInt64:
        return check(value.safeGet<UInt64>());
    case Field::Types::Int64:
        return check(value.safeGet<Int64>());
    case Field::Types::Float64:
        return check(value.safeGet<Float64>());
    default:
        return BoundaryCheckResult::IN_RANGE;
    }
}

/// Try to optimize a comparison against a native integer column. Two transformations:
///
/// 1. Boundary folding: when the constant is out of range or at the type boundary, fold the
///    condition to ALWAYS_FALSE / ALWAYS_TRUE, or tighten the operator
///    (e.g. `Int8_col >= 127` becomes `Int8_col = 127`).
///
/// 2. Float literal rewrite: when the Float64 constant is not exactly representable as the
///    target integer, rewrite it to an equivalent integer predicate via floor/ceil
///    (e.g. `Int32_col > 3.5` becomes `Int32_col >= 4`).
///    For equals/notEquals with non-integer floats, fold directly
///    (e.g. `Int32_col = 3.5` is always false).
///
/// May modify filter.function and filter.converted_value in place.
/// Returns ALWAYS_FALSE, ALWAYS_TRUE, or std::nullopt if no folding occurred.
static std::optional<AddComparisonFilterResult> tryFoldBoundaryOrRewriteFloatForIntColumn(
    ComparisonFilterInfo & filter, const DataTypePtr & column_type)
{
    if (!isNativeInteger(column_type))
        return std::nullopt;

    const bool is_unsigned = column_type->isValueRepresentedByUnsignedInteger();
    const size_t type_size = column_type->getSizeOfValueInMemory();

    auto dispatch_boundary = [&](const Field & value) -> BoundaryCheckResult
    {
        if (is_unsigned)
        {
            switch (type_size)
            {
            case sizeof(UInt8):
                return checkBoundaryImpl<UInt8>(value);
            case sizeof(UInt16):
                return checkBoundaryImpl<UInt16>(value);
            case sizeof(UInt32):
                return checkBoundaryImpl<UInt32>(value);
            case sizeof(UInt64):
                return checkBoundaryImpl<UInt64>(value);
            default:
                UNREACHABLE();
            }
        }
        else
        {
            switch (type_size)
            {
            case sizeof(Int8):
                return checkBoundaryImpl<Int8>(value);
            case sizeof(Int16):
                return checkBoundaryImpl<Int16>(value);
            case sizeof(Int32):
                return checkBoundaryImpl<Int32>(value);
            case sizeof(Int64):
                return checkBoundaryImpl<Int64>(value);
            default:
                UNREACHABLE();
            }
        }
    };

    auto fold_boundary = [&](const Field & value) -> std::optional<AddComparisonFilterResult>
    {
        auto boundary = dispatch_boundary(value);

        if (boundary == BoundaryCheckResult::ABOVE_MAX)
        {
            switch (filter.function)
            {
            case ComparisonFunction::LESS:
            case ComparisonFunction::LESS_OR_EQUALS:
            case ComparisonFunction::NOT_EQUALS:
                return AddComparisonFilterResult::ALWAYS_TRUE;
            case ComparisonFunction::GREATER:
            case ComparisonFunction::GREATER_OR_EQUALS:
            case ComparisonFunction::EQUALS:
                return AddComparisonFilterResult::ALWAYS_FALSE;
            }
            UNREACHABLE();
        }

        if (boundary == BoundaryCheckResult::BELOW_MIN)
        {
            switch (filter.function)
            {
            case ComparisonFunction::GREATER:
            case ComparisonFunction::GREATER_OR_EQUALS:
            case ComparisonFunction::NOT_EQUALS:
                return AddComparisonFilterResult::ALWAYS_TRUE;
            case ComparisonFunction::LESS:
            case ComparisonFunction::LESS_OR_EQUALS:
            case ComparisonFunction::EQUALS:
                return AddComparisonFilterResult::ALWAYS_FALSE;
            }
            UNREACHABLE();
        }

        if (boundary == BoundaryCheckResult::AT_MAX)
        {
            if (filter.function == ComparisonFunction::GREATER)
                return AddComparisonFilterResult::ALWAYS_FALSE;
            if (filter.function == ComparisonFunction::LESS_OR_EQUALS)
                return AddComparisonFilterResult::ALWAYS_TRUE;
            if (filter.function == ComparisonFunction::GREATER_OR_EQUALS)
            {
                filter.function = ComparisonFunction::EQUALS;
                filter.modified = true;
            }
        }

        if (boundary == BoundaryCheckResult::AT_MIN)
        {
            if (filter.function == ComparisonFunction::LESS)
                return AddComparisonFilterResult::ALWAYS_FALSE;
            if (filter.function == ComparisonFunction::GREATER_OR_EQUALS)
                return AddComparisonFilterResult::ALWAYS_TRUE;
            if (filter.function == ComparisonFunction::LESS_OR_EQUALS)
            {
                filter.function = ComparisonFunction::EQUALS;
                filter.modified = true;
            }
        }

        return std::nullopt;
    };

    const Field & value = filter.converted_value
        ? *filter.converted_value
        : filter.constant_node->getValue();

    if (filter.converted_value || value.getType() != Field::Types::Float64)
        return fold_boundary(value);

    const Float64 float_val = value.safeGet<Float64>();
    if (std::isnan(float_val))
        return std::nullopt;

    auto make_int_field = [&](Float64 v) -> Field
    {
        return is_unsigned ? Field(static_cast<UInt64>(v)) : Field(static_cast<Int64>(v));
    };

    const Float64 floored = std::floor(float_val);
    if (float_val == floored)
    {
        if (auto result = fold_boundary(Field(floored)))
            return result;

        filter.converted_value = make_int_field(floored);
        return fold_boundary(*filter.converted_value);
    }

    switch (filter.function)
    {
    case ComparisonFunction::EQUALS:
        return AddComparisonFilterResult::ALWAYS_FALSE;
    case ComparisonFunction::NOT_EQUALS:
        return AddComparisonFilterResult::ALWAYS_TRUE;
    case ComparisonFunction::LESS:
    case ComparisonFunction::LESS_OR_EQUALS:
    {
        filter.function = ComparisonFunction::LESS_OR_EQUALS;
        if (auto result = fold_boundary(Field(floored)))
            return result;
        filter.converted_value = make_int_field(floored);
        filter.constant_rewritten = true;
        filter.modified = true;
        break;
    }
    case ComparisonFunction::GREATER:
    case ComparisonFunction::GREATER_OR_EQUALS:
    {
        filter.function = ComparisonFunction::GREATER_OR_EQUALS;
        const Float64 ceiled = std::ceil(float_val);
        if (auto result = fold_boundary(Field(ceiled)))
            return result;
        filter.converted_value = make_int_field(ceiled);
        filter.constant_rewritten = true;
        filter.modified = true;
        break;
    }
    }

    return fold_boundary(*filter.converted_value);
}

/// Determine the relationship between two comparison conditions on the same expression.
/// Returns PRUNE_LEFT/PRUNE_RIGHT when one condition subsumes the other,
/// ALWAYS_FALSE when they are contradictory, or NONE when both must be kept.
static ValueComparisonResult compareComparisonFilters(const ComparisonFilterInfo & left, const ComparisonFilterInfo & right)
{
    if (!left.converted_value || !right.converted_value)
        return ValueComparisonResult::NONE;

    const auto & lc = *left.converted_value;
    const auto & rc = *right.converted_value;
    const auto lf = left.function;
    const auto rf = right.function;

    /// FieldAccurateComparison orders NaN after all ordinary values, but less/lessOrEquals/equals
    /// in query execution return false for any comparison involving NaN. Relying on range-ordering
    /// here would unsoundly prune predicates: e.g. for `f = 1 AND f < nan` the EQUALS branch treats
    /// accurateLess(1, nan) as true and drops `f < nan`, returning f = 1, while the original
    /// predicate is always false. Skip pruning when either constant is NaN.
    auto is_nan = [](const Field & f)
    { return f.getType() == Field::Types::Float64 && isNaN(f.safeGet<Float64>()); };
    if (is_nan(lc) || is_nan(rc))
        return ValueComparisonResult::NONE;

    /// equals vs anything: check whether the equals value satisfies the other condition.
    /// If yes → PRUNE_RIGHT (e.g. `a = 3 AND a < 5`), if no → ALWAYS_FALSE (e.g. `a = 3 AND a > 5`).
    if (lf == ComparisonFunction::EQUALS)
    {
        bool prune_right = false;
        switch (rf)
        {
        case ComparisonFunction::LESS:
            prune_right = accurateLess(lc, rc);
            break;
        case ComparisonFunction::LESS_OR_EQUALS:
            prune_right = accurateLessOrEqual(lc, rc);
            break;
        case ComparisonFunction::GREATER:
            prune_right = accurateLess(rc, lc);
            break;
        case ComparisonFunction::GREATER_OR_EQUALS:
            prune_right = accurateLessOrEqual(rc, lc);
            break;
        case ComparisonFunction::NOT_EQUALS:
            prune_right = !accurateEquals(lc, rc);
            break;
        case ComparisonFunction::EQUALS:
            prune_right = accurateEquals(lc, rc);
            break;
        }
        return prune_right ? ValueComparisonResult::PRUNE_RIGHT : ValueComparisonResult::ALWAYS_FALSE;
    }

    /// Right is equals — swap arguments and invert the result.
    if (rf == ComparisonFunction::EQUALS)
        return invertComparisonResult(compareComparisonFilters(right, left));

    /// notEquals vs range: if the range already excludes the notEquals value,
    /// the notEquals is redundant (e.g. `a != 3 AND a < 3` → PRUNE_LEFT).
    /// When the values are equal and the range is inclusive, strengthen the range
    /// (e.g. `a != 3 AND a <= 3` → `a < 3`, returned as STRENGTHEN_RIGHT).
    /// Otherwise both are independent (e.g. `a != 3 AND a < 5` → NONE).
    /// notEquals vs notEquals: duplicate → PRUNE_RIGHT, otherwise NONE.
    if (lf == ComparisonFunction::NOT_EQUALS)
    {
        bool prune_left = false;
        bool can_strengthen_right = false;
        switch (rf)
        {
        case ComparisonFunction::LESS:
            prune_left = !accurateLess(lc, rc);
            break;
        case ComparisonFunction::LESS_OR_EQUALS:
            prune_left = accurateLess(rc, lc);
            if (!prune_left)
                can_strengthen_right = accurateEquals(lc, rc);
            break;
        case ComparisonFunction::GREATER:
            prune_left = !accurateLess(rc, lc);
            break;
        case ComparisonFunction::GREATER_OR_EQUALS:
            prune_left = accurateLess(lc, rc);
            if (!prune_left)
                can_strengthen_right = accurateEquals(lc, rc);
            break;
        case ComparisonFunction::NOT_EQUALS:
            if (accurateEquals(lc, rc))
                return ValueComparisonResult::PRUNE_RIGHT;
            break;
        case ComparisonFunction::EQUALS:
            UNREACHABLE();
        }
        if (prune_left)
            return ValueComparisonResult::PRUNE_LEFT;
        if (can_strengthen_right)
            return ValueComparisonResult::STRENGTHEN_RIGHT;
        return ValueComparisonResult::NONE;
    }

    /// Right is notEquals — swap arguments and invert the result.
    if (rf == ComparisonFunction::NOT_EQUALS)
        return invertComparisonResult(compareComparisonFilters(right, left));

    /// Same-direction ranges (both > or both <): the tighter bound wins.
    /// E.g. `a > 1 AND a > 3` → PRUNE_LEFT.  When values are equal, < beats <=, > beats >=.
    if (isGreaterThanCompare(lf) && isGreaterThanCompare(rf))
    {
        if (accurateLess(rc, lc))
            return ValueComparisonResult::PRUNE_RIGHT;
        if (accurateLess(lc, rc))
            return ValueComparisonResult::PRUNE_LEFT;
        /// Equal values: > is stricter than >=.
        if (lf == ComparisonFunction::GREATER_OR_EQUALS)
            return ValueComparisonResult::PRUNE_LEFT;
        return ValueComparisonResult::PRUNE_RIGHT;
    }

    /// Same logic for both-less: tighter (smaller) bound wins.
    if (isLessThanCompare(lf) && isLessThanCompare(rf))
    {
        if (accurateLess(lc, rc))
            return ValueComparisonResult::PRUNE_RIGHT;
        if (accurateLess(rc, lc))
            return ValueComparisonResult::PRUNE_LEFT;
        /// Equal values: < is stricter than <=.
        if (lf == ComparisonFunction::LESS_OR_EQUALS)
            return ValueComparisonResult::PRUNE_LEFT;
        return ValueComparisonResult::PRUNE_RIGHT;
    }

    /// Opposite-direction ranges (< vs >): check whether the interval is non-empty.
    /// E.g. `a < 5 AND a > 1` → NONE, `a < 1 AND a > 5` → ALWAYS_FALSE.
    /// Both inclusive (<= and >=) allows a single-point interval: `a <= 3 AND a >= 3` → NONE.
    if (isLessThanCompare(lf))
    {
        chassert(isGreaterThanCompare(rf));
        bool both_inclusive = (lf == ComparisonFunction::LESS_OR_EQUALS && rf == ComparisonFunction::GREATER_OR_EQUALS);
        if (both_inclusive)
            return accurateLessOrEqual(rc, lc) ? ValueComparisonResult::NONE : ValueComparisonResult::ALWAYS_FALSE;
        return accurateLess(rc, lc) ? ValueComparisonResult::NONE : ValueComparisonResult::ALWAYS_FALSE;
    }

    /// Greater vs less — swap to reuse the less-vs-greater branch above.
    chassert(isGreaterThanCompare(lf) && isLessThanCompare(rf));
    return invertComparisonResult(compareComparisonFilters(right, left));
}

/// The elements of a list are converted to the type of the expression here, and by the `IN` function when it builds
/// its set. The two conversions give the same value for an element of the type of the expression, for an integer in
/// a list for an integer or a decimal, and for a string in a list for a date, a time, an `Enum`, a `UUID` or an IP address.
/// They do not for other pairs: a `String` is padded with zero bytes for a `FixedString`, and a value inside a `Dynamic`
/// has lost its type. And a `Bool` is `true` or `false` for the function, which is `'true'` in a list for a `String`
/// and 1 in a list for a number, while the constant itself can hold another number (`reinterpret(toUInt8(2), 'Bool')`).
/// A type with a custom name, which `Bool` is, can convert a constant in its own way, and it can be a `Bool` inside,
/// as `SimpleAggregateFunction(any, Bool)` is. Such a list is not used.
static bool isListElementConvertedAsBySet(const DataTypePtr & expression_type, const DataTypePtr & element_type)
{
    const auto expression = removeNullable(removeLowCardinality(expression_type));
    const auto element = removeNullable(removeLowCardinality(element_type));
    if (expression->hasCustomName() || element->hasCustomName())
        return false;
    if (expression->equals(*element) && expression->getName() == element->getName())
        return true;

    const WhichDataType which_expression(expression);
    const WhichDataType which_element(element);
    if (which_expression.isInteger())
        return which_element.isInteger();
    if (which_expression.isDecimal())
        return which_element.isInteger() || which_element.isDecimal();
    if (which_expression.isStringOrFixedString())
        return false;
    return which_element.isString();
}

static bool isLessValueOfList(const Field & lhs, const Field & rhs)
{
    return accurateLess(lhs, rhs);
}

/// Removes the values that repeat an earlier one; the values that stay keep their order. A list can be long, so
/// the values are not compared each with each.
static void removeRepeatedValuesOfList(std::vector<Field> & values)
{
    std::vector<size_t> order(values.size());
    iota(order.data(), order.size(), size_t{0});
    std::stable_sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs) { return isLessValueOfList(values[lhs], values[rhs]); });

    std::vector<bool> is_repeated(values.size());
    bool has_repeated = false;
    for (size_t i = 1; i < order.size(); ++i)
    {
        if (!isLessValueOfList(values[order[i - 1]], values[order[i]]))
        {
            is_repeated[order[i]] = true;
            has_repeated = true;
        }
    }
    if (!has_repeated)
        return;

    size_t size = 0;
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (!is_repeated[i])
        {
            values[size] = std::move(values[i]);
            ++size;
        }
    }
    values.resize(size);
}

/// An operand `expr IN (constants)` or `expr NOT IN (constants)` of an AND chain, with the constants in the type of `expr`.
struct InListOperand
{
    QueryTreeNodePtr expression;
    std::vector<Field> values;
    bool is_negative = false;
};

/// The values of `expr = c1 OR expr = c2 OR ...`, which is `expr IN (c1, c2, ...)`: a short chain is not rewritten to `IN`.
static std::optional<InListOperand> tryGetInListOfEqualsChain(const FunctionNode & or_function, const ContextPtr & context)
{
    InListOperand result;
    for (const auto & argument : or_function.getArguments().getNodes())
    {
        const auto * equals = argument->as<FunctionNode>();
        if (!equals || equals->getFunctionName() != "equals" || isNullableOrLowCardinalityNullable(argument->getResultType()))
            return {};

        const auto & equals_arguments = equals->getArguments().getNodes();
        const auto * lhs_constant = equals_arguments[0]->as<ConstantNode>();
        const auto * rhs_constant = equals_arguments[1]->as<ConstantNode>();
        if (static_cast<bool>(lhs_constant) == static_cast<bool>(rhs_constant))
            return {};

        const auto * constant = lhs_constant ? lhs_constant : rhs_constant;
        const auto & expression = lhs_constant ? equals_arguments[1] : equals_arguments[0];
        if (!result.expression)
        {
            if (!isTotallyOrderedType(expression->getResultType()))
                return {};
            result.expression = expression;
        }
        else if (!result.expression->isEqualLocal(*expression))
            return {};

        auto converted = constant->getValue().isNull() || !isConstantComparedInTypeOfExpression(expression->getResultType(), constant->getResultType())
            ? std::nullopt
            : tryConvertToColumnType(constant, removeLowCardinality(expression->getResultType()), context);
        if (!converted)
            return {};
        result.values.push_back(std::move(*converted));
    }
    removeRepeatedValuesOfList(result.values);
    return result;
}

/// The expression of an operand that can be `expr [NOT] IN (constants)` or `expr = c1 OR expr = c2 OR ...`.
/// The values are not looked at: the list can be long, and an operand that has nothing to be intersected with
/// is left as it is. See `tryGetInListOperand` for what is a list.
static QueryTreeNodePtr tryGetExpressionOfInList(const QueryTreeNodePtr & node)
{
    const auto * function = node->as<FunctionNode>();
    if (!function || isNullableOrLowCardinalityNullable(node->getResultType()))
        return {};

    const auto & name = function->getFunctionName();
    const auto & arguments = function->getArguments().getNodes();
    QueryTreeNodePtr expression;
    if (name == "or")
    {
        const auto * equals = arguments.empty() ? nullptr : arguments.front()->as<FunctionNode>();
        if (!equals || equals->getFunctionName() != "equals")
            return {};
        const auto & equals_arguments = equals->getArguments().getNodes();
        const bool is_constant_on_left = equals_arguments[0]->as<ConstantNode>() != nullptr;
        if (is_constant_on_left == (equals_arguments[1]->as<ConstantNode>() != nullptr))
            return {};
        expression = is_constant_on_left ? equals_arguments[1] : equals_arguments[0];
    }
    else if (name == "in" || name == "nullIn" || name == "notIn" || name == "notNullIn")
    {
        if (arguments.size() != 2 || !arguments[1]->as<ConstantNode>())
            return {};
        expression = arguments[0];
    }
    else
        return {};

    /// A `Bool` can hold a number that is not 0 or 1 (`reinterpret(toUInt8(2), 'Bool')`). A comparison sees the number,
    /// and the `IN` function makes it `true`, so a list for such an expression is not what its comparisons are.
    /// The same goes for every type with a custom name: it can be a `Bool` inside (`SimpleAggregateFunction(any, Bool)`),
    /// and a constant of it, which is what a new list is made of, is converted in the way of that type.
    if (!isTotallyOrderedType(expression->getResultType()) || removeLowCardinality(expression->getResultType())->hasCustomName())
        return {};
    return expression;
}

/// The values of `expr [NOT] IN (constants)` that are not NULL, converted to the type of `expr` without a loss.
/// Returns nothing if the set is not a list of such constants, or if the function is not 0 or 1 for every row.
static std::optional<InListOperand> tryGetInListOperand(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    const auto * function = node->as<FunctionNode>();
    if (!function || isNullableOrLowCardinalityNullable(node->getResultType()))
        return {};

    const auto & name = function->getFunctionName();
    if (name == "or")
        return tryGetInListOfEqualsChain(*function, context);

    const bool is_positive = name == "in" || name == "nullIn";
    if (!is_positive && name != "notIn" && name != "notNullIn")
        return {};

    const auto & arguments = function->getArguments().getNodes();
    const auto * set = arguments.size() == 2 ? arguments[1]->as<ConstantNode>() : nullptr;
    if (!set)
        return {};

    /// Equal values of the type are equal constants and the other way round: not so for a NaN and for a composite type.
    const auto & expression = arguments[0];
    const auto expression_type = removeLowCardinality(expression->getResultType());
    if (!isTotallyOrderedType(expression_type))
        return {};

    /// The set is a tuple, an array, or a single value.
    const auto & set_type = set->getResultType();
    const auto & set_value = set->getValue();
    std::vector<std::pair<const Field *, DataTypePtr>> elements;
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(set_type.get()))
    {
        const auto & tuple = set_value.safeGet<Tuple>();
        if (tuple.size() != tuple_type->getElements().size())
            return {};
        for (size_t i = 0; i < tuple.size(); ++i)
            elements.emplace_back(&tuple[i], tuple_type->getElements()[i]);
    }
    else if (const auto * array_type = typeid_cast<const DataTypeArray *>(set_type.get()))
    {
        for (const auto & element : set_value.safeGet<Array>())
            elements.emplace_back(&element, array_type->getNestedType());
    }
    else
        elements.emplace_back(&set_value, set_type);

    InListOperand result{expression, {}, !is_positive};
    result.values.reserve(elements.size());
    for (const auto & [value, type] : elements)
    {
        if (value->isNull() || !isListElementConvertedAsBySet(expression_type, type))
            return {};
        auto converted = tryConvertFieldToTypeExact(*value, *expression_type, type.get());
        if (converted.isNull())
            return {};
        result.values.push_back(std::move(converted));
    }
    removeRepeatedValuesOfList(result.values);
    return result;
}

/// Whether `value op constant` holds for a filter of comparisons with a constant in the type of the value.
static bool satisfiesComparisonFilter(const Field & value, const ComparisonFilterInfo & filter)
{
    const auto & constant = *filter.converted_value;
    switch (filter.function)
    {
    case ComparisonFunction::EQUALS:
        return accurateEquals(value, constant);
    case ComparisonFunction::NOT_EQUALS:
        return !accurateEquals(value, constant);
    case ComparisonFunction::LESS:
        return accurateLess(value, constant);
    case ComparisonFunction::LESS_OR_EQUALS:
        return accurateLessOrEqual(value, constant);
    case ComparisonFunction::GREATER:
        return accurateLess(constant, value);
    case ComparisonFunction::GREATER_OR_EQUALS:
        return accurateLessOrEqual(constant, value);
    }
    UNREACHABLE();
}

/// Rebuild the `original_node` of a filter after its `function` has been changed (e.g. by strengthening).
/// Preserves the original argument order.
static void rebuildComparisonNode(ComparisonFilterInfo & filter, const ContextPtr & context)
{
    auto * orig = filter.original_node->as<FunctionNode>();
    chassert(orig);
    auto orig_args = orig->getArguments().getNodes();
    bool constant_on_left = orig_args[0]->as<ConstantNode>() != nullptr;
    auto output_func = constant_on_left ? flipComparisonFunction(filter.function) : filter.function;
    auto func_name = comparisonFunctionToName(output_func);

    QueryTreeNodes new_args = std::move(orig_args);
    if (filter.constant_rewritten)
    {
        chassert(filter.converted_value.has_value());
        const size_t constant_idx = constant_on_left ? 0 : 1;
        new_args[constant_idx] = std::make_shared<ConstantNode>(*filter.converted_value);
    }

    auto new_node = std::make_shared<FunctionNode>(func_name);
    new_node->markAsOperator();
    new_node->getArguments().getNodes() = std::move(new_args);
    resolveOrdinaryFunctionNodeByName(*new_node, func_name, context);
    filter.original_node = std::move(new_node);
}

/// Whether `next` is the integer after `value`. The constants of a filter are `Int64` or `UInt64` for the types up to 64 bits.
static bool isNextInteger(const Field & value, const Field & next)
{
    const auto to_wide_integer = [](const Field & field) -> std::optional<Int128>
    {
        if (field.getType() == Field::Types::UInt64)
            return static_cast<Int128>(field.safeGet<UInt64>());
        if (field.getType() == Field::Types::Int64)
            return static_cast<Int128>(field.safeGet<Int64>());
        return std::nullopt;
    };

    const auto wide_value = to_wide_integer(value);
    const auto wide_next = to_wide_integer(next);
    return wide_value && wide_next && *wide_value + 1 == *wide_next;
}

/// Whether the filters have two strict bounds with no integer between them, as in `x > 1 AND x < 2`, for an expression
/// whose values are integers: a number, a date, a time in seconds, an enum. No value passes such filters.
static bool hasEmptyIntegerRange(const DataTypePtr & expression_type, const std::vector<ComparisonFilterInfo> & range_filters)
{
    const WhichDataType which(removeLowCardinality(expression_type));
    if (!which.isNativeInteger() && !which.isDateOrDate32() && !which.isDateTime() && !which.isEnum())
        return false;

    for (const auto & lower : range_filters)
    {
        if (lower.function != ComparisonFunction::GREATER || !lower.converted_value)
            continue;
        for (const auto & upper : range_filters)
            if (upper.function == ComparisonFunction::LESS && upper.converted_value && isNextInteger(*lower.converted_value, *upper.converted_value))
                return true;
    }
    return false;
}

/// NOLINTNEXTLINE(bugprone-return-const-ref-from-parameter)
static const QueryTreeNodePtr & getComparisonFilterExpressionNode(const QueryTreeNodePtr & expression) { return expression; }
static const QueryTreeNodePtr & getComparisonFilterExpressionNode(const QueryTreeNodePtrWithLocalHash & expression) { return expression.node; }

/// Insert a new comparison filter for `expression` into `filter_map`.
/// Performs type conversion; with `enable_pruning` also boundary folding and comparison against
/// every existing filter for the expression, otherwise only against the first `equals` seen.
/// Returns ALWAYS_FALSE if a contradiction is found, ALWAYS_TRUE if the condition holds
/// for the column type or is implied by existing filters, or ADDED otherwise.
/// `expression` is a precomputed key, or a node that is hashed only when `filter_map` is accessed.
template <typename Expression>
NO_SANITIZE_UNSIGNED_OVERFLOW
static AddComparisonFilterResult addComparisonFilter(
    ComparisonFilterMap & filter_map,
    const Expression & expression,
    ComparisonFilterInfo new_filter,
    bool enable_pruning,
    const ContextPtr & context)
{
    /// A comparison with a nullable result is ambiguous under NULL and must not be pruned or folded;
    /// keep it as-is. Test the comparison node's result type, not the raw operand type, so nested and
    /// carrier-hidden nullability (e.g. `LowCardinality(Nullable)`, `Dynamic`, `Variant`) is caught.
    if (isNullableOrLowCardinalityNullable(new_filter.original_node->getResultType()))
    {
        filter_map[expression].opaque_filters.push_back(std::move(new_filter));
        return AddComparisonFilterResult::ADDED;
    }

    /// Step 1: convert the constant to the column's type for uniform comparison.
    const auto & raw_type = getComparisonFilterExpressionNode(expression)->getResultType();
    auto expr_type = removeLowCardinality(raw_type);

    /// A converted constant is not an exact orderable point for a `Variant` expression, so it must not
    /// drive pruning. Staying opaque also vetoes the global fold-to-false collapse.
    if (anyInTypeTree(*expr_type, [](const IDataType & type) { return isVariant(type); }))
    {
        filter_map[expression].opaque_filters.push_back(std::move(new_filter));
        return AddComparisonFilterResult::ADDED;
    }

    new_filter.converted_value = tryConvertToColumnType(new_filter.constant_node, expr_type, context);

    /// Step 2: for integer columns, try boundary folding / float-literal rewriting.
    if (enable_pruning)
    {
        if (auto result = tryFoldBoundaryOrRewriteFloatForIntColumn(new_filter, expr_type))
            return *result;
    }

    auto & filters = filter_map[expression];

    auto is_nan_field = [](const Field & f)
    { return f.getType() == Field::Types::Float64 && isNaN(f.safeGet<Float64>()); };

    /// Non-lossless conversions and NaN constants never interact (`compareComparisonFilters`
    /// yields NONE for them), so keep them aside as-is.
    if (!new_filter.converted_value || is_nan_field(*new_filter.converted_value))
    {
        filters.opaque_filters.push_back(std::move(new_filter));
        return AddComparisonFilterResult::ADDED;
    }

    if (!enable_pruning)
    {
        auto result = AddComparisonFilterResult::ADDED;
        if (new_filter.function == ComparisonFunction::EQUALS)
        {
            if (filters.first_equals_position)
            {
                if (compareComparisonFilters(filters.opaque_filters[*filters.first_equals_position], new_filter)
                    == ValueComparisonResult::ALWAYS_FALSE)
                    result = AddComparisonFilterResult::ALWAYS_FALSE;
            }
            else
                filters.first_equals_position = filters.opaque_filters.size();
        }
        filters.opaque_filters.push_back(std::move(new_filter));
        return result;
    }

    /// A filter that replaces others takes the earliest of their slots, ahead of the operands they may guard.
    auto take_slot = [&new_filter](const ComparisonFilterInfo & removed)
    {
        new_filter.original_index = std::min(new_filter.original_index, removed.original_index);
    };

    /// Step 3: compare against the existing equals/range filters.
    auto & range_filters = filters.range_filters;
    for (size_t i = 0; i < range_filters.size(); ++i)
    {
        auto result = compareComparisonFilters(range_filters[i], new_filter);
        switch (result)
        {
        case ValueComparisonResult::PRUNE_LEFT:
            take_slot(range_filters[i]);
            range_filters.erase(range_filters.begin() + static_cast<std::ptrdiff_t>(i));
            --i;
            break;
        case ValueComparisonResult::PRUNE_RIGHT:
            return AddComparisonFilterResult::ALWAYS_TRUE;
        case ValueComparisonResult::STRENGTHEN_LEFT:
        {
            range_filters[i].function = strengthenComparison(range_filters[i].function);
            rebuildComparisonNode(range_filters[i], context);

            /// The tightened bound may now contradict the other stored range
            /// (e.g. `a <= 3 AND a >= 3 AND a != 3` must fold to false).
            for (size_t j = 0; j < range_filters.size(); ++j)
            {
                if (j == i)
                    continue;
                auto recheck = compareComparisonFilters(range_filters[j], range_filters[i]);
                if (recheck == ValueComparisonResult::ALWAYS_FALSE)
                    return AddComparisonFilterResult::ALWAYS_FALSE;
                /// Only an opposite-direction range can coexist here, and tightening does not
                /// change the direction, so the verdict is either ALWAYS_FALSE or NONE.
                chassert(recheck == ValueComparisonResult::NONE);
            }
            return AddComparisonFilterResult::ALWAYS_TRUE;
        }
        case ValueComparisonResult::STRENGTHEN_RIGHT:
            new_filter.function = strengthenComparison(new_filter.function);
            rebuildComparisonNode(new_filter, context);
            take_slot(range_filters[i]);
            range_filters.erase(range_filters.begin() + static_cast<std::ptrdiff_t>(i));
            --i;
            break;
        case ValueComparisonResult::ALWAYS_FALSE:
            return AddComparisonFilterResult::ALWAYS_FALSE;
        case ValueComparisonResult::NONE:
            break;
        }
    }

    auto & not_equals_filters = filters.not_equals_filters;
    Field key = canonicalizeNotEqualsKey(*new_filter.converted_value, expr_type);
    auto erase_not_equals = [&](auto first, auto last)
    {
        for (auto it = first; it != last; ++it)
            take_slot(it->second);
        not_equals_filters.erase(first, last);
    };

    /// notEquals interact only through exact duplicates: one lookup replaces the pairwise scan,
    /// which was quadratic for long `x != c1 AND x != c2 ...` chains.
    if (new_filter.function == ComparisonFunction::NOT_EQUALS)
    {
        auto [it, inserted] = not_equals_filters.try_emplace(std::move(key), std::move(new_filter));
        if (!inserted)
            return AddComparisonFilterResult::ALWAYS_TRUE;
        return AddComparisonFilterResult::ADDED;
    }

    /// An equals/range filter prunes the notEquals values it makes redundant via ordered erase,
    /// touching each stored value at most once overall.
    if (new_filter.function == ComparisonFunction::EQUALS)
    {
        /// `expr = c AND expr != c` is always false; any other `expr != v` is implied.
        if (not_equals_filters.contains(key))
            return AddComparisonFilterResult::ALWAYS_FALSE;
        erase_not_equals(not_equals_filters.begin(), not_equals_filters.end());
    }
    else
    {
        switch (new_filter.function)
        {
        case ComparisonFunction::LESS:
            /// `expr < c` makes `expr != v` redundant for all v >= c; similar below.
            erase_not_equals(not_equals_filters.lower_bound(key), not_equals_filters.end());
            break;
        case ComparisonFunction::LESS_OR_EQUALS:
            erase_not_equals(not_equals_filters.upper_bound(key), not_equals_filters.end());
            /// `expr != c AND expr <= c` tightens to `expr < c`.
            if (auto it = not_equals_filters.find(key); it != not_equals_filters.end())
            {
                new_filter.function = strengthenComparison(new_filter.function);
                rebuildComparisonNode(new_filter, context);
                take_slot(it->second);
                not_equals_filters.erase(it);
            }
            break;
        case ComparisonFunction::GREATER:
            erase_not_equals(not_equals_filters.begin(), not_equals_filters.upper_bound(key));
            break;
        case ComparisonFunction::GREATER_OR_EQUALS:
            erase_not_equals(not_equals_filters.begin(), not_equals_filters.lower_bound(key));
            if (auto it = not_equals_filters.find(key); it != not_equals_filters.end())
            {
                new_filter.function = strengthenComparison(new_filter.function);
                rebuildComparisonNode(new_filter, context);
                take_slot(it->second);
                not_equals_filters.erase(it);
            }
            break;
        default:
            UNREACHABLE();
        }
    }

    range_filters.push_back(std::move(new_filter));
    return AddComparisonFilterResult::ADDED;
}

using IndexedNode = std::pair<size_t, QueryTreeNodePtr>;
using IndexedNodes = std::vector<IndexedNode>;

/// Convert surviving notEquals chains to NOT IN when the chain is long enough.
/// Output is appended to `output` with original indices for deterministic sorting.
static void convertNotEqualsChainToNotIn(
    QueryTreeNodePtrWithLocalHashMap<IndexedNodes> & node_to_not_equals_functions,
    IndexedNodes & output,
    const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    for (auto & [expression, not_equals_entries] : node_to_not_equals_functions)
    {
        if (not_equals_entries.size() < settings[Setting::optimize_min_inequality_conjunction_chain_length]
            && !expression.node->getResultType()->lowCardinality())
        {
            std::move(not_equals_entries.begin(), not_equals_entries.end(), std::back_inserter(output));
            continue;
        }

        /// `notIn` rejects arguments with a dynamic structure outright, and resolving the function is
        /// what would throw, so this must be checked before building it.
        if (expression.node->getResultType()->hasDynamicStructure())
        {
            std::move(not_equals_entries.begin(), not_equals_entries.end(), std::back_inserter(output));
            continue;
        }

        /// `transform_null_in` renames the `in` family during resolution, which every pass runs after.
        const auto not_in_function_name
            = getInFunctionNameForPassCreatedNode("notIn", expression.node->getResultType(), context);
        if (!not_in_function_name)
        {
            std::move(not_equals_entries.begin(), not_equals_entries.end(), std::back_inserter(output));
            continue;
        }

        const auto expr_type = removeLowCardinality(expression.node->getResultType());

        size_t min_index = not_equals_entries.front().first;
        Tuple args;
        args.reserve(not_equals_entries.size());
        DataTypes tuple_element_types;
        tuple_element_types.reserve(not_equals_entries.size());
        bool all_constants_convert_losslessly = true;
        for (auto & [idx, not_equals] : not_equals_entries)
        {
            min_index = std::min(min_index, idx);
            const auto * not_equals_function = not_equals->as<FunctionNode>();
            chassert(not_equals_function && not_equals_function->getFunctionName() == "notEquals");

            const auto & not_equals_arguments = not_equals_function->getArguments().getNodes();
            const auto * literal = not_equals_arguments[1]->as<ConstantNode>();
            if (!literal)
            {
                literal = not_equals_arguments[0]->as<ConstantNode>();
                chassert(literal);
            }

            args.push_back(literal->getValue());
            tuple_element_types.push_back(literal->getResultType());

            /// The set converts each element to the expression's type, while the comparison it
            /// replaces is evaluated in the wider of the two: a lossy conversion makes them disagree.
            if (!tryConvertToColumnType(literal, expr_type, context))
                all_constants_convert_losslessly = false;
        }

        if (!all_constants_convert_losslessly)
        {
            std::move(not_equals_entries.begin(), not_equals_entries.end(), std::back_inserter(output));
            continue;
        }

        /// Carry the resolved constant types over: deriving them from the `Field` values instead
        /// would collapse `DateTime` to `UInt32`, an Enum to its underlying integer and so on, and
        /// the resulting `notIn` would compare different values than the notEquals it replaces.
        auto rhs_node = std::make_shared<ConstantNode>(std::move(args), make_intrusive<DataTypeTuple>(std::move(tuple_element_types)));

        auto not_in_function = std::make_shared<FunctionNode>(*not_in_function_name);
        not_in_function->markAsOperator();

        QueryTreeNodes not_in_arguments;
        not_in_arguments.reserve(2);
        not_in_arguments.push_back(expression.node);
        not_in_arguments.push_back(std::move(rhs_node));

        not_in_function->getArguments().getNodes() = std::move(not_in_arguments);
        not_in_function->resolveAsFunction(FunctionFactory::instance().get(*not_in_function_name, context));

        /// `notIn` may be nullable where the notEquals it replaces was not (a Variant expression
        /// resolves through the variant adaptor to Nullable(UInt8)). Ancestors already captured the
        /// old type, so keep the original notEquals chain instead of changing it.
        if (removeLowCardinality(not_in_function->getResultType())->isNullable())
        {
            std::move(not_equals_entries.begin(), not_equals_entries.end(), std::back_inserter(output));
            continue;
        }

        output.emplace_back(min_index, std::move(not_in_function));
    }
}

struct CommonExpressionExtractionResult
{
    // new_node: if the new node is not empty, then it contains the new node, otherwise nullptr
    // common_expressions: the extracted common expressions. The new expressions can be created
    // as the conjunction of new_node and the nodes in common_expressions. It is guaranteed that
    // the common expressions are deduplicated.
    // Examples:
    //   Input: (A & B & C) | (A & D & E)
    //   Result: new_node = (B & C) | (D & E), common_expressions = {A}
    //
    //   Input: (A & B) | (A & B)
    //   Result: new_node = nullptr, common_expressions = {A, B}
    //
    //   This is a special case: A & B & C is a subset of A & B, thus the conjunction of extracted
    //   expressions is equivalent with the passed-in expression, we have to discard C. With C the
    //   new expression would be more restrictive.
    //   Input: (A & B) | (A & B & C)
    //   Result: new_node = nullptr, common_expressions = {A, B}
    QueryTreeNodePtr new_node;
    QueryTreeNodes common_expressions;
    // The first `leading_common_expressions` of `common_expressions` start every disjunct, in this order.
    size_t leading_common_expressions = 0;
};

/// True if an element of `nodes` absent from `kept` contains `arrayJoin`.
/// Dropping such an element from a filter also drops the rows its `arrayJoin` produces.
static bool hasArrayJoinOutside(const QueryTreeNodePtrWithLocalHashSet & nodes, const QueryTreeNodePtrWithLocalHashSet & kept)
{
    return std::ranges::any_of(nodes, [&kept](const auto & node) { return !kept.contains(node) && hasFunctionNode(node.node, "arrayJoin"); });
}

// Optimize disjuctions by extracting common expressions in disjuncts.
// Example: A or B or (B and C)
// Result: A or B
static std::optional<CommonExpressionExtractionResult> tryExtractCommonExpressionsInDisjunction(
    const QueryTreeNodes & disjuncts, CommonExpressionKeys & keys, const ContextPtr & context)
{
    std::vector<QueryTreeNodePtrWithLocalHashSet> disjunct_sets;
    disjunct_sets.reserve(disjuncts.size());
    for (const auto & disjunct : disjuncts)
    {
        QueryTreeNodePtrWithLocalHashSet disjunct_set;

        auto * disjunct_function = disjunct->as<FunctionNode>();
        if (disjunct_function != nullptr && disjunct_function->getFunctionName() == "and")
        {
            for (const auto & argument : disjunct_function->getArguments())
                disjunct_set.insert(keys(argument));
        }
        else
        {
            disjunct_set.insert(keys(disjunct));
        }
        disjunct_sets.emplace_back(std::move(disjunct_set));
    }

    std::vector<bool> should_keep(disjuncts.size(), true);
    size_t removed = 0;

    for (size_t i = 0; i < disjuncts.size(); ++i)
    {
        if (!should_keep[i])
            continue;

        const auto & current_set = disjunct_sets[i];
        for (size_t j = 0; j < disjuncts.size(); ++j)
        {
            if (i == j || !should_keep[j])
                continue;

            bool is_subset = true;
            for (auto const & elem : current_set)
            {
                if (!disjunct_sets[j].contains(elem))
                {
                    is_subset = false;
                    break;
                }
            }

            if (is_subset && !hasArrayJoinOutside(disjunct_sets[j], current_set))
            {
                should_keep[j] = false;
                ++removed;
            }
        }
    }

    if (removed == 0)
        return {};

    if (removed == disjuncts.size() - 1)
    {
        for (size_t i = 0; i < disjuncts.size(); ++i)
        {
            if (should_keep[i])
                return CommonExpressionExtractionResult{ .new_node = nullptr, .common_expressions = { disjuncts[i] } };
        }
    }

    QueryTreeNodes new_disjuncts;
    new_disjuncts.reserve(disjuncts.size() - removed);
    for (size_t i = 0; i < disjuncts.size(); ++i)
    {
        if (should_keep[i])
            new_disjuncts.emplace_back(disjuncts[i]);
    }

    auto new_or_node = std::make_shared<FunctionNode>("or");
    new_or_node->markAsOperator();
    new_or_node->getArguments().getNodes() = std::move(new_disjuncts);

    resolveOrdinaryFunctionNodeByName(*new_or_node, "or", context);
    return CommonExpressionExtractionResult{ .new_node = new_or_node, .common_expressions = {} };
}

static std::optional<CommonExpressionExtractionResult> tryExtractCommonExpressions(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    auto * or_node = node->as<FunctionNode>();
    if (!or_node || or_node->getFunctionName() != "or")
        return {}; // the optimization can only be done on or nodes

    auto flattened_or_node = getFlattenedLogicalExpression(*or_node, context);
    if (flattened_or_node)
        or_node = flattened_or_node.get();

    auto & or_argument_nodes = or_node->getArguments().getNodes();

    /// An `or` with a single argument can reach this point: when an argument has the type `Nothing`,
    /// function resolution short-circuits the return type before the "at least 2 arguments" check
    /// runs, so e.g. `JOIN ... ON or(t1.c0 = a0)`, where `a0` aliases an empty array from
    /// `ARRAY JOIN`, resolves successfully. There is nothing to extract from such a node.
    if (or_argument_nodes.size() < 2)
        return {};

    CommonExpressionKeys keys;
    bool first_argument = true;
    QueryTreeNodePtrWithLocalHashSet common_exprs_set;
    QueryTreeNodes common_exprs;
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr> flattened_ands;

    for (auto & maybe_and_node : or_argument_nodes)
    {
        auto * and_node = maybe_and_node->as<FunctionNode>();
        if (!and_node || and_node->getFunctionName() != "and")
        {
            // There are no common expressions, but we can try to optimize disjuncts
            return tryExtractCommonExpressionsInDisjunction(or_argument_nodes, keys, context);
        }

        auto flattened_and_node = getFlattenedLogicalExpression(*and_node, context);
        if (flattened_and_node)
        {
            flattened_ands.emplace(maybe_and_node, flattened_and_node);
            and_node = flattened_and_node.get();
        }

        if (first_argument)
        {
            auto & current_arguments = and_node->getArguments().getNodes();
            common_exprs.reserve(current_arguments.size());

            for (auto & and_argument : current_arguments)
                insertIfNotPresentInSet(common_exprs_set, common_exprs, keys(and_argument));

            first_argument = false;
        }
        else
        {
            QueryTreeNodePtrWithLocalHashSet new_common_exprs_set;
            QueryTreeNodes new_common_exprs;

            for (auto & and_argument : and_node->getArguments())
            {
                auto it = common_exprs_set.find(keys(and_argument));
                if (it == common_exprs_set.end())
                    continue;
                /// A factored hint stays implied only if every copy is, so keep a copy that is not.
                insertIfNotPresentInSet(new_common_exprs_set, new_common_exprs, keys(isImpliedIndexHint(and_argument) ? it->node : and_argument));
            }

            common_exprs_set = std::move(new_common_exprs_set);
            common_exprs = std::move(new_common_exprs);

            if (common_exprs.empty())
            {
                // There are no common expressions, but we can try to optimize disjuncts
                return tryExtractCommonExpressionsInDisjunction(or_argument_nodes, keys, context);
            }
        }
    }

    chassert(!common_exprs.empty());

    QueryTreeNodePtrWithLocalHashSet new_or_arguments_set;
    QueryTreeNodes new_or_arguments;
    bool has_completely_extracted_and_expression = false;

    for (const auto & original_or_argument : or_argument_nodes)
    {
        auto it = flattened_ands.find(original_or_argument);
        const auto & or_argument = it != flattened_ands.end() ? it->second : original_or_argument;

        // Avoid changing the original tree, it might be used later
        const auto & and_node = or_argument->as<FunctionNode &>();
        const auto & and_arguments = and_node.getArguments().getNodes();

        QueryTreeNodes filtered_and_arguments;
        filtered_and_arguments.reserve(and_arguments.size());
        std::copy_if(
            and_arguments.begin(),
            and_arguments.end(),
            std::back_inserter(filtered_and_arguments),
            [&common_exprs_set, &keys](const QueryTreeNodePtr & ptr) { return !common_exprs_set.contains(keys(ptr)); });

        if (filtered_and_arguments.empty())
        {
            has_completely_extracted_and_expression = true;
            continue;
        }
        else if (filtered_and_arguments.size() == 1)
        {
            insertIfNotPresentInSet(new_or_arguments_set, new_or_arguments, keys(filtered_and_arguments.front()));
        }
        else
        {
            auto new_and_node = std::make_shared<FunctionNode>("and");
            new_and_node->markAsOperator();
            new_and_node->getArguments().getNodes() = std::move(filtered_and_arguments);
            resolveOrdinaryFunctionNodeByName(*new_and_node, "and", context);

            insertIfNotPresentInSet(new_or_arguments_set, new_or_arguments, keys(new_and_node));
        }
    }

    // If all the arguments of the OR expression is eliminated or one argument is completely eliminated, there is no need for new node.
    if (new_or_arguments.empty() || has_completely_extracted_and_expression)
    {
        /// Discarding `new_or_arguments` also discards the rows of an `arrayJoin` inside one of them.
        if (std::ranges::any_of(new_or_arguments, [](const QueryTreeNodePtr & argument) { return hasFunctionNode(argument, "arrayJoin"); }))
            return {};
        return CommonExpressionExtractionResult{nullptr, std::move(common_exprs)};
    }

    // There are at least two arguments in the passed-in OR expression, thus we either completely eliminated at least one arguments, or there should be at least 2 remaining arguments.
    // The complete elimination is handled above, so at this point we can be sure there are at least 2 arguments.
    chassert(new_or_arguments.size() >= 2);

    /// The longest sequence of conditions that every disjunct starts with.
    auto get_and_arguments = [&flattened_ands](const QueryTreeNodePtr & original_or_argument) -> const QueryTreeNodes &
    {
        auto it = flattened_ands.find(original_or_argument);
        const auto & or_argument = it != flattened_ands.end() ? it->second : original_or_argument;
        return or_argument->as<FunctionNode &>().getArguments().getNodes();
    };
    const auto & first_and_arguments = get_and_arguments(or_argument_nodes.front());
    QueryTreeNodePtrWithLocalHashSet leading_exprs_set;
    for (size_t i = 0; i < first_and_arguments.size(); ++i)
    {
        const auto & leading_expr = keys(first_and_arguments[i]);
        bool starts_every_disjunct = std::ranges::all_of(or_argument_nodes, [&](const QueryTreeNodePtr & or_argument)
        {
            const auto & and_arguments = get_and_arguments(or_argument);
            return i < and_arguments.size() && keys(and_arguments[i]) == leading_expr;
        });
        if (!starts_every_disjunct)
            break;
        leading_exprs_set.insert(leading_expr);
    }

    auto leading_exprs_end = std::stable_partition(
        common_exprs.begin(), common_exprs.end(), [&](const QueryTreeNodePtr & expr) { return leading_exprs_set.contains(keys(expr)); });
    size_t leading_common_expressions = leading_exprs_end - common_exprs.begin();

    if (auto optimized_disjunction =  tryExtractCommonExpressionsInDisjunction(new_or_arguments, keys, context))
    {
        auto new_disjunction_node = optimized_disjunction->new_node ? optimized_disjunction->new_node : optimized_disjunction->common_expressions[0];
        return CommonExpressionExtractionResult{
            .new_node = std::move(new_disjunction_node),
            .common_expressions = std::move(common_exprs),
            .leading_common_expressions = leading_common_expressions};
    }

    auto new_or_node = std::make_shared<FunctionNode>("or");
    new_or_node->markAsOperator();
    new_or_node->getArguments().getNodes() = std::move(new_or_arguments);

    resolveOrdinaryFunctionNodeByName(*new_or_node, "or", context);

    return CommonExpressionExtractionResult{new_or_node, common_exprs, leading_common_expressions};
}

/// Rebuild the root of a logical operator as an `and` over `arguments`, converted to `result_type`.
/// A lone argument is still wrapped in `and(arg, 1)`, because the plain `_CAST(arg, UInt8)` below
/// would map values like `0.5` to `0` where the enclosing operator read them as true.
/// Returns nullptr when the result is not `Nothing` but `result_type` is: no value converts to `Nothing`.
static QueryTreeNodePtr buildAndNodeWithResultType(QueryTreeNodes arguments, const DataTypePtr & result_type, const ContextPtr & context)
{
    if (arguments.size() == 1 && arguments.front()->getResultType()->equals(*result_type))
        return std::move(arguments.front());

    if (arguments.size() == 1)
        arguments.push_back(std::make_shared<ConstantNode>(static_cast<UInt8>(1)));

    auto and_function_node = std::make_shared<FunctionNode>("and");
    and_function_node->markAsOperator();
    and_function_node->getArguments().getNodes() = std::move(arguments);
    and_function_node->resolveAsFunction(FunctionFactory::instance().get("and", context));

    QueryTreeNodePtr result = std::move(and_function_node);
    if (!result->getResultType()->equals(*result_type))
    {
        if (isNothing(result_type))
            return nullptr;
        result = buildCastFunction(result, result_type, context);
    }
    return result;
}

static void tryOptimizeCommonExpressionsInOr(QueryTreeNodePtr & node, const ContextPtr & context)
{
    [[maybe_unused]] auto * root_node = node->as<FunctionNode>();
    chassert(root_node && root_node->getFunctionName() == "or");

    if (auto maybe_result = tryExtractCommonExpressions(node, context); maybe_result.has_value())
    {
        auto & result = *maybe_result;
        QueryTreeNodes new_root_arguments = std::move(result.common_expressions);
        if (result.new_node != nullptr)
            new_root_arguments.push_back(std::move(result.new_node));

        if (auto new_node = buildAndNodeWithResultType(std::move(new_root_arguments), node->getResultType(), context))
            node = std::move(new_node);
    }
}

static void tryOptimizeCommonExpressionsInAnd(QueryTreeNodePtr & node, const ContextPtr & context)
{
    auto * root_node = node->as<FunctionNode>();
    chassert(root_node && root_node->getFunctionName() == "and");

    QueryTreeNodePtrWithLocalHashSet new_top_level_arguments_set;
    QueryTreeNodes new_top_level_arguments;

    auto insert_possible_new_top_level_arg = [&new_top_level_arguments_set, &new_top_level_arguments](QueryTreeNodePtr node_to_insert)
    {
        insertIfNotPresentInSet(new_top_level_arguments_set, new_top_level_arguments, QueryTreeNodePtrWithLocalHash(std::move(node_to_insert)));
    };
    auto extracted_something = false;

    for (const auto & argument : root_node->getArguments())
    {
        if (auto maybe_result = tryExtractCommonExpressions(argument, context))
        {
            extracted_something = true;
            auto & result = *maybe_result;
            auto & common_expressions = result.common_expressions;
            for (size_t i = 0; i < result.leading_common_expressions; ++i)
                insert_possible_new_top_level_arg(std::move(common_expressions[i]));
            if (result.new_node != nullptr)
                insert_possible_new_top_level_arg(std::move(result.new_node));
            for (size_t i = result.leading_common_expressions; i < common_expressions.size(); ++i)
                insert_possible_new_top_level_arg(std::move(common_expressions[i]));
        }
        else
        {
            insert_possible_new_top_level_arg(argument);
        }
    }

    if (!extracted_something)
        return;

    if (auto new_node = buildAndNodeWithResultType(std::move(new_top_level_arguments), node->getResultType(), context))
        node = std::move(new_node);
}

static void tryOptimizeCommonExpressions(QueryTreeNodePtr & node, FunctionNode& function_node, const ContextPtr & context)
{
    chassert(node.get() == &function_node);
    if (function_node.getFunctionName() == "or")
        tryOptimizeCommonExpressionsInOr(node, context);
    else if (function_node.getFunctionName() == "and")
        tryOptimizeCommonExpressionsInAnd(node, context);
}


/// Visitor that optimizes logical expressions _only_ in JOIN ON section
class JoinOnLogicalExpressionOptimizerVisitor : public InDepthQueryTreeVisitorWithContext<JoinOnLogicalExpressionOptimizerVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<JoinOnLogicalExpressionOptimizerVisitor>;

    explicit JoinOnLogicalExpressionOptimizerVisitor(const JoinNode & join_node_, ContextPtr context)
        : Base(std::move(context))
        , join_node(join_node_)
    {}

    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr &)
    {
        /** Optimization can change the value of some expression from NULL to FALSE.
          * For example:
          * when `a` is `NULL`, the expression `a = b AND a IS NOT NULL` returns `NULL`
          * and it will be optimized to `a = b`, which returns `FALSE`.
          * This is valid for JOIN ON condition and for the functions `AND`/`OR` inside it.
          * (When we replace `AND`/`OR` operands from `NULL` to `FALSE`, the result value can also change only from `NULL` to `FALSE`)
          * However, in the general case, the result can be wrong.
          * For example, for NOT: `NOT NULL` is `NULL`, but `NOT FALSE` is `TRUE`.
          * Therefore, optimize only top-level expression or expressions inside `AND`/`OR`.
          */
        if (const auto * function_node = parent->as<FunctionNode>())
        {
            const auto & func_name = function_node->getFunctionName();
            return func_name == "or" || func_name == "and";
        }
        return parent->getNodeType() == QueryTreeNodeType::LIST;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        /** Alias to expression in JOIN ON section may be used in SELECT.
          * Optimization that is safe for JOIN ON may not be safe for SELECT, for example:
          * Values `NULL` and `false` are not equivalent in SELECT, so we cannot change type from Nullable(UInt8) to UInt8 there, while it's valid for `JOIN ON`.
          * Also, operator <=> can be used in JOIN ON, but not in SELECT, so we need to keep original expression `a = b OR isNull(a) AND isNull(b) there.
          *
          * FIXME: May be removed after https://github.com/ClickHouse/ClickHouse/pull/66143
          */
        if (node.use_count() > 1)
            node = node->clone();

        auto * function_node = node->as<FunctionNode>();

        QueryTreeNodePtr new_node = nullptr;
        if (function_node && function_node->getFunctionName() == "or")
            new_node = tryOptimizeJoinOnNulls(function_node->getArguments().getNodes(), getContext());
        else
            new_node = tryOptimizeJoinOnNulls({node}, getContext());

        if (new_node)
        {
            need_rerun_resolve |= !new_node->getResultType()->equals(*node->getResultType());
            node = new_node;
        }
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();

        if (!function_node)
            return;

        if (need_rerun_resolve)
            rerunFunctionResolve(function_node, getContext());

        // The optimization only makes sense on the top level
        if (node != join_node.getJoinExpression() || !getSettings()[Setting::optimize_extract_common_expressions])
            return;

        tryOptimizeCommonExpressions(node, *function_node, getContext());
    }

private:
    const JoinNode & join_node;
    bool need_rerun_resolve = false;

    /// Returns optimized node or nullptr if nothing have been changed
    QueryTreeNodePtr tryOptimizeJoinOnNulls(const QueryTreeNodes & nodes, const ContextPtr & context)
    {
        QueryTreeNodes or_operands;
        or_operands.reserve(nodes.size());

        /// Indices of `equals` or `isNotDistinctFrom` functions in the vector above
        std::vector<size_t> equals_functions_indices;

        /** Map from `isNull` argument to indices of operands that contains that `isNull` functions
          * `a = b OR (a IS NULL AND b IS NULL) OR (a IS NULL AND c IS NULL)`
          * will be mapped to
          * {
          *     a => [(a IS NULL AND b IS NULL), (a IS NULL AND c IS NULL)]
          *     b => [(a IS NULL AND b IS NULL)]
          *     c => [(a IS NULL AND c IS NULL)]
          * }
          * Then for each equality a = b we can check if we have operand (a IS NULL AND b IS NULL)
          */
        QueryTreeNodePtrWithLocalHashMap<std::vector<size_t>> is_null_argument_to_indices;

        bool is_anything_changed = false;

        for (const auto & node : nodes)
        {
            if (isBooleanConstant(node, false))
            {
                /// Remove false constants from OR
                is_anything_changed = true;
                continue;
            }

            or_operands.push_back(node);
            auto * argument_function = node->as<FunctionNode>();
            if (!argument_function)
                continue;

            const auto & func_name = argument_function->getFunctionName();
            if (func_name == "equals" || func_name == "isNotDistinctFrom")
            {
                if (isTwoArgumentsFromDifferentSides(*argument_function, join_node))
                    equals_functions_indices.push_back(or_operands.size() - 1);
            }
            else if (func_name == "and")
            {
                const auto & and_arguments = argument_function->getArguments().getNodes();

                QueryTreeNodePtr is_null_lhs_arg;
                QueryTreeNodePtr is_null_rhs_arg;
                if (matchIsNullOfTwoArgs(and_arguments, is_null_lhs_arg, is_null_rhs_arg))
                {
                    is_null_argument_to_indices[is_null_lhs_arg].push_back(or_operands.size() - 1);
                    is_null_argument_to_indices[is_null_rhs_arg].push_back(or_operands.size() - 1);
                    continue;
                }

                /// Expression `a = b AND (a IS NOT NULL) AND true AND (b IS NOT NULL)` we can be replaced with `a = b`
                /// Even though this expression are not equivalent (first is NULL on NULLs, while second is FALSE),
                /// it is still correct since for JOIN ON condition NULL is treated as FALSE
                if (const auto & equals_function = findEqualsFunction(and_arguments))
                {
                    const auto & equals_arguments = equals_function->as<FunctionNode>()->getArguments().getNodes();
                    /// Expected isNotNull arguments. Left empty when the join's null-key map does not
                    /// exclude a key's NULLs, which keeps such a guard while still dropping true constants.
                    QueryTreeNodePtrWithLocalHashSet allowed_arguments;
                    if (joinExcludesNullKeysOf(equals_arguments[0]->getResultType())
                        && joinExcludesNullKeysOf(equals_arguments[1]->getResultType()))
                    {
                        allowed_arguments.insert(QueryTreeNodePtrWithLocalHash(std::make_shared<ListNode>(QueryTreeNodes{equals_arguments[0]})));
                        allowed_arguments.insert(QueryTreeNodePtrWithLocalHash(std::make_shared<ListNode>(QueryTreeNodes{equals_arguments[1]})));
                    }

                    bool can_be_optimized = true;
                    for (const auto & and_argument : and_arguments)
                    {
                        if (and_argument.get() == equals_function.get())
                            continue;

                        if (isOnlyConjunctionOfFunctions(and_argument, "isNotNull", allowed_arguments))
                            continue;

                        can_be_optimized = false;
                        break;
                    }

                    if (can_be_optimized)
                    {
                        is_anything_changed = true;
                        or_operands.pop_back();
                        or_operands.push_back(equals_function);
                        if (isTwoArgumentsFromDifferentSides(equals_function->as<FunctionNode &>(), join_node))
                            equals_functions_indices.push_back(or_operands.size() - 1);
                    }
                }
            }
        }

        /// OR operands that are changed to and needs to be re-resolved
        std::unordered_set<size_t> arguments_to_reresolve;

        for (size_t equals_function_idx : equals_functions_indices)
        {
            const auto * equals_function = or_operands[equals_function_idx]->as<FunctionNode>();

            /// For a = b we are looking for all expressions `a IS NULL AND b IS NULL`
            const auto & argument_nodes = equals_function->getArguments().getNodes();
            const auto & lhs_is_null_parents = is_null_argument_to_indices[argument_nodes[0]];
            const auto & rhs_is_null_parents = is_null_argument_to_indices[argument_nodes[1]];
            std::unordered_set<size_t> operands_to_optimize;
            std::set_intersection(lhs_is_null_parents.begin(), lhs_is_null_parents.end(),
                                  rhs_is_null_parents.begin(), rhs_is_null_parents.end(),
                                  std::inserter(operands_to_optimize, operands_to_optimize.begin()));

            /// If we have `a = b OR (a IS NULL AND b IS NULL)` we can optimize it to `a <=> b`
            if (!operands_to_optimize.empty() && equals_function->getFunctionName() == "equals")
                arguments_to_reresolve.insert(equals_function_idx);

            for (size_t to_optimize_idx : operands_to_optimize)
            {
                /// Remove `a IS NULL AND b IS NULL`
                or_operands[to_optimize_idx] = nullptr;
                is_anything_changed = true;
            }
        }

        if (arguments_to_reresolve.empty() && !is_anything_changed)
            /// Nothing have been changed
            return nullptr;

        auto and_function_resolver = FunctionFactory::instance().get("and", context);
        auto strict_equals_function_resolver = FunctionFactory::instance().get("isNotDistinctFrom", context);

        QueryTreeNodes new_or_operands;
        for (size_t i = 0; i < or_operands.size(); ++i)
        {
            if (arguments_to_reresolve.contains(i))
            {
                const auto * function = or_operands[i]->as<FunctionNode>();
                if (function->getFunctionName() == "equals")
                {
                    /// We should replace `a = b` with `a <=> b` because we removed checks for IS NULL
                    auto new_function = or_operands[i]->clone();
                    new_function->as<FunctionNode>()->resolveAsFunction(strict_equals_function_resolver);
                    new_or_operands.emplace_back(std::move(new_function));
                }
                else if (function->getFunctionName() == "and")
                {
                    const auto & and_arguments = function->getArguments().getNodes();
                    if (and_arguments.size() > 1)
                    {
                        auto new_function = or_operands[i]->clone();
                        new_function->as<FunctionNode>()->resolveAsFunction(and_function_resolver);
                        new_or_operands.emplace_back(std::move(new_function));
                    }
                    else if (and_arguments.size() == 1)
                    {
                        /// Replace AND with a single argument by the argument itself
                        new_or_operands.emplace_back(and_arguments[0]);
                    }
                }
                else
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function '{}'", function->getFunctionName());
            }
            else if (or_operands[i])
            {
                new_or_operands.emplace_back(std::move(or_operands[i]));
            }
        }

        if (new_or_operands.empty())
            return nullptr;

        if (new_or_operands.size() == 1)
            return new_or_operands[0];

        /// Rebuild OR function
        auto function_node = std::make_shared<FunctionNode>("or");
        function_node->markAsOperator();
        function_node->getArguments().getNodes() = std::move(new_or_operands);
        resolveOrdinaryFunctionNodeByName(*function_node, "or", context);
        return function_node;
    }
};

class LogicalExpressionOptimizerVisitor : public InDepthQueryTreeVisitorWithContext<LogicalExpressionOptimizerVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<LogicalExpressionOptimizerVisitor>;
    static constexpr bool collects_group_by_key_readers = true;

    enum class Mode : uint8_t
    {
        JOIN_ON_AND_COMPARE_CHAIN,
        OTHER_REWRITES,
    };

    LogicalExpressionOptimizerVisitor(ContextPtr context, Mode mode_)
        : Base(std::move(context))
        , mode(mode_)
        , and_compare_chain_max_hash_work(getSettings()[Setting::optimize_and_compare_chain_max_hash_work])
        , and_compare_chain_hash_work_start(getTreeHashWorkCounter())
    {}

    const Mode mode;

    /// Work budget of the compare-chain traversal, in nodes hashed by getTreeHash (its dominant cost).
    const size_t and_compare_chain_max_hash_work = 0;
    const size_t and_compare_chain_hash_work_start = 0;
    /// Hash work of lookups by keys tryOptimizeAndCompareChain already computed, counted as if each lookup hashed again.
    size_t and_compare_chain_reused_hash_work = 0;

    /// True once this query has hashed more than `and_compare_chain_max_hash_work` nodes (across all
    /// getTreeHash calls) since this visitor started. Used by tryOptimizeAndCompareChain to back off.
    /// A budget of 0 means unlimited, so the optimization is never stopped early.
    [[nodiscard]] bool andCompareChainHashBudgetExceeded() const
    {
        return and_compare_chain_max_hash_work != 0
            && getTreeHashWorkCounter() - and_compare_chain_hash_work_start + and_compare_chain_reused_hash_work
                > and_compare_chain_max_hash_work;
    }

    /// `and` nodes the compare chain appended conjuncts to, with their state before the first append.
    struct AndNodeBeforeCompareChain
    {
        size_t arguments_size;
        FunctionBasePtr function;
    };
    std::unordered_map<QueryTreeNodePtr, AndNodeBeforeCompareChain> and_nodes_before_compare_chain;

    /// All or nothing per query: equal copies of an expression (a SELECT alias and its GROUP BY key) must be rewritten alike.
    void revertAndCompareChainIfBudgetExceeded()
    {
        if (!andCompareChainHashBudgetExceeded())
            return;
        for (const auto & [node, before] : and_nodes_before_compare_chain)
        {
            auto & function_node = node->as<FunctionNode &>();
            function_node.getArguments().getNodes().resize(before.arguments_size);
            function_node.resolveAsFunction(before.function);
        }
        and_nodes_before_compare_chain.clear();
    }

    /// Memoized "this subtree contains a correlated subquery" bit, keyed by node identity.
    /// tryOptimizeAndCompareChain runs for every `and` node, and skipping a chain that holds a
    /// correlated subquery requires walking its subtree; without memoization a deeply nested AND
    /// chain would rescan the shared suffix at every level, making the guard quadratic and defeating
    /// the `optimize_and_compare_chain_max_hash_work` budget. The map keys are QueryTreeNodePtr
    /// (strong references), so cached nodes stay alive and their addresses cannot be reused by newly
    /// allocated nodes while the pass runs. This pass never introduces a correlated subquery, so a
    /// cached result stays valid for the rest of the traversal.
    std::unordered_map<QueryTreeNodePtr, bool> correlated_subquery_cache;

    bool subtreeContainsCorrelatedSubquery(const QueryTreeNodePtr & node)
    {
        if (auto it = correlated_subquery_cache.find(node); it != correlated_subquery_cache.end())
            return it->second;

        bool result = isCorrelatedQueryOrUnionNode(node);
        if (!result)
        {
            for (const auto & child : node->getChildren())
            {
                if (child && subtreeContainsCorrelatedSubquery(child))
                {
                    result = true;
                    break;
                }
            }
        }

        correlated_subquery_cache.emplace(node, result);
        return result;
    }

    /// Shared nodes (identifier resolve cache) are rewritten once, after their arguments, and every reference reuses the result.
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr> visited_nodes;

    /// Per enclosing query: the nodes that are kept as they are, since a rewrite can make an expression equal to a key.
    VectorWithMemoryTracking<UnorderedSetWithMemoryTracking<const IQueryTreeNode *>> nodes_keeping_redundant_equals;

    /// Per enclosing query: whether the nodes above include an expression that is filled in and has an `and` function,
    /// see `filledInExpressionsHaveAnd`.
    VectorWithMemoryTracking<bool> filled_in_expressions_have_and;

    /// The constants that `and` and `or` functions were replaced with.
    UnorderedSetWithMemoryTracking<QueryTreeNodePtr> folded_ands;

    /// The number of the subqueries around the node that are in a clause that is kept as it is written, see
    /// `nodes_keeping_redundant_equals`. Such a subquery is kept whole: a rewrite inside it changes the expression
    /// around it, which could then be equal to a filled-in key, or not equal to it anymore.
    /// The ON expressions of its joins are the exception. A join finds its keys in what the rewrites make of the
    /// expression (`a = b OR (isNull(a) AND isNull(b))`, `(a = b) = 1`, a key that is repeated in every disjunct), and
    /// an ASOF join refuses the expression as it is written. So they are rewritten as everywhere else.
    size_t kept_subquery_depth = 0;

    [[nodiscard]] bool isKeptAsWritten(const QueryTreeNodePtr & node) const
    {
        return (kept_subquery_depth > 0 && !is_join_expression)
            || (!nodes_keeping_redundant_equals.empty() && nodes_keeping_redundant_equals.back().contains(node.get()));
    }

    /// a conjunct over these can't leave ON, and full_sorting_merge rejects it there
    TableExpressionNodes preserved_join_tables;
    /// the join evaluates an input-less conjunct of ON with its left side
    bool join_left_side_preserved = false;
    /// The ON expression of a join is visited. A join takes its keys out of the operands of the expression, and some
    /// joins need them: an ASOF join its inequality, a table of the `Join` engine its keys. So the expression has
    /// to keep its operands: it is not a constant even if it cannot hold.
    bool is_join_expression = false;

    /// Whether the join may evaluate `node` with a preserved side: it reads a column of `preserved_join_tables` (constant folding in the
    /// join can drop every other column), or no column outside lambda and `indexHint` arguments, as the join evaluates that on the left.
    [[nodiscard]] bool mayReadPreservedJoinTables(const QueryTreeNodePtr & node) const
    {
        if (preserved_join_tables.empty())
            return false;

        bool reads_other_table = false;
        std::vector<const IQueryTreeNode *> nodes_to_process{node.get()};
        while (!nodes_to_process.empty())
        {
            const auto * current = nodes_to_process.back();
            nodes_to_process.pop_back();

            if (const auto * column = current->as<ColumnNode>())
            {
                auto source = column->getColumnSourceOrNull();
                if (source && source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
                    continue;
                if (std::ranges::contains(preserved_join_tables, source))
                    return true;
                reads_other_table = true;
            }
            else if (const auto * function = current->as<FunctionNode>())
            {
                if (function->getFunctionName() == "indexHint")
                    continue;
                for (const auto & argument : function->getArguments().getNodes())
                    nodes_to_process.push_back(argument.get());
            }
            else if (const auto * lambda = current->as<LambdaNode>())
            {
                nodes_to_process.push_back(lambda->getExpression().get());
            }
        }
        return !reads_other_table;
    }

    void visitWithPreservedJoinSides(QueryTreeNodePtr & node, TableExpressionNodes tables, bool left_side_preserved, bool is_join)
    {
        std::swap(preserved_join_tables, tables);
        std::swap(join_left_side_preserved, left_side_preserved);
        std::swap(is_join_expression, is_join);
        visit(node);
        std::swap(preserved_join_tables, tables);
        std::swap(join_left_side_preserved, left_side_preserved);
        std::swap(is_join_expression, is_join);
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        if (auto it = visited_nodes.find(child); it != visited_nodes.end())
        {
            child = it->second;
            return false;
        }

        /// a subquery is a separate query, the sides of a join around it do not apply
        if (isQueryOrUnionNode(child))
        {
            visitWithPreservedJoinSides(child, {}, false, false);
            return false;
        }

        const auto * join_node = parent->as<JoinNode>();
        if (!join_node || child != join_node->getJoinExpression())
            return true;

        TableExpressionNodes tables;
        bool left_side_preserved = false;
        /// semi join keeps only matched rows
        if (join_node->getStrictness() != JoinStrictness::Semi)
        {
            if (isLeftOrFull(join_node->getKind()))
                tables = extractTableExpressions(join_node->getLeftTableExpressionNodeTyped(), /*add_array_join=*/ true);
            if (isRightOrFull(join_node->getKind()))
                tables.append_range(extractTableExpressions(join_node->getRightTableExpressionNodeTyped(), /*add_array_join=*/ true));
            /// the planner may swap the sides of a GLOBAL RIGHT JOIN, see tryRewriteGlobalRightJoinAsLeftJoin
            left_side_preserved = isLeftOrFull(join_node->getKind())
                || (join_node->getKind() == JoinKind::Right && isGlobalJoin(*join_node, getSettings()));
        }

        visitWithPreservedJoinSides(child, std::move(tables), left_side_preserved, true);
        return false;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        /// The set of the query around a subquery has the subquery itself, and not what is inside it.
        if (isQueryOrUnionNode(node) && isKeptAsWritten(node))
            ++kept_subquery_depth;

        if (auto * query_node = node->as<QueryNode>())
        {
            /// The filled-in expressions of the query around a kept subquery are what its chains could become equal to.
            const bool outer_expressions_have_and
                = kept_subquery_depth > 0 && !filled_in_expressions_have_and.empty() && filled_in_expressions_have_and.back();
            nodes_keeping_redundant_equals.push_back(collectNodesReadingFilledInKeys(*query_node));
            filled_in_expressions_have_and.push_back(
                outer_expressions_have_and || (!nodes_keeping_redundant_equals.back().empty() && filledInExpressionsHaveAnd(*query_node)));
        }

        if (auto * join_node = node->as<JoinNode>())
        {
            /// Operator <=> is not supported outside of JOIN ON section
            if (mode == Mode::JOIN_ON_AND_COMPARE_CHAIN && join_node->hasJoinExpression())
            {
                JoinOnLogicalExpressionOptimizerVisitor join_on_visitor(*join_node, getContext());
                join_on_visitor.visit(join_node->getJoinExpression());
            }
            return;
        }

        if (mode == Mode::JOIN_ON_AND_COMPARE_CHAIN)
        {
            auto * function_node = node->as<FunctionNode>();
            if (function_node && function_node->getFunctionName() == "and" && getSettings()[Setting::optimize_and_compare_chain]
                && !chainReadsGroupByKey(*function_node, node))
            {
                /// A derived comparison is appended to the chain, and it can make an expression equal to a filled-in one,
                /// or not equal to it anymore: `x = y AND y = 1` with `x = 1` added to it is the key
                /// `x = y AND y = 1 AND x = 1`, and so is an expression around the chain. An expression that is equal to
                /// a filled-in one reads the filled-in value, so this changes the result. It needs a filled-in expression
                /// with an `and`: an expression with a chain is not equal to one without. So if there is one, the chains
                /// of the clauses after aggregation, the keys among them, are left as they are written. Otherwise the
                /// derivation is done: the hints it adds to HAVING are pushed below the aggregation.
                if (!isKeptAsWritten(node) || !filled_in_expressions_have_and.back())
                    tryOptimizeAndCompareChain(node);
            }
        }
    }

    void rewriteFunction(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();

        if (!function_node)
            return;

        /// also skips the redundant equals rewrite: (k = 1) and x must not become k and x
        if (chainReadsGroupByKey(*function_node, node))
            return;

        /// With filled-in keys every rewrite below can make an expression equal to a key, which then reads the filled-in
        /// value instead of computing its own: `x = 1 AND y = 1 AND x = 1` without its redundant comparison is the key
        /// `x = 1 AND y = 1`, and `x = 1 OR x = 2` as `x IN (1, 2)` is the key `x IN (1, 2)`.
        if (isKeptAsWritten(node))
            return;

        if (function_node->getFunctionName() == "or")
        {
            tryOptimizeOrCompareChain(node);
            if (node->getNodeType() == QueryTreeNodeType::CONSTANT)
                folded_ands.insert(node);
            /// Folded to a constant or to its only operand.
            function_node = node->as<FunctionNode>();
            if (!function_node || function_node->getFunctionName() != "or")
                return;
            tryReplaceOrEqualsChainWithIn(node);
            return;
        }

        if (function_node->getFunctionName() == "and")
        {
            tryOptimizeAndCompareNotEqualsChain(node);
            if (node->getNodeType() == QueryTreeNodeType::CONSTANT)
                folded_ands.insert(node);
            return;
        }

        tryOptimizeOutRedundantEquals(node);
    }

    /// The name of an `IN` set has the type of the left argument, and that type can depend on which arguments of a function are
    /// constants: `if` over constant strings returns `LowCardinality(String)` or `String`. A shard gets a folded `and` or `or` as a constant
    /// from the start and can find another type, so a conversion keeps the type found here. Returns whether the node has a folded `and`.
    bool keepTypesOfInArguments(const QueryTreeNodePtr & node, UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> & visited) const
    {
        if (!node || isQueryOrUnionNode(node))
            return false;
        if (auto it = visited.find(node.get()); it != visited.end())
            return it->second;

        bool has_folded_and = folded_ands.contains(node);
        for (const auto & child : node->getChildren())
            has_folded_and |= keepTypesOfInArguments(child, visited);
        visited.emplace(node.get(), has_folded_and);

        auto * function_node = node->as<FunctionNode>();
        if (!has_folded_and || !function_node || !isNameOfInFunction(function_node->getFunctionName()))
            return has_folded_and;

        auto & arguments = function_node->getArguments().getNodes();
        if (arguments[1]->getNodeType() != QueryTreeNodeType::CONSTANT)
            return true;

        const auto type = arguments[0]->getResultType();
        if (type->lowCardinality())
        {
            arguments[0] = createResolvedFunction(getContext(), "toLowCardinality", {arguments[0]});
            return true;
        }

        try
        {
            auto type_name = std::make_shared<ConstantNode>(type->getName(), make_intrusive<DataTypeString>());
            arguments[0] = createResolvedFunction(getContext(), "CAST", {arguments[0], std::move(type_name)});
        }
        catch (const Exception & e)
        {
            /// The settings can forbid `CAST` to a type that other functions return, for example `FixedString(300)`.
            if (e.code() != ErrorCodes::SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY && e.code() != ErrorCodes::ILLEGAL_COLUMN)
                throw;
        }
        return true;
    }

    void keepTypesOfInArguments(QueryNode & query_node) const
    {
        if (folded_ands.empty() || !getContext()->isDistributed())
            return;

        /// The header of a shard does not depend on a filter, and a conversion there can hide the primary key.
        copyFiltersSharingNodes(query_node, /*keep_subqueries=*/ true);

        UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> visited;
        for (const auto & child : query_node.getChildren())
            if (&child != &query_node.getJoinTreeNode() && &child != &query_node.getPrewhere() && &child != &query_node.getWhere())
                keepTypesOfInArguments(child, visited);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            nodes_keeping_redundant_equals.pop_back();
            filled_in_expressions_have_and.pop_back();
        }

        /// Every subquery that is entered inside a kept one is counted, so this is the one that was counted for the node.
        const bool is_in_kept_subquery = kept_subquery_depth > 0;
        if (is_in_kept_subquery && isQueryOrUnionNode(node))
            --kept_subquery_depth;

        /// A node with a single reference is not reached again, so it needs no entry.
        QueryTreeNodePtr original_node;
        if (node.use_count() > 1)
            original_node = node;

        if (mode == Mode::OTHER_REWRITES)
        {
            rewriteFunction(node);
            if (auto * query_node = node->as<QueryNode>())
                keepTypesOfInArguments(*query_node);
        }

        if (original_node)
            visited_nodes.emplace(std::move(original_node), node);

        if (mode == Mode::JOIN_ON_AND_COMPARE_CHAIN)
            return;

        if (!getSettings()[Setting::optimize_extract_common_expressions])
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node || is_in_kept_subquery)
            return;

        const auto try_optimize_if_function = [this](QueryTreeNodePtr & maybe_node)
        {
            if (!maybe_node)
                return;
            auto * function_node = maybe_node->as<FunctionNode>();
            if (!function_node)
                return;
            tryOptimizeCommonExpressions(maybe_node, *function_node, getContext());
            tryExtractCommonDisjuncts(maybe_node);
        };

        // TODO: This optimization can also be applied to HAVING and QUALIFY clauses,
        // but it can be allowed if and only if every logical expression is optimized.
        // Example:
        // SELECT a FROM t GROUP BY <logical_expression> as a HAVING a
        // All the references of `a` should be optimized to produce a valid query.
        try_optimize_if_function(query_node->getWhere());
        try_optimize_if_function(query_node->getPrewhere());
    }

private:
    /// and/or rewrites flatten nested and/or, so look into those too
    [[nodiscard]] bool chainReadsGroupByKey(const FunctionNode & function, const QueryTreeNodePtr & node) const
    {
        return readsGroupByKey(node) || std::ranges::any_of(function.getArguments().getNodes(), [&](const auto & argument)
        {
            const auto * nested = argument->template as<FunctionNode>();
            return nested && nested->getFunctionName() == function.getFunctionName() && chainReadsGroupByKey(*nested, argument);
        });
    }

    /** Factors the disjuncts that several conjuncts of a filter share out of them, if what is left of the conjuncts
      * cannot hold together: `(A OR C) AND (B OR C)` is `C OR (A AND B)`, which is `C` if `A AND B` is always false.
      * A conjunct that consists of the shared disjuncts alone implies the others: `C AND (B OR C)` is `C`.
      * Otherwise the conjuncts are kept: separate conjuncts serve PREWHERE and index analysis better than their combination.
      */
    void tryExtractCommonDisjuncts(QueryTreeNodePtr & node)
    {
        const auto * and_node = node->as<FunctionNode>();
        if (!and_node || and_node->getFunctionName() != "and")
            return;

        QueryTreeNodes conjuncts;
        collectFlattenedLogicalArguments(*and_node, "and", conjuncts);

        /// The disjuncts of every conjunct; a conjunct that is not an `or` is its own only disjunct.
        std::vector<QueryTreeNodes> disjuncts(conjuncts.size());
        size_t or_conjuncts = 0;
        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            const auto * conjunct_function = conjuncts[i]->as<FunctionNode>();
            if (conjunct_function && conjunct_function->getFunctionName() == "or")
            {
                collectFlattenedLogicalArguments(*conjunct_function, "or", disjuncts[i]);
                ++or_conjuncts;
            }
            else
                disjuncts[i].push_back(conjuncts[i]);
        }

        /// Dropping a conjunct also drops the rows of an `arrayJoin` inside it.
        if (or_conjuncts == 0 || conjuncts.size() < 2 || hasFunctionNode(node, "arrayJoin"))
            return;

        CommonExpressionKeys keys;
        std::vector<QueryTreeNodePtrWithLocalHashSet> disjunct_sets(conjuncts.size());
        /// For every disjunct, the conjuncts it is in; the disjuncts are tried in the order they are written in.
        QueryTreeNodePtrWithLocalHashMap<std::vector<size_t>> conjuncts_of_disjunct;
        QueryTreeNodes disjuncts_in_order;
        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            for (const auto & disjunct : disjuncts[i])
            {
                const auto & key = keys(disjunct);
                if (!disjunct_sets[i].insert(key).second)
                    continue;
                auto [it, inserted] = conjuncts_of_disjunct.try_emplace(key);
                if (inserted)
                    disjuncts_in_order.push_back(disjunct);
                it->second.push_back(i);
            }
        }

        /// The conjunct that replaces a group of conjuncts, at the position of the first one of the group.
        std::vector<QueryTreeNodePtr> replacements(conjuncts.size());
        std::vector<bool> is_replaced(conjuncts.size(), false);
        bool replaced_anything = false;
        /// The groups that are kept as they are. Every disjunct that the conjuncts of a group share leads to the same
        /// group, with the same answer.
        SetWithMemoryTracking<VectorWithMemoryTracking<size_t>> kept_groups;

        for (const auto & disjunct : disjuncts_in_order)
        {
            /// A hint is implied or not while it compares equal, and non-deterministic functions are left alone.
            if (isImpliedIndexHint(disjunct) || hasNonDeterministicFunction(disjunct))
                continue;

            VectorWithMemoryTracking<size_t> group;
            for (size_t i : conjuncts_of_disjunct.at(keys(disjunct)))
                if (!is_replaced[i])
                    group.push_back(i);
            if (group.size() < 2 || kept_groups.contains(group))
                continue;

            /// The disjuncts that every conjunct of the group has, in the order of the first conjunct.
            QueryTreeNodes common;
            QueryTreeNodePtrWithLocalHashSet common_set;
            for (const auto & candidate : disjuncts[group.front()])
            {
                const auto & key = keys(candidate);
                const bool in_every_conjunct = std::ranges::all_of(group, [&](size_t i) { return disjunct_sets[i].contains(key); });
                if (in_every_conjunct && !isImpliedIndexHint(candidate) && !hasNonDeterministicFunction(candidate)
                    && common_set.insert(key).second)
                    common.push_back(candidate);
            }

            /// What is left of every conjunct without the common disjuncts.
            QueryTreeNodes rests;
            bool has_empty_rest = false;
            for (size_t i : group)
            {
                QueryTreeNodes rest;
                for (const auto & candidate : disjuncts[i])
                    if (!common_set.contains(keys(candidate)))
                        rest.push_back(candidate);

                if (rest.empty())
                {
                    has_empty_rest = true;
                    break;
                }

                if (rest.size() == 1)
                    rests.push_back(std::move(rest.front()));
                else
                {
                    auto rest_node = std::make_shared<FunctionNode>("or");
                    rest_node->markAsOperator();
                    rest_node->getArguments().getNodes() = std::move(rest);
                    resolveOrdinaryFunctionNodeByName(*rest_node, "or", getContext());
                    rests.push_back(std::move(rest_node));
                }
            }

            if (!has_empty_rest && !isAlwaysFalseConjunction(std::move(rests)))
            {
                kept_groups.insert(std::move(group));
                continue;
            }

            QueryTreeNodePtr replacement;
            if (common.size() == 1)
                replacement = std::move(common.front());
            else
            {
                auto common_node = std::make_shared<FunctionNode>("or");
                common_node->markAsOperator();
                common_node->getArguments().getNodes() = std::move(common);
                resolveOrdinaryFunctionNodeByName(*common_node, "or", getContext());
                replacement = std::move(common_node);
            }

            for (size_t i : group)
                is_replaced[i] = true;
            replacements[group.front()] = std::move(replacement);
            replaced_anything = true;
        }

        if (!replaced_anything)
            return;

        QueryTreeNodes new_conjuncts;
        new_conjuncts.reserve(conjuncts.size());
        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            if (replacements[i])
                new_conjuncts.push_back(std::move(replacements[i]));
            else if (!is_replaced[i])
                new_conjuncts.push_back(std::move(conjuncts[i]));
        }

        auto new_node = buildAndNodeWithResultType(std::move(new_conjuncts), node->getResultType(), getContext());
        if (!new_node)
            return;
        node = std::move(new_node);

        /// A factored disjunct can contradict another conjunct: `(x = 1 OR y = 1) AND (x = 1 OR y != 1) AND x != 1`.
        if (const auto * new_and_node = node->as<FunctionNode>();
            new_and_node && new_and_node->getFunctionName() == "and" && areComparisonsInTheOrderOfFields(*new_and_node))
            tryOptimizeAndCompareNotEqualsChain(node);
    }

    /// The comparison rewrites must not decide on a conjunction that this rewrite has made, if one of its comparisons
    /// is of values that are not compared in the order of `Field`, see `isComparedInTheOrderOfFields`, or is not
    /// a comparison of values of one type, see `isConstantComparedInTypeOfExpression` (issue #116850).
    static bool areComparisonsInTheOrderOfFields(const FunctionNode & and_node)
    {
        for (const auto & conjunct : and_node.getArguments().getNodes())
        {
            const auto * comparison = conjunct->as<FunctionNode>();
            if (!comparison || !toComparisonFunction(comparison->getFunctionName()))
                continue;
            const auto & lhs = comparison->getArguments().getNodes()[0];
            const auto & rhs = comparison->getArguments().getNodes()[1];
            const auto & lhs_type = lhs->getResultType();
            const auto & rhs_type = rhs->getResultType();
            if (!isComparedInTheOrderOfFields(lhs_type) || !isComparedInTheOrderOfFields(rhs_type))
                return false;

            /// A constant is compared with an expression, and two expressions are compared both ways in a chain.
            const bool is_lhs_constant = lhs->as<ConstantNode>() != nullptr;
            const bool is_rhs_constant = rhs->as<ConstantNode>() != nullptr;
            if (!is_lhs_constant && !isConstantComparedInTypeOfExpression(lhs_type, rhs_type))
                return false;
            if (!is_rhs_constant && !isConstantComparedInTypeOfExpression(rhs_type, lhs_type))
                return false;
        }
        return true;
    }

    /// Whether the conjunction of `conjuncts` is always false according to the comparison rewrites.
    bool isAlwaysFalseConjunction(QueryTreeNodes conjuncts)
    {
        QueryTreeNodePtr conjunction;
        {
            auto and_node = std::make_shared<FunctionNode>("and");
            and_node->markAsOperator();
            and_node->getArguments().getNodes() = std::move(conjuncts);
            resolveOrdinaryFunctionNodeByName(*and_node, "and", getContext());
            /// The comparison rewrites look at the direct operands only.
            auto flattened = getFlattenedLogicalExpression(*and_node, getContext());
            conjunction = flattened ? std::move(flattened) : std::move(and_node);
        }

        if (!areComparisonsInTheOrderOfFields(conjunction->as<FunctionNode &>()))
            return false;

        const auto is_false = [&] { return tryGetBooleanConstant(conjunction) == std::optional<UInt64>(0); };
        const auto is_and = [&]
        {
            const auto * function = conjunction->as<FunctionNode>();
            return function && function->getFunctionName() == "and";
        };

        tryOptimizeAndCompareNotEqualsChain(conjunction);
        if (is_false() || !is_and() || !getSettings()[Setting::optimize_and_compare_chain])
            return is_false();

        /// A contradiction can also follow from a chain of comparisons: `x = w AND w > 5 AND x < 3`.
        tryOptimizeAndCompareChain(conjunction);
        if (is_and())
            tryOptimizeAndCompareNotEqualsChain(conjunction);
        return is_false();
    }

    /** Optimize AND chains by analyzing comparison conditions on the same expression.
      * This method performs two things in a single pass:
      *
      * (a) Comparison chain pruning (when `optimize_redundant_comparisons` is enabled, except an always-false `equals` pair):
      *     Given an AND expression where the same column appears in multiple comparisons
      *     against constants (e.g. `a = 3 AND a < 5 AND a > 1`), we collect all conditions
      *     on the same non-constant expression into a per-expression `ComparisonFilterMap`.
      *     For each new condition added via `addComparisonFilter`, we:
      *       1. Convert the constant to the column's type via `tryConvertToColumnType`.
      *       2. For native integer columns, apply boundary folding and float-literal rewriting
      *          (`tryFoldBoundaryOrRewriteFloatForIntColumn`).
      *       3. Compare the new condition pairwise against every existing condition for the
      *          same expression (`compareComparisonFilters`), yielding one of:
      *            - PRUNE_LEFT:  the existing condition is redundant, remove it.
      *            - PRUNE_RIGHT: the new condition is redundant, discard it.
      *            - ALWAYS_FALSE: the conditions are contradictory, the whole AND is false.
      *            - NONE:        both conditions are independent, keep both.
      *
      * (b) notEquals → NOT IN conversion (always active):
      *     Chains of `expr != c1 AND expr != c2 AND ...` are merged into `expr NOT IN (c1, c2, ...)`
      *     when the chain is long enough (controlled by `optimize_min_inequality_conjunction_chain_length`).
      *
      * After processing all operands, surviving filters are reassembled into the AND.
      * Non-comparison operands are kept as-is.
      */
    void tryOptimizeAndCompareNotEqualsChain(QueryTreeNodePtr & node)
    {
        auto & function_node = node->as<FunctionNode &>();
        chassert(function_node.getFunctionName() == "and");

        if (function_node.getResultType()->isNullable())
            return;

        const bool enable_pruning = getSettings()[Setting::optimize_redundant_comparisons];

        ComparisonFilterMap filter_map;
        QueryTreeNodePtrWithLocalHashMap<QueryTreeNodeConstRawPtrWithLocalHashSet> not_equals_node_to_constants;
        QueryTreeNodePtrWithLocalHashMap<IndexedNodes> node_to_not_equals_functions;

        /// The operands that can be `expr [NOT] IN (constants)`, by expression.
        QueryTreeNodePtrWithLocalHashMap<IndexedNodes> in_list_candidates;
        /// With filled-in keys (ROLLUP, CUBE, GROUPING SETS, WITH TOTALS, WITH FILL) the lists of the clauses after
        /// aggregation are kept as they are written. The list that is left could be equal to a key, as `x = 0` for
        /// `x IN (0, 1) AND x IN (0, 2)`, and read the filled-in value of the key instead of computing its own. And
        /// a key that is rewritten is not the expression that its copies for `group_by_use_nulls` are anymore.
        const bool can_intersect_in_lists = enable_pruning && !is_join_expression
            && (nodes_keeping_redundant_equals.empty() || !nodes_keeping_redundant_equals.back().contains(node.get()));

        /// Pass 1: iterate over AND operands, classify each as comparison-with-constant or other.
        IndexedNodes all_operands;
        bool found_conflict = false;
        size_t argument_index = 0;
        for (const auto & argument : function_node.getArguments())
        {
            auto * argument_function = argument->as<FunctionNode>();
            auto comparison_func = argument_function
                ? toComparisonFunction(argument_function->getFunctionName())
                : std::nullopt;

            /// A list of constants for an expression: it is intersected with the other conditions on the expression below.
            /// Not in the ON expression of a join, which has to keep its operands.
            if (!comparison_func && can_intersect_in_lists)
            {
                if (auto expression = tryGetExpressionOfInList(argument);
                    expression && !hasNonDeterministicFunction(expression) && !hasAggregateFunctionNodes(expression))
                {
                    in_list_candidates[expression].emplace_back(argument_index, argument);
                    ++argument_index;
                    continue;
                }
            }

            /// Not a comparison — keep as-is.
            if (!comparison_func)
            {
                all_operands.emplace_back(argument_index, argument);
                ++argument_index;
                continue;
            }

            /// Identify which side is constant and which is the expression.
            const auto & function_arguments = argument_function->getArguments().getNodes();
            const auto & lhs = function_arguments[0];
            const auto & rhs = function_arguments[1];

            const ConstantNode * constant = nullptr;
            QueryTreeNodePtr expression;
            bool constant_on_left = false;

            /// A NULL-valued constant is not a usable bound, and its type can still be non-Nullable
            /// (e.g. a NULL-valued `Variant`), so the `isNullable` early-return does not exclude it.
            if (const auto * lhs_literal = lhs->as<ConstantNode>();
                lhs_literal && !lhs_literal->getValue().isNull())
            {
                constant = lhs_literal;
                expression = rhs;
                constant_on_left = true;
            }
            else if (const auto * rhs_literal = rhs->as<ConstantNode>();
                     rhs_literal && !rhs_literal->getValue().isNull())
            {
                constant = rhs_literal;
                expression = lhs;
            }

            /// Both sides are non-constant (or the constant is NULL-valued) — keep as-is.
            if (!constant)
            {
                all_operands.emplace_back(argument_index, argument);
                ++argument_index;
                continue;
            }

            /// Conservatively skip operands containing a non-deterministic function: while common
            /// subexpression elimination means structurally identical occurrences (e.g. `rand() % 2`)
            /// share a single value, we do not want pruning, folding (e.g. `rand() % 2 < 1 AND
            /// rand() % 2 >= 1` → false) or merging notEquals into NOT IN to rely on that. Keep such
            /// operands as-is.
            /// Same for aggregate functions: removing the operand can leave the query without any.
            if (hasNonDeterministicFunction(expression) || hasAggregateFunctionNodes(expression))
            {
                all_operands.emplace_back(argument_index, argument);
                ++argument_index;
                continue;
            }

            /// Normalize so that expression is always on the left (e.g. `3 < a` → `a > 3`).
            auto normalized = constant_on_left ? flipComparisonFunction(*comparison_func) : *comparison_func;
            ComparisonFilterInfo new_filter{constant, normalized, argument, {}, argument_index};
            auto result = addComparisonFilter(filter_map, expression, std::move(new_filter), enable_pruning, getContext());

            /// Contradiction detected among the convertible comparisons — the AND is logically false.
            /// Defer the decision instead of collapsing immediately: keep scanning so that a
            /// non-convertible comparison appearing later in the chain (e.g. `i > 'str'`) is still
            /// recorded in `filter_map`.  The collapse is handled after the loop.
            if (result == AddComparisonFilterResult::ALWAYS_FALSE)
                found_conflict = true;

            ++argument_index;
        }

        /// Intersect the lists of constants of an expression with each other and with the comparisons of the expression:
        /// `x IN (1, 2, 3) AND x IN (2, 3, 4) AND x != 3` is `x = 2`, and `x IN (1, 2) AND x IN (3, 4)` is `false`.
        bool any_in_list_modified = false;
        for (auto & [expression, candidates] : in_list_candidates)
        {
            auto filters = filter_map.find(expression);
            const bool has_comparisons = filters != filter_map.end()
                && (!filters->second.range_filters.empty() || !filters->second.not_equals_filters.empty());

            /// A list alone has nothing to be intersected with, and its values are not looked at.
            if (candidates.size() == 1 && !has_comparisons)
            {
                all_operands.push_back(std::move(candidates.front()));
                continue;
            }

            /// The lists with their values. An operand that is not a list of constants after all is kept as it is.
            struct InListEntry
            {
                InListOperand in_list;
                QueryTreeNodePtr node;
                size_t index;
            };
            std::vector<InListEntry> entries;
            for (auto & [candidate_index, candidate] : candidates)
            {
                if (auto in_list = tryGetInListOperand(candidate, getContext()))
                    entries.push_back({std::move(*in_list), std::move(candidate), candidate_index});
                else
                    all_operands.emplace_back(candidate_index, std::move(candidate));
            }

            auto keep_as_they_are = [&]
            {
                for (auto & entry : entries)
                    all_operands.emplace_back(entry.index, std::move(entry.node));
            };

            const auto first_positive = std::ranges::find_if(entries, [](const InListEntry & entry) { return !entry.in_list.is_negative; });

            /// Without a list of the values that the expression can have there is nothing to intersect.
            if (first_positive == entries.end() || (entries.size() == 1 && !has_comparisons))
            {
                keep_as_they_are();
                continue;
            }

            /// The values of the lists are not compared with a constant that is not compared as a value of the type
            /// of the expression, such as a `FixedString` of another length, which is compared after padding.
            const auto is_padded = [&](const ComparisonFilterInfo & filter)
            {
                return !isConstantComparedInTypeOfExpression(expression.node->getResultType(), filter.constant_node->getResultType());
            };
            if (has_comparisons
                && (std::ranges::any_of(filters->second.range_filters, is_padded)
                    || std::ranges::any_of(filters->second.not_equals_filters, [&](const auto & filter) { return is_padded(filter.second); })))
            {
                keep_as_they_are();
                continue;
            }

            /// The function for the list that is left: `transform_null_in` renames the `in` family during resolution.
            const auto in_function_name = getInFunctionNameForPassCreatedNode("in", expression.node->getResultType(), getContext());
            if (!in_function_name)
            {
                keep_as_they_are();
                continue;
            }

            auto values = first_positive->in_list.values;
            const size_t first_positive_size = values.size();
            size_t index = first_positive->index;
            for (const auto & entry : entries)
            {
                index = std::min(index, entry.index);
                if (&entry == &*first_positive)
                    continue;
                /// Keep the values that are in every list, and that are in no excluded list.
                auto sorted_values = entry.in_list.values;
                std::sort(sorted_values.begin(), sorted_values.end(), isLessValueOfList);
                std::erase_if(values, [&](const Field & value)
                {
                    const bool is_listed = std::binary_search(sorted_values.begin(), sorted_values.end(), value, isLessValueOfList);
                    return is_listed == entry.in_list.is_negative;
                });
            }

            /// The comparisons that the analysis above understood are implied by the values that satisfy them.
            if (has_comparisons)
            {
                /// There are few range filters for an expression, as they prune each other, and any number of `!=`.
                std::vector<Field> excluded_values;
                excluded_values.reserve(filters->second.not_equals_filters.size());
                for (const auto & [_, filter] : filters->second.not_equals_filters)
                    excluded_values.push_back(*filter.converted_value);
                std::sort(excluded_values.begin(), excluded_values.end(), isLessValueOfList);
                std::erase_if(values, [&](const Field & value)
                {
                    return std::ranges::any_of(filters->second.range_filters, [&](const auto & filter) { return !satisfiesComparisonFilter(value, filter); })
                        || std::binary_search(excluded_values.begin(), excluded_values.end(), value, isLessValueOfList);
                });
                for (const auto & filter : filters->second.range_filters)
                    index = std::min(index, filter.original_index);
                for (const auto & [_, filter] : filters->second.not_equals_filters)
                    index = std::min(index, filter.original_index);
                filters->second.range_filters.clear();
                filters->second.not_equals_filters.clear();
            }

            any_in_list_modified = true;
            if (values.empty())
            {
                found_conflict = true;
                continue;
            }

            /// The first list as it is written, if every value of it is left.
            if (values.size() == first_positive_size)
            {
                all_operands.emplace_back(index, std::move(first_positive->node));
                continue;
            }

            const auto expression_type = removeLowCardinality(expression.node->getResultType());
            const bool is_single_value = values.size() == 1;
            const String function_name = is_single_value ? "equals" : *in_function_name;
            /// An integer and a string are written as the literal, the other types need the type of the expression.
            const bool is_plain_literal = isNativeInteger(expression_type) || isString(expression_type);
            /// A value that is not negative is unsigned, as in a literal, and `DateTime` takes no `Int64` (e.g. of a `Date` constant).
            for (auto & value : values)
                if (value.getType() == Field::Types::Int64 && value.safeGet<Int64>() >= 0)
                    value = static_cast<UInt64>(value.safeGet<Int64>());
            auto constant = is_single_value
                ? (is_plain_literal ? std::make_shared<ConstantNode>(std::move(values.front()))
                                    : std::make_shared<ConstantNode>(std::move(values.front()), expression_type))
                : std::make_shared<ConstantNode>(
                    Tuple(values.begin(), values.end()), make_intrusive<DataTypeTuple>(DataTypes(values.size(), expression_type)));

            auto intersection = std::make_shared<FunctionNode>(function_name);
            intersection->markAsOperator();
            intersection->getArguments().getNodes() = {expression.node, std::move(constant)};
            intersection->resolveAsFunction(FunctionFactory::instance().get(function_name, getContext()));
            all_operands.emplace_back(index, std::move(intersection));
        }

        /// Two strict bounds of an expression with integer values and no integer between them: `x > 1 AND x < 2`.
        /// Not in the ON expression of a join, which has to keep its operands. And not in the clauses after
        /// aggregation of a query whose keys are filled in (ROLLUP, CUBE, GROUPING SETS, WITH TOTALS, WITH FILL):
        /// a key that is folded is not the expression that its copies for `group_by_use_nulls` are anymore.
        const bool is_kept_as_written = !nodes_keeping_redundant_equals.empty() && nodes_keeping_redundant_equals.back().contains(node.get());
        if (enable_pruning && !found_conflict && !is_join_expression && !is_kept_as_written)
        {
            for (const auto & [expression, filters] : filter_map)
            {
                if (hasEmptyIntegerRange(expression.node->getResultType(), filters.range_filters))
                {
                    found_conflict = true;
                    break;
                }
            }
        }

        /// The convertible comparisons are contradictory, so the AND evaluates to `false`.
        /// However, if any comparison on some expression could not be losslessly converted to the
        /// column type (e.g. `i > 'str'` for an `Int32` column), executing that comparison raises an
        /// exception (here `TYPE_MISMATCH`).  Collapsing the whole AND to `false` would drop that
        /// operand and suppress the exception, making the query result depend on
        /// `optimize_redundant_comparisons`.  To keep behavior identical to the unoptimized query,
        /// leave the AND untouched whenever a non-convertible comparison is present.
        if (found_conflict)
        {
            /// Only `opaque_filters` can hold filters without a converted value.
            for (const auto & entry : filter_map)
                for (const auto & filter : entry.second.opaque_filters)
                    if (!filter.converted_value)
                        return;

            /// A `Nothing` operand collapses the AND's own result type to `Nothing`, which holds no value.
            if (isNothing(function_node.getResultType()))
                return;

            /// The constant would also drop the kept operands, and with them the query's aggregation or `arrayJoin`.
            if (hasAggregateFunctionNodes(node) || hasFunctionNode(node, "arrayJoin"))
                return;

            node = std::make_shared<ConstantNode>(0u, function_node.getResultType());
            return;
        }

        /// Pass 2: collect surviving filters, separating notEquals for NOT IN conversion.
        bool any_modified = any_in_list_modified;
        for (auto & [expression, filters] : filter_map)
        {
            /// The map iterates by value; restore the query order to keep the NOT IN tuple stable.
            std::vector<ComparisonFilterInfo *> not_equals_infos;
            for (auto & [_, filter] : filters.not_equals_filters)
                not_equals_infos.push_back(&filter);

            for (auto & filter : filters.range_filters)
            {
                /// Materialize folds (e.g. `> 3.5` -> `>= 4`, `UInt8 >= 255` -> `= 255`) so that
                /// the tightened predicate reaches downstream analysis.
                if (filter.modified)
                {
                    rebuildComparisonNode(filter, getContext());
                    any_modified = true;
                }
                all_operands.emplace_back(filter.original_index, std::move(filter.original_node));
            }

            for (auto & filter : filters.opaque_filters)
            {
                if (filter.function == ComparisonFunction::NOT_EQUALS)
                    not_equals_infos.push_back(&filter);
                else
                    all_operands.emplace_back(filter.original_index, std::move(filter.original_node));
            }

            std::sort(not_equals_infos.begin(), not_equals_infos.end(),
                [](const auto * a, const auto * b) { return a->original_index < b->original_index; });

            for (auto * filter : not_equals_infos)
            {
                auto & constant_set = not_equals_node_to_constants[expression];
                if (!constant_set.contains(filter->constant_node))
                {
                    constant_set.insert(filter->constant_node);
                    node_to_not_equals_functions[expression].emplace_back(filter->original_index, std::move(filter->original_node));
                }
            }
        }

        /// Merge notEquals chains into NOT IN where possible.
        convertNotEqualsChainToNotIn(node_to_not_equals_functions, all_operands, getContext());

        /// Reassemble: sort by original index to preserve the original operand order.
        std::sort(all_operands.begin(), all_operands.end(),
            [](const auto & a, const auto & b) { return a.first < b.first; });

        QueryTreeNodes and_operands;
        and_operands.reserve(all_operands.size());
        for (auto & [_, node_ptr] : all_operands)
            and_operands.push_back(std::move(node_ptr));

        /// Rebuilt nodes must be written back even when the operand count is unchanged.
        if (and_operands.size() == function_node.getArguments().getNodes().size() && !any_modified)
            return;

        /// All conditions were redundant — replace with true.
        if (and_operands.empty())
        {
            node = std::make_shared<ConstantNode>(1u, function_node.getResultType());
            return;
        }

        if (and_operands.size() == 1)
        {
            /// AND operator can have UInt8 or bool as its type.
            /// bool is used if a bool constant is at least one operand.

            auto function_type = function_node.getResultType();
            chassert(!function_type->isNullable());

            /// A value of type `Nothing` cannot be constructed, so an AND of that type is left as it is.
            if (isNothing(function_type))
                return;

            /// The sole remaining operand may be a bare numeric constant (e.g. `256`).
            /// A plain cast to UInt8 would silently truncate (e.g. 256 → 0),
            /// so evaluate it as a boolean by checking for non-zero instead.
            if (const auto * constant = and_operands[0]->as<ConstantNode>())
            {
                const auto & field = constant->getValue();
                auto ft = field.getType();
                if (ft == Field::Types::Float64)
                {
                    node = std::make_shared<ConstantNode>(static_cast<UInt8>(field.safeGet<Float64>() != 0), function_type);
                    return;
                }
                if (ft == Field::Types::Int64)
                {
                    node = std::make_shared<ConstantNode>(static_cast<UInt8>(field.safeGet<Int64>() != 0), function_type);
                    return;
                }
                if (ft == Field::Types::UInt64)
                {
                    node = std::make_shared<ConstantNode>(static_cast<UInt8>(field.safeGet<UInt64>() != 0), function_type);
                    return;
                }
            }

            /// An operand standing in for the whole `AND` must yield 0 or 1, because `AND` would have
            /// evaluated it as a boolean. A boolean function already does; anything else keeps the
            /// `AND` and gains its identity operand, which booleanizes without a truncating cast.
            const auto * operand_function = and_operands[0]->as<FunctionNode>();
            const auto operand_function_base = operand_function ? operand_function->getFunction() : nullptr;
            if (operand_function_base && operand_function_base->isBooleanValued())
            {
                auto new_node = std::move(and_operands[0]);
                if (!function_type->equals(*new_node->getResultType()))
                    new_node = createCastFunction(std::move(new_node), function_type, getContext());
                node = std::move(new_node);
                return;
            }

            and_operands.push_back(std::make_shared<ConstantNode>(static_cast<UInt8>(1), function_type));
        }

        auto and_function_resolver = FunctionFactory::instance().get("and", getContext());
        function_node.getArguments().getNodes() = std::move(and_operands);
        function_node.resolveAsFunction(and_function_resolver);
    }

    /// If one side is a constant the comparison converts once to the other side's type (a `String`/`FixedString`
    /// vs a non-string, as `executeWithConstString` does, or a `DateTime`/lower-scale `DateTime64` vs a `DateTime64`,
    /// widened exactly), convert the literal to that type and return the edge's domain.
    ComparisonOrderDomain tryNormalizeConstEdge(const String & function_name, QueryTreeNodePtr & lhs, QueryTreeNodePtr & rhs) const
    {
        const auto * lhs_constant = lhs->as<ConstantNode>();
        const auto * rhs_constant = rhs->as<ConstantNode>();
        if (static_cast<bool>(lhs_constant) == static_cast<bool>(rhs_constant))
            return {};

        auto & constant_side = lhs_constant ? lhs : rhs;
        const auto & other_side = lhs_constant ? rhs : lhs;
        const auto constant_type = removeLowCardinality(constant_side->getResultType());
        const auto other_type = removeLowCardinality(other_side->getResultType());
        if (other_type->isNullable())
            return {};

        const auto * constant_node = lhs_constant ? lhs_constant : rhs_constant;
        Field converted;
        if (isStringOrFixedString(constant_type) && !isStringOrFixedString(other_type))
            converted = tryConvertFieldToType(
                constant_node->getValue(), *other_type, constant_type.get(), getFormatSettings(getContext()));
        else if (isLowerScaleTimePoint(constant_type, other_type))
            converted = tryConvertFieldToTypeExact(constant_node->getValue(), *other_type, constant_type.get());
        if (converted.isNull())
            return {};

        auto typed_constant = std::make_shared<ConstantNode>(std::move(converted), other_type);
        const auto typed_comparison = std::make_shared<FunctionNode>(function_name);
        typed_comparison->markAsOperator();
        typed_comparison->getArguments().getNodes().push_back(other_side);
        typed_comparison->getArguments().getNodes().push_back(typed_constant);
        typed_comparison->resolveAsFunction(FunctionFactory::instance().get(function_name, getContext()));
        const auto domain = typed_comparison->getFunctionOrThrow()->getComparisonOrderDomain();
        if (domain.isValid())
            constant_side = std::move(typed_constant);
        return domain;
    }

    void tryOptimizeAndCompareChain(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() != QueryTreeNodeType::FUNCTION)
            return;

        auto & function_node = node->as<FunctionNode &>();
        if (function_node.getFunctionName() != "and" || function_node.getResultType()->isNullable())
            return;

        /// This optimization derives transitive comparisons and clones an operand into each new
        /// conjunct. When an operand holds a correlated subquery (e.g. `x < exists((SELECT ...))`),
        /// cloning produces several copies of the subquery that share one action name. Decorrelation
        /// then adds the same synthetic column on both sides of the generated join and
        /// `HashJoin::getNonJoinedChunks` fails the column-count check with `Unexpected number of
        /// columns in result sample block`. A correlated subquery must be evaluated exactly once, so
        /// skip the optimization for such a chain and keep the original expression - it executes
        /// correctly without the transitive conjuncts. The check is memoized so that visiting every
        /// `and` node in a nested chain stays linear overall (see `correlated_subquery_cache`).
        if (subtreeContainsCorrelatedSubquery(node))
            return;

        /// Stop once this query has spent its AND-compare-chain hashing budget (measured in nodes
        /// hashed by getTreeHash since this visitor started).
        if (andCompareChainHashBudgetExceeded())
            return;

        const size_t arguments_size_before = function_node.getArguments().getNodes().size();
        const auto function_before = function_node.getFunctionOrThrow();

        /// Each operand is hashed once per call; every later lookup by its key is still charged that hash work against the budget.
        struct OperandKey
        {
            QueryTreeNodePtrWithLocalHash key;
            size_t hash_work; /// nodes visited to compute the hash of `key`
        };
        std::unordered_map<const IQueryTreeNode *, OperandKey> operand_keys;
        auto key_of = [&](const QueryTreeNodePtr & operand) -> const QueryTreeNodePtrWithLocalHash &
        {
            auto it = operand_keys.find(operand.get());
            if (it == operand_keys.end())
            {
                const size_t hash_work_before = getTreeHashWorkCounter();
                QueryTreeNodePtrWithLocalHash key(operand);
                it = operand_keys.emplace(operand.get(), OperandKey{std::move(key), getTreeHashWorkCounter() - hash_work_before}).first;
            }
            else
                and_compare_chain_reused_hash_work += it->second.hash_work;
            return it->second.key;
        };

        enum CompareType
        {
            less = 0,
            greater,
            lessOrEquals,
            greaterOrEquals,
            equals
        };

        /// Step 1: identify constants, and store comparing pairs in hash
        QueryTreeNodePtrWithLocalHashSet greater_constants;
        QueryTreeNodePtrWithLocalHashSet less_constants;
        /// Record a > b, a >= b, a == b pairs or a < b, a <= b, a == b pairs
        struct ComparisonEdge
        {
            QueryTreeNodePtr node;
            CompareType type;
            ComparisonOrderDomain domain;
            /// The two sides come from different table expressions (see the append site).
            bool crosses_source;
        };
        using QueryTreeNodeWithEquals = std::vector<ComparisonEdge>;
        using ComparePairs = QueryTreeNodePtrWithLocalHashMap<QueryTreeNodeWithEquals>;
        ComparePairs greater_pairs;
        ComparePairs less_pairs;

        /// Filters of the existing `expr op constant` conjuncts (seeded from the flattened view, so
        /// nested ANDs participate) plus the already-derived conjuncts. A derived conjunct implied
        /// by one of them is not appended: the later pruning pass sees only the direct arguments of
        /// this AND and could not remove e.g. `x < 3` derived for `(x < 2 AND x < y) AND y < 3`.
        ComparisonFilterMap derived_conjunct_filters;

        QueryTreeNodes arguments;
        collectFlattenedLogicalArguments(function_node, function_node.getFunctionName(), arguments);

        for (const auto & argument : arguments)
        {
            /// Building these maps inserts every comparison operand into QueryTreeNodePtrWithLocalHash
            /// containers, and each insert is charged the hash of the operand. A single very large AND chain
            /// could hash its whole operand set here before any later (DFS) budget check, so honor the
            /// budget while collecting too -- aborting now only forgoes the optimization (nothing has
            /// been appended to the AND yet), never changes results.
            if (andCompareChainHashBudgetExceeded())
                return;

            auto * argument_function = argument->as<FunctionNode>();
            /// `notEquals` never forms a chain edge (it matches no branch below), but it must seed
            /// the conflict map: a derived conjunct contradicting it (e.g. `x = 3` derived against
            /// `x != 3`) has to stay plain so the next pass folds the AND to `false`.
            const auto valid_functions = std::unordered_set<std::string>{
                "less", "greater", "lessOrEquals", "greaterOrEquals", "equals", "notEquals"};
            if (!argument_function || !valid_functions.contains(argument_function->getFunctionName()))
                continue;

            const auto function_name = argument_function->getFunctionName();
            const auto & function_arguments = argument_function->getArguments().getNodes();
            auto lhs = function_arguments[0];
            auto rhs = function_arguments[1];

            /// Conservatively skip comparisons whose operands contain a non-deterministic function.
            /// Common subexpression elimination makes structurally identical occurrences (e.g. two
            /// `rand() % 2`) share one value, so transitive inference over them (e.g. deriving
            /// `number % 2 = 1` from `rand() % 2 = number % 2 AND rand() % 2 = 1`) would be consistent
            /// with that; still, we do not want the inference, or the conflict detection that consumes
            /// it, to depend on that folding.
            if (hasNonDeterministicFunction(lhs) || hasNonDeterministicFunction(rhs))
                continue;

            const auto * lhs_constant = lhs->as<ConstantNode>();
            const auto * rhs_constant = rhs->as<ConstantNode>();
            if (static_cast<bool>(lhs_constant) != static_cast<bool>(rhs_constant))
            {
                const auto * constant_node = lhs_constant ? lhs_constant : rhs_constant;
                const auto & expression_node = lhs_constant ? rhs : lhs;
                auto comparison_func = toComparisonFunction(function_name);
                chassert(comparison_func);
                auto normalized = lhs_constant ? flipComparisonFunction(*comparison_func) : *comparison_func;
                ComparisonFilterInfo seed_filter{constant_node, normalized, argument, {}, 0};
                addComparisonFilter(derived_conjunct_filters, key_of(expression_node), std::move(seed_filter), true, getContext());
            }

            /// Comparisons with a constant never cross sources.
            bool crosses_source = false;
            if (!lhs_constant && !rhs_constant)
            {
                const auto [lhs_source, lhs_ok] = getExpressionSource(lhs);
                const auto [rhs_source, rhs_ok] = getExpressionSource(rhs);
                crosses_source = !lhs_ok || !rhs_ok || !lhs_source || !rhs_source || !lhs_source->isEqual(*rhs_source);
            }

            /// Only comparisons within one order domain join transitive chains; the seeding above
            /// is domain-agnostic (it converts constants to the expression's own type).
            auto comparison_domain = argument_function->getFunctionOrThrow()->getComparisonOrderDomain();
            /// A constant of another type may compare after a one-time conversion to the other side's
            /// type; mirror it so the edge carries a typed constant instead.
            if (!comparison_domain.isValid())
                comparison_domain = tryNormalizeConstEdge(function_name, lhs, rhs);
            if (!comparison_domain.isValid())
                continue;

            if (function_name == "less")
            {
                if (rhs->as<ConstantNode>())
                    greater_constants.insert(key_of(rhs));
                greater_pairs[key_of(rhs)].push_back({lhs, CompareType::less, comparison_domain, crosses_source});
                if (lhs->as<ConstantNode>())
                    less_constants.insert(key_of(lhs));
                less_pairs[key_of(lhs)].push_back({rhs, CompareType::greater, comparison_domain, crosses_source});
            }
            else if (function_name == "greater")
            {
                if (lhs->as<ConstantNode>())
                    greater_constants.insert(key_of(lhs));
                greater_pairs[key_of(lhs)].push_back({rhs, CompareType::less, comparison_domain, crosses_source});
                if (rhs->as<ConstantNode>())
                    less_constants.insert(key_of(rhs));
                less_pairs[key_of(rhs)].push_back({lhs, CompareType::greater, comparison_domain, crosses_source});
            }
            else if (function_name == "lessOrEquals")
            {
                if (rhs->as<ConstantNode>())
                    greater_constants.insert(key_of(rhs));
                greater_pairs[key_of(rhs)].push_back({lhs, CompareType::lessOrEquals, comparison_domain, crosses_source});
                if (lhs->as<ConstantNode>())
                    less_constants.insert(key_of(lhs));
                less_pairs[key_of(lhs)].push_back({rhs, CompareType::greaterOrEquals, comparison_domain, crosses_source});
            }
            else if (function_name == "greaterOrEquals")
            {
                if (lhs->as<ConstantNode>())
                    greater_constants.insert(key_of(lhs));
                greater_pairs[key_of(lhs)].push_back({rhs, CompareType::lessOrEquals, comparison_domain, crosses_source});
                if (rhs->as<ConstantNode>())
                    less_constants.insert(key_of(rhs));
                less_pairs[key_of(rhs)].push_back({lhs, CompareType::greaterOrEquals, comparison_domain, crosses_source});
            }
            else if (function_name == "equals")
            {
                if (rhs->as<ConstantNode>())
                {
                    greater_constants.insert(key_of(rhs));
                    greater_pairs[key_of(rhs)].push_back({lhs, CompareType::equals, comparison_domain, crosses_source});
                    less_constants.insert(key_of(rhs));
                    less_pairs[key_of(rhs)].push_back({lhs, CompareType::equals, comparison_domain, crosses_source});
                }
                else if (lhs->as<ConstantNode>())
                {
                    greater_constants.insert(key_of(lhs));
                    greater_pairs[key_of(lhs)].push_back({rhs, CompareType::equals, comparison_domain, crosses_source});
                    less_constants.insert(key_of(lhs));
                    less_pairs[key_of(lhs)].push_back({rhs, CompareType::equals, comparison_domain, crosses_source});
                }
                else
                {
                    /// Bidirection, needs to record visited
                    greater_pairs[key_of(lhs)].push_back({rhs, CompareType::equals, comparison_domain, crosses_source});
                    greater_pairs[key_of(rhs)].push_back({lhs, CompareType::equals, comparison_domain, crosses_source});
                    less_pairs[key_of(lhs)].push_back({rhs, CompareType::equals, comparison_domain, crosses_source});
                    less_pairs[key_of(rhs)].push_back({lhs, CompareType::equals, comparison_domain, crosses_source});
                }
            }
        }

        /// To avoid endless loop in equal condition and during the DFS, for example, a>b AND b>a AND a<5,
        /// also avoid duplicate such as a>3 AND b>a AND c>b AND c>a.
        QueryTreeNodePtrWithLocalHashMap<std::vector<ComparisonOrderDomain>> visited;
        /// To avoid duplicates of equals when starting from both sides, i.e. large and small constant.
        QueryTreeNodePtrWithLocalHashMap<std::unordered_set<const ConstantNode *>> equal_funcs;

        /// Conjuncts already present in the AND, used to keep this optimization idempotent: a derived
        /// transitive conjunct is appended only if an equal one is not already there.
        /// `indexHint(X)` is not interchangeable with plain `X`: a hint dedupes only hint-destined
        /// derivations, while contradictions and cross-source conjuncts must still materialize.
        /// A derived conjunct is `comparison(operand, constant)`, so conjuncts of that shape are indexed by operand and
        /// constant; a bucket then holds only conjuncts that differ in the comparison.
        using ConjunctIndex = QueryTreeNodePtrWithLocalHashMap<QueryTreeNodePtrWithLocalHashMap<QueryTreeNodes>>;
        ConjunctIndex existing_plain_conjuncts;
        ConjunctIndex existing_hint_conjuncts;
        auto constant_of = [](const QueryTreeNodePtr & conjunct) -> const QueryTreeNodePtr &
        {
            return conjunct->as<FunctionNode &>().getArguments().getNodes()[1];
        };
        /// Hashing a whole conjunct also visits the comparison node and its parameter and argument lists.
        static constexpr size_t comparison_node_hash_work = 3;
        auto contains_conjunct = [&](const ConjunctIndex & index, const QueryTreeNodePtr & operand, const QueryTreeNodePtr & conjunct)
        {
            and_compare_chain_reused_hash_work += comparison_node_hash_work;
            auto it = index.find(key_of(operand));
            if (it == index.end())
                return false;
            auto bucket = it->second.find(constant_of(conjunct));
            return bucket != it->second.end()
                && std::ranges::any_of(bucket->second, [&](const auto & existing) { return existing->isEqualLocal(*conjunct); });
        };
        auto insert_conjunct = [&](ConjunctIndex & index, const QueryTreeNodePtr & operand, const QueryTreeNodePtr & conjunct)
        {
            and_compare_chain_reused_hash_work += comparison_node_hash_work;
            auto & bucket = index[key_of(operand)][constant_of(conjunct)];
            if (std::ranges::any_of(bucket, [&](const auto & existing) { return existing->isEqualLocal(*conjunct); }))
                return false;
            bucket.push_back(conjunct);
            return true;
        };
        auto index_conjunct = [&](ConjunctIndex & index, const QueryTreeNodePtr & conjunct)
        {
            const auto * conjunct_function = conjunct->as<FunctionNode>();
            if (!conjunct_function)
                return;
            auto comparison = toComparisonFunction(conjunct_function->getFunctionName());
            const auto & conjunct_arguments = conjunct_function->getArguments().getNodes();
            if (!comparison || *comparison == ComparisonFunction::NOT_EQUALS || conjunct_arguments.size() != 2
                || !conjunct_arguments[1]->as<ConstantNode>())
                return;
            insert_conjunct(index, conjunct_arguments[0], conjunct);
        };
        for (const auto & argument : function_node.getArguments().getNodes())
        {
            /// Indexing charges the hash of each conjunct's operand; respect the budget here as well.
            if (andCompareChainHashBudgetExceeded())
                return;
            /// Derived conjuncts sit in the AND wrapped in `indexHint`; compare by the inner node.
            const auto * argument_function = argument->as<FunctionNode>();
            if (argument_function && argument_function->getFunctionName() == "indexHint"
                && argument_function->getArguments().getNodes().size() == 1)
                index_conjunct(existing_hint_conjuncts, argument_function->getArguments().getNodes().front());
            else
                index_conjunct(existing_plain_conjuncts, argument);
        }

        /// Step 2: populate from constants, to generate new comparing pair with constant in one side
        auto find_pairs
            = [&](this const auto & self, const ComparePairs & pairs,
                  QueryTreeNodePtr current,
                  const ConstantNode * constant,
                  CompareType type,
                  const ComparisonOrderDomain & domain)
        {
            if (auto it = pairs.find(key_of(current)); it != pairs.end())
            {
                for (const auto & left : it->second)
                {
                    if (andCompareChainHashBudgetExceeded())
                        return;

                    if (domain.isValid() && domain != left.domain)
                        continue;

                    const auto path_domain = domain.isValid() ? domain : left.domain;
                    auto & visited_domains = visited[key_of(left.node)];
                    if (std::find(visited_domains.begin(), visited_domains.end(), path_domain) != visited_domains.end())
                        continue;
                    visited_domains.push_back(path_domain);

                    CompareType compare_type = std::min(type, left.type);

                    /// Non-sense to have both sides as constant, and no repeat of equal function
                    if (constant && !left.node->as<ConstantNode>()
                        && (compare_type != CompareType::equals || equal_funcs[key_of(left.node)].insert(constant).second))
                    {
                        String compare_function_name;
                        if (compare_type == CompareType::less)
                            compare_function_name = "less";
                        else if (compare_type == CompareType::greater)
                            compare_function_name = "greater";
                        else if (compare_type == CompareType::lessOrEquals)
                            compare_function_name = "lessOrEquals";
                        else if (compare_type == CompareType::greaterOrEquals)
                            compare_function_name = "greaterOrEquals";
                        else if (compare_type == CompareType::equals)
                            compare_function_name = "equals";

                        const auto and_node = std::make_shared<FunctionNode>(compare_function_name);
                        and_node->markAsOperator();
                        and_node->getArguments().getNodes().push_back(left.node->clone());
                        and_node->getArguments().getNodes().push_back(constant->clone());
                        and_node->resolveAsFunction(
                            FunctionFactory::instance().get(compare_function_name, getContext()));
                        const auto inferred_domain = and_node->getFunctionOrThrow()->getComparisonOrderDomain();
                        if (inferred_domain != path_domain)
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR,
                                "Inferred comparison {} has an inconsistent order domain",
                                compare_function_name);
                        /// A bound that may read the preserved side of an outer join can't leave ON, so it is derived only
                        /// to expose a contradiction with a conjunct already written on that expression.
                        const bool reads_preserved = mayReadPreservedJoinTables(left.node);
                        if (!contains_conjunct(existing_plain_conjuncts, left.node, and_node)
                            && (!reads_preserved || derived_conjunct_filters.contains(key_of(left.node))))
                        {
                            /// Do not append a derived conjunct implied by an existing or already-derived
                            /// one; contradictions are appended so the next pass folds the AND to `false`.
                            auto derived_func = toComparisonFunction(compare_function_name);
                            chassert(derived_func);
                            ComparisonFilterInfo derived_filter{constant, *derived_func, and_node, {}, 0};
                            auto add_result = addComparisonFilter(
                                derived_conjunct_filters, key_of(left.node), std::move(derived_filter), true, getContext());
                            if (add_result == AddComparisonFilterResult::ALWAYS_FALSE)
                            {
                                insert_conjunct(existing_plain_conjuncts, left.node, and_node);
                                function_node.getArguments().getNodes().push_back(and_node);
                            }
                            else if (add_result != AddComparisonFilterResult::ALWAYS_TRUE && !reads_preserved)
                            {
                                if (left.crosses_source)
                                {
                                    /// Derived across a join: the only conjunct pushable to the other
                                    /// side (e.g. it shrinks a hash join build side), keep it executable.
                                    insert_conjunct(existing_plain_conjuncts, left.node, and_node);
                                    function_node.getArguments().getNodes().push_back(and_node);
                                }
                                else if (!join_left_side_preserved && insert_conjunct(existing_hint_conjuncts, left.node, and_node))
                                {
                                    /// Within one source it filters nothing beyond the original chain,
                                    /// so add it as `indexHint`: it still prunes, but does not execute.
                                    /// Not if the join's left side is preserved: the join evaluates the input-less `indexHint` there.
                                    auto index_hint_node = std::make_shared<FunctionNode>("indexHint");
                                    index_hint_node->getArguments().getNodes().push_back(and_node);
                                    index_hint_node->resolveAsFunction(FunctionIndexHint::createImplied());
                                    function_node.getArguments().getNodes().push_back(index_hint_node);
                                }
                            }
                        }
                    }

                    /// Don't recurse through constant intermediate nodes — any inference would be
                    /// redundant. E.g. `x < 3 AND y > 3 AND y < 10` builds the chain
                    /// 10 > y > 3 > x, and chaining through constant 3 would add `x < 10`
                    /// which is strictly weaker than the existing `x < 3`.
                    if (!left.node->as<ConstantNode>())
                        self(pairs, left.node, constant ? constant : current->as<ConstantNode>(), compare_type, path_domain);
                }
            }
        };

        /// Start from large constant
        for (const auto & constant : greater_constants)
        {
            visited.clear();
            find_pairs(greater_pairs, constant.node, nullptr, CompareType::equals, {});
        }

        /// Start from small constant
        for (const auto & constant : less_constants)
        {
            visited.clear();
            find_pairs(less_pairs, constant.node, nullptr, CompareType::equals, {});
        }

        if (function_node.getArguments().getNodes().size() > arguments_size_before)
            and_nodes_before_compare_chain.emplace(node, AndNodeBeforeCompareChain{arguments_size_before, function_before});

        auto and_function_resolver = FunctionFactory::instance().get("and", getContext());
        function_node.resolveAsFunction(and_function_resolver);
    }

    /** Prune redundant comparisons of the same expression with constants in an OR chain, and detect a chain that
      * is always true. Controlled by `optimize_redundant_comparisons`, like the rewrite of AND chains.
      *
      * `a OR b` is `NOT (NOT a AND NOT b)`, so the operands are negated and given to the analysis of AND chains:
      *   - a negated operand that is redundant there is an operand that another one covers: `x < 3 OR x < 7` -> `x < 7`;
      *   - a contradiction there is a chain that covers every value: `x > 5 OR x <= 5` -> `1`;
      *   - a tightened bound there is a widened one here: `x < 3 OR x = 3` -> `x <= 3`.
      * The negation of a comparison is a comparison only for a type whose values are all ordered, see `isTotallyOrderedType`.
      */
    void tryOptimizeOrCompareChain(QueryTreeNodePtr & node)
    {
        auto & function_node = node->as<FunctionNode &>();
        chassert(function_node.getFunctionName() == "or");

        if (!getSettings()[Setting::optimize_redundant_comparisons] || function_node.getResultType()->isNullable())
            return;

        /// An operand of the type `Nothing`, such as the argument of a lambda over an empty array, makes the chain
        /// a `Nothing` as well. It holds no value: neither a constant nor a chain without an operand has this type.
        if (isNothing(function_node.getResultType()))
            return;

        /// With filled-in keys the chain is kept as it is outside of filters: with other operands it could become
        /// equal to a key and read the filled-in value instead of computing its own.
        if (!nodes_keeping_redundant_equals.empty() && nodes_keeping_redundant_equals.back().contains(node.get()))
            return;

        /// The comparison of a node with the expression on the left, e.g. `greater` for `3 < x`.
        const auto get_comparison = [](const QueryTreeNodePtr & comparison)
        {
            const auto & function = comparison->as<FunctionNode &>();
            const auto comparison_function = toComparisonFunction(function.getFunctionName());
            chassert(comparison_function);
            const bool constant_on_left = function.getArguments().getNodes()[0]->as<ConstantNode>() != nullptr;
            return constant_on_left ? flipComparisonFunction(*comparison_function) : *comparison_function;
        };

        /// The negated comparisons, by expression.
        ComparisonFilterMap filter_map;
        IndexedNodes all_operands;
        bool is_always_true = false;
        bool has_comparison_that_can_throw = false;
        size_t argument_index = 0;
        for (const auto & argument : function_node.getArguments())
        {
            const auto * argument_function = argument->as<FunctionNode>();
            const ConstantNode * constant = nullptr;
            QueryTreeNodePtr expression;
            if (argument_function && toComparisonFunction(argument_function->getFunctionName())
                && !isNullableOrLowCardinalityNullable(argument->getResultType()))
            {
                const auto & function_arguments = argument_function->getArguments().getNodes();
                const auto * lhs_constant = function_arguments[0]->as<ConstantNode>();
                const auto * rhs_constant = function_arguments[1]->as<ConstantNode>();
                if (lhs_constant && !rhs_constant && !lhs_constant->getValue().isNull())
                {
                    constant = lhs_constant;
                    expression = function_arguments[1];
                }
                else if (rhs_constant && !lhs_constant && !rhs_constant->getValue().isNull())
                {
                    constant = rhs_constant;
                    expression = function_arguments[0];
                }
            }

            /// Like in AND chains, operands with non-deterministic or aggregate functions are kept as they are.
            if (!constant || !isTotallyOrderedType(expression->getResultType())
                || !isConstantComparedInTypeOfExpression(expression->getResultType(), constant->getResultType())
                || isDateComparedWithDateTime(expression->getResultType(), constant->getResultType())
                || hasNonDeterministicFunction(expression) || hasAggregateFunctionNodes(expression))
            {
                /// A comparison with a constant that does not convert to the type of the expression can throw,
                /// which a chain that is folded to a constant would hide.
                if (constant && !tryConvertToColumnType(constant, removeLowCardinality(expression->getResultType()), getContext()))
                    has_comparison_that_can_throw = true;

                all_operands.emplace_back(argument_index, argument);
                ++argument_index;
                continue;
            }

            ComparisonFilterInfo negated_filter{constant, negateComparisonFunction(get_comparison(argument)), argument, {}, argument_index};
            if (addComparisonFilter(filter_map, expression, std::move(negated_filter), /*enable_pruning=*/ true, getContext())
                == AddComparisonFilterResult::ALWAYS_FALSE)
                is_always_true = true;
            ++argument_index;
        }

        if (is_always_true)
        {
            /// A comparison with a constant that does not convert to the type of the expression can throw, and the
            /// constant would hide it. The checks are the ones of the AND chain that folds to `false`.
            if (has_comparison_that_can_throw)
                return;

            for (const auto & entry : filter_map)
                for (const auto & filter : entry.second.opaque_filters)
                    if (!filter.converted_value)
                        return;

            if (isNothing(function_node.getResultType()) || hasAggregateFunctionNodes(node) || hasFunctionNode(node, "arrayJoin"))
                return;

            node = std::make_shared<ConstantNode>(1u, function_node.getResultType());
            return;
        }

        /// The negated comparisons that are left become operands again.
        bool any_modified = false;
        const auto add_operand = [&](ComparisonFilterInfo & negated_filter, bool analyzed)
        {
            /// Unless the analysis changed the comparison, the operand is the node that was written.
            const auto comparison = negateComparisonFunction(negated_filter.function);
            if (analyzed && (negated_filter.modified || negated_filter.constant_rewritten || get_comparison(negated_filter.original_node) != comparison))
            {
                negated_filter.function = comparison;
                rebuildComparisonNode(negated_filter, getContext());
                any_modified = true;
            }
            all_operands.emplace_back(negated_filter.original_index, std::move(negated_filter.original_node));
        };

        for (auto & [_, filters] : filter_map)
        {
            for (auto & filter : filters.range_filters)
                add_operand(filter, true);
            for (auto & [value, filter] : filters.not_equals_filters)
                add_operand(filter, true);
            for (auto & filter : filters.opaque_filters)
                add_operand(filter, false);
        }

        if (all_operands.size() == function_node.getArguments().getNodes().size() && !any_modified)
            return;

        /// Every comparison is always false and there is nothing else.
        if (all_operands.empty())
        {
            node = std::make_shared<ConstantNode>(0u, function_node.getResultType());
            return;
        }

        std::sort(all_operands.begin(), all_operands.end(), [](const auto & a, const auto & b) { return a.first < b.first; });

        QueryTreeNodes or_operands;
        or_operands.reserve(all_operands.size());
        for (auto & [_, operand] : all_operands)
            or_operands.push_back(std::move(operand));

        if (or_operands.size() == 1)
        {
            /// A comparison is 0 or 1, as the function is; any other operand stays inside the function.
            const auto * operand_function = or_operands[0]->as<FunctionNode>();
            if (operand_function && toComparisonFunction(operand_function->getFunctionName())
                && or_operands[0]->getResultType()->equals(*function_node.getResultType()))
            {
                node = std::move(or_operands[0]);
                return;
            }
            or_operands.push_back(std::make_shared<ConstantNode>(static_cast<UInt8>(0), function_node.getResultType()));
        }

        function_node.getArguments().getNodes() = std::move(or_operands);
        function_node.resolveAsFunction(FunctionFactory::instance().get("or", getContext()));
    }

    void tryReplaceOrEqualsChainWithIn(QueryTreeNodePtr & node)
    {
        auto & function_node = node->as<FunctionNode &>();
        chassert(function_node.getFunctionName() == "or");

        QueryTreeNodes or_operands;

        QueryTreeNodePtrWithLocalHashMap<QueryTreeNodes> node_to_equals_functions;
        QueryTreeNodePtrWithLocalHashMap<QueryTreeNodeConstRawPtrWithLocalHashSet> node_to_constants;

        for (const auto & argument : function_node.getArguments())
        {
            auto * argument_function = argument->as<FunctionNode>();
            if (!argument_function || argument_function->getFunctionName() != "equals")
            {
                or_operands.push_back(argument);
                continue;
            }

            /// collect all equality checks (x = value)

            const auto & equals_arguments = argument_function->getArguments().getNodes();
            const auto & lhs = equals_arguments[0];
            const auto & rhs = equals_arguments[1];

            const auto add_equals_function_if_not_present = [&](const auto & expression_node, const ConstantNode * constant)
            {
                auto & constant_set = node_to_constants[expression_node];
                if (!constant_set.contains(constant))
                {
                    constant_set.insert(constant);
                    node_to_equals_functions[expression_node].push_back(argument);
                }
            };

            if (const auto * lhs_literal = lhs->as<ConstantNode>();
                lhs_literal && !lhs_literal->getValue().isNull())
                add_equals_function_if_not_present(rhs, lhs_literal);
            else if (const auto * rhs_literal = rhs->as<ConstantNode>();
                     rhs_literal && !rhs_literal->getValue().isNull())
                add_equals_function_if_not_present(lhs, rhs_literal);
            else
                or_operands.push_back(argument);
        }

        for (auto & [expression, equals_functions] : node_to_equals_functions)
        {
            const auto & settings = getSettings();
            if (equals_functions.size() < settings[Setting::optimize_min_equality_disjunction_chain_length]
                && !expression.node->getResultType()->lowCardinality())
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }

            /// `in` rejects Dynamic-structure arguments outright, so building it would turn a working
            /// OR chain into an error. Keep the original comparisons.
            if (expression.node->getResultType()->hasDynamicStructure())
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }

            /// `equals` on a `Variant` may compare the constant within each row's own alternative, while
            /// the set stores it in one alternative, so the two can match different rows.
            if (anyInTypeTree(*expression.node->getResultType(), [](const IDataType & type) { return isVariant(type); }))
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }

            /// `transform_null_in` renames the `in` family during resolution, which every pass runs after.
            const auto in_function_name
                = getInFunctionNameForPassCreatedNode("in", expression.node->getResultType(), getContext());
            if (!in_function_name)
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }

            const auto expr_type = removeLowCardinality(expression.node->getResultType());

            bool is_any_nullable = false;
            bool all_constants_convert_losslessly = true;
            /// A `Field` does not keep the type of a `Dynamic` value or a `Variant` alternative, so the set may
            /// put such a constant into a different type than the one `equals` compares.
            const auto loses_type_in_field = [](const IDataType & type)
            {
                const auto * variant = typeid_cast<const DataTypeVariant *>(&type);
                return isDynamic(type) || (variant && variant->getVariants().size() > 1);
            };
            Tuple args;
            args.reserve(equals_functions.size());
            DataTypes tuple_element_types;
            /// first we create tuple from RHS of equals functions
            for (const auto & equals : equals_functions)
            {
                is_any_nullable |= removeLowCardinality(equals->getResultType())->isNullable();

                const auto * equals_function = equals->as<FunctionNode>();
                chassert(equals_function && equals_function->getFunctionName() == "equals");

                const auto & equals_arguments = equals_function->getArguments().getNodes();
                const auto * literal = equals_arguments[1]->as<ConstantNode>();
                if (!literal)
                {
                    literal = equals_arguments[0]->as<ConstantNode>();
                    chassert(literal);
                }

                args.push_back(literal->getValue());
                tuple_element_types.push_back(literal->getResultType());

                /// The set converts each element to the expression's type, while the comparison it
                /// replaces is evaluated in the wider of the two: a lossy conversion makes them disagree.
                /// A NULL constant is excluded above, so it never reaches this check.
                if (!tryConvertToColumnType(literal, expr_type, getContext()))
                    all_constants_convert_losslessly = false;

                if (anyInTypeTree(*literal->getResultType(), loses_type_in_field))
                    all_constants_convert_losslessly = false;
            }

            if (!all_constants_convert_losslessly)
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }

            auto rhs_node = std::make_shared<ConstantNode>(std::move(args), make_intrusive<DataTypeTuple>(std::move(tuple_element_types)));

            auto in_function = std::make_shared<FunctionNode>(*in_function_name);
            in_function->markAsOperator();

            QueryTreeNodes in_arguments;
            in_arguments.reserve(2);
            in_arguments.push_back(expression.node);
            in_arguments.push_back(std::move(rhs_node));

            in_function->getArguments().getNodes() = std::move(in_arguments);
            in_function->resolveAsFunction(FunctionFactory::instance().get(*in_function_name, getContext()));

            DataTypePtr result_type = in_function->getResultType();
            const auto * type_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(result_type.get());
            if (type_low_cardinality)
                result_type = type_low_cardinality->getDictionaryType();
            /// The replacement must not be more nullable than the equals it replaces: for a Variant
            /// expression `in` resolves through the variant adaptor to Nullable(UInt8) while the
            /// original equals resolved to UInt8. Ancestors already captured the OR's result type, so
            /// keep the original chain rather than change it.
            if (result_type->isNullable() && !is_any_nullable)
            {
                std::move(equals_functions.begin(), equals_functions.end(), std::back_inserter(or_operands));
                continue;
            }
            /** For `k :: UInt8`, expression `k = 1 OR k = NULL` with result type Nullable(UInt8)
              * is replaced with `k IN (1, NULL)` with result type UInt8.
              * Convert it back to Nullable(UInt8).
              * And for `k :: LowCardinality(UInt8)`, the transformation of `k IN (1, NULL)` results in type LowCardinality(UInt8).
              * Convert it to LowCardinality(Nullable(UInt8)).
              */
            if (is_any_nullable && !result_type->isNullable())
            {
                DataTypePtr new_result_type = make_intrusive<DataTypeNullable>(result_type);
                if (type_low_cardinality)
                {
                    new_result_type = make_intrusive<DataTypeLowCardinality>(new_result_type);
                }
                auto in_function_nullable = createCastFunction(std::move(in_function), std::move(new_result_type), getContext());
                or_operands.push_back(std::move(in_function_nullable));
            }
            else
            {
                or_operands.push_back(std::move(in_function));
            }
        }

        if (or_operands.size() == function_node.getArguments().getNodes().size())
            return;

        if (or_operands.size() == 1)
        {
            /// if the result type of operand is the same as the result type of OR
            /// we can replace OR with the operand
            if (or_operands[0]->getResultType()->equals(*function_node.getResultType()))
            {
                node = std::move(or_operands[0]);
                return;
            }

            /// otherwise add a stub 0 to make OR correct
            or_operands.push_back(std::make_shared<ConstantNode>(static_cast<UInt8>(0), function_node.getResultType()));
        }

        auto or_function_resolver = FunctionFactory::instance().get("or", getContext());
        function_node.getArguments().getNodes() = std::move(or_operands);
        function_node.resolveAsFunction(or_function_resolver);
    }

    void tryOptimizeOutRedundantEquals(QueryTreeNodePtr & node)
    {
        auto match = matchRedundantBooleanComparison(node->as<FunctionNode &>());
        if (!match)
            return;

        const auto & [replacement_function, negate] = *match;
        auto function_node_type = node->getResultType();
        auto original_node = node;

        if (negate)
        {
            auto not_resolver = FunctionFactory::instance().get("not", getContext());
            const auto not_node = std::make_shared<FunctionNode>("not");
            not_node->markAsOperator();
            auto & arguments = not_node->getArguments().getNodes();
            arguments.reserve(1);
            arguments.push_back(replacement_function);
            not_node->resolveAsFunction(not_resolver->build(not_node->getArgumentColumns()));
            node = not_node;
        }
        else
            node = replacement_function;

        if (!function_node_type->equals(*node->getResultType()))
        {
            /// Result of replacement_function can be low cardinality or nullable, while redundant equal
            /// returns UInt8, and this equal can be an argument of external function -
            /// so we want to convert replacement_function to the expected UInt8
            /// An example when it can be Nullable - using GROUP BY with GROUPING SETS and group_by_use_nulls = true
            if (!removeNullable(removeLowCardinality(function_node_type))->equals(*removeNullable(removeLowCardinality(node->getResultType()))))
            {
                /// Types differ beyond Nullable/LowCardinality wrappers (e.g. Variant types),
                /// bail out and keep the original equals expression.
                node = original_node;
                return;
            }
            node = createCastFunction(node, function_node_type, getContext());
        }
    }
};

void LogicalExpressionOptimizerPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    /// The JOIN ON rewrites and the derivation of transitive comparisons run first: the derivation sees the rewritten JOIN ON,
    /// and the conflict detector of the other rewrites sees the derived conjuncts (`x = 3 AND x = y AND y = 5` -> FALSE).
    {
        /// Destroyed before the next visitor: the references its caches hold would make unshared nodes look shared.
        LogicalExpressionOptimizerVisitor and_compare_chain_visitor(context, LogicalExpressionOptimizerVisitor::Mode::JOIN_ON_AND_COMPARE_CHAIN);
        and_compare_chain_visitor.visit(query_tree_node);
        and_compare_chain_visitor.revertAndCompareChainIfBudgetExceeded();
    }

    LogicalExpressionOptimizerVisitor visitor(std::move(context), LogicalExpressionOptimizerVisitor::Mode::OTHER_REWRITES);
    visitor.visit(query_tree_node);
}

}
