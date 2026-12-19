#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/NaNUtils.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunctionAdaptors.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <base/types.h>
#include <algorithm>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace QueryPlanOptimizations
{

namespace
{

/// Represents a list of conjunctive or disjunctive conditions
/// Some sub-conditions are references to the existing nodes in the DAG, others are conjunctions or disjunctions
/// that are not present in the original DAG
/// Example: when we have a filter on 2 tables n1 and n2:
///     (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR
///     (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
/// the goal is to extract separate partial filters for each table
/// for n1:
///     n1.n_name = 'FRANCE' OR n1.n_name = 'GERMANY'
/// for n2:
///     n2.n_name = 'GERMANY' OR n2.n_name = 'FRANCE'
///
/// The idea is to traverse all the conjunctions and disjunctions in the original condition and
///  1. replace elements of conjunctions that depend on other columns with 'True'
///  2. replace the whole disjunctions with 'True' if any element depends on other columns
struct ConditionList
{
    enum ConditionType
    {
        SingleCondition,
        And,
        Or
    };

    ConditionType condition_type = SingleCondition;
    ActionsDAG::NodeRawConstPtrs existing_nodes;
    VectorWithMemoryTracking<ConditionList> subconditions;

    [[nodiscard]] bool assumedTrue() const
    {
        return existing_nodes.empty() &&
            (subconditions.empty() || (subconditions.size() == 1 && subconditions.front().assumedTrue()));
    }
};

/// Check if the whole subgraph that calculates the node only uses columns from the list.
/// Also rejects subgraphs containing ARRAY_JOIN, because pushing such predicates below
/// a JOIN would cause the array expansion to execute twice (once in the pushed-down filter
/// and once in the original filter above the JOIN), producing duplicate rows.
bool onlyDependsOnAvailableColumns(const ActionsDAG::Node & node, const NameSet & available_columns)
{
    if (node.type == ActionsDAG::ActionType::INPUT)
    {
        return available_columns.contains(node.result_name);
    }
    else if (node.type == ActionsDAG::ActionType::ARRAY_JOIN)
    {
        return false;
    }
    else
    {
        /// The extracted predicate runs in addition to the filter above the JOIN, so a per-row draw such as
        /// `rand` happens twice and only a row passing both survives; a lambda body is a separate DAG.
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); }))
            return false;

        for (const auto * child : node.children)
        {
            if (!onlyDependsOnAvailableColumns(*child, available_columns))
                return false;
        }
        return true;
    }
}

bool dependsOnSomeColumn(const ActionsDAG::Node & node)
{
    if (node.type == ActionsDAG::ActionType::INPUT)
        return true;

    for (const auto * child : node.children)
    {
        if (dependsOnSomeColumn(*child))
            return true;
    }

    return false;
}

/// A condition that reads no column is the same for every row, so pre-filtering a side with it can
/// only do one useful thing: a constant that is already known to be false makes the side's read
/// provably empty, which the join-order estimator turns into an exact empty relation
/// (`04516_join_order_estimation_pruned_parts`). Anything else - a `materialize(1)`, a folded true
/// constant - removes nothing and only interposes a `Filter` step, which changes what later
/// optimizations recognize: a `Filter` above a key-value right side hides the prepared storage, so
/// a forced `join_algorithm = 'direct'` had no algorithm left and the query failed with
/// `NOT_IMPLEMENTED` as soon as such a conjunct was added to the `WHERE` clause.
///
/// The always-false case is deliberately limited to a constant the DAG has already folded. Deriving
/// it for an unfolded expression such as `materialize(0)` would be strictly worse: it buys only
/// symmetry with the folded case, and it costs the `NOT_IMPLEMENTED` above for one more class of
/// queries, because the filter it lets through is the very `Filter` that hides the key-value side.
/// For the same reason the caller does not offer a side whose push-down is disabled at all, even
/// though a column-free conjunct passes the column check for it vacuously.
bool isUsefulToPreFilterWith(const ActionsDAG::Node & node)
{
    if (dependsOnSomeColumn(node))
        return true;

    if (!node.column)
        return false;

    const ConstantFilterDescription constant_filter(*node.column);
    return constant_filter.always_false;
}

/// One side of an interval: an existing comparison node of the expression with a constant, and the constant.
struct RangeBound
{
    const ActionsDAG::Node * node = nullptr;
    Field value;
    bool inclusive = false;
};

/// The interval a disjunct allows for one expression. A missing bound is unbounded.
struct RangeInterval
{
    std::optional<RangeBound> lower;
    std::optional<RangeBound> upper;
};

/// Whether the comparisons of an expression of `expression_type` with constants of `constant_type` order the expression
/// against the constants the way `accurateLess` orders the constants: a number with an integer or a float, a string with
/// a string. A decimal constant is not supported: an integer expression is compared with it at the decimal's scale, in a
/// common type that depends on the order of the arguments, so without `decimal_check_overflow` the comparisons can wrap.
bool isRangeConstantSupported(const DataTypePtr & expression_type, const DataTypePtr & constant_type, const Field & value)
{
    /// NULL compares as NULL and NaN as false with everything, so neither bounds an interval.
    if (value.isNull() || (value.getType() == Field::Types::Float64 && isNaN(value.safeGet<Float64>())))
        return false;

    const auto expression = removeNullable(removeLowCardinality(expression_type));
    const WhichDataType expression_which(expression);
    const WhichDataType constant_which(removeNullable(constant_type));

    /// Not `FixedString`: it compares with a string padded with zero bytes, which can order two constants differently.
    if (expression_which.isString())
        return constant_which.isString();

    if (!expression_which.isNumber() || !(constant_which.isInteger() || constant_which.isFloat()))
        return false;

    /// An integer compared with a decimal is brought to the decimal's scale, which wraps without `decimal_check_overflow`
    /// unless the integer is within the decimal's range.
    if (expression_which.isDecimal() && constant_which.isInteger())
    {
        const Int512 limit = DecimalUtils::scaleMultiplier<Int512>(getDecimalPrecision(*expression) - getDecimalScale(*expression));
        return accurateLess(Field(Int512(-limit)), value) && accurateLess(value, Field(limit));
    }

    return true;
}

/// Constants of different integer types are ordered by `accurateLess` exactly. Other constants must have the same type,
/// so that every comparison of the group converts the expression in the same way.
bool areRangeConstantTypesCompatible(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    const auto lhs_type = removeNullable(lhs);
    const auto rhs_type = removeNullable(rhs);
    if (WhichDataType(lhs_type).isInteger() && WhichDataType(rhs_type).isInteger())
        return true;
    return lhs_type->equals(*rhs_type);
}

/// Adds the bound that the comparison `node` puts on its non-constant argument to `interval`. Returns false if the node is
/// not a range comparison of `expression` (set on the first call) with a supported constant, or if `interval` already has
/// a bound on that side.
bool addRangeBound(const ActionsDAG::Node & node, const ActionsDAG::Node *& expression, DataTypePtr & constant_type, RangeInterval & interval)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.size() != 2)
        return false;

    const auto & name = node.function_base->getName();
    const bool is_greater = name == "greater" || name == "greaterOrEquals";
    const bool is_less = name == "less" || name == "lessOrEquals";
    if (!is_greater && !is_less)
        return false;

    auto is_constant = [](const ActionsDAG::Node * arg)
    {
        return arg->type == ActionsDAG::ActionType::COLUMN && arg->column && isColumnConst(*arg->column);
    };

    const auto * lhs = skipAliases(node.children[0]);
    const auto * rhs = skipAliases(node.children[1]);
    const bool constant_on_right = is_constant(rhs) && !is_constant(lhs);
    const bool constant_on_left = is_constant(lhs) && !is_constant(rhs);
    if (!constant_on_right && !constant_on_left)
        return false;

    const auto * constant = constant_on_right ? rhs : lhs;
    const auto * argument = constant_on_right ? lhs : rhs;
    if (expression && argument != expression)
        return false;

    Field value = (*constant->column)[0];
    if (!isRangeConstantSupported(argument->result_type, constant->result_type, value))
        return false;
    if (constant_type && !areRangeConstantTypesCompatible(constant_type, constant->result_type))
        return false;

    /// `constant < expression` bounds the expression from below, like `expression > constant`.
    const bool is_lower = constant_on_right ? is_greater : is_less;
    auto & current = is_lower ? interval.lower : interval.upper;
    if (current)
        return false;

    current = RangeBound{.node = &node, .value = std::move(value), .inclusive = name == "greaterOrEquals" || name == "lessOrEquals"};
    expression = argument;
    if (!constant_type)
        constant_type = constant->result_type;
    return true;
}

/// Collects the comparisons of a disjunct, a single condition or a conjunction of them (possibly nested).
bool collectRangeBounds(const ConditionList & condition, const ActionsDAG::Node *& expression, DataTypePtr & constant_type, RangeInterval & interval)
{
    if (condition.condition_type == ConditionList::Or)
        return false;

    for (const auto * node : condition.existing_nodes)
        if (!addRangeBound(*node, expression, constant_type, interval))
            return false;

    for (const auto & subcondition : condition.subconditions)
        if (!collectRangeBounds(subcondition, expression, constant_type, interval))
            return false;

    return true;
}

/// For a disjunction whose every disjunct only bounds the same expression with constants, e.g. the partial predicate
/// `x >= 0 AND x <= 2000 OR x >= 150 AND x <= 3000 OR x >= 50 AND x <= 25000` extracted from TPC-DS query 48, returns the
/// single interval `x >= 0 AND x <= 25000` when the union of the intervals has no gap. Both bounds are existing comparison
/// nodes of the disjuncts. Returns nothing if the union has a gap or is unbounded on both sides, or if anything else is
/// involved. Each comparison yields NULL for a NULL expression, so the result is NULL exactly where the disjunction is.
std::optional<ConditionList> tryMergeRangeDisjunction(const ConditionList & disjunction)
{
    if (disjunction.condition_type != ConditionList::Or || !disjunction.existing_nodes.empty() || disjunction.subconditions.size() < 2)
        return {};

    const ActionsDAG::Node * expression = nullptr;
    DataTypePtr constant_type;
    VectorWithMemoryTracking<RangeInterval> intervals;
    intervals.reserve(disjunction.subconditions.size());

    for (const auto & disjunct : disjunction.subconditions)
    {
        RangeInterval interval;
        if (!collectRangeBounds(disjunct, expression, constant_type, interval) || (!interval.lower && !interval.upper))
            return {};

        /// An empty interval (e.g. `x >= 5 AND x <= 3`) is not merged.
        if (interval.lower && interval.upper)
        {
            if (accurateLess(interval.upper->value, interval.lower->value))
                return {};
            if (accurateEquals(interval.lower->value, interval.upper->value) && !(interval.lower->inclusive && interval.upper->inclusive))
                return {};
        }

        intervals.push_back(std::move(interval));
    }

    /// Order by lower bound: unbounded first, then by value, inclusive before exclusive.
    std::sort(intervals.begin(), intervals.end(), [](const RangeInterval & lhs, const RangeInterval & rhs)
    {
        if (!lhs.lower || !rhs.lower)
            return !lhs.lower && rhs.lower;
        if (accurateLess(lhs.lower->value, rhs.lower->value))
            return true;
        if (accurateLess(rhs.lower->value, lhs.lower->value))
            return false;
        return lhs.lower->inclusive && !rhs.lower->inclusive;
    });

    const std::optional<RangeBound> lower = intervals.front().lower;
    std::optional<RangeBound> upper = intervals.front().upper;
    for (size_t i = 1; i < intervals.size() && upper; ++i)
    {
        const auto & next = intervals[i];
        if (next.lower)
        {
            /// A gap between the intervals: their union is not one interval.
            if (accurateLess(upper->value, next.lower->value))
                return {};
            if (accurateEquals(upper->value, next.lower->value) && !upper->inclusive && !next.lower->inclusive)
                return {};
        }

        if (!next.upper)
            upper.reset();
        else if (accurateLess(upper->value, next.upper->value) || (accurateEquals(upper->value, next.upper->value) && next.upper->inclusive))
            upper = next.upper;
    }

    if (!lower && !upper)
        return {};

    ConditionList merged;
    merged.condition_type = ConditionList::And;
    for (const auto & bound : {lower, upper})
        if (bound)
            merged.subconditions.push_back(ConditionList{.condition_type = ConditionList::SingleCondition, .existing_nodes = {bound->node}, .subconditions = {}});
    return merged;
}

/// Extract all conditions from the filter that use only columns from the list.
/// The resulting condition is broader then the full filter but can be used to early pre-filtering of the data
ConditionList extractPartialPredicate(const ActionsDAG::Node & node, const NameSet & available_columns, bool only_conditions_safe_on_more_rows)
{
    const bool is_conjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "and";
    const bool is_disjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "or";
    if (is_conjunction)
    {
        ConditionList conjuction_template;
        conjuction_template.condition_type = ConditionList::And;
        for (const auto * child : node.children)
        {
            auto child_condition_template = extractPartialPredicate(*child, available_columns, only_conditions_safe_on_more_rows);
            if (!child_condition_template.assumedTrue())
                conjuction_template.subconditions.emplace_back(std::move(child_condition_template));
        }
        return conjuction_template;
    }
    else if (is_disjunction)
    {
        ConditionList disjuction_template;
        disjuction_template.condition_type = ConditionList::Or;
        for (const auto * child : node.children)
        {
            auto child_condition_template = extractPartialPredicate(*child, available_columns, only_conditions_safe_on_more_rows);
            if (child_condition_template.assumedTrue())
                return ConditionList{}; /// The whole disjunction can be assumed True, so it in not included into partial predicate

            disjuction_template.subconditions.emplace_back(std::move(child_condition_template));
        }

        /// The disjuncts often keep only ranges of one column from the original condition, which can overlap:
        /// one interval is cheaper to evaluate for every row than the disjunction of all of them.
        if (auto merged = tryMergeRangeDisjunction(disjuction_template))
            return std::move(*merged);

        return disjuction_template;
    }
    else if (node.type == ActionsDAG::ActionType::ALIAS)
    {
        return extractPartialPredicate(*node.children.front(), available_columns, only_conditions_safe_on_more_rows);
    }
    else
    {
        if (!onlyDependsOnAvailableColumns(node, available_columns))
            return ConditionList{}; /// If the subtree depends on other columns then we cannot include it into partial predicate, so assume it's True

        /// the partial predicate also gets the rows that the conditions it leaves out reject
        if (only_conditions_safe_on_more_rows && !canBeMovedToTheFrontOfAndChain(&node))
            return ConditionList{};

        if (!isUsefulToPreFilterWith(node))
            return ConditionList{}; /// Nothing to pre-filter with, so assume it's True

        return ConditionList{
            .condition_type = ConditionList::SingleCondition,
            .existing_nodes = {&node},
            .subconditions = {}
        };
    }
}

const ActionsDAG::Node * buildPredicateFromTemplate(ActionsDAG & full_dag, const ConditionList & predicate_template)
{
    if (predicate_template.assumedTrue())
        return nullptr;

    /// Just 1 element?
    if (predicate_template.existing_nodes.size() + predicate_template.subconditions.size() == 1)
    {
        if (predicate_template.existing_nodes.size() == 1)
            return predicate_template.existing_nodes.front();
        else
            return buildPredicateFromTemplate(full_dag, predicate_template.subconditions.front());
    }

    ActionsDAG::NodeRawConstPtrs children(predicate_template.existing_nodes);

    for (const auto & subcondition : predicate_template.subconditions)
    {
        const auto * subcondition_node = buildPredicateFromTemplate(full_dag, subcondition);
        if (subcondition_node)
            children.push_back(subcondition_node);
    }

    if (children.size() == 1)
        return children.front();

    chassert(predicate_template.condition_type == ConditionList::And || predicate_template.condition_type == ConditionList::Or);

    FunctionOverloadResolverPtr function =
        predicate_template.condition_type == ConditionList::And ?
        std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>()) :
        std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionOr>());

    return &full_dag.addFunction(function, children, {});
}

}

std::optional<ActionsDAG> tryToExtractPartialPredicate(
    const ActionsDAG & original_dag,
    const std::string & filter_name,
    const Names & available_columns,
    bool only_conditions_safe_on_more_rows = false);
std::optional<ActionsDAG> tryToExtractPartialPredicate(
    const ActionsDAG & original_dag,
    const std::string & filter_name,
    const Names & available_columns,
    bool only_conditions_safe_on_more_rows)
{
    if (!original_dag.tryFindInOutputs(filter_name))
        return {};

    ActionsDAG full_dag = original_dag.clone();

    const ActionsDAG::Node & predicate = full_dag.findInOutputs(filter_name);

    auto predicate_template = extractPartialPredicate(
        predicate, NameSet(available_columns.begin(), available_columns.end()), only_conditions_safe_on_more_rows);

    if (predicate_template.assumedTrue())
        return {};

    const auto * predicate_node = buildPredicateFromTemplate(full_dag, predicate_template);

    if (!predicate_node)
        return {};

    full_dag.getOutputs().clear();
    full_dag.addOrReplaceInOutputs(*predicate_node);
    full_dag.removeUnusedActions();

    /// removeUnusedActions unconditionally keeps ARRAY_JOIN nodes because they change
    /// the number of rows. This can bring back INPUT nodes from the other side of the
    /// JOIN that are not available in the target stream. Since extractPartialPredicate
    /// already correctly rejects predicates depending on ARRAY_JOIN (via
    /// onlyDependsOnAvailableColumns), any ARRAY_JOIN surviving here is an artifact
    /// and pushing it below a JOIN would cause duplicate rows.
    if (full_dag.hasArrayJoin())
        return {};

    return full_dag;
}

void addFilterOnTop(QueryPlan::Node & join_node, size_t child_idx, QueryPlan::Nodes & nodes, ActionsDAG filter_dag);
void addFilterOnTop(QueryPlan::Node & join_node, size_t child_idx, QueryPlan::Nodes & nodes, ActionsDAG filter_dag)
{
    auto & new_filter_node = nodes.emplace_back();
    new_filter_node.children = {join_node.children[child_idx]};
    join_node.children[child_idx] = &new_filter_node;

    if (filter_dag.getOutputs().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Filter DAG is expected to have only just the filter column in its output");

    auto filter_column_name = filter_dag.getOutputs().front()->result_name;
    // Let's keep the order inputs for the join
    MultiMapWithMemoryTracking<std::string, const ActionsDAG::Node *> filter_inputs;
    for (const auto * input : filter_dag.getInputs())
        filter_inputs.insert({input->result_name, input});

    for (const auto & input_column : join_node.step->getInputHeaders()[child_idx]->getColumnsWithTypeAndName())
    {
        auto it = filter_inputs.find(input_column.name);
        if (it == filter_inputs.end())
        {
            const auto & new_input = filter_dag.addInput(input_column.name, input_column.type);
            filter_dag.getOutputs().push_back(&new_input);
        }
        else
        {
            filter_dag.getOutputs().push_back(it->second);
            filter_inputs.erase(it);
        }
    }

    const auto filter_input_header = new_filter_node.children.at(0)->step->getOutputHeader();

    new_filter_node.step = std::make_unique<FilterStep>(filter_input_header, std::move(filter_dag), filter_column_name, true);
}

}

}
