#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Common/MapWithMemoryTracking.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunctionAdaptors.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <base/types.h>
#include <unordered_map>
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

/// What the extraction needs to know about the whole subgraph that calculates a node.
struct SubgraphProperties
{
    /// The subgraph only uses columns from the list.
    /// Also false for subgraphs containing ARRAY_JOIN, because pushing such predicates below
    /// a JOIN would cause the array expansion to execute twice (once in the pushed-down filter
    /// and once in the original filter above the JOIN), producing duplicate rows.
    /// Also false for subgraphs with a function that is not deterministic in the scope of the query:
    /// the extracted predicate runs in addition to the filter above the JOIN, so a per-row draw such as
    /// `rand` happens twice and only a row passing both survives; a lambda body is a separate DAG.
    bool only_depends_on_available_columns = false;
    /// The subgraph reads at least one column.
    bool depends_on_some_column = false;
};

using SubgraphPropertiesMap = std::unordered_map<const ActionsDAG::Node *, SubgraphProperties>; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- the map type `computeForNodes` takes

/// Each node is computed once and remembered in `properties`. A node can be reached by many paths:
/// expressions that reuse a subexpression, such as `concat(x, x)` nested over several subqueries,
/// have exponentially many of them, so a walk that follows every path does not finish in reasonable time.
SubgraphProperties getSubgraphProperties(const ActionsDAG::Node & node, const NameSet & available_columns, SubgraphPropertiesMap & properties)
{
    computeForNodes<SubgraphProperties>({&node}, properties, [&](const ActionsDAG::Node * current)
    {
        SubgraphProperties result;
        if (current->type == ActionsDAG::ActionType::INPUT)
        {
            result.only_depends_on_available_columns = available_columns.contains(current->result_name);
            result.depends_on_some_column = true;
            return result;
        }

        result.only_depends_on_available_columns = current->type != ActionsDAG::ActionType::ARRAY_JOIN
            && allNodeFunctions(*current, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); });

        for (const auto * child : current->children)
        {
            const auto & child_properties = properties.at(child);
            result.only_depends_on_available_columns = result.only_depends_on_available_columns && child_properties.only_depends_on_available_columns;
            result.depends_on_some_column = result.depends_on_some_column || child_properties.depends_on_some_column;
        }
        return result;
    });

    return properties.at(&node);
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
bool isUsefulToPreFilterWith(const ActionsDAG::Node & node, bool depends_on_some_column)
{
    if (depends_on_some_column)
        return true;

    if (!node.column)
        return false;

    const ConstantFilterDescription constant_filter(*node.column);
    return constant_filter.always_false;
}

/// Extract all conditions from the filter that use only columns from the list.
/// The resulting condition is broader then the full filter but can be used to early pre-filtering of the data
ConditionList extractPartialPredicate(
    const ActionsDAG::Node & node,
    const NameSet & available_columns,
    bool only_conditions_safe_on_more_rows,
    ShortCircuitFunctionEvaluation short_circuit_function_evaluation,
    SubgraphPropertiesMap & properties)
{
    const bool is_conjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "and";
    const bool is_disjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "or";
    if (is_conjunction)
    {
        ConditionList conjuction_template;
        conjuction_template.condition_type = ConditionList::And;
        for (const auto * child : node.children)
        {
            auto child_condition_template = extractPartialPredicate(
                *child, available_columns, only_conditions_safe_on_more_rows, short_circuit_function_evaluation, properties);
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
            auto child_condition_template = extractPartialPredicate(
                *child, available_columns, only_conditions_safe_on_more_rows, short_circuit_function_evaluation, properties);
            if (child_condition_template.assumedTrue())
                return ConditionList{}; /// The whole disjunction can be assumed True, so it in not included into partial predicate

            disjuction_template.subconditions.emplace_back(std::move(child_condition_template));
        }
        return disjuction_template;
    }
    else if (node.type == ActionsDAG::ActionType::ALIAS)
    {
        return extractPartialPredicate(
            *node.children.front(), available_columns, only_conditions_safe_on_more_rows, short_circuit_function_evaluation, properties);
    }
    else
    {
        const auto node_properties = getSubgraphProperties(node, available_columns, properties);
        if (!node_properties.only_depends_on_available_columns)
            return ConditionList{}; /// If the subtree depends on other columns then we cannot include it into partial predicate, so assume it's True

        /// `and` and `or` execute it only on the rows that the conditions before it pass
        if (mustFollowPrecedingConditions(&node, short_circuit_function_evaluation))
            return ConditionList{};

        /// the partial predicate also gets the rows that the conditions it leaves out reject
        if (only_conditions_safe_on_more_rows && !canBeMovedToTheFrontOfAndChain(&node))
            return ConditionList{};

        if (!isUsefulToPreFilterWith(node, node_properties.depends_on_some_column))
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
    bool only_conditions_safe_on_more_rows,
    ShortCircuitFunctionEvaluation short_circuit_function_evaluation);
std::optional<ActionsDAG> tryToExtractPartialPredicate(
    const ActionsDAG & original_dag,
    const std::string & filter_name,
    const Names & available_columns,
    bool only_conditions_safe_on_more_rows,
    ShortCircuitFunctionEvaluation short_circuit_function_evaluation)
{
    if (!original_dag.tryFindInOutputs(filter_name))
        return {};

    ActionsDAG full_dag = original_dag.clone();

    const ActionsDAG::Node & predicate = full_dag.findInOutputs(filter_name);

    SubgraphPropertiesMap properties;
    auto predicate_template = extractPartialPredicate(
        predicate,
        NameSet(available_columns.begin(), available_columns.end()),
        only_conditions_safe_on_more_rows,
        short_circuit_function_evaluation,
        properties);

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
    /// getSubgraphProperties), any ARRAY_JOIN surviving here is an artifact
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
