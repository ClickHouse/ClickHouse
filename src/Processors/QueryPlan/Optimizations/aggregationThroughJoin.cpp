#include <Processors/QueryPlan/Optimizations/aggregationThroughJoin.h>

#include <Columns/ColumnConst.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

}

namespace DB::QueryPlanOptimizations
{

bool canPassGroupedRowsThroughJoin(JoinKind kind, JoinStrictness strictness, JoinTableSide side)
{
    const JoinKind kind_of_side = side == JoinTableSide::Left ? JoinKind::Left : JoinKind::Right;
    if (kind != JoinKind::Inner && kind != kind_of_side)
        return false;

    switch (strictness)
    {
        case JoinStrictness::All:
            return true;
        case JoinStrictness::Any:
        case JoinStrictness::Semi:
        case JoinStrictness::Anti:
            return kind == kind_of_side;
        default:
            return false;
    }
}

namespace
{

using PathStep = AggregationThroughJoin::PathStep;
using Path = AggregationThroughJoin::Path;

void findPathsImpl(
    QueryPlan::Node & node, VectorWithMemoryTracking<PathStep> & steps, size_t steps_down_to_lowest_join, VectorWithMemoryTracking<Path> & paths)
{
    checkStackSize();

    auto * step = node.step.get();
    if (typeid_cast<ReadFromMergeTree *>(step))
    {
        if (steps_down_to_lowest_join == 0)
            return;

        Path path;
        path.steps.assign(steps.begin(), steps.begin() + steps_down_to_lowest_join);
        path.source = path.steps.back().node->children[path.steps.back().child];
        path.reading = &node;
        paths.push_back(std::move(path));
        return;
    }

    if (typeid_cast<ExpressionStep *>(step) || typeid_cast<FilterStep *>(step))
    {
        if (node.children.size() != 1)
            return;

        steps.push_back({&node, 0});
        findPathsImpl(*node.children.front(), steps, steps_down_to_lowest_join, paths);
        steps.pop_back();
        return;
    }

    if (auto * join = typeid_cast<JoinStepLogical *>(step))
    {
        if (node.children.size() != 2)
            return;

        const auto & join_operator = join->getJoinOperator();
        if (join_operator.set_operation != JoinSetOperation::None)
            return;

        for (size_t child = 0; child < 2; ++child)
        {
            const auto side = child == 0 ? JoinTableSide::Left : JoinTableSide::Right;
            if (!canPassGroupedRowsThroughJoin(join_operator.kind, join_operator.strictness, side))
                continue;

            steps.push_back({&node, child});
            findPathsImpl(*node.children[child], steps, steps.size(), paths);
            steps.pop_back();
        }
    }
}

/// Returns false if a name is in the header twice.
bool addNames(const Block & header, NameSet & names)
{
    NameSet header_names;
    for (const auto & column : header)
    {
        if (!header_names.insert(column.name).second)
            return false;
        names.insert(column.name);
    }
    return true;
}

/// A lambda is not a column that a step can return.
bool isLambda(const ActionsDAG::Node & node)
{
    return WhichDataType(node.result_type).isFunction();
}

bool isConstant(const ActionsDAG::Node & node)
{
    return skipAliases(&node)->type == ActionsDAG::ActionType::COLUMN;
}

/// Whether a function may throw among the ones that compute `nodes`, down to the `computed` nodes.
/// `IFunctionBase::canThrow` is conservative: a function that does not say whether it can throw is assumed to.
bool mayThrow(ActionsDAG::NodeRawConstPtrs nodes, UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> computed)
{
    while (!nodes.empty())
    {
        const auto * current = nodes.back();
        nodes.pop_back();
        if (!computed.insert(current).second)
            continue;

        if (current->type == ActionsDAG::ActionType::FUNCTION)
        {
            DataTypesWithConstInfo arguments;
            arguments.reserve(current->children.size());
            for (const auto * child : current->children)
                arguments.push_back({child->result_type, child->column && isColumnConst(*child->column)});

            if (!current->function_base || current->function_base->canThrow(arguments))
                return true;
        }

        nodes.insert(nodes.end(), current->children.begin(), current->children.end());
    }

    return false;
}

VectorWithMemoryTracking<size_t> positionsOfFalse(const VectorWithMemoryTracking<bool> & flags)
{
    VectorWithMemoryTracking<size_t> positions;
    for (size_t position = 0; position < flags.size(); ++position)
        if (!flags[position])
            positions.push_back(position);
    return positions;
}

}

VectorWithMemoryTracking<Path> AggregationThroughJoin::findPaths(QueryPlan::Node & aggregation_node)
{
    VectorWithMemoryTracking<Path> paths;
    if (aggregation_node.children.size() != 1)
        return paths;

    VectorWithMemoryTracking<PathStep> steps;
    findPathsImpl(*aggregation_node.children.front(), steps, 0, paths);
    return paths;
}

AggregationThroughJoin::AggregationThroughJoin(const AggregatingStep & aggregating_, Path path_)
    : aggregating(aggregating_)
    , path(std::move(path_))
{
}

std::expected<void, String> AggregationThroughJoin::trace()
{
    if (!query.build(*path.source))
        return std::unexpected("the steps between the join and the read cannot be rewritten onto a projection");

    /// The source applies its filters one after another: a filter is computed for the rows that the filters before it
    /// return. The replacement applies their conjunction, which may compute every filter for every row (it depends on
    /// the settings of short-circuit evaluation and of the query plan). So only the first filter may throw.
    if (query.num_filters > 1)
    {
        const auto * conjunction = skipAliases(query.filter_node);
        if (conjunction->type == ActionsDAG::ActionType::FUNCTION)
        {
            if (conjunction->children.size() != query.num_filters)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The conjunction of {} filters of a table under a join has {} arguments", query.num_filters, conjunction->children.size());

            if (mayThrow({conjunction->children.begin() + 1, conjunction->children.end()}, {}))
                return std::unexpected("a filter of the table may throw for the rows that a filter before it removes");
        }
    }

    const auto & source_header = *path.source->step->getOutputHeader();
    if (!addNames(source_header, used_names))
        return std::unexpected("a step between the aggregation and the read has several columns of one name");

    traceSource();

    /// Bottom-up: what every step computes from the columns of the table alone.
    infos.resize(path.steps.size());
    const auto * input_table_nodes = &source_table_nodes;
    for (size_t index = path.steps.size(); index > 0; --index)
    {
        if (auto traced = traceStep(index - 1, *input_table_nodes); !traced)
            return traced;
        input_table_nodes = &infos[index - 1].output_table_nodes;
    }

    /// The aggregation reads the keys, and the arguments of the aggregate functions, which the states replace.
    const auto & description = aggregating.getDescription();
    const Names key_names = description.getKeyNames();
    const AggregateDescriptions aggregates = description.getAggregateDescriptions();
    const auto & top_header = *path.steps.front().node->step->getOutputHeader();
    auto & top = infos.front();
    top.needed.assign(top_header.columns(), false);
    for (const auto & key : key_names)
    {
        if (!top_header.has(key))
            return std::unexpected(fmt::format("the key {} of the aggregation is not found in its input", key));
        top.needed[top_header.getPositionByName(key)] = true;
    }

    for (const auto & aggregate : aggregates)
    {
        if (used_names.contains(aggregate.column_name))
            return std::unexpected(fmt::format("a step under the aggregation already has a column named {}", aggregate.column_name));

        for (const auto & argument : aggregate.argument_names)
        {
            auto it = top.output_table_nodes.find(argument);
            if (it == top.output_table_nodes.end())
                return std::unexpected(fmt::format(
                    "the argument {} of the aggregate function {} is not computed from the columns of the table under the join alone",
                    argument, aggregate.column_name));

            const auto * node = it->second;
            if (node->result_name != argument)
                node = &query.dag->addAlias(*node, argument);
            argument_nodes.emplace(argument, node);
        }
    }

    return {};
}

std::expected<void, String> AggregationThroughJoin::findGroupKeys(const StoredKeys & stored_keys)
{
    chassert(group_keys.empty() && moved_keys.empty() && source_needed.empty());

    const auto & source_header = *path.source->step->getOutputHeader();

    /// Top-down: what every step needs of the step below it.
    for (size_t index = 0; index < path.steps.size(); ++index)
    {
        auto needed_inputs = findNeededInputs(index, stored_keys);
        if (!needed_inputs)
            return std::unexpected(needed_inputs.error());

        if (index + 1 < path.steps.size())
            infos[index + 1].needed = std::move(*needed_inputs);
        else
            source_needed = std::move(*needed_inputs);
    }

    for (size_t position = 0; position < source_header.columns(); ++position)
    {
        if (!source_needed[position])
            continue;

        const auto & name = source_header.getByPosition(position).name;
        auto it = source_table_nodes.find(name);
        if (it == source_table_nodes.end())
            return std::unexpected(fmt::format("the column {} that the steps above the read need cannot be a key of a projection", name));

        group_keys.push_back(name);
        group_key_nodes.push_back(it->second);
    }

    for (const auto & key : moved_keys)
    {
        group_keys.push_back(key.name);
        group_key_nodes.push_back(key.node);
    }

    if (group_keys.empty())
        return std::unexpected("nothing above the join reads the table");

    /// An argument of an aggregate function can be a group key as well, and then both are one column.
    for (size_t i = 0; i < group_keys.size(); ++i)
    {
        auto it = argument_nodes.find(group_keys[i]);
        if (it != argument_nodes.end() && skipAliases(it->second) != skipAliases(group_key_nodes[i]))
            return std::unexpected(fmt::format("the name {} is used for different columns under the aggregation", group_keys[i]));
    }

    return {};
}

void AggregationThroughJoin::traceSource()
{
    if (!query.dag)
        query.dag = ActionsDAG();

    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> outputs;
    for (const auto * output : query.dag->getOutputs())
        outputs.emplace(output->result_name, output);

    /// A column that no expression of the source mentions goes through them, and is not in the DAG.
    for (const auto & column : *path.source->step->getOutputHeader())
    {
        const ActionsDAG::Node * node = nullptr;
        if (auto it = outputs.find(column.name); it != outputs.end())
        {
            node = it->second;
        }
        else
        {
            node = &query.dag->addInput(column.name, column.type);
            query.dag->getOutputs().push_back(node);
        }

        if (node->result_type->equals(*column.type))
            source_table_nodes.emplace(column.name, node);
    }
}

std::expected<void, String> AggregationThroughJoin::traceStep(size_t index, const NamedTableNodes & input_table_nodes)
{
    auto & info = infos[index];
    const auto & node = *path.steps[index].node;
    const auto & output_header = *node.step->getOutputHeader();

    static constexpr auto duplicate_names = "a step between the aggregation and the read has several columns of one name";
    if (!addNames(output_header, used_names))
        return std::unexpected(duplicate_names);

    if (const auto * join = typeid_cast<const JoinStepLogical *>(node.step.get()))
    {
        const size_t child = path.steps[index].child;
        const auto & dag = join->getActionsDAG();
        if (join->hasCorrelatedExpressions() || dag.hasArrayJoin() || isSensitiveToEvaluationCount(dag))
            return std::unexpected("a join above the read has a correlated, `arrayJoin` or non-deterministic expression");

        for (const auto & header : join->getInputHeaders())
            if (!addNames(*header, used_names))
                return std::unexpected(duplicate_names);

        const auto & outputs = dag.getOutputs();
        if (outputs.size() != output_header.columns())
            return std::unexpected("the outputs of a join above the read do not correspond to its header");

        /// The join keeps every row of the side as it is, so a column of the side that it returns has the same values.
        for (const auto * output : outputs)
        {
            const auto * input = skipAliases(output);
            if (input->type != ActionsDAG::ActionType::INPUT)
                continue;

            const JoinActionRef ref(input, join->getExpressionActions());
            if (!(child == 0 ? ref.fromLeft() : ref.fromRight()))
                continue;

            auto it = input_table_nodes.find(input->result_name);
            if (it != input_table_nodes.end() && it->second->result_type->equals(*output->result_type))
                info.output_table_nodes.emplace(output->result_name, it->second);
        }

        return {};
    }

    const ActionsDAG * expression = nullptr;
    const auto * filter = typeid_cast<const FilterStep *>(node.step.get());
    if (filter)
        expression = &filter->getExpression();
    else if (const auto * expression_step = typeid_cast<const ExpressionStep *>(node.step.get()))
        expression = &expression_step->getExpression();
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected step {} on the way from an aggregation to a join", node.step->getName());

    if (expression->hasArrayJoin() || expression->hasCorrelatedColumns() || isSensitiveToEvaluationCount(*expression))
        return std::unexpected("an expression above the join has a correlated, `arrayJoin` or non-deterministic function");

    const auto & input_header = *node.children.front()->step->getOutputHeader();

    /// The columns of the input that the DAG does not read go through the step, after its outputs: make them outputs.
    info.dag = expression->clone();
    auto & dag = *info.dag;
    {
        NameSet read_names;
        for (const auto * input : dag.getInputs())
            read_names.insert(input->result_name);

        for (const auto & column : input_header)
            if (!read_names.contains(column.name))
                dag.getOutputs().push_back(&dag.addInput(column.name, column.type));
    }

    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> outputs;
    for (const auto * output : dag.getOutputs())
        outputs.emplace(output->result_name, output);

    if (filter)
    {
        auto it = outputs.find(filter->getFilterColumnName());
        if (it == outputs.end())
            return std::unexpected("the filter column of a filter above the join is not found");
        info.filter_node = it->second;
        traceNode(info, info.filter_node, input_table_nodes);
    }

    for (const auto & column : output_header)
    {
        auto it = outputs.find(column.name);
        if (it == outputs.end())
            return std::unexpected("the header of an expression above the join does not correspond to its outputs");

        const auto * output = it->second;
        info.header_nodes.push_back(output);

        /// The filter column that a filter keeps is a constant after it.
        const auto traced = traceNode(info, output, input_table_nodes);
        if (traced.reads_table && output != info.filter_node && traced.node->result_type->equals(*column.type))
            info.output_table_nodes.emplace(column.name, traced.node);
    }

    return {};
}

AggregationThroughJoin::Traced
AggregationThroughJoin::traceNode(StepInfo & info, const ActionsDAG::Node * node, const NamedTableNodes & input_table_nodes)
{
    if (auto it = info.traced.find(node); it != info.traced.end())
        return it->second;

    checkStackSize();

    Traced traced;
    switch (node->type)
    {
        case ActionsDAG::ActionType::INPUT:
        {
            auto it = input_table_nodes.find(node->result_name);
            if (it != input_table_nodes.end() && it->second->result_type->equals(*node->result_type))
                traced = {.node = it->second, .reads_table = true};
            break;
        }
        case ActionsDAG::ActionType::COLUMN:
        {
            traced.node = &query.dag->addColumn(node->column, node->result_type, node->result_name, node->is_deterministic_constant);
            break;
        }
        case ActionsDAG::ActionType::ALIAS:
        {
            traced = traceNode(info, node->children.front(), input_table_nodes);
            break;
        }
        case ActionsDAG::ActionType::FUNCTION:
        {
            /// A function of the columns of the table and of constants. Every argument is visited, also when
            /// another one reads something else: the arguments are asked about later.
            ActionsDAG::NodeRawConstPtrs children;
            children.reserve(node->children.size());
            bool reads_only_table = node->function_base != nullptr;
            bool reads_table = false;
            for (const auto * child : node->children)
            {
                const auto traced_child = traceNode(info, child, input_table_nodes);
                reads_only_table &= traced_child.node != nullptr;
                reads_table |= traced_child.reads_table;
                children.push_back(traced_child.node);
            }

            if (reads_only_table)
                traced = {.node = &query.dag->addFunction(node->function_base, std::move(children), node->result_name), .reads_table = reads_table};
            break;
        }
        default:
            break;
    }

    info.traced.emplace(node, traced);
    return traced;
}

size_t AggregationThroughJoin::addMovedKey(const ActionsDAG::Node * table_node, size_t reader)
{
    String name;
    do
    {
        name = fmt::format("__group_key_{}", next_moved_key_number);
        ++next_moved_key_number;
    } while (!used_names.insert(name).second);

    const auto * node = &query.dag->addAlias(*table_node, name);
    moved_keys.push_back({.name = std::move(name), .node = node, .reader = reader});
    return moved_keys.size() - 1;
}

std::expected<VectorWithMemoryTracking<bool>, String>
AggregationThroughJoin::findNeededInputs(size_t index, const StoredKeys & stored_keys)
{
    auto & info = infos[index];
    const auto & node = *path.steps[index].node;

    if (const auto * join = typeid_cast<const JoinStepLogical *>(node.step.get()))
    {
        const size_t child = path.steps[index].child;
        const auto unneeded_inputs = join->getUnneededColumns(positionsOfFalse(info.needed));

        VectorWithMemoryTracking<bool> needed(join->getInputHeaders()[child]->columns(), true);
        for (size_t position : unneeded_inputs.at(child))
            needed.at(position) = false;
        return needed;
    }

    const auto & input_header = *node.children.front()->step->getOutputHeader();
    VectorWithMemoryTracking<bool> needed(input_header.columns(), false);

    ActionsDAG::NodeRawConstPtrs stack;
    for (size_t position = 0; position < info.needed.size(); ++position)
        if (info.needed[position])
            stack.push_back(info.header_nodes[position]);
    if (info.filter_node)
        stack.push_back(info.filter_node);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (!visited.insert(current).second)
            continue;

        switch (current->type)
        {
            case ActionsDAG::ActionType::INPUT:
            {
                needed[input_header.getPositionByName(current->result_name)] = true;
                break;
            }
            case ActionsDAG::ActionType::COLUMN:
                break;
            case ActionsDAG::ActionType::ALIAS:
            {
                stack.push_back(current->children.front());
                break;
            }
            case ActionsDAG::ActionType::FUNCTION:
            {
                /// An expression over the columns of the table alone that the replacement stores is read below the
                /// joins, as a group key: the replacement may store the expression, and not its arguments. Anything
                /// else stays where it is, computed for the rows that the joins return, and asks for its arguments.
                const auto & traced = info.traced.at(current);
                if (traced.reads_table && stored_keys.contains(traced.node) && !isLambda(*current) && !isConstant(*traced.node))
                    info.moved_nodes.emplace(current, addMovedKey(traced.node, index));
                else
                    stack.insert(stack.end(), current->children.begin(), current->children.end());
                break;
            }
            default:
                return std::unexpected("an expression above the join has an action that cannot be rewritten");
        }
    }

    return needed;
}

AggregationThroughJoin::Index AggregationThroughJoin::getIndex() const
{
    Index index;
    for (const auto & [name, node] : argument_nodes)
        index.emplace(name, node);
    for (size_t i = 0; i < group_keys.size(); ++i)
        index[group_keys[i]] = group_key_nodes[i];
    return index;
}

Block AggregationThroughJoin::getExpectedHeader(const Block & states_header) const
{
    Block header;
    for (size_t i = 0; i < group_keys.size(); ++i)
    {
        const auto & type = group_key_nodes[i]->result_type;
        header.insert({type->createColumn(), type, group_keys[i]});
    }

    for (const auto & column : states_header)
        header.insert(column);

    return header;
}

ActionsDAG AggregationThroughJoin::getActionsBeforeAggregationByGroupKeys() const
{
    TableNodes inputs;
    for (const auto & [_, node] : source_table_nodes)
        inputs.emplace(node, node);

    auto outputs = group_key_nodes;
    NameSet names(group_keys.begin(), group_keys.end());
    for (const auto & aggregate : aggregating.getAggregateDescriptions())
        for (const auto & argument : aggregate.argument_names)
            if (names.insert(argument).second)
                outputs.push_back(argument_nodes.at(argument));

    auto dag = ActionsDAG::foldActionsByProjection(inputs, outputs);

    /// The other columns of the source stop here.
    NameSet read_names;
    for (const auto * input : dag.getInputs())
        read_names.insert(input->result_name);
    for (const auto & column : *path.source->step->getOutputHeader())
        if (!read_names.contains(column.name))
            dag.addInput(column.name, column.type);

    return dag;
}

bool AggregationThroughJoin::mayThrowBeforeAggregationByGroupKeys() const
{
    /// The columns of the source are computed by the source, as they were.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> computed;
    for (const auto & [_, node] : source_table_nodes)
        computed.insert(node);

    auto nodes = group_key_nodes;
    for (const auto & [_, node] : argument_nodes)
        nodes.push_back(node);

    return mayThrow(std::move(nodes), std::move(computed));
}

std::expected<void, String> AggregationThroughJoin::prepare(const SharedHeader & replacement_header)
{
    const auto & description = aggregating.getDescription();
    const Names key_names = description.getKeyNames();
    const AggregateDescriptions aggregates = description.getAggregateDescriptions();
    const size_t added = moved_keys.size() + aggregates.size();

    {
        const auto expected = getExpectedHeader({});
        if (replacement_header->columns() != expected.columns() + aggregates.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The replacement of a table under a join has columns [{}], while the group keys are [{}]",
                replacement_header->dumpNames(), expected.dumpNames());

        for (size_t position = 0; position < expected.columns(); ++position)
        {
            const auto & column = replacement_header->getByPosition(position);
            const auto & expected_column = expected.getByPosition(position);
            if (column.name != expected_column.name || !column.type->equals(*expected_column.type))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The replacement of a table under a join has column {} {} in place of the group key {} {}",
                    column.name, column.type->getName(), expected_column.name, expected_column.type->getName());
        }

        for (size_t i = 0; i < aggregates.size(); ++i)
        {
            const auto & column = replacement_header->getByPosition(expected.columns() + i);
            if (column.name != aggregates[i].column_name)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The replacement of a table under a join has column {} in place of the states of {}",
                    column.name, aggregates[i].column_name);
        }
    }

    new_steps.clear();
    new_steps.resize(path.steps.size());
    projection_step.reset();

    Rebuilt current{.header = replacement_header, .dropped_positions = positionsOfFalse(source_needed), .added = added};
    for (size_t index = path.steps.size(); index > 0; --index)
    {
        const auto & node = *path.steps[index - 1].node;
        const auto former_header = node.step->getOutputHeader();

        current = typeid_cast<const JoinStepLogical *>(node.step.get())
            ? rebuildJoin(index - 1, current)
            : rebuildExpression(index - 1, current);

        /// The columns that remain keep their places and types, and the added ones are the last.
        const auto & header = *current.header;
        const size_t remaining = former_header->columns() - current.dropped_positions.size();
        if (header.columns() < remaining + current.added)
            return std::unexpected(fmt::format("the rewritten {} lost columns", node.step->getName()));

        size_t next_dropped = 0;
        size_t position = 0;
        for (size_t former_position = 0; former_position < former_header->columns(); ++former_position)
        {
            if (next_dropped < current.dropped_positions.size() && current.dropped_positions[next_dropped] == former_position)
            {
                ++next_dropped;
                continue;
            }

            const auto & column = header.getByPosition(position);
            const auto & former_column = former_header->getByPosition(former_position);
            if (column.name != former_column.name || !column.type->equals(*former_column.type))
                return std::unexpected(fmt::format(
                    "the rewritten {} returns {} {} in place of {} {}",
                    node.step->getName(), column.name, column.type->getName(), former_column.name, former_column.type->getName()));
            ++position;
        }
    }

    /// The aggregation that merges the states takes the keys by position, then the states.
    const auto & header = *current.header;
    Names names = key_names;
    for (const auto & aggregate : aggregates)
        names.push_back(aggregate.column_name);

    if (header.getNames() != names)
    {
        ActionsDAG dag;
        UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> inputs;
        for (const auto & column : header)
            inputs.emplace(column.name, &dag.addInput(column.name, column.type));

        for (const auto & name : names)
        {
            auto it = inputs.find(name);
            if (it == inputs.end())
                return std::unexpected(fmt::format("the rewritten steps do not return {}", name));
            dag.getOutputs().push_back(it->second);
        }

        projection_step = std::make_unique<ExpressionStep>(current.header, std::move(dag));
    }

    return {};
}

AggregationThroughJoin::Rebuilt AggregationThroughJoin::rebuildExpression(size_t index, const Rebuilt & child)
{
    const auto & info = infos[index];
    const auto & node = *path.steps[index].node;
    const auto & child_header = *child.header;
    const auto * filter = typeid_cast<const FilterStep *>(node.step.get());

    TableNodes inputs;
    for (const auto * input : info.dag->getInputs())
        inputs.emplace(input, input);
    for (const auto & [moved, key] : info.moved_nodes)
        inputs.emplace(moved, moved_keys[key].node);

    /// A filter column that nothing above needs is removed by the filter.
    bool removes_filter_column = false;
    if (filter)
    {
        removes_filter_column = true;
        for (size_t position = 0; position < info.needed.size(); ++position)
            if (info.needed[position] && info.header_nodes[position] == info.filter_node)
                removes_filter_column = false;
    }

    ActionsDAG::NodeRawConstPtrs outputs;
    if (removes_filter_column)
        outputs.push_back(info.filter_node);
    for (size_t position = 0; position < info.needed.size(); ++position)
        if (info.needed[position])
            outputs.push_back(info.header_nodes[position]);

    auto dag = ActionsDAG::foldActionsByProjection(inputs, outputs);

    /// The added columns that the step does not read go through it, the last. Whatever else the step below returns
    /// stops here: a column that goes through a step by itself would come before the added ones.
    NameSet read_names;
    for (const auto * input : dag.getInputs())
        read_names.insert(input->result_name);

    const size_t first_added = child_header.columns() - child.added;
    size_t added = 0;
    for (size_t position = 0; position < child_header.columns(); ++position)
    {
        const auto & column = child_header.getByPosition(position);
        if (read_names.contains(column.name))
            continue;

        const auto * input = &dag.addInput(column.name, column.type);
        if (position >= first_added)
        {
            dag.getOutputs().push_back(input);
            ++added;
        }
    }

    QueryPlanStepPtr step;
    if (filter)
    {
        auto filter_step = std::make_unique<FilterStep>(child.header, std::move(dag), filter->getFilterColumnName(), removes_filter_column);
        filter_step->setOptimizeConstantColumnsAfterFilter(filter->getOptimizeConstantColumnsAfterFilter());
        step = std::move(filter_step);
    }
    else
        step = std::make_unique<ExpressionStep>(child.header, std::move(dag));

    step->setStepDescription(*node.step);

    Rebuilt rebuilt{.header = step->getOutputHeader(), .dropped_positions = positionsOfFalse(info.needed), .added = added};
    new_steps[index] = std::move(step);
    return rebuilt;
}

AggregationThroughJoin::Rebuilt AggregationThroughJoin::rebuildJoin(size_t index, const Rebuilt & child)
{
    const auto & info = infos[index];
    const auto & node = *path.steps[index].node;
    const size_t side = path.steps[index].child;
    const auto & child_header = *child.header;

    auto step = node.step->clone();
    auto & join = typeid_cast<JoinStepLogical &>(*step);

    /// The join is pruned as if its input had no added columns, and then passes them through, the last.
    const size_t first_added = child_header.columns() - child.added;
    Block pruned_header;
    for (size_t position = 0; position < first_added; ++position)
        pruned_header.insert(child_header.getByPosition(position));

    VectorWithMemoryTracking<IQueryPlanStep::PrunedInput> inputs(2);
    inputs[side] = {child.dropped_positions, std::make_shared<const Block>(std::move(pruned_header))};
    inputs[1 - side] = IQueryPlanStep::PrunedInput::unchanged(join.getInputHeaders()[1 - side]);

    auto dropped_positions = join.removeUnusedColumns(positionsOfFalse(info.needed), inputs).dropped_output_positions;

    for (size_t position = first_added; position < child_header.columns(); ++position)
        join.addPassThroughColumn(child_header.getByPosition(position), side == 0 ? JoinTableSide::Left : JoinTableSide::Right, position);

    auto headers = join.getInputHeaders();
    headers[side] = child.header;
    join.updateInputHeaders(std::move(headers));

    Rebuilt rebuilt{.header = join.getOutputHeader(), .dropped_positions = std::move(dropped_positions), .added = child.added};
    new_steps[index] = std::move(step);
    return rebuilt;
}

void AggregationThroughJoin::apply(QueryPlan::Node & aggregation_node, QueryPlan::Node & replacement, QueryPlan::Nodes & nodes)
{
    if (new_steps.size() != path.steps.size() || std::ranges::any_of(new_steps, [](const auto & step) { return !step; }))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The steps between an aggregation and a join were not rewritten");

    const auto & lowest = path.steps.back();
    lowest.node->children[lowest.child] = &replacement;

    for (size_t index = 0; index < path.steps.size(); ++index)
        path.steps[index].node->step = std::move(new_steps[index]);

    if (projection_step)
    {
        auto & projection_node = nodes.emplace_back();
        projection_node.step = std::move(projection_step);
        projection_node.children = aggregation_node.children;
        aggregation_node.children = {&projection_node};
    }

    auto & merging = typeid_cast<AggregatingStep &>(*aggregation_node.step);
    merging.requestOnlyMergeForAggregateProjection(aggregation_node.children.front()->step->getOutputHeader());
}

}
