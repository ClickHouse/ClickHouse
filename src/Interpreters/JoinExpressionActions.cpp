#include <Interpreters/JoinExpressionActions.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <ranges>
#include <stack>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <Core/Block.h>
#include <boost/noncopyable.hpp>
#include <Functions/isNotDistinctFrom.h>
#include <Common/HashTable/Hash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/ComparisonNames.h>
#include <Common/logger_useful.h>
#include <fmt/ranges.h>

#include <Interpreters/ActionsDAG.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TypeTree.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

std::string_view toString(JoinConditionOperator op)
{
    switch (op)
    {
        case JoinConditionOperator::Equals: return "=";
        case JoinConditionOperator::NotEquals: return "!=";
        case JoinConditionOperator::NullSafeEquals: return "<=>";
        case JoinConditionOperator::Less: return "<";
        case JoinConditionOperator::LessOrEquals: return "<=";
        case JoinConditionOperator::Greater: return ">";
        case JoinConditionOperator::GreaterOrEquals: return ">=";
        case JoinConditionOperator::And: return "AND";
        case JoinConditionOperator::Or: return "OR";
        case JoinConditionOperator::Unknown: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Illegal value for JoinConditionOperator: {}", static_cast<Int32>(op));
}

JoinConditionOperator reverseInequalityOperator(JoinConditionOperator op)
{
    switch (op)
    {
        case JoinConditionOperator::Less: return JoinConditionOperator::Greater;
        case JoinConditionOperator::Greater: return JoinConditionOperator::Less;
        case JoinConditionOperator::LessOrEquals: return JoinConditionOperator::GreaterOrEquals;
        case JoinConditionOperator::GreaterOrEquals: return JoinConditionOperator::LessOrEquals;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot reverse operator {}", toString(op));
    }
}


String toString(const BitSet & bitset)
{
    std::string str;
    boost::to_string(bitset.bitset, str);
    return str;
}

std::optional<size_t> BitSet::getSingleBit() const
{
    if (bitset.count() == 1)
        return bitset.find_first();
    return {};
}

size_t BitSet::hashImpl() const
{
    if (likely(bitset.size() <= std::numeric_limits<unsigned long>::digits))
        /// false positive clang-tidy warning for code in boost::dynamic_bitset
        return std::hash<uint64_t>()(bitset.to_ulong()); /// NOLINT

    UInt64 hash = 0;
    auto pos = bitset.find_first();
    while (pos != Base::npos)
    {
        intHashCRC32(hash, pos);
        pos = bitset.find_next(pos);
    }
    return hash;
}

struct JoinExpressionActions::Data : boost::noncopyable
{
    Data() = default;

    Data(ActionsDAG && actions_dag_, InputSlots && input_slots_)
        : actions_dag(std::move(actions_dag_))
        , input_slots(std::move(input_slots_))
    {
    }

    ActionsDAG actions_dag;
    /// The only binding of each `INPUT` to a relation and a position of its header.
    InputSlots input_slots;
    /// The assignments of `setSourceRelations`, for nodes that read no input.
    NodeToSourceMapping explicit_sources;
    /// Derived from the slots, the assignments and the children. A change of one of them for an existing node clears it.
    NodeToSourceMapping source_cache;

    const BitSet & getSources(NodeRawPtr node);
};

using NodeRawPtr = JoinExpressionActions::NodeRawPtr;

const BitSet & JoinExpressionActions::Data::getSources(NodeRawPtr node)
{
    if (auto it = source_cache.find(node); it != source_cache.end())
        return it->second;

    std::stack<std::pair<NodeRawPtr, size_t>> stack;
    stack.push({node, 0});

    while (!stack.empty())
    {
        auto & [current, child_idx] = stack.top();

        if (source_cache.contains(current))
        {
            stack.pop();
            continue;
        }

        if (current->type == ActionsDAG::ActionType::INPUT)
        {
            auto slot = input_slots.find(current);
            if (slot == input_slots.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Unknown input node {} in expression sources", current->result_name);

            source_cache[current].set(slot->second.relation);
            stack.pop();
            continue;
        }

        if (auto assigned = explicit_sources.find(current); assigned != explicit_sources.end())
        {
            source_cache[current] = assigned->second;
            stack.pop();
            continue;
        }

        if (child_idx >= current->children.size())
        {
            BitSet sources;
            for (const auto & child : current->children)
                sources |= source_cache.at(child);

            source_cache[current] = sources;
            stack.pop();
            continue;
        }

        const auto * child = current->children[child_idx];
        child_idx++;

        if (!source_cache.contains(child))
            stack.push({child, 0});
    }
    return source_cache.at(node);
}

JoinExpressionActions::JoinExpressionActions()
    : data(std::make_shared<Data>())
{
}

JoinExpressionActions::JoinExpressionActions(const Block & left_header, const Block & right_header)
{
    InputSlots input_slots;
    ActionsDAG actions_dag;

    size_t relation = 0;
    for (const auto * header : {&left_header, &right_header})
    {
        for (size_t position = 0; position < header->columns(); ++position)
        {
            const auto & column = header->getByPosition(position);
            input_slots[&actions_dag.addInput(column.name, column.type)] = {relation, position};
        }
        ++relation;
    }

    data = std::make_shared<Data>(std::move(actions_dag), std::move(input_slots));
}

JoinExpressionActions::JoinExpressionActions(ActionsDAG && actions_dag_, InputSlots input_slots)
    : data(std::make_shared<Data>(std::move(actions_dag_), InputSlots{}))
{
    rebindInputs(std::move(input_slots));
}

JoinExpressionActions::JoinExpressionActions(
    const Block & left_header, const Block & right_header, ActionsDAG && actions_dag_, int error_code)
{
    const auto & input_nodes = actions_dag_.getInputs();
    if (input_nodes.size() != left_header.columns() + right_header.columns())
        throw Exception(error_code, "Input nodes size mismatch in dag: {}, expected: [{}], [{}]",
                        actions_dag_.dumpDAG(), left_header.dumpNames(), right_header.dumpNames());

    auto left_column_names = std::ranges::to<std::unordered_set<std::string_view>>(left_header | std::views::transform(&ColumnWithTypeAndName::name));
    auto right_column_names = std::ranges::to<std::unordered_set<std::string_view>>(right_header | std::views::transform(&ColumnWithTypeAndName::name));

    if (std::ranges::any_of(left_column_names, [&right_column_names](const auto & name) { return right_column_names.contains(name); }))
        throw Exception(error_code, "Left and right columns have same names: [{}], [{}]",
                        left_header.dumpNames(), right_header.dumpNames());

    VectorWithMemoryTracking<JoinTableSide> input_sides;
    input_sides.reserve(input_nodes.size());
    for (size_t i = 0; i < input_nodes.size(); ++i)
    {
        if (input_nodes[i]->type != ActionsDAG::ActionType::INPUT)
            throw Exception(error_code, "Input node {} is not INPUT in dag: {}",
                            i, actions_dag_.dumpDAG());
        const auto & column_name = input_nodes[i]->result_name;
        if (left_column_names.contains(column_name))
            input_sides.push_back(JoinTableSide::Left);
        else if (right_column_names.contains(column_name))
            input_sides.push_back(JoinTableSide::Right);
        else
            throw Exception(error_code, "Input node {} from is not in headers: [{}] [{}], dag: {}",
                            column_name, actions_dag_.dumpDAG(), left_header.dumpNames(), right_header.dumpNames());
    }

    *this = JoinExpressionActions(left_header, right_header, std::move(actions_dag_), input_sides, error_code);
}

JoinExpressionActions::JoinExpressionActions(
    const Block & left_header,
    const Block & right_header,
    ActionsDAG && actions_dag_,
    const VectorWithMemoryTracking<JoinTableSide> & input_sides,
    int error_code)
{
    const auto & input_nodes = actions_dag_.getInputs();
    if (input_nodes.size() != left_header.columns() + right_header.columns())
        throw Exception(error_code, "Input nodes size mismatch in dag: {}, expected: [{}], [{}]",
                        actions_dag_.dumpDAG(), left_header.dumpNames(), right_header.dumpNames());

    if (input_sides.size() != input_nodes.size())
        throw Exception(error_code, "Got {} input sides for {} input nodes in dag: {}",
                        input_sides.size(), input_nodes.size(), actions_dag_.dumpDAG());

    /// Each header column is read by exactly one input.
    std::array<std::unordered_map<std::string_view, size_t>, 2> unread_columns;
    for (const auto & column : left_header)
        ++unread_columns[0][column.name];
    for (const auto & column : right_header)
        ++unread_columns[1][column.name];

    std::array<ActionsDAG::NodeRawConstPtrs, 2> side_inputs;
    for (size_t i = 0; i < input_nodes.size(); ++i)
    {
        if (input_nodes[i]->type != ActionsDAG::ActionType::INPUT)
            throw Exception(error_code, "Input node {} is not INPUT in dag: {}",
                            i, actions_dag_.dumpDAG());
        const bool is_left = input_sides[i] == JoinTableSide::Left;
        const auto & column_name = input_nodes[i]->result_name;
        auto & side_columns = unread_columns[is_left ? 0 : 1];
        auto it = side_columns.find(column_name);
        if (it == side_columns.end() || it->second == 0)
            throw Exception(error_code, "Input node {} of the {} side has no unread column of that name in its header: [{}] [{}]",
                            column_name, toString(input_sides[i]), left_header.dumpNames(), right_header.dumpNames());
        --it->second;
        side_inputs[is_left ? 0 : 1].push_back(input_nodes[i]);
    }

    InputSlots input_slots;
    size_t relation = 0;
    for (const auto * header : {&left_header, &right_header})
    {
        const auto header_columns = mapHeaderColumnsToInputs(side_inputs[relation], *header);
        for (size_t position = 0; position < header_columns.size(); ++position)
            if (!header_columns.passesThrough(position))
                input_slots[side_inputs[relation][header_columns.read_by[position]]] = {relation, position};
        ++relation;
    }

    data = std::make_shared<Data>(std::move(actions_dag_), std::move(input_slots));
}

std::shared_ptr<ActionsDAG> JoinExpressionActions::getActionsDAG() const
{
    return std::shared_ptr<ActionsDAG>(data, &data->actions_dag);
}

const JoinExpressionActions::InputSlots & JoinExpressionActions::getInputSlots() const
{
    return data->input_slots;
}

JoinInputSlot JoinExpressionActions::getInputSlot(NodeRawPtr input) const
{
    auto it = data->input_slots.find(input);
    if (it == data->input_slots.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Node {} is not a bound input of the join expressions", input->result_name);
    return it->second;
}

VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> JoinExpressionActions::inputsByRelation(const SharedHeaders & headers) const
{
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> result(headers.size());
    for (size_t relation = 0; relation < headers.size(); ++relation)
        result[relation].resize(headers[relation]->columns(), nullptr);

    for (const auto * input : data->actions_dag.getInputs())
    {
        const auto slot = getInputSlot(input);
        if (slot.relation >= headers.size() || slot.position >= headers[slot.relation]->columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of the join expressions reads position {} of relation {}, which does not exist",
                input->result_name, slot.position, slot.relation);

        const auto & column = headers[slot.relation]->getByPosition(slot.position);
        if (column.name != input->result_name)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of the join expressions reads position {} of relation {}, which has column {}: [{}]",
                input->result_name, slot.position, slot.relation, column.name, headers[slot.relation]->dumpNames());

        chassert(column.type->equals(*input->result_type));

        if (std::exchange(result[slot.relation][slot.position], input))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Two inputs of the join expressions read column {} at position {} of relation {}",
                input->result_name, slot.position, slot.relation);
    }

    return result;
}

void JoinExpressionActions::checkInputSlots(const SharedHeaders & headers) const
{
    std::ignore = inputsByRelation(headers);

    size_t columns = 0;
    for (const auto & header : headers)
        columns += header->columns();

    /// The slots are distinct and inside the headers, so an equal count means that an input reads every column.
    if (data->actions_dag.getInputs().size() != columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The join expressions have {} inputs for the {} columns of the join inputs: {}",
            data->actions_dag.getInputs().size(), columns, data->actions_dag.dumpDAG());
}

void JoinExpressionActions::rebindInputs(InputSlots input_slots)
{
    const auto & inputs = data->actions_dag.getInputs();
    if (input_slots.size() != inputs.size()
        || !std::ranges::all_of(inputs, [&](const auto * input) { return input_slots.contains(input); }))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Got {} slots for the {} inputs of the join expressions: {}", input_slots.size(), inputs.size(), data->actions_dag.dumpDAG());

    data->input_slots = std::move(input_slots);
    data->source_cache.clear();

    if (!data->explicit_sources.empty())
    {
        UnorderedSetWithMemoryTracking<NodeRawPtr> nodes;
        for (const auto & node : data->actions_dag.getNodes())
            nodes.insert(&node);
        std::erase_if(data->explicit_sources, [&](const auto & assignment) { return !nodes.contains(assignment.first); });
    }
}

bool JoinExpressionActions::removeUnusedActions(InputSlots input_slots)
{
    /// The folding cuts the edges of a node with a constant value, so its relations are taken before.
    VectorWithMemoryTracking<std::pair<NodeRawPtr, BitSet>> sources_of_constants;
    for (const auto & node : data->actions_dag.getNodes())
        if (node.column && !node.children.empty())
            if (const auto & sources = data->getSources(&node); sources.any())
                sources_of_constants.emplace_back(&node, sources);

    UnorderedSetWithMemoryTracking<NodeRawPtr> kept_inputs;
    for (const auto & [input, _] : input_slots)
        kept_inputs.insert(input);

    const bool removed_any_action = data->actions_dag.removeUnusedActions(kept_inputs);

    if (!sources_of_constants.empty())
    {
        UnorderedSetWithMemoryTracking<NodeRawPtr> remaining_nodes;
        for (const auto & node : data->actions_dag.getNodes())
            remaining_nodes.insert(&node);

        for (auto & [node, sources] : sources_of_constants)
            if (remaining_nodes.contains(node) && node->children.empty())
                data->explicit_sources[node] = std::move(sources);
    }

    rebindInputs(std::move(input_slots));
    return removed_any_action;
}

static BitSet swapFirstTwoRelations(const BitSet & sources)
{
    if ((sources & BitSet::allSet(2)) != sources)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected expression sources {}, should only have 0 and/or 1", toString(sources));

    BitSet swapped;
    swapped.set(1, sources.test(0));
    swapped.set(0, sources.test(1));
    return swapped;
}

void JoinExpressionActions::swapRelations()
{
    if (!data)
        return;

    for (auto & [input, slot] : data->input_slots)
    {
        if (slot.relation > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Input {} reads relation {}, expected 0 or 1", input->result_name, slot.relation);
        slot.relation = 1 - slot.relation;
    }

    for (auto & [node, sources] : data->explicit_sources)
        sources = swapFirstTwoRelations(sources);

    data->source_cache.clear();
}

JoinExpressionActions::Detached JoinExpressionActions::detach()
{
    Detached detached{std::move(data->actions_dag), std::move(data->input_slots), std::move(data->explicit_sources)};
    data = std::make_shared<Data>();
    return detached;
}

void JoinExpressionActions::absorb(JoinExpressionActions && other, size_t relation_shift)
{
    auto detached = other.detach();
    data->actions_dag.unite(std::move(detached.actions_dag));

    for (auto & [input, slot] : detached.input_slots)
        data->input_slots[input] = {slot.relation + relation_shift, slot.position};

    for (auto & [node, sources] : detached.explicit_sources)
    {
        sources.shift(relation_shift);
        data->explicit_sources[node] = std::move(sources);
    }
}

void JoinExpressionActions::addSourceAssignments(NodeToSourceMapping assignments)
{
    if (assignments.empty())
        return;

    for (auto & [node, sources] : assignments)
        data->explicit_sources[node] = std::move(sources);
    data->source_cache.clear();
}

const JoinExpressionActions::NodeToSourceMapping & JoinExpressionActions::getSourceAssignments() const
{
    return data->explicit_sources;
}

JoinActionRef::JoinActionRef(NodeRawPtr node_, std::weak_ptr<JoinExpressionActions::Data> data_)
    : node_ptr(node_)
    , data(std::move(data_))
{
#ifndef NDEBUG
    /// TODO: once we have map with sources initialized in advance we may do lookup there instead
    if (node_ptr)
    {
        auto data_ptr = data.lock();
        if (!data_ptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create JoinActionRef nullptr data");
        auto raw_nodes = data_ptr->actions_dag.getNodes() | std::views::transform([](const ActionsDAG::Node & node) { return &node; });
        if (!std::ranges::contains(raw_nodes, node_ptr))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot create JoinActionRef for node {} not in actions DAG", node_ptr->result_name);
    }
#endif
}

JoinActionRef::JoinActionRef(NodeRawPtr node_, const JoinExpressionActions & expression_actions_)
    : JoinActionRef(node_, expression_actions_.data)
{
    if (!expression_actions_.data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create JoinActionRef for empty expression actions");
}

const ActionsDAG::Node * JoinActionRef::getNode() const
{
    if (!node_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get node for nullptr");
    if (data.expired())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pointer to actions DAG is expired");
    return node_ptr;
}

ColumnWithTypeAndName JoinActionRef::getColumn() const
{
    const auto * node = getNode();
    return {node->column, node->result_type, node->result_name};
}

const String & JoinActionRef::getColumnName() const
{
    return getNode()->result_name;
}

DataTypePtr JoinActionRef::getType() const
{
    return getNode()->result_type;
}

String JoinActionRef::dump() const
{
    if (!node_ptr)
        return "";
    const auto * node = getNode();

    return fmt::format("{}: {{{}}}", node->result_name, fmt::join(getSourceRelations(), ", "));
}

JoinActionRef JoinExpressionActions::findNode(const String & column_name, bool is_input, bool throw_if_not_found) const
{
    const auto & nodes = is_input ? data->actions_dag.getInputs() : data->actions_dag.getOutputs();
    for (const auto & node : nodes)
        if (node->result_name == column_name)
            return JoinActionRef(node, data);
    if (throw_if_not_found)
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Cannot find column {} in actions DAG {}:\n{}",
            column_name, is_input ? "input" : "output", data->actions_dag.dumpDAG());
    return JoinActionRef(nullptr);
}

JoinActionRef JoinExpressionActions::addInput(const String & column_name, const DataTypePtr & type, JoinInputSlot slot)
{
    const auto * actions_dag_node = &data->actions_dag.addInput(column_name, type);
    data->input_slots[actions_dag_node] = slot;
    return JoinActionRef(actions_dag_node, data);
}

ActionsDAG JoinExpressionActions::getSubDAG(const JoinActionRef & action)
{
    return getSubDAG(std::views::single(action));
}

JoinExpressionActions JoinExpressionActions::clone(ActionsDAG::NodeMapping & node_map) const
{
    auto actions_dag = getActionsDAG()->clone(node_map);

    const auto cloned = [&](NodeRawPtr node)
    {
        auto it = node_map.find(node);
        if (it == node_map.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find node {} in node map", node->result_name);
        return it->second;
    };

    InputSlots input_slots;
    for (const auto & [input, slot] : data->input_slots)
        input_slots[cloned(input)] = slot;

    auto result_data = std::make_shared<Data>(std::move(actions_dag), std::move(input_slots));
    for (const auto & [node, sources] : data->explicit_sources)
        result_data->explicit_sources[cloned(node)] = sources;

    return JoinExpressionActions(std::move(result_data));
}

const BitSet & JoinActionRef::getSourceRelations() const
{
    return getData()->getSources(getNode());
}

void JoinActionRef::setSourceRelations(const BitSet & source_relations) const
{
    auto data_ptr = getData();

    ActionsDAG::NodeRawConstPtrs subgraph;
    UnorderedSetWithMemoryTracking<NodeRawPtr> visited;
    std::stack<NodeRawPtr> stack;
    stack.push(getNode());
    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();
        if (!visited.insert(current).second)
            continue;

        /// An assignment must not hide the relation of an input.
        if (current->type == ActionsDAG::ActionType::INPUT)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot assign source relations to {}, because it reads input {}", node_ptr->result_name, current->result_name);

        subgraph.push_back(current);
        for (const auto * child : current->children)
            stack.push(child);
    }

    for (const auto * node : subgraph)
        data_ptr->explicit_sources[node] = source_relations;
    data_ptr->source_cache.clear();
}

static std::string operatorToFunctionName(JoinConditionOperator op)
{
    switch (op)
    {
        case JoinConditionOperator::And: return FunctionAnd::name;
        case JoinConditionOperator::Or: return FunctionOr::name;
        case JoinConditionOperator::NullSafeEquals: return FunctionIsNotDistinctFrom::name;
        case JoinConditionOperator::Equals: return NameEquals::name;
        case JoinConditionOperator::NotEquals: return NameNotEquals::name;
        case JoinConditionOperator::Less: return NameLess::name;
        case JoinConditionOperator::LessOrEquals: return NameLessOrEquals::name;
        case JoinConditionOperator::Greater: return NameGreater::name;
        case JoinConditionOperator::GreaterOrEquals: return NameGreaterOrEquals::name;
        case JoinConditionOperator::Unknown: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Illegal value for JoinConditionOperator: {}", static_cast<Int32>(op));
}

static JoinConditionOperator functionNameToOperator(std::string_view name)
{
    using UnderlyingType = std::underlying_type_t<JoinConditionOperator>;
    for (UnderlyingType i = 0; i < static_cast<UnderlyingType>(JoinConditionOperator::Unknown); ++i)
    {
        if (operatorToFunctionName(static_cast<JoinConditionOperator>(i)) == name)
            return static_cast<JoinConditionOperator>(i);
    }
    return JoinConditionOperator::Unknown;
}

bool JoinActionRef::isFunction(JoinConditionOperator op) const
{
    const auto * node = getNode();
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return false;
    const auto & function_name = node->function ? node->function->getName() : "";
    return function_name == operatorToFunctionName(op);
}

bool JoinActionRef::fromLeft() const
{
    const auto & src_rels = getSourceRelations();
    return src_rels.count() == 1 && src_rels.test(0);
}

bool JoinActionRef::fromRight() const
{
    const auto & src_rels = getSourceRelations();
    return src_rels.count() == 1 && src_rels.test(1);
}

bool JoinActionRef::fromNone() const
{
    return getSourceRelations().none();
}

bool JoinActionRef::isFromSameActions(const JoinActionRef & other) const
{
    auto data_ptr = getData();
    auto other_data_ptr = other.getData();
    return data_ptr.get() == other_data_ptr.get();
}

/// Whether `type` has a `FixedString` inside an `Array` or a `Map` (at any depth, including inside a `Tuple`).
static bool hasFixedStringInsideArrayOrMap(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & t)
    {
        auto is_fixed_string = [](const IDataType & e) { return isFixedString(e); };
        if (const auto * array = typeid_cast<const DataTypeArray *>(&t))
            return anyInTypeTree(*array->getNestedType(), is_fixed_string);
        if (const auto * map = typeid_cast<const DataTypeMap *>(&t))
            return anyInTypeTree(*map->getKeyType(), is_fixed_string) || anyInTypeTree(*map->getValueType(), is_fixed_string);
        return false;
    });
}

/// Whether a `FixedString` inside an `Array` or a `Map` is paired with a value of another type when `lhs_type` and
/// `rhs_type` are compared, position by position. Other differences, e.g. `UInt8` against `UInt16` next to equal
/// `FixedString` elements of a `Tuple`, do not matter.
static bool fixedStringInsideArrayComparedWithOtherType(const DataTypePtr & lhs_type, const DataTypePtr & rhs_type, bool inside_array_or_map = false)
{
    const auto lhs = removeNullable(recursiveRemoveLowCardinality(lhs_type));
    const auto rhs = removeNullable(recursiveRemoveLowCardinality(rhs_type));
    if (lhs->equals(*rhs))
        return false;

    /// Two `FixedString` of different widths are compared zero-padded, which is the equality of both converted to `String`
    /// without the trailing zero bytes, as the keys are.
    if (isFixedString(*lhs) && isFixedString(*rhs))
        return false;

    if (isFixedString(*lhs) || isFixedString(*rhs))
        return inside_array_or_map;

    const auto * lhs_array = typeid_cast<const DataTypeArray *>(lhs.get());
    const auto * rhs_array = typeid_cast<const DataTypeArray *>(rhs.get());
    if (lhs_array && rhs_array)
        return fixedStringInsideArrayComparedWithOtherType(lhs_array->getNestedType(), rhs_array->getNestedType(), true);

    const auto * lhs_map = typeid_cast<const DataTypeMap *>(lhs.get());
    const auto * rhs_map = typeid_cast<const DataTypeMap *>(rhs.get());
    if (lhs_map && rhs_map)
        return fixedStringInsideArrayComparedWithOtherType(lhs_map->getKeyType(), rhs_map->getKeyType(), true)
            || fixedStringInsideArrayComparedWithOtherType(lhs_map->getValueType(), rhs_map->getValueType(), true);

    const auto * lhs_tuple = typeid_cast<const DataTypeTuple *>(lhs.get());
    const auto * rhs_tuple = typeid_cast<const DataTypeTuple *>(rhs.get());
    if (lhs_tuple && rhs_tuple && lhs_tuple->getElements().size() == rhs_tuple->getElements().size())
    {
        for (size_t i = 0; i < lhs_tuple->getElements().size(); ++i)
            if (fixedStringInsideArrayComparedWithOtherType(lhs_tuple->getElement(i), rhs_tuple->getElement(i), inside_array_or_map))
                return true;
        return false;
    }

    /// The structures differ, e.g. an `Array` against a `String` parsed as one: any `FixedString` that may be inside counts.
    auto is_fixed_string = [](const IDataType & t) { return isFixedString(t); };
    if (inside_array_or_map)
        return anyInTypeTree(*lhs, is_fixed_string) || anyInTypeTree(*rhs, is_fixed_string);
    return hasFixedStringInsideArrayOrMap(*lhs) || hasFixedStringInsideArrayOrMap(*rhs);
}

std::tuple<JoinConditionOperator, JoinActionRef, JoinActionRef> JoinActionRef::asBinaryPredicate() const
{
    auto data_ptr = getData();
    const auto * node = getNode();
    if (node->type != ActionsDAG::ActionType::FUNCTION || node->children.size() != 2)
        return {JoinConditionOperator::Unknown, nullptr, nullptr};

    const auto & function_name = node->function ? node->function->getName() : "";
    auto op = functionNameToOperator(function_name);
    if (op == JoinConditionOperator::Unknown)
        return {JoinConditionOperator::Unknown, nullptr, nullptr};

    /// Arrays (and maps) with `FixedString` elements are compared with arrays of another element type element by element,
    /// zero-padded like the scalars (`[toFixedString('a', 2)] = ['a\0']`), while the join keys, the runtime filters
    /// and the shuffle convert a `FixedString` key to `String` without its trailing zero bytes (see
    /// `predicateOperandsToCommonType`). Such a comparison is not an equality of the converted keys, so it is not
    /// offered as a key condition and stays a filter over the joined rows.
    if (fixedStringInsideArrayComparedWithOtherType(node->children[0]->result_type, node->children[1]->result_type))
        return {JoinConditionOperator::Unknown, nullptr, nullptr};

    JoinActionRef lhs = JoinActionRef(node->children[0], data_ptr);
    JoinActionRef rhs = JoinActionRef(node->children[1], data_ptr);
    return {op, lhs, rhs};
}

VectorWithMemoryTracking<JoinActionRef> JoinActionRef::getArguments(bool recursive) const
{
    UNUSED(recursive);
    const auto * node = getNode();
    VectorWithMemoryTracking<JoinActionRef> arguments;
    auto data_ptr = getData();
    for (const auto & child : node->children)
        arguments.emplace_back(child, data_ptr);
    return arguments;
}

JoinActionRef JoinActionRef::resolveAliases() const
{
    const auto * node = getNode();
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.at(0);
    return JoinActionRef(node, getData());
}

std::shared_ptr<JoinExpressionActions::Data> JoinActionRef::getData() const
{
    auto data_ptr = data.lock();
    if (!data_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get data for JoinActionRef");
    return data_ptr;
}

std::shared_ptr<JoinExpressionActions::Data> JoinActionRef::getData(const VectorWithMemoryTracking<JoinActionRef> & actions)
{
    if (actions.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get actions DAG for empty actions");

    auto data_ptr = actions.front().getData();
    for (const auto & action : actions)
    {
        if (data_ptr.get() != action.getData().get())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "All actions must have the same actions DAG");
    }
    return data_ptr;
}

ActionsDAG & JoinActionRef::getActionsDAG(JoinExpressionActions::Data & data_)
{
    return data_.actions_dag;
}

static FunctionOverloadResolverPtr operatorToFunction(JoinConditionOperator op)
{
    switch (op)
    {
        case JoinConditionOperator::And:
            return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        case JoinConditionOperator::Or:
            return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionOr>());
        default:
            auto function_name = operatorToFunctionName(op);
            return FunctionFactory::instance().get(function_name, nullptr);
    }
}

JoinActionRef::AddFunction::AddFunction(JoinConditionOperator op) : AddFunction(operatorToFunction(op)) {}
JoinActionRef::AddFunction::AddFunction(std::shared_ptr<IFunction> function_) : AddFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(function_)) {}
JoinActionRef::AddFunction::AddFunction(FunctionOverloadResolverPtr function_ptr_) : function_ptr(function_ptr_) {}

NodeRawPtr JoinActionRef::AddFunction::operator()(ActionsDAG & dag, std::vector<NodeRawPtr> nodes)
{
    return &dag.addFunction(function_ptr, std::move(nodes), {});
}

}
