#include <Interpreters/JoinExpressionActions.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <ranges>
#include <stack>
#include <string_view>
#include <unordered_set>
#include <Core/Block.h>
#include <boost/noncopyable.hpp>
#include <Functions/isNotDistinctFrom.h>
#include <Common/HashTable/Hash.h>


#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/ComparisonNames.h>
#include <Common/logger_useful.h>
#include <fmt/ranges.h>

#include <Interpreters/ActionsDAG.h>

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

const ActionsDAG::Node * tryTrackInputColumn(const ActionsDAG::Node * node)
{
    while (!node->children.empty())
    {
        if (node->type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & function_name = node->function_base->getName();
            if (function_name != "toNullable" && function_name != "_CAST" && function_name != "CAST")
                return nullptr;
        }
        else if (node->type != ActionsDAG::ActionType::ALIAS)
            return nullptr;

        const ActionsDAG::Node * non_const_child = nullptr;
        for (const auto * child : node->children)
        {
            if (child->type == ActionsDAG::ActionType::COLUMN)
                continue;
            if (non_const_child)
                return nullptr;
            non_const_child = child;
        }

        if (!non_const_child)
            return nullptr;
        node = non_const_child;
    }
    return node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
}

struct JoinExpressionActions::Data : boost::noncopyable
{
    using NodeToSourceMapping = std::unordered_map<NodeRawPtr, BitSet>;

    Data(ActionsDAG && actions_dag_, NodeToSourceMapping && expression_sources_)
        : actions_dag(std::move(actions_dag_))
        , expression_sources(std::move(expression_sources_))
    {
    }

    ActionsDAG actions_dag;
    NodeToSourceMapping expression_sources;
};

JoinExpressionActions::JoinExpressionActions()
    : data(std::make_shared<Data>(ActionsDAG(), Data::NodeToSourceMapping()))
{
}

JoinExpressionActions::JoinExpressionActions(const Block & left_header, const Block & right_header)
{
    Data::NodeToSourceMapping expression_sources;
    ActionsDAG actions_dag;

    for (const auto & column : left_header)
    {
        const auto * node = &actions_dag.addInput(column.name, column.type);
        expression_sources[node].set(0);
    }

    for (const auto & column : right_header)
    {
        const auto * node = &actions_dag.addInput(column.name, column.type);
        expression_sources[node].set(1);
    }

    data = std::make_shared<Data>(std::move(actions_dag), std::move(expression_sources));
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
    Data::NodeToSourceMapping expression_sources;

    const auto & input_nodes = actions_dag_.getInputs();
    if (input_nodes.size() != left_header.columns() + right_header.columns())
        throw Exception(error_code, "Input nodes size mismatch in dag: {}, expected: [{}], [{}]",
                        actions_dag_.dumpDAG(), left_header.dumpNames(), right_header.dumpNames());

    if (input_sides.size() != input_nodes.size())
        throw Exception(error_code, "Got {} input sides for {} input nodes in dag: {}",
                        input_sides.size(), input_nodes.size(), actions_dag_.dumpDAG());

    /// Each header column is read by exactly one input: the n-th input of a name reads the n-th column of that name on its side.
    /// The types of the columns that are not read yet, the next one last.
    std::array<std::unordered_map<std::string_view, VectorWithMemoryTracking<const IDataType *>>, 2> unread_columns;
    for (const auto & column : left_header | std::views::reverse)
        unread_columns[0][column.name].push_back(column.type.get());
    for (const auto & column : right_header | std::views::reverse)
        unread_columns[1][column.name].push_back(column.type.get());

    for (size_t i = 0; i < input_nodes.size(); ++i)
    {
        if (input_nodes[i]->type != ActionsDAG::ActionType::INPUT)
            throw Exception(error_code, "Input node {} is not INPUT in dag: {}",
                            i, actions_dag_.dumpDAG());
        const bool is_left = input_sides[i] == JoinTableSide::Left;
        const auto & column_name = input_nodes[i]->result_name;
        auto & side_columns = unread_columns[is_left ? 0 : 1];
        auto it = side_columns.find(column_name);
        if (it == side_columns.end() || it->second.empty())
            throw Exception(error_code, "Input node {} of the {} side has no unread column of that name in its header: [{}] [{}]",
                            column_name, toString(input_sides[i]), left_header.dumpNames(), right_header.dumpNames());
        const auto & column_type = *it->second.back();
        if (!input_nodes[i]->result_type->equals(column_type))
            throw Exception(error_code, "Input node {} of the {} side has type {}, but its column in the header has type {}",
                            column_name, toString(input_sides[i]), input_nodes[i]->result_type->getName(), column_type.getName());
        it->second.pop_back();
        expression_sources[input_nodes[i]].set(is_left ? 0 : 1);
    }

    data = std::make_shared<Data>(std::move(actions_dag_), std::move(expression_sources));
}

using NodeRawPtr = JoinExpressionActions::NodeRawPtr;

static const BitSet & getExpressionSourcesImpl(std::unordered_map<NodeRawPtr, BitSet> & expression_sources, const JoinActionRef & action)
{
    const auto * node = action.getNode();
    if (auto it = expression_sources.find(node); it != expression_sources.end())
        return it->second;

    std::stack<std::pair<NodeRawPtr, size_t>> stack;
    stack.push({node, 0});

    while (!stack.empty())
    {
        auto & [current, child_idx] = stack.top();

        if (expression_sources.contains(current))
        {
            stack.pop();
            continue;
        }

        if (current->type == ActionsDAG::ActionType::INPUT)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unknown input node {} in expression sources", current->result_name);

        if (child_idx >= current->children.size())
        {
            BitSet sources;
            for (const auto & child : current->children)
                sources = sources | expression_sources.at(child);

            expression_sources[current] = sources;
            stack.pop();
            continue;
        }

        const auto * child = current->children[child_idx];
        child_idx++;

        if (!expression_sources.contains(child))
            stack.push({child, 0});
    }
    return expression_sources.at(node);
}

std::shared_ptr<ActionsDAG> JoinExpressionActions::getActionsDAG() const
{
    return std::shared_ptr<ActionsDAG>(data, &data->actions_dag);
}

void JoinExpressionActions::resetNodeSources(NodeToSourceMapping expression_sources)
{
    data->expression_sources = std::move(expression_sources);
}

void JoinExpressionActions::setNodeSources(const NodeToSourceMapping & expression_sources)
{
    data->expression_sources.insert(expression_sources.begin(), expression_sources.end());
}

std::pair<ActionsDAG, JoinExpressionActions::NodeToSourceMapping> JoinExpressionActions::detachActionsDAG()
{
    auto actions_dag = std::move(data->actions_dag);
    auto expression_sources = std::move(data->expression_sources);
    data = std::make_shared<Data>(ActionsDAG(), Data::NodeToSourceMapping());
    return std::make_pair(std::move(actions_dag), std::move(expression_sources));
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

JoinActionRef JoinExpressionActions::addInput(const String & column_name, const DataTypePtr & type, size_t source_relation)
{
    const auto * actions_dag_node = &data->actions_dag.addInput(column_name, type);
    data->expression_sources[actions_dag_node].set(source_relation);
    return JoinActionRef(actions_dag_node, data);
}

ActionsDAG JoinExpressionActions::getSubDAG(const JoinActionRef & action)
{
    return getSubDAG(std::views::single(action));
}

void JoinExpressionActions::swapExpressionSources()
{
    if (!data)
        return;

    for (auto & source : data->expression_sources)
    {
        /// Check that there are not more than 2 sources
        if (source.second.count() > 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected expression source count {}, should be <=2", source.second.count());

        /// Check that sources are 0 and/or 1
        if ((source.second & BitSet::allSet(2)) != source.second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected expression sources {}, should only have 0 and/or 1", source.second);

        BitSet swapped_sources;
        /// Swap source 0 with source 1
        swapped_sources.set(1, source.second.test(0));
        /// Swap source 1 with source 0
        swapped_sources.set(0, source.second.test(1));
        source.second = swapped_sources;
    }
}

JoinExpressionActions JoinExpressionActions::clone(ActionsDAG::NodeMapping & node_map) const
{
    auto actions_dag = getActionsDAG()->clone(node_map);
    JoinExpressionActions::Data::NodeToSourceMapping new_expression_sources;
    for (const auto & [node, source] : data->expression_sources)
    {
        auto it = node_map.find(node);
        if (it == node_map.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find node {} in node map", node->result_name);
        new_expression_sources[it->second] = source;
    }

    auto result_data = std::make_shared<Data>(std::move(actions_dag), std::move(new_expression_sources));
    return JoinExpressionActions(std::move(result_data));
}

const BitSet & JoinActionRef::getSourceRelations() const
{
    return getExpressionSourcesImpl(getData()->expression_sources, *this);
}

void JoinActionRef::setSourceRelations(const BitSet & source_relations) const
{
    auto data_ptr = getData();

    const auto * node = getNode();
    std::stack<const ActionsDAG::Node *> stack;
    stack.push(node);

    auto & expression_sources = data_ptr->expression_sources;
    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();
        if (expression_sources[current] == source_relations)
            break;
        expression_sources[current] = source_relations;
        for (const auto * child : current->children)
            stack.push(child);
    }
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
    auto src_rels = getExpressionSourcesImpl(getData()->expression_sources, *this);
    return src_rels.count() == 1 && src_rels.test(0);
}

bool JoinActionRef::fromRight() const
{
    auto src_rels = getExpressionSourcesImpl(getData()->expression_sources, *this);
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
