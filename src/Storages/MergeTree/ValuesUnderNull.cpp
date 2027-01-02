#include <Storages/MergeTree/ValuesUnderNull.h>

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/KeyDescription.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace
{

using Nodes = VectorWithMemoryTracking<const ActionsDAG::Node *>;

Nodes getSubtree(const ActionsDAG::Node * root)
{
    Nodes nodes;
    Nodes stack{root};
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;
        nodes.push_back(node);
        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
    return nodes;
}

Nodes getInputs(const ActionsDAG::Node * root)
{
    auto nodes = getSubtree(root);
    std::erase_if(nodes, [](const auto * node) { return node->type != ActionsDAG::ActionType::INPUT; });
    return nodes;
}

/// The value under a NULL in the result of a function depends on the other rows of the block: the function is not executed if all of
/// them are NULL. The body of a lambda is not in this DAG, so it counts as such a function.
bool mayCalculateNullable(const ActionsDAG::Node * root)
{
    return std::ranges::any_of(getSubtree(root), [](const auto * node)
    {
        return (node->type == ActionsDAG::ActionType::FUNCTION && node->result_type->isNullable())
            || WhichDataType(node->result_type).isFunction();
    });
}

bool canHoldNull(const ActionsDAG::Node * input)
{
    return anyInTypeTree(*input->result_type, [](const IDataType & type) { return canContainNull(type); });
}

bool hasSparseNullable(const IDataType & type, const SerializationInfo & info)
{
    if (type.isNullable())
        return ISerialization::hasKind(info.getKindStack(), ISerialization::Kind::SPARSE);

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type);
    const auto * tuple_info = typeid_cast<const SerializationInfoTuple *>(&info);
    if (!tuple_type || !tuple_info)
        return false;

    const auto & element_types = tuple_type->getElements();
    for (size_t i = 0; i < element_types.size(); ++i)
        if (hasSparseNullable(*element_types[i], *tuple_info->getElementInfo(i)))
            return true;
    return false;
}

}

Names getColumnsReadUnderNull(const ActionsDAG & dag, const ColumnsDescription & columns)
{
    Names result;
    for (const auto * output : dag.getOutputs())
    {
        if (!QueryPlanOptimizations::nodeReadsUnspecifiedValueUnderNull(output))
            continue;

        for (const auto * input : getInputs(output))
        {
            auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, input->result_name);
            if (column && !std::ranges::contains(result, column->getNameInStorage()))
                result.push_back(column->getNameInStorage());
        }
    }
    return result;
}

bool hasSparseNullable(const SerializationInfoByName & infos, const NamesAndTypesList & part_columns, const Names & columns)
{
    return std::ranges::any_of(columns, [&](const String & name)
    {
        auto info = infos.tryGet(name);
        auto part_column = part_columns.tryGetByName(name);
        return info && part_column && hasSparseNullable(*part_column->type, *info);
    });
}

PartitionKeyOfNullRows::PartitionKeyOfNullRows(const KeyDescription & partition_key)
{
    if (partition_key.column_names.empty())
        return;

    const auto key_nodes = partition_key.expression->getActionsDAG().findInOutputs(partition_key.column_names);
    const auto & key_columns = partition_key.expression->getRequiredColumnsWithTypes();
    elements.resize(key_nodes.size());
    num_key_columns = key_columns.size();

    std::optional<String> single_column;
    bool is_single = true;
    bool reads_only_columns = true;

    for (size_t i = 0; i < key_nodes.size(); ++i)
    {
        if (!QueryPlanOptimizations::nodeReadsUnspecifiedValueUnderNull(key_nodes[i]))
            continue;

        const auto inputs = getInputs(key_nodes[i]);
        for (const auto * input : inputs)
        {
            /// Only stored NULLs count. For a NULL that a function makes from another column no stored value is lost,
            /// and the part does not tell if it has one.
            if (!canHoldNull(input))
                continue;
            elements[i].reads_under_null = true;
            reads_only_nullable_columns &= input->result_type->isNullable();
        }

        if (elements[i].reads_under_null)
        {
            elements[i].can_contain_float = hasTypeThatCanContainFloat(key_nodes[i]->result_type);
            reads_only_columns &= !mayCalculateNullable(key_nodes[i]);
            is_single &= inputs.size() == 1 && (!single_column || *single_column == inputs.front()->result_name);
            single_column = inputs.front()->result_name;
        }
    }

    if (!single_column || !is_single || !reads_only_columns || !reads_only_nullable_columns)
        return;

    try
    {
        Block block;
        for (const auto & [name, type] : key_columns)
        {
            /// Not `IDataType::getDefault`: a NULL has the default of the nested type under it, as in `ColumnSparse`.
            auto column = type->createColumn();
            column->insertDefault();
            block.insert({std::move(column), type, name});
        }
        partition_key.expression->execute(block);

        for (size_t i = 0; i < elements.size(); ++i)
            if (elements[i].reads_under_null)
                elements[i].value = (*block.getByName(partition_key.column_names[i]).column)[0];
    }
    catch (const Exception &)
    {
        /// The key cannot be calculated from the default (e.g. it is a divisor), so the values stay unknown.
        for (auto & element : elements)
            element.value.reset();
    }
}

bool PartitionKeyOfNullRows::exists() const
{
    return std::ranges::any_of(elements, &Element::reads_under_null);
}

std::optional<Row> PartitionKeyOfNullRows::calculate(const Row & partition_value) const
{
    Row result = partition_value;
    for (size_t i = 0; i < elements.size(); ++i)
    {
        if (!elements[i].reads_under_null)
            continue;
        if (!elements[i].value)
            return {};
        result[i] = *elements[i].value;
    }
    return result;
}

bool PartitionKeyOfNullRows::partMayHaveNulls(const MergeTreePartMinMaxIndexPtr & minmax_idx) const
{
    if (!reads_only_nullable_columns || !minmax_idx || !minmax_idx->initialized || minmax_idx->hyperrectangle.size() < num_key_columns)
        return true;

    /// A NULL makes the right bound infinite, and so does an unknown range.
    return std::any_of(
        minmax_idx->hyperrectangle.begin(), minmax_idx->hyperrectangle.begin() + num_key_columns,
        [](const Range & range) { return range.right.isPositiveInfinity(); });
}

bool PartitionKeyOfNullRows::elementMayDiffer(
    size_t i, const Row & partition_value, const MergeTreePartMinMaxIndexPtr & minmax_idx) const
{
    const auto & element = elements[i];
    return element.reads_under_null && partMayHaveNulls(minmax_idx)
        && (!element.value || element.can_contain_float || !accurateEquals(*element.value, partition_value[i]));
}

}
