#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Columns/ColumnConst.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/StringDeduplicator.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <algorithm>

namespace DB::QueryPlanOptimizations
{

namespace
{

using Uses = StringDeduplicationController::Uses;

/// The columns of a header that have a value of a `String` column of the table, or a function of it, in every row:
/// the column itself and the results of the functions that are calculated on its distinct values. Such a column
/// is a `ColumnReplicated` with the same repeated rows as the column of the table, when that one is read so.
/// The name of the column of the table by the name of the column in the header.
using ColumnsOfTable = UnorderedMapWithMemoryTracking<String, String>;

void addUse(Uses & uses, const String & column, StringDeduplicationUse use)
{
    auto & current = uses[column];
    current = std::max(current, use);
}

/// Follows the columns through an expression. Finds the costly functions that are going to be calculated once
/// for the distinct values of a column, and returns the columns of the result of the expression.
ColumnsOfTable followColumns(const ActionsDAG & dag, const ColumnsOfTable & columns, Uses & uses)
{
    /// The column of the table by the node that has its values or a function of them. A node that was visited
    /// and is not such has nullptr.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const String *> sources;

    auto calculate = [&](const ActionsDAG::Node & node) -> const String *
    {
        switch (node.type)
        {
            case ActionsDAG::ActionType::INPUT:
            {
                /// Only the columns of the plain `String` type are read with the repeated values stored once.
                const auto it = columns.find(node.result_name);
                return it != columns.end() && isString(node.result_type) ? &it->second : nullptr;
            }
            case ActionsDAG::ActionType::ALIAS:
                return sources.at(node.children.front());
            case ActionsDAG::ActionType::FUNCTION:
            {
                if (!node.function_base || !node.function_base->isDeterministicInScopeOfQuery())
                    return nullptr;

                /// A function is calculated on the distinct values when its arguments are constants and
                /// columns with the same repeated rows, see `IExecutableFunction::execute`.
                const String * source = nullptr;
                for (const auto * child : node.children)
                {
                    if (child->column && isColumnConst(*child->column))
                        continue;

                    const String * child_source = sources.at(child);
                    if (!child_source || (source && *source != *child_source))
                        return nullptr;
                    source = child_source;
                }

                if (!source)
                    return nullptr;

                /// The constants are given with their values: the cost of a function may depend on them.
                ColumnsWithTypeAndName arguments;
                arguments.reserve(node.children.size());
                for (const auto * child : node.children)
                    arguments.emplace_back(child->column && isColumnConst(*child->column) ? child->column : nullptr, child->result_type, child->result_name);

                if (node.function_base->isCostlyPerValue(arguments))
                    addUse(uses, *source, StringDeduplicationUse::CostlyFunction);

                /// A result of a small fixed size is not kept with the repeated rows, see `isLazyReplicationUseful`.
                return isString(node.result_type) ? source : nullptr;
            }
            default:
                return nullptr;
        }
    };

    /// The arguments before the functions of them, without recursion: an expression may be deep.
    struct Frame
    {
        const ActionsDAG::Node * node = nullptr;
        size_t next_child = 0;
    };
    VectorWithMemoryTracking<Frame> stack;

    for (const auto & root : dag.getNodes())
    {
        if (sources.contains(&root))
            continue;

        stack.push_back({.node = &root});
        while (!stack.empty())
        {
            auto & frame = stack.back();
            if (frame.next_child < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.next_child];
                ++frame.next_child;
                if (!sources.contains(child))
                    stack.push_back({.node = child});
                continue;
            }

            const auto * node = frame.node;
            stack.pop_back();
            sources.emplace(node, calculate(*node));
        }
    }

    ColumnsOfTable result;
    for (const auto * output : dag.getOutputs())
        if (const String * source = sources.at(output))
            result.emplace(output->result_name, *source);
    return result;
}

/// A `GROUP BY`, a `DISTINCT` and a `LIMIT BY` look the key of the rows that repeat up once, if the keys are constants
/// and columns with the same repeated rows (see `groupRowsOfReplicatedColumns`).
void addUseOfKeys(const Names & keys, const Block & input_header, const ColumnsOfTable & columns, Uses & uses)
{
    const String * source = nullptr;
    for (const auto & key : keys)
    {
        if (const auto it = columns.find(key); it != columns.end())
        {
            if (source && *source != it->second)
                return;
            source = &it->second;
            continue;
        }

        const auto * key_column = input_header.findByName(key);
        if (!key_column || !key_column->column || !isColumnConst(*key_column->column))
            return;
    }

    if (source)
        addUse(uses, *source, StringDeduplicationUse::RepeatedValuesAreSkipped);
}

/// The use of the columns by the first step above the reading one that is not an expression.
void addUseOfStep(const IQueryPlanStep & step, const ColumnsOfTable & columns, Uses & uses)
{
    if (step.getInputHeaders().size() != 1)
        return;

    const auto & input_header = *step.getInputHeaders().front();

    if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
    {
        /// The aggregation in order and the one by grouping sets take the keys as ordinary columns.
        if (!aggregating->inOrder() && !aggregating->isGroupingSets())
            addUseOfKeys(aggregating->getParams().keys, input_header, columns, uses);
    }
    else if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
    {
        addUseOfKeys(distinct->getColumnNames(), input_header, columns, uses);
    }
    else if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
    {
        addUseOfKeys(limit_by->getColumns(), input_header, columns, uses);
    }
}

}

void chooseStringColumnsToDeduplicate(const Stack & stack)
{
    auto * reading = typeid_cast<ReadFromMergeTree *>(stack.back().node->step.get());
    if (!reading || !reading->needsUsesOfStringColumns())
        return;

    Uses uses;

    /// The columns as they are read from the table.
    ColumnsOfTable columns;
    for (const auto & name : reading->getAllColumnNames())
        columns.emplace(name, name);

    if (const auto row_level_filter = reading->getRowLevelFilter())
        followColumns(row_level_filter->actions, columns, uses);

    /// The columns as the step returns them: `PREWHERE` is calculated inside of it.
    const auto & output_header = *reading->getOutputHeader();
    if (const auto prewhere_info = reading->getPrewhereInfo())
    {
        const auto columns_of_prewhere = followColumns(prewhere_info->prewhere_actions, columns, uses);

        NameSet names_of_prewhere;
        for (const auto * output : prewhere_info->prewhere_actions.getOutputs())
            names_of_prewhere.insert(output->result_name);

        /// What `PREWHERE` does not calculate goes through it as it is.
        ColumnsOfTable columns_of_step;
        for (const auto & column : output_header)
        {
            if (const auto it = columns_of_prewhere.find(column.name); it != columns_of_prewhere.end())
                columns_of_step.emplace(column.name, it->second);
            else if (!names_of_prewhere.contains(column.name) && columns.contains(column.name) && isString(column.type))
                columns_of_step.emplace(column.name, column.name);
        }
        columns = std::move(columns_of_step);
    }
    else
    {
        ColumnsOfTable columns_of_step;
        for (const auto & column : output_header)
            if (columns.contains(column.name) && isString(column.type))
                columns_of_step.emplace(column.name, column.name);
        columns = std::move(columns_of_step);
    }

    /// The steps above the reading one, up to the first that is not an expression.
    for (auto it = stack.rbegin() + 1; it != stack.rend() && !columns.empty(); ++it)
    {
        const auto * step = it->node->step.get();
        if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
        {
            columns = followColumns(expression->getExpression(), columns, uses);
        }
        else if (const auto * filter = typeid_cast<const FilterStep *>(step))
        {
            columns = followColumns(filter->getExpression(), columns, uses);
        }
        else
        {
            addUseOfStep(*step, columns, uses);
            break;
        }
    }

    reading->setStringDeduplicationUses(std::move(uses));
}

}
