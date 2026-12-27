#include <Processors/QueryPlan/Optimizations/checkExchangePlacement.h>

#include <Core/Joins.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Storages/System/StorageSystemOne.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <fmt/ranges.h>

namespace DB
{

namespace QueryPlanOptimizations
{

namespace
{

/// One key of the hash that splits the rows between the tasks.
struct SplitKey
{
    /// The names that this key has in the current header. Empty when no column of the header has its value.
    NameSet names;
    /// The type of the value that is hashed.
    String hashed_type;
};

/// Each task keeps only its first rows in this order, so a limit above must select the first rows of all tasks.
struct FirstRowsOfTasks
{
    UInt64 limit = 0;
    /// Empty: the rows are in one task and the first `limit` of them are right, but their order is not known.
    SortDescription order;
};

/// How the rows of a step are spread over the tasks that run it.
struct Placement
{
    size_t tasks = 1;
    /// Each task has all rows.
    bool are_copies = false;
    /// The steps below give the same rows in each run, so more than one task can run them, each for itself.
    bool gives_same_rows_in_each_run = false;
    /// Not empty: rows with equal keys are in one task. The task is chosen by the hash of all keys in this order.
    VectorWithMemoryTracking<SplitKey> split_by;
    std::optional<FirstRowsOfTasks> first_rows_of_tasks;
    /// The order of the rows in each task, when a sort step below has made it. Empty when it is not known.
    SortDescription sorted_by;

    [[nodiscard]] bool isOneTask() const { return tasks == 1; }
};

/// The columns of the output that have the value of the input column `name`.
NameSet outputsWithValueOf(const ActionsDAG & dag, const String & name)
{
    NameSet result;
    bool is_used = false;
    for (const auto * input : dag.getInputs())
        is_used |= input->result_name == name;
    /// The step passes a column that its actions do not name.
    if (!is_used)
        result.insert(name);

    for (const auto * output : dag.getOutputs())
    {
        const auto * source = output;
        while (source->type == ActionsDAG::ActionType::ALIAS)
            source = source->children.front();
        if (source->type == ActionsDAG::ActionType::INPUT && source->result_name == name)
            result.insert(output->result_name);
    }
    return result;
}

/// Follows the columns of the order through the actions. A column that the actions remove gets an empty name, so it is
/// equal to no column of another order.
void renameColumns(SortDescription & order, const ActionsDAG & dag)
{
    for (auto & element : order)
    {
        const auto names = outputsWithValueOf(dag, element.column_name);
        if (names.empty())
            element.column_name.clear();
        else if (!names.contains(element.column_name))
            element.column_name = *names.begin();
    }
}

void removeMissingNames(Placement & placement, const Block & header)
{
    for (auto & key : placement.split_by)
        std::erase_if(key.names, [&](const String & name) { return !header.has(name); });
}

class PlacementChecker
{
public:
    std::optional<String> run(const QueryPlan::Node & root)
    {
        struct Frame
        {
            const QueryPlan::Node * node = nullptr;
            VectorWithMemoryTracking<Placement> inputs;
        };
        VectorWithMemoryTracking<Frame> stack;
        stack.push_back({.node = &root, .inputs = {}});

        while (true)
        {
            auto & frame = stack.back();
            if (frame.inputs.size() < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.inputs.size()];
                stack.push_back({.node = child, .inputs = {}});
                continue;
            }

            const bool inputs_give_same_rows
                = std::ranges::all_of(frame.inputs, [](const auto & input) { return input.gives_same_rows_in_each_run; });
            auto placement = placementOf(*frame.node, frame.inputs);
            if (problem)
                return problem;
            placement.gives_same_rows_in_each_run = givesSameRows(*frame.node->step, frame.inputs.size(), inputs_give_same_rows);
            if (!keepsKnownOrder(*frame.node->step))
                placement.sorted_by.clear();
            /// A sink at the root of a plan has no output.
            if (frame.node->step->hasOutputHeader())
                removeMissingNames(placement, *frame.node->step->getOutputHeader());

            stack.pop_back();
            if (stack.empty())
            {
                if (!placement.isOneTask())
                    fail(*root.step, "returns the result of the plan from {} tasks, and it must be in one task", placement.tasks);
                else if (placement.first_rows_of_tasks)
                    failNoLimitAbove(*root.step);
                return problem;
            }
            stack.back().inputs.push_back(std::move(placement));
        }
    }

private:
    std::optional<String> problem;

    static bool keepsKnownOrder(const IQueryPlanStep & step)
    {
        return typeid_cast<const SortingStep *>(&step) || typeid_cast<const LimitStep *>(&step)
            || typeid_cast<const ExpressionStep *>(&step) || dynamic_cast<const LogicalExchangeStep *>(&step);
    }

    /// Whether each run of the plan with the root `step` gives the same rows. `inputs_give_same_rows` says it for the
    /// inputs. A step that is not named here can depend on the order of the rows, as a limit or `any` does.
    static bool givesSameRows(const IQueryPlanStep & step, size_t input_count, bool inputs_give_same_rows)
    {
        if (input_count == 0)
        {
            /// Such a read has the list of parts that this server has chosen. Another read could see new parts.
            if (const auto * read = typeid_cast<const ReadFromMergeTree *>(&step))
                return read->getDistributedReadBucketCount() == 1 && givesSameRowsInEachRun(*read);
#if CLICKHOUSE_CLOUD
            if (const auto * read = typeid_cast<const ReadFromObjectStorageStep *>(&step))
                return read->getDistributedReadBucketCount() == 1 && givesSameRowsInEachRun(*read);
#endif
            return typeid_cast<const ReadFromSystemOneStep *>(&step);
        }

        if (!inputs_give_same_rows)
            return false;
        if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
            return dagGivesSameValuesOnEachServer(expression->getExpression());
        if (const auto * filter = typeid_cast<const FilterStep *>(&step))
            return dagGivesSameValuesOnEachServer(filter->getExpression());
        if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
            return givesSameRowsInEachRun(*join);
        return typeid_cast<const BuildRuntimeFilterStep *>(&step) || typeid_cast<const ArrayJoinStep *>(&step);
    }

    template <typename... Args>
    void fail(const IQueryPlanStep & step, fmt::format_string<Args...> message, Args &&... args)
    {
        const auto description = step.getStepDescription();
        problem = fmt::format("The step {}{} {}", step.getName(),
            description.empty() ? "" : fmt::format(" ({})", description), fmt::format(message, std::forward<Args>(args)...));
    }

    void failNoLimitAbove(const IQueryPlanStep & step)
    {
        fail(step, "gets only the first rows of each task, and no limit has selected the first rows of all tasks");
    }

    Placement placementOf(const QueryPlan::Node & node, VectorWithMemoryTracking<Placement> & inputs)
    {
        const auto & step = *node.step;
        size_t tasks = 1;
        for (const auto & input : inputs)
            tasks = std::max(tasks, input.tasks);
        if (inputs.empty())
            tasks = placementOfSource(step).tasks;
        if (tasks > 1 && dependsOnRowsOfTask(step))
        {
            fail(step, "has a function whose value depends on the rows of the task, and it runs in {} tasks", tasks);
            return {};
        }

        if (inputs.empty())
            return placementOfSource(step);

        if (const auto * exchange = dynamic_cast<const LogicalExchangeStep *>(&step))
            return placementOfExchange(*exchange, std::move(inputs.front()));
        if (const auto * limit = typeid_cast<const LimitStep *>(&step))
            return placementOfLimit(*limit, std::move(inputs.front()));
        if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
            return placementOfSorting(*sorting, std::move(inputs.front()));
        if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
            return placementOfActions(step, expression->getExpression(), std::move(inputs.front()));
        if (const auto * filling = typeid_cast<const FillingStep *>(&step))
            return placementOfFilling(*filling, std::move(inputs.front()));

        /// Every other step would use the first rows of the tasks as if they were all rows.
        for (const auto & input : inputs)
        {
            if (input.first_rows_of_tasks)
            {
                failNoLimitAbove(step);
                return {};
            }
        }

        if (const auto * filter = typeid_cast<const FilterStep *>(&step))
            return placementOfActions(step, filter->getExpression(), std::move(inputs.front()));
        if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
            return placementOfArrayJoin(*array_join, std::move(inputs.front()));
        /// The other inputs of these steps make the sets and the temporary tables, and they are plans of their own.
        if (typeid_cast<const BuildRuntimeFilterStep *>(&step) || typeid_cast<const CreatingSetsStep *>(&step)
            || typeid_cast<const DelayedCreatingSetsStep *>(&step) || typeid_cast<const MaterializingCTEsStep *>(&step)
            || typeid_cast<const DelayedMaterializingCTEsStep *>(&step))
            return std::move(inputs.front());
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
            return placementOfAggregation(
                step, aggregating->getParams(), aggregating->getFinal(), aggregating->isGroupingSets(), inputs.front());
        if (const auto * merging = typeid_cast<const MergingAggregatedStep *>(&step))
            return placementOfAggregation(step, merging->getParams(), merging->isFinal(), merging->isGroupingSets(), inputs.front());
        if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
            return placementOfDistinct(*distinct, std::move(inputs.front()));
        if (const auto * window = typeid_cast<const WindowStep *>(&step))
            return placementOfWindow(*window, std::move(inputs.front()));
        if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
            return placementOfJoin(*join, inputs);
        if (typeid_cast<const UnionStep *>(&step))
            return placementOfUnion(step, inputs);

        for (const auto & input : inputs)
            if (!input.isOneTask())
                fail(step, "needs all rows in one task, and its input is in {} tasks", input.tasks);
        return {};
    }

    static Placement placementOfSource(const IQueryPlanStep & step)
    {
        Placement placement;
        if (const auto * read = typeid_cast<const ReadFromMergeTree *>(&step))
            placement.tasks = std::max<size_t>(1, read->getDistributedReadBucketCount());
#if CLICKHOUSE_CLOUD
        if (const auto * read = typeid_cast<const ReadFromObjectStorageStep *>(&step))
            placement.tasks = std::max<size_t>(1, read->getDistributedReadBucketCount());
#endif
        return placement;
    }

    Placement placementOfExchange(const LogicalExchangeStep & exchange, Placement input)
    {
        const size_t sources = exchange.getSourceBucketCount();
        if (input.tasks != sources)
        {
            fail(exchange, "takes the rows of {} tasks, and its input is in {} tasks", sources, input.tasks);
            return {};
        }
        if (input.are_copies && sources > 1)
        {
            fail(exchange, "gets a copy of the same rows from each of {} tasks, so it would multiply the rows", sources);
            return {};
        }

        Placement placement;
        placement.tasks = exchange.getResultBucketCount();
        placement.are_copies = typeid_cast<const BroadcastExchangeStep *>(&exchange) && placement.tasks > 1;

        if (const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(&exchange))
            placement.split_by = splitByKeys(exchange, shuffle->getKeys(), shuffle->getHashCastTypes());
        else if (const auto * scatter = typeid_cast<const ScatterExchangeStep *>(&exchange))
            placement.split_by = splitByKeys(exchange, scatter->getKeys(), scatter->getHashCastTypes());

        if (input.first_rows_of_tasks && !placement.isOneTask())
        {
            failNoLimitAbove(exchange);
            return {};
        }
        placement.first_rows_of_tasks = std::move(input.first_rows_of_tasks);
        /// Only a merge of the sorted inputs keeps an order.
        const auto & merged_order = exchange.getMaintainSortDescription();
        if (merged_order && input.sorted_by.hasPrefix(*merged_order))
            placement.sorted_by = *merged_order;
        return placement;
    }

    static VectorWithMemoryTracking<SplitKey> splitByKeys(const IQueryPlanStep & step, const Names & keys, const DataTypes & cast_types)
    {
        VectorWithMemoryTracking<SplitKey> split_by;
        const auto & header = *step.getInputHeaders().front();
        for (size_t position = 0; position < keys.size(); ++position)
        {
            const bool has_cast = position < cast_types.size() && cast_types[position];
            const auto & type = has_cast ? cast_types[position] : header.getByName(keys[position]).type;
            split_by.push_back({.names = {keys[position]}, .hashed_type = type->getName()});
        }
        return split_by;
    }

    Placement placementOfActions(const IQueryPlanStep & step, const ActionsDAG & dag, Placement input)
    {
        if (input.are_copies && !dagGivesSameValuesOnEachServer(dag))
        {
            fail(step, "has a function whose value is not the same on each server, and each of {} tasks has all rows of its input. "
                "Put the step below the exchange that makes the copies", input.tasks);
            return {};
        }

        for (auto & key : input.split_by)
        {
            NameSet names;
            for (const auto & name : key.names)
                names.merge(outputsWithValueOf(dag, name));
            key.names = std::move(names);
        }

        if (input.first_rows_of_tasks)
            renameColumns(input.first_rows_of_tasks->order, dag);
        renameColumns(input.sorted_by, dag);
        return input;
    }

    /// Each row gives its own rows, and in them the columns with the arrays have other values.
    static Placement placementOfArrayJoin(const ArrayJoinStep & array_join, Placement input)
    {
        for (auto & key : input.split_by)
            for (const auto & column : array_join.getColumns())
                key.names.erase(column);
        input.sorted_by.clear();
        return input;
    }

    /// Whether rows that are equal in all `columns` are in one task.
    static bool keepsGroupsTogether(const Placement & input, const Names & columns)
    {
        return !input.split_by.empty() && std::ranges::all_of(input.split_by, [&](const SplitKey & key)
        {
            return std::ranges::any_of(columns, [&](const String & column) { return key.names.contains(column); });
        });
    }

    static String describeSplit(const Placement & input)
    {
        if (input.are_copies)
            return "each task has all rows";
        if (input.split_by.empty())
            return "the rows are not split by columns";
        Strings keys;
        for (const auto & key : input.split_by)
            keys.push_back(key.names.empty() ? "a column that is not in the rows" : fmt::format("{}", fmt::join(key.names, " = ")));
        return fmt::format("the rows are split by [{}]", fmt::join(keys, ", "));
    }

    Placement placementOfAggregation(
        const IQueryPlanStep & step, const Aggregator::Params & params, bool is_final, bool has_grouping_sets, Placement & input)
    {
        /// Partial states of one group can be in more than one task: the merge above joins them.
        if (input.isOneTask() || (!is_final && !input.are_copies))
        {
            if (has_grouping_sets)
                input.split_by.clear();
            return std::move(input);
        }

        if (params.max_rows_to_group_by != 0)
        {
            fail(step, "has the limit `max_rows_to_group_by` for the groups of all tasks, and its input is in {} tasks", input.tasks);
            return {};
        }

        /// Each task would add its own row of the subtotals or its own overflow row.
        const bool has_results_over_all_rows = has_grouping_sets || params.overflow_row;
        if (input.are_copies || has_results_over_all_rows || !keepsGroupsTogether(input, params.keys))
        {
            fail(step, "needs the rows of each group [{}] in one task, and its input is in {} tasks: {}",
                fmt::join(params.keys, ", "), input.tasks, describeSplit(input));
            return {};
        }
        return std::move(input);
    }

    Placement placementOfDistinct(const DistinctStep & distinct, Placement input)
    {
        if (input.isOneTask() || (distinct.isPreliminary() && !input.are_copies))
            return input;

        const auto & size_limits = distinct.getSettings().set_size_limits;
        if (size_limits.max_rows != 0 || size_limits.max_bytes != 0)
        {
            fail(distinct, "has the limit `max_rows_in_distinct` or `max_bytes_in_distinct` for the rows of all tasks, and its input is in {} tasks",
                input.tasks);
            return {};
        }

        if (input.are_copies || distinct.preservesInputOrder() || !keepsGroupsTogether(input, distinct.getColumnNames()))
        {
            fail(distinct, "needs the equal rows in one task, and its input is in {} tasks: {}", input.tasks, describeSplit(input));
            return {};
        }
        return input;
    }

    Placement placementOfWindow(const WindowStep & window, Placement input)
    {
        if (input.isOneTask())
            return input;

        const auto & header = *window.getInputHeaders().front();
        Names columns;
        for (const auto & element : window.getWindowDescription().partition_by)
            /// Two values of such a type can be equal and have different hashes.
            if (!keyTypeBreaksHashSharding(*header.getByName(element.column_name).type))
                columns.push_back(element.column_name);

        if (input.are_copies || !keepsGroupsTogether(input, columns))
        {
            fail(window, "needs the rows of each partition in one task, and its input is in {} tasks: {}", input.tasks, describeSplit(input));
            return {};
        }
        return input;
    }

    /// Whether the first `limit` rows in `order` of all tasks are among the rows that the tasks kept.
    static bool hasFirstRows(const FirstRowsOfTasks & first_rows, UInt64 limit, const SortDescription & order)
    {
        return limit != 0 && limit <= first_rows.limit && !order.empty() && first_rows.order.hasPrefix(order);
    }

    Placement placementOfSorting(const SortingStep & sorting, Placement input)
    {
        const auto limit = sorting.getLimit();
        const auto & order = sorting.getSortDescription();

        if (input.first_rows_of_tasks)
        {
            if (!input.isOneTask() || sorting.hasPartitions() || !hasFirstRows(*input.first_rows_of_tasks, limit, order))
            {
                failNoLimitAbove(sorting);
                return {};
            }
            input.first_rows_of_tasks.reset();
        }
        else if (!input.isOneTask() && limit != 0)
        {
            if (input.are_copies)
            {
                fail(sorting, "with a limit can keep different rows in each of {} tasks, and its input is a copy of the same rows", input.tasks);
                return {};
            }
            input.first_rows_of_tasks = FirstRowsOfTasks{.limit = limit, .order = order};
        }
        /// A sort with partitions gives several sorted streams, not one.
        if (sorting.hasPartitions())
            input.sorted_by.clear();
        else
            input.sorted_by = order;
        return input;
    }

    Placement placementOfLimit(const LimitStep & limit, Placement input)
    {
        const UInt64 needed_rows = limit.getLimitForSorting();
        if (!input.isOneTask())
        {
            /// A limit in each task keeps rows that the limit above can use only when the rows of the task are sorted.
            if (limit.getOffset() != 0 || needed_rows == 0 || input.are_copies || input.sorted_by.empty())
            {
                fail(limit, "needs all rows in one task, and its input is in {} tasks", input.tasks);
                return {};
            }
            if (!input.first_rows_of_tasks)
                input.first_rows_of_tasks = FirstRowsOfTasks{.limit = needed_rows, .order = input.sorted_by};
            input.first_rows_of_tasks->limit = std::min(input.first_rows_of_tasks->limit, needed_rows);
            return input;
        }

        if (input.first_rows_of_tasks)
        {
            /// The tasks can have dropped rows that are equal to the last row, and `WITH TIES` returns them.
            const auto & first_rows = *input.first_rows_of_tasks;
            const bool has_needed_rows = first_rows.order.empty()
                ? needed_rows != 0 && needed_rows <= first_rows.limit
                : hasFirstRows(first_rows, needed_rows, input.sorted_by);
            if (limit.withTies() || !has_needed_rows)
            {
                failNoLimitAbove(limit);
                return {};
            }
            input.first_rows_of_tasks.reset();
        }
        return input;
    }

    Placement placementOfFilling(const FillingStep & filling, Placement input)
    {
        if (!input.isOneTask())
        {
            fail(filling, "needs all rows in one task, and its input is in {} tasks", input.tasks);
            return {};
        }
        if (input.first_rows_of_tasks)
        {
            if (!hasFirstRows(*input.first_rows_of_tasks, input.first_rows_of_tasks->limit, input.sorted_by))
            {
                failNoLimitAbove(filling);
                return {};
            }
            /// The step only adds rows between the rows of its input, so its first rows need no more than the first rows of
            /// the input. The new rows can break the order.
            input.first_rows_of_tasks->order.clear();
        }
        return input;
    }

    Placement placementOfUnion(const IQueryPlanStep & step, const VectorWithMemoryTracking<Placement> & inputs)
    {
        for (const auto & input : inputs)
        {
            if (input.tasks != inputs.front().tasks || input.are_copies)
            {
                /// An input that is in one task would run in each task of the other input, so its rows would come many times.
                fail(step, "needs its inputs in the same number of tasks, each row in one task. One input is in {} tasks, another in {}{}",
                    inputs.front().tasks, input.tasks, input.are_copies ? ", and each of them has all rows" : "");
                return {};
            }
        }
        /// The inputs can have different splits, and a column of the result has other names in them.
        Placement placement;
        placement.tasks = inputs.front().tasks;
        return placement;
    }

    /// The pairs of columns that the join compares in the same way as the hash of an exchange does.
    static VectorWithMemoryTracking<std::pair<String, String>> equalColumnsOf(const JoinStepLogical & join)
    {
        VectorWithMemoryTracking<std::pair<String, String>> result;
        for (const auto & predicate : join.getJoinOperator().expression)
        {
            auto [op, left, right] = predicate.asBinaryPredicate();
            if (op != JoinConditionOperator::Equals)
                continue;
            if (left.fromRight() && right.fromLeft())
                std::swap(left, right);
            else if (!left.fromLeft() || !right.fromRight())
                continue;
            if (hashBringsMatchingRowsTogether(join, left.getType(), right.getType()))
                result.emplace_back(left.getColumnName(), right.getColumnName());
        }
        return result;
    }

    /// An inner join returns only rows whose key columns are equal, so rows that are split by the one are also split by
    /// the other. After another join the column of one input can have a default value or `NULL`.
    static void addEqualColumns(VectorWithMemoryTracking<SplitKey> & split_by, const JoinStepLogical & join)
    {
        if (!isInner(join.getJoinOperator().kind))
            return;

        for (const auto & [left, right] : equalColumnsOf(join))
        {
            for (auto & key : split_by)
            {
                if (key.names.contains(left))
                    key.names.insert(right);
                else if (key.names.contains(right))
                    key.names.insert(left);
            }
        }
    }

    /// Whether the rows that match are in one task: both inputs are split by the same hash of the join keys.
    static bool areMatchingRowsTogether(const JoinStepLogical & join, const Placement & left, const Placement & right)
    {
        if (left.split_by.empty() || left.split_by.size() != right.split_by.size())
            return false;

        const auto equal_columns = equalColumnsOf(join);
        for (size_t position = 0; position < left.split_by.size(); ++position)
        {
            const auto & left_key = left.split_by[position];
            const auto & right_key = right.split_by[position];
            const bool is_join_key = std::ranges::any_of(equal_columns, [&](const auto & columns)
            {
                return left_key.names.contains(columns.first) && right_key.names.contains(columns.second);
            });
            if (!is_join_key || left_key.hashed_type != right_key.hashed_type)
                return false;
        }
        return true;
    }

    Placement placementOfJoin(const JoinStepLogical & join, VectorWithMemoryTracking<Placement> & inputs)
    {
        auto & left = inputs.front();
        auto & right = inputs.back();
        if (left.isOneTask() && right.isOneTask())
            return {};

        /// An input that is in one task runs in each task of the other input.
        for (auto * input : {&left, &right})
        {
            if (input->isOneTask())
            {
                if (!input->gives_same_rows_in_each_run)
                {
                    fail(join, "would run its {} input again in each of {} tasks, and it is not known that the input gives the same "
                        "rows each time. A read of a table does when it is a replicated read. A broadcast exchange above the input "
                        "makes its rows one time", input == &left ? "left" : "right", std::max(left.tasks, right.tasks));
                    return {};
                }
                input->tasks = std::max(left.tasks, right.tasks);
                input->are_copies = true;
            }
        }
        if (left.tasks != right.tasks)
        {
            fail(join, "has one input in {} tasks and the other input in {} tasks", left.tasks, right.tasks);
            return {};
        }

        const auto kind = join.getJoinOperator().kind;
        const auto strictness = join.getJoinOperator().strictness;
        Placement placement;
        placement.tasks = left.tasks;

        if (left.are_copies && right.are_copies)
        {
            if (!givesSameRowsInEachRun(join))
            {
                fail(join, "can return different rows in each of {} tasks, and the plan uses them as copies", left.tasks);
                return {};
            }
            placement.are_copies = true;
            return placement;
        }

        if (right.are_copies || left.are_copies)
        {
            /// Each task would return the rows of the copied input that have no match in the rows of this task.
            const auto & split_input = right.are_copies ? left : right;
            const auto kind_from_split_input = right.are_copies ? kind : reverseJoinKind(kind);
            /// These joins take one row of the right input for a row of the left input, so each task would take its own.
            const bool takes_one_right_row = strictness == JoinStrictness::Asof || strictness == JoinStrictness::RightAny;
            if (!JoinCommon::canSplitLeftInput(kind_from_split_input, strictness) || (left.are_copies && takes_one_right_row))
            {
                fail(join, "of the kind {} {} cannot have all rows of its {} input in each of {} tasks", toString(kind),
                    toString(strictness), right.are_copies ? "right" : "left", left.tasks);
                return {};
            }
            placement.split_by = split_input.split_by;
            addEqualColumns(placement.split_by, join);
            return placement;
        }

        if (!areMatchingRowsTogether(join, left, right))
        {
            fail(join, "needs the rows that match in one task. In its left input {}, in its right input {}",
                describeSplit(left), describeSplit(right));
            return {};
        }

        /// The key columns of an input have default values or `NULL` in the rows that have no match in that input.
        const bool left_is_kept = isInnerOrLeft(kind);
        const bool right_is_kept = isInner(kind) || isRight(kind);
        for (size_t position = 0; position < left.split_by.size(); ++position)
        {
            SplitKey key{.names = {}, .hashed_type = left.split_by[position].hashed_type};
            if (left_is_kept)
                key.names.merge(NameSet(left.split_by[position].names));
            if (right_is_kept)
                key.names.merge(NameSet(right.split_by[position].names));
            placement.split_by.push_back(std::move(key));
        }
        addEqualColumns(placement.split_by, join);
        return placement;
    }
};

}

std::optional<String> findWrongExchangePlacement(const QueryPlan::Node & root)
{
    return PlacementChecker{}.run(root);
}

}

}
