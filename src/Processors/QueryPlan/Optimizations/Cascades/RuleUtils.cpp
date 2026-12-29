#include <Processors/QueryPlan/Optimizations/Cascades/RuleUtils.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StorageLayout.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/partitionKeyOfParts.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/FieldToDataType.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/castColumn.h>
#include <fmt/format.h>
#include <algorithm>
#include <iterator>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool isTopNSort(const IQueryPlanStep & step)
{
    const auto * sorting_step = typeid_cast<const SortingStep *>(&step);
    /// A partitioned bounded sort keeps one stream per hash partition instead of merging to
    /// a global top-N, so the top-N rules (which promise one sorted stream) must not take it.
    return sorting_step != nullptr && sorting_step->getType() == SortingStep::Type::Full
        && sorting_step->getLimit() > 0 && !sorting_step->hasPartitions();
}

bool isDistributionPassthroughStep(const IQueryPlanStep & step)
{
    /// A preliminary `DISTINCT` deduplicates each stream on its own, so it is correct on any split of its
    /// input and keeps the order within a stream.
    if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
        return distinct->isPreliminary();
    return typeid_cast<const ExpressionStep *>(&step) != nullptr
        || typeid_cast<const FilterStep *>(&step) != nullptr
        || typeid_cast<const BuildRuntimeFilterStep *>(&step) != nullptr;
}

GroupExpressionPtr tryMakeBucketedReadVariant(
    const GroupExpressionPtr & expression,
    size_t node_count,
    size_t target_buckets,
    ImplementationStrategyPtr strategy,
    const char * description_prefix,
    bool is_replicated,
    size_t & actual_buckets)
{
    const auto * read_step = typeid_cast<const ReadFromMergeTree *>(expression->getQueryPlanStep());

    auto bucketed_read_step_ptr = cloneStepAs(*read_step);
    auto * bucketed_read_step = bucketed_read_step_ptr.get();

    actual_buckets = bucketed_read_step->setupDistributedReadBuckets(target_buckets, ReadFromMergeTree::max_distributed_read_buckets);
    if (actual_buckets != target_buckets)
        return nullptr;
    bucketed_read_step->setStepDescription(fmt::format("{} {}", description_prefix, read_step->getStepDescription()), 200);

    GroupExpressionPtr bucketed_read_expression = std::make_shared<GroupExpression>(*expression);
    bucketed_read_expression->plan_step = std::move(bucketed_read_step_ptr);
    bucketed_read_expression->strategy = std::move(strategy);

    ExpressionProperties output_properties;
    output_properties.distribution.node_count = node_count;
    output_properties.distribution.is_replicated = is_replicated;
    bucketed_read_expression->properties = output_properties;
    return bucketed_read_expression;
}

bool joinPreservesLeftSide(JoinKind kind)
{
    return kind == JoinKind::Inner || kind == JoinKind::Left || kind == JoinKind::Cross || kind == JoinKind::Comma;
}

bool joinPreservesRightSide(JoinKind kind)
{
    return kind == JoinKind::Inner || kind == JoinKind::Right || kind == JoinKind::Cross || kind == JoinKind::Comma;
}

JoinEqualities getJoinEqualities(const JoinStepLogical & join_step)
{
    JoinEqualities equalities;
    for (const auto & predicate : join_step.getJoinOperator().expression)
    {
        auto [op, left_node, right_node] = predicate.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            continue;
        if (left_node.fromRight() && right_node.fromLeft())
            std::swap(left_node, right_node);
        else if (!left_node.fromLeft() || !right_node.fromRight())
            continue;
        if (left_node.getType()->equals(*right_node.getType()))
            equalities.emplace_back(left_node.getColumnName(), right_node.getColumnName());
    }
    return equalities;
}

std::optional<StorageLayout> tryJoinKeyRangeLayouts(
    const StorageLayout & left, const StorageLayout & right, const JoinEqualities & equalities, bool left_preserved, bool right_preserved)
{
    const auto * left_reads = left.tryGetKeyRangeReads();
    const auto * right_reads = right.tryGetKeyRangeReads();
    if (!left_reads || !right_reads || left_reads->in_reverse_order != right_reads->in_reverse_order)
        return {};

    KeyRangeReads reads;
    reads.in_reverse_order = left_reads->in_reverse_order;
    std::ranges::set_union(left_reads->read_groups, right_reads->read_groups, std::back_inserter(reads.read_groups));

    StorageLayout layout;
    for (size_t i = 0; i < left.argument_columns.size() && i < right.argument_columns.size(); ++i)
    {
        const auto & left_names = left.argument_columns[i];
        const auto & right_names = right.argument_columns[i];
        const bool columns_are_equal = std::ranges::any_of(equalities, [&](const auto & equality)
        {
            return left_names.contains(equality.first) && right_names.contains(equality.second);
        });
        if (!columns_are_equal || !left_reads->key_types[i]->equals(*right_reads->key_types[i]))
            break;

        NameSet names;
        if (left_preserved)
            names.insert(left_names.begin(), left_names.end());
        if (right_preserved)
            names.insert(right_names.begin(), right_names.end());
        layout.argument_columns.push_back(std::move(names));
        reads.key_types.push_back(left_reads->key_types[i]);
    }

    if (layout.argument_columns.empty())
        return {};
    layout.source = std::move(reads);
    return layout;
}

/// The layouts that the result of a join can have: the layouts of each preserved input, and the layouts by key
/// ranges of the two inputs together. In the rows of an inner join the two columns of an equality are equal, so
/// an argument column also gets the name of the column on the other side. This lets the next join or an
/// aggregation use the layout by either name.
static StorageLayouts getJoinStorageLayouts(
    const JoinStepLogical & join_step, const StorageLayouts & left_layouts, const StorageLayouts & right_layouts)
{
    const auto kind = join_step.getJoinOperator().kind;
    const auto & output_header = *join_step.getOutputHeader();
    const bool left_preserved = joinPreservesLeftSide(kind);
    const bool right_preserved = joinPreservesRightSide(kind);
    const auto equalities = getJoinEqualities(join_step);

    StorageLayouts result;
    auto add_layout = [&](StorageLayout layout)
    {
        const bool is_usable = layout.renameArguments([&](const NameSet & input_names)
        {
            NameSet names = input_names;
            /// An outer join extends one side with defaults, so its columns are not equal.
            if (kind == JoinKind::Inner)
            {
                for (const auto & [left_column, right_column] : equalities)
                {
                    if (input_names.contains(left_column))
                        names.insert(right_column);
                    if (input_names.contains(right_column))
                        names.insert(left_column);
                }
            }
            std::erase_if(names, [&](const String & name) { return !output_header.has(name); });
            return names;
        });
        if (!is_usable)
            return;

        /// The two inputs of a co-located join give the same layout by a partition expression.
        const auto * function = std::get_if<StorageLayoutFunctionPtr>(&layout.source);
        const bool is_known = function && std::ranges::any_of(result, [&](const StorageLayout & known)
        {
            const auto * known_function = std::get_if<StorageLayoutFunctionPtr>(&known.source);
            return known_function && (*known_function)->equals(**function) && known.argument_columns == layout.argument_columns;
        });
        if (!is_known)
            result.push_back(std::move(layout));
    };

    VectorWithMemoryTracking<UInt8> left_is_joined(left_layouts.size());
    VectorWithMemoryTracking<UInt8> right_is_joined(right_layouts.size());
    for (size_t left_index = 0; left_index < left_layouts.size(); ++left_index)
    {
        for (size_t right_index = 0; right_index < right_layouts.size(); ++right_index)
        {
            auto joined_layout = tryJoinKeyRangeLayouts(
                left_layouts[left_index], right_layouts[right_index], equalities, left_preserved, right_preserved);
            if (!joined_layout)
                continue;
            left_is_joined[left_index] = true;
            right_is_joined[right_index] = true;
            add_layout(std::move(*joined_layout));
        }
    }

    /// A join that keeps the rows of one input on their nodes, for example a broadcast join, also keeps its layout.
    for (size_t left_index = 0; left_preserved && left_index < left_layouts.size(); ++left_index)
    {
        if (!left_is_joined[left_index])
            add_layout(left_layouts[left_index]);
    }
    for (size_t right_index = 0; right_preserved && right_index < right_layouts.size(); ++right_index)
    {
        if (!right_is_joined[right_index])
            add_layout(right_layouts[right_index]);
    }
    return result;
}

/// Whether the read can return only the rows of given ranges of its key.
static bool canBeDividedByKeyRanges(const ReadFromMergeTree & read_step)
{
    /// The borders divide the stored key values, but the query sees and compares the masked ones. A `FINAL` read
    /// has its own key ranges (see `ReadFromMergeTree::setupDistributedReadBuckets`).
    return !read_step.isQueryWithFinal() && read_step.supportsBucketedRead()
        && !read_step.getMergeTreeData().hasEnabledMaskingPolicies(read_step.getContext());
}

static StorageLayouts getReadStorageLayouts(const ReadFromMergeTree & read_step, GroupId group_id, const OptimizerContext & context)
{
    const auto & metadata = read_step.getStorageMetadata();
    StorageLayouts layouts;
    if (context.distributed_plan_use_partition_key_layout)
        layouts = getPartitionLayouts(metadata->getPartitionKey());

    if (context.distributed_plan_use_primary_key_range_layout && canBeDividedByKeyRanges(read_step))
    {
        auto layout = tryGetKeyRangeLayout(metadata->getPrimaryKey(), metadata->getSortingKey(), *read_step.getOutputHeader(), group_id);
        if (layout)
            layouts.push_back(std::move(*layout));
    }
    return layouts;
}

const StorageLayouts & getDeliveredStorageLayouts(Memo & memo, GroupId group_id)
{
    auto group = memo.getGroup(group_id);
    if (group->storage_layouts)
        return *group->storage_layouts;

    const auto & context = memo.getContext();
    StorageLayouts layouts;
    if ((context.distributed_plan_use_partition_key_layout || context.distributed_plan_use_primary_key_range_layout)
        && !group->logical_expressions.empty())
    {
        /// All logical expressions of a group give the same result, so the first one is enough.
        const auto & expression = group->logical_expressions.front();
        const IQueryPlanStep * step = expression->getQueryPlanStep();
        auto layouts_of_input = [&](size_t input) -> const StorageLayouts &
        {
            return getDeliveredStorageLayouts(memo, expression->inputs[input].group_id);
        };

        if (const auto * read_step = typeid_cast<const ReadFromMergeTree *>(step))
        {
            layouts = getReadStorageLayouts(*read_step, group_id, context);
        }
        else if (isDistributionPassthroughStep(*step) && expression->inputs.size() == 1)
        {
            /// Such a step keeps every row on its node. It can rename the argument columns or drop them.
            if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
                layouts = remapStorageLayouts(layouts_of_input(0), expression_step->getExpression());
            else if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
                layouts = remapStorageLayouts(layouts_of_input(0), filter_step->getExpression());
            else
                layouts = layouts_of_input(0);
        }
        /// For the steps below a layout is a candidate only: the step delivers it if it keeps the rows on their
        /// nodes, which the search checks when a consumer requires the layout from this group.
        else if (const auto * join_step = typeid_cast<const JoinStepLogical *>(step); join_step && expression->inputs.size() == 2)
        {
            layouts = getJoinStorageLayouts(*join_step, layouts_of_input(0), layouts_of_input(1));
        }
        else if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(step);
            aggregating_step && aggregating_step->getFinal() && !aggregating_step->isGroupingSets())
        {
            layouts = restrictStorageLayouts(layouts_of_input(0), aggregating_step->getParams().keys);
        }
        else if (const auto * distinct_step = typeid_cast<const DistinctStep *>(step); distinct_step && !distinct_step->isPreliminary())
        {
            layouts = restrictStorageLayouts(layouts_of_input(0), distinct_step->getColumnNames());
        }
    }

    group->storage_layouts = std::move(layouts);
    return *group->storage_layouts;
}

/// Whether the key range function of `required` divides reads with these key columns between `node_count` nodes.
static bool requiredKeyRangesFit(const DistributionDescription & required, const KeyRangeReads & reads, size_t node_count)
{
    const auto * key_ranges = required.layout_function->tryGetKeyRanges();
    const auto & types = required.layout_function->getArgumentTypes();
    return key_ranges && !required.is_replicated && required.node_count == node_count
        && key_ranges->in_reverse_order == reads.in_reverse_order && types.size() <= reads.key_types.size()
        && std::equal(types.begin(), types.end(), reads.key_types.begin(), [](const auto & left, const auto & right) { return left->equals(*right); });
}

/// Whether the reader of a range gets this border with the same value. The border is written into the task and is a literal
/// with a cast in the row filter (see `DistributedReadBucket::serialize` and `addLayerRangeFilterToPipe`). Both change a
/// `Bool` that is stored as a byte other than 0 and 1. The reader would then remove rows that no other range has.
static bool isUnchangedForReader(const VectorWithMemoryTracking<Field> & border, const DataTypes & key_types)
{
    const FormatSettings format_settings;
    for (size_t i = 0; i < border.size(); ++i)
    {
        const auto & type = key_types[i];
        const auto serialization = type->getDefaultSerialization();

        WriteBufferFromOwnString out;
        serialization->serializeBinary(border[i], out, format_settings);
        ReadBufferFromString in(out.str());
        Field read_value;
        serialization->deserializeBinary(read_value, in, format_settings);

        const auto literal_type = applyVisitor(FieldToDataType(), read_value);
        const ColumnWithTypeAndName literal(literal_type->createColumnConst(1, read_value), literal_type, "border");
        const auto cast_value = castColumn(literal, removeNullable(removeLowCardinality(type)));

        /// Compared as column values: a `Bool` can be a number in one `Field` and a boolean in another.
        auto values = type->createColumn();
        values->insert(border[i]);
        values->insert(read_value);
        values->insert((*cast_value)[0]);
        if (values->compareAt(0, 1, *values, 1) != 0 || values->compareAt(0, 2, *values, 1) != 0)
            return false;
    }
    return true;
}

StorageLayoutFunctionPtr getLayoutFunction(
    Memo & memo, const StorageLayout & layout, size_t node_count, const DistributionDescription & required)
{
    const auto * reads = layout.tryGetKeyRangeReads();
    if (!reads)
        return std::get<StorageLayoutFunctionPtr>(layout.source);

    if (required.layout_function)
        return requiredKeyRangesFit(required, *reads, node_count) ? required.layout_function : nullptr;

    Memo::KeyRangeFunctionKey key{.read_groups = reads->read_groups, .key_size = reads->key_types.size(), .node_count = node_count};
    if (auto it = memo.key_range_functions.find(key); it != memo.key_range_functions.end())
        return it->second;

    /// The borders must balance the rows of all the reads together, so the marks of all of them go into one list.
    RangesInDataParts all_parts;
    for (GroupId read_group : reads->read_groups)
    {
        const auto * read_step = typeid_cast<const ReadFromMergeTree *>(
            memo.getGroup(read_group)->logical_expressions.front()->getQueryPlanStep());
        if (!read_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Group {} of a key range layout is not a table read", read_group);
        if (const auto analysis = read_step->getOrCreateAnalyzedResult())
            all_parts.insert(all_parts.end(), analysis->parts_with_ranges.begin(), analysis->parts_with_ranges.end());
    }

    StorageLayoutFunctionPtr function;
    if (!all_parts.empty())
    {
        auto split = splitIntersectingPartsRangesIntoLayers(
            std::move(all_parts), node_count, reads->key_types.size(), reads->in_reverse_order, getLogger("KeyRangeLayout"));
        /// Any borders give correct results. With fewer of them, some nodes have nothing to read.
        std::erase_if(split.borders, [&](const auto & border) { return !isUnchangedForReader(border, reads->key_types); });
        function = StorageLayoutFunction::createKeyRanges(reads->key_types, reads->in_reverse_order, std::move(split.borders));
    }

    memo.key_range_functions.emplace(std::move(key), function);
    return function;
}

std::optional<DistributionDescription> tryGetCoLocatedDistribution(
    Memo & memo, const StorageLayout & layout, const Names & keys, size_t node_count, const DistributionDescription & required)
{
    StorageLayout key_layout = layout;
    const bool is_usable = key_layout.renameArguments([&](const NameSet & names)
    {
        auto key = std::ranges::find_if(keys, [&](const String & key_name) { return names.contains(key_name); });
        return key == keys.end() ? NameSet{} : NameSet{*key};
    });
    if (!is_usable)
        return {};

    auto function = getLayoutFunction(memo, key_layout, node_count, required);
    if (!function)
        return {};

    DistributionDescription distribution;
    distribution.node_count = node_count;
    distribution.columns = std::move(key_layout.argument_columns);
    distribution.columns.resize(function->getArgumentTypes().size());
    distribution.layout_function = std::move(function);
    return distribution;
}

std::optional<size_t> findPartitionKeyComponent(const ReadFromMergeTree & read_step, const DistributionDescription & distribution)
{
    if (!distribution.layout_function)
        return std::nullopt;

    const auto & partition_key = read_step.getStorageMetadata()->getPartitionKey();
    for (size_t component_index = 0; component_index < partition_key.column_names.size(); ++component_index)
    {
        auto function = StorageLayoutFunction::tryCreate(partition_key, component_index);
        if (!function || !function->equals(*distribution.layout_function))
            continue;

        /// The required columns must be the argument columns of this table, in the order of the function.
        const auto & argument_names = function->tryGetPartitionExpression()->argument_names;
        if (argument_names.size() != distribution.columns.size())
            continue;
        bool arguments_match = true;
        for (size_t i = 0; i < argument_names.size() && arguments_match; ++i)
            arguments_match = distribution.columns[i].contains(argument_names[i]);
        if (arguments_match)
            return component_index;
    }
    return std::nullopt;
}

/// Whether rows that the read returns with equal arguments of the layout function are always in parts with
/// equal values of the partition key component.
static bool equalKeysHaveEqualPartitionValues(
    const ReadFromMergeTree & read_step, size_t component_index, const StorageLayoutFunction & layout_function)
{
    /// The partition values were computed from the values before masking.
    if (read_step.getMergeTreeData().hasEnabledMaskingPolicies(read_step.getContext()))
        return false;

    const auto & partition_key = read_step.getStorageMetadata()->getPartitionKey();
    const auto table_function = StorageLayoutFunction::tryCreate(partition_key, component_index);
    if (!table_function || QueryPlanOptimizations::mergesCanChangePartitionKeyColumns(read_step, table_function->tryGetPartitionExpression()->argument_names))
        return false;

    const auto analysis = read_step.getOrCreateAnalyzedResult();
    if (!analysis || QueryPlanOptimizations::partsHaveRemovedGroupByTTL(read_step, analysis->parts_with_ranges))
        return false;

    /// The parts can also be in other partitions after an `ALTER` of the time zone of a `DateTime` column. The smallest
    /// and the largest values of several columns are not values of one row, so only a function of one column can be
    /// checked. A function that uses a time zone always has one argument.
    if (layout_function.getArgumentTypes().size() != 1)
        return true;

    return QueryPlanOptimizations::partsFollowPartitionKey(read_step, analysis->parts_with_ranges, component_index);
}

/// Wraps a read whose buckets a layout function made into a physical expression that delivers `distribution`.
static GroupExpressionPtr makePartitionedReadExpression(
    const GroupExpressionPtr & expression, std::unique_ptr<ReadFromMergeTree> partitioned_read_step, const DistributionDescription & distribution)
{
    GroupExpressionPtr partitioned_read_expression = std::make_shared<GroupExpression>(*expression);
    partitioned_read_expression->plan_step = std::move(partitioned_read_step);
    partitioned_read_expression->strategy = strategySingleton<PartitionedReadStrategy>();
    partitioned_read_expression->properties = ExpressionProperties{};
    partitioned_read_expression->properties.distribution = distribution;
    return partitioned_read_expression;
}

GroupExpressionPtr tryMakePartitionedReadVariant(
    const GroupExpressionPtr & expression, size_t component_index, const DistributionDescription & distribution)
{
    const auto * read_step = typeid_cast<const ReadFromMergeTree *>(expression->getQueryPlanStep());

    if (!equalKeysHaveEqualPartitionValues(*read_step, component_index, *distribution.layout_function))
        return nullptr;

    auto partitioned_read_step = cloneStepAs(*read_step);
    if (partitioned_read_step->setupDistributedReadBucketsByPartitionValue(component_index, distribution.node_count) != distribution.node_count)
        return nullptr;
    partitioned_read_step->setStepDescription(fmt::format("PartitionedRead {}", read_step->getStepDescription()), 200);

    return makePartitionedReadExpression(expression, std::move(partitioned_read_step), distribution);
}

GroupExpressionPtr tryMakeKeyRangeReadVariant(const GroupExpressionPtr & expression, const DistributionDescription & distribution)
{
    const auto * read_step = typeid_cast<const ReadFromMergeTree *>(expression->getQueryPlanStep());

    /// The borders can come from the reads of other tables only, so this read may offer no layout by key ranges itself.
    if (!canBeDividedByKeyRanges(*read_step))
        return nullptr;

    /// The required columns must be the first key columns of this table, with the types and the direction of the function.
    const auto & metadata = read_step->getStorageMetadata();
    const auto layout = tryGetKeyRangeLayout(
        metadata->getPrimaryKey(), metadata->getSortingKey(), *read_step->getOutputHeader(), expression->group_id);
    if (!layout || !requiredKeyRangesFit(distribution, *layout->tryGetKeyRangeReads(), distribution.node_count)
        || distribution.columns.size() != distribution.layout_function->getArgumentTypes().size())
        return nullptr;
    for (size_t i = 0; i < distribution.columns.size(); ++i)
    {
        if (!distribution.columns[i].contains(*layout->argument_columns[i].begin()))
            return nullptr;
    }

    const auto & key_ranges = *distribution.layout_function->tryGetKeyRanges();
    auto partitioned_read_step = cloneStepAs(*read_step);
    if (partitioned_read_step->setupDistributedReadBucketsByKeyRanges(key_ranges.borders, key_ranges.in_reverse_order, distribution.node_count)
        != distribution.node_count)
        return nullptr;
    partitioned_read_step->setStepDescription(fmt::format("RangePartitionedRead {}", read_step->getStepDescription()), 200);

    return makePartitionedReadExpression(expression, std::move(partitioned_read_step), distribution);
}

GroupExpressionPtr makeEnforcerExpression(
    const GroupExpressionPtr & source,
    QueryPlanStepPtr step,
    ExpressionProperties input_required,
    ExpressionProperties output_properties,
    const ExpressionProperties & required_properties)
{
    auto enforcer_expression = std::make_shared<GroupExpression>(std::move(step));
    enforcer_expression->group_id = source->group_id;
    enforcer_expression->inputs.push_back({.group_id = source->group_id, .required_properties = std::move(input_required)});
    enforcer_expression->properties = std::move(output_properties);
    enforcer_expression->enforced_for.push_back(required_properties);
    return enforcer_expression;
}

}
