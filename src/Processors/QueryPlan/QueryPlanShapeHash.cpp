#include <Processors/QueryPlan/QueryPlanShapeHash.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/Collator.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Common/SipHash.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/WindowDescription.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanWalk.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageSnapshot.h>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

/// Stands in for a column not found in the input header.
constexpr size_t COLUMN_NOT_IN_HEADER = std::numeric_limits<size_t>::max();

/// Hashes the length too, so that `ab`, `c` and `a`, `bc` differ.
void hashString(std::string_view value, SipHash & hash)
{
    hash.update(value.size());
    hash.update(value.data(), value.size());
}

bool isTemporaryTableName(std::string_view table_name)
{
    return table_name.starts_with("_tmp_");
}

/// Hashes a type without the parameters a literal can decide: the width of a number, the precision and scale of a
/// `Decimal`, the time zone and precision of a time, the size of a `FixedString`.
void hashType(const IDataType & type, SipHash & hash)
{
    const WhichDataType which(type);
    if (which.isFloat())
        hashString("Float", hash);
    else if (which.isInt())
        hashString("Int", hash);
    else if (which.isUInt())
        hashString("UInt", hash);
    else if (which.isDecimal() || which.isDateTime() || which.isDateTime64() || which.isTime64() || which.isFixedString())
        hashString(type.getFamilyName(), hash);
    else if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
    {
        hashString(type.getFamilyName(), hash);
        hashType(*array->getNestedType(), hash);
    }
    else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
    {
        hashString(type.getFamilyName(), hash);
        hashType(*nullable->getNestedType(), hash);
    }
    else if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        hashString(type.getFamilyName(), hash);
        hashType(*low_cardinality->getDictionaryType(), hash);
    }
    else if (const auto * map = typeid_cast<const DataTypeMap *>(&type))
    {
        hashString(type.getFamilyName(), hash);
        hashType(*map->getKeyType(), hash);
        hashType(*map->getValueType(), hash);
    }
    else if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        /// Element names are left out.
        hashString(type.getFamilyName(), hash);
        hash.update(tuple->getElements().size());
        for (const auto & element : tuple->getElements())
            hashType(*element, hash);
    }
    else if (const auto * variant = typeid_cast<const DataTypeVariant *>(&type))
    {
        /// Sorted and deduplicated, since alternatives can become equal once their widths are dropped.
        VectorWithMemoryTracking<UInt128> alternatives;
        alternatives.reserve(variant->getVariants().size());
        for (const auto & alternative : variant->getVariants())
        {
            SipHash alternative_hash;
            hashType(*alternative, alternative_hash);
            alternatives.push_back(alternative_hash.get128());
        }
        std::ranges::sort(alternatives);
        alternatives.erase(std::unique(alternatives.begin(), alternatives.end()), alternatives.end());

        hashString(type.getFamilyName(), hash);
        hash.update(alternatives.size());
        for (const auto & alternative : alternatives)
            hash.update(alternative);
    }
    else if (const auto * function = typeid_cast<const DataTypeFunction *>(&type))
    {
        hashString(type.getFamilyName(), hash);
        hash.update(function->getArgumentTypes().size());
        for (const auto & argument_type : function->getArgumentTypes())
        {
            hash.update(argument_type != nullptr);
            if (argument_type)
                hashType(*argument_type, hash);
        }
        hash.update(function->getReturnType() != nullptr);
        if (function->getReturnType())
            hashType(*function->getReturnType(), hash);
    }
    else if (const auto * aggregate_function = typeid_cast<const DataTypeAggregateFunction *>(&type))
    {
        /// Without the parameters of the function, which are literals.
        hashString(type.getFamilyName(), hash);
        hashString(aggregate_function->getFunctionName(), hash);
        const auto argument_types = aggregate_function->getArgumentsDataTypes();
        hash.update(argument_types.size());
        for (const auto & argument_type : argument_types)
            hashType(*argument_type, hash);
    }
    else
        hashString(type.getName(), hash);
}

/// Dereferences a pointer the plan always sets; throws if it is null.
template <typename T>
const T & checkedRef(const T * pointer, std::string_view what)
{
    if (!pointer)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The {} of a step whose plan shape is hashed is null", what);
    return *pointer;
}

template <typename T>
const T & checkedRef(const std::shared_ptr<T> & pointer, std::string_view what)
{
    return checkedRef(pointer.get(), what);
}

/// Hashes a table by database and name. Every temporary table hashes as `_tmp_`.
void hashStorageID(const StorageID & storage_id, SipHash & hash)
{
    hashString(storage_id.database_name, hash);
    if (storage_id.database_name == DatabaseCatalog::TEMPORARY_DATABASE && isTemporaryTableName(storage_id.table_name))
        hashString("_tmp_", hash);
    else
        hashString(storage_id.table_name, hash);
}

/// Hashes a column by its position in `header`, or by its name when there is no header (storage columns).
void hashColumn(const String & name, const Block * header, SipHash & hash)
{
    if (!header)
    {
        hashString(name, hash);
        return;
    }

    hash.update(header->findPositionByName(name).value_or(COLUMN_NOT_IN_HEADER));
}

void hashColumns(const Names & names, const Block * header, SipHash & hash)
{
    hash.update(names.size());
    for (const auto & name : names)
        hashColumn(name, header, hash);
}

void hashSortDescription(const SortDescription & description, const Block * header, SipHash & hash)
{
    hash.update(description.size());
    for (const auto & column : description)
    {
        hashColumn(column.column_name, header, hash);
        hash.update(column.direction);
        hash.update(column.nulls_direction);
        hash.update(column.with_fill);
        if (column.collator)
            hashString(column.collator->getLocale(), hash);
    }
}

/// Hashes an expression: its operations and their arrangement over input positions, without constants or names.
void hashActionsDAG(const ActionsDAG & dag, const Block * input_header, SipHash & hash);

using NodeHashes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt128>;

UInt128 constantHash()
{
    SipHash hash;
    hashString("constant", hash);
    return hash.get128();
}

/// Hashes the body of a lambda over the positions of its inputs.
void hashLambda(const LambdaCapture & capture, const ActionsDAG & body, SipHash & hash)
{
    hashString("lambda", hash);
    hash.update(capture.lambda_arguments.size());
    for (const auto & argument : capture.lambda_arguments)
        hashType(*argument.type, hash);
    hashType(*capture.return_type, hash);

    Block body_header;
    for (const auto * input : body.getInputs())
        body_header.insert({nullptr, input->result_type, input->result_name});
    hashActionsDAG(body, &body_header, hash);
}

/// Hashes the lambda a node holds, if it holds one.
bool tryHashLambda(const ActionsDAG::Node & node, SipHash & hash)
{
    if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        if (const auto * function_capture = typeid_cast<const FunctionCapture *>(node.function_base.get()))
        {
            hashLambda(function_capture->getCapture(), function_capture->getActionsDAGForSemanticAnalysis(), hash);
            return true;
        }
    }

    if (node.column && node.result_type && WhichDataType(node.result_type).isFunction())
    {
        const IColumn * column = node.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
            column = &column_const->getDataColumn();
        if (const auto * column_function = typeid_cast<const ColumnFunction *>(column))
        {
            if (const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get()))
            {
                hashLambda(function_expression->getCapture(), function_expression->getActionsDAGForSemanticAnalysis(), hash);
                return true;
            }
        }
    }

    return false;
}

UInt128 functionHash(const IFunctionBase & function, const DataTypePtr & result_type, const VectorWithMemoryTracking<UInt128> & children)
{
    SipHash hash;
    hash.update(ActionsDAG::ActionType::FUNCTION);
    hashString(function.getName(), hash);
    hashType(*result_type, hash);
    hash.update(children.size());
    for (const auto & child : children)
        hash.update(child);
    return hash.get128();
}

UInt128 hashNodeOfDAG(const ActionsDAG::Node & node, const Block * input_header, const NodeHashes & hashes)
{
    using ActionType = ActionsDAG::ActionType;

    if (node.type == ActionType::ALIAS)
        return hashes.at(node.children.front());

    SipHash hash;
    if (tryHashLambda(node, hash))
    {
        hash.update(node.children.size());
        for (const auto * child : node.children)
            hash.update(hashes.at(child));
        return hash.get128();
    }

    if (node.column && isColumnConst(*node.column))
        return constantHash();

    switch (node.type)
    {
        case ActionType::INPUT:
            hash.update(ActionType::INPUT);
            hashColumn(node.result_name, input_header, hash);
            return hash.get128();
        case ActionType::COLUMN:
            return constantHash();
        case ActionType::FUNCTION:
        {
            VectorWithMemoryTracking<UInt128> children;
            children.reserve(node.children.size());
            for (const auto * child : node.children)
                children.push_back(hashes.at(child));
            return functionHash(*node.function_base, node.result_type, children);
        }
        case ActionType::PLACEHOLDER:
            hash.update(ActionType::PLACEHOLDER);
            hashString(node.result_type->getName(), hash);
            return hash.get128();
        case ActionType::ARRAY_JOIN:
            hash.update(ActionType::ARRAY_JOIN);
            hash.update(hashes.at(node.children.front()));
            return hash.get128();
        case ActionType::ALIAS:
            break;
    }
    return hash.get128();
}

void hashActionsDAG(const ActionsDAG & dag, const Block * input_header, SipHash & hash)
{
    using Node = ActionsDAG::Node;

    NodeHashes hashes;

    struct Frame
    {
        const Node * node = nullptr;
        size_t next_child = 0;
    };

    hash.update(dag.getOutputs().size());
    for (const auto * output : dag.getOutputs())
    {
        StackWithMemoryTracking<Frame> stack;
        if (!hashes.contains(output))
            stack.push({.node = output});

        while (!stack.empty())
        {
            auto & frame = stack.top();
            if (frame.next_child == frame.node->children.size())
            {
                hashes.emplace(frame.node, hashNodeOfDAG(*frame.node, input_header, hashes));
                stack.pop();
                continue;
            }

            const auto * child = frame.node->children[frame.next_child++];
            if (!hashes.contains(child))
                stack.push({.node = child});
        }

        hash.update(hashes.at(output));
    }
}

/// Hashes the position of the output `name` of `dag`.
void hashOutputPosition(const ActionsDAG & dag, const String & name, SipHash & hash)
{
    const auto & outputs = dag.getOutputs();
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (outputs[i]->result_name == name)
        {
            hash.update(i);
            return;
        }
    }
    hash.update(COLUMN_NOT_IN_HEADER);
}

void hashFilter(const ActionsDAG & dag, const String & filter_column_name, bool removes_filter_column, const Block * header, SipHash & hash)
{
    hashActionsDAG(dag, header, hash);
    hashOutputPosition(dag, filter_column_name, hash);
    hash.update(removes_filter_column);
}

void hashAggregates(const AggregateDescriptions & aggregates, const Block * header, SipHash & hash)
{
    hash.update(aggregates.size());
    for (const auto & aggregate : aggregates)
    {
        /// The name without the parameters, which are literals.
        hashString(checkedRef(aggregate.function, "aggregate function").getName(), hash);
        hashColumns(aggregate.argument_names, header, hash);
    }
}

void hashAggregatorParams(const Aggregator::Params & params, const Block * header, SipHash & hash)
{
    hashColumns(params.keys, header, hash);
    hashAggregates(params.aggregates, header, hash);
    hash.update(params.overflow_row);
    hash.update(params.only_merge);

    /// The top-K and `HAVING` strategies used, without their limits and thresholds.
    hash.update(params.bucket_top_k != 0);
    if (params.bucket_top_k)
    {
        hash.update(params.bucket_top_k_ascending);
        hash.update(params.bucket_top_k_rank_index);
    }

    hash.update(params.threshold_top_k.has_value());
    if (params.threshold_top_k)
    {
        hash.update(params.threshold_top_k->ascending);
        hash.update(params.threshold_top_k->aggregate_index);
        hash.update(params.threshold_top_k->bound);
    }

    hash.update(params.top_k.has_value());
    if (params.top_k)
    {
        hash.update(params.top_k->key_columns);
        hash.update(params.top_k->directions.size());
        for (int direction : params.top_k->directions)
            hash.update(direction);
        hash.update(params.top_k->nulls_directions.size());
        for (int nulls_direction : params.top_k->nulls_directions)
            hash.update(nulls_direction);
        hash.update(params.top_k->threshold_tracker != nullptr);
    }

    hash.update(params.having_prefilter_op);
    if (params.having_prefilter_op != Aggregator::Params::HavingPrefilterOp::Disabled)
        hash.update(params.having_prefilter_count_index);
}

void hashGroupingSets(const GroupingSetsParamsList & grouping_sets, const Block * header, SipHash & hash)
{
    hash.update(grouping_sets.size());
    for (const auto & grouping_set : grouping_sets)
    {
        hashColumns(grouping_set.used_keys, header, hash);
        hashColumns(grouping_set.missing_keys, header, hash);
    }
}

/// What a join step computes, in the same form for `JoinStep` and `FilledJoinStep`.
struct JoinShape
{
    String algorithm;
    JoinKind kind;
    JoinStrictness strictness;
    ASOFJoinInequality asof_inequality;
    VectorWithMemoryTracking<PhysicalJoinClause> clauses;
    Names columns_added_by_join;
    ExpressionActionsPtr mixed_condition;
};

void hashJoin(const JoinShape & join, const Block * left_header, const Block * right_header, SipHash & hash)
{
    hashString(join.algorithm, hash);
    hash.update(join.kind);
    hash.update(join.strictness);
    if (join.strictness == JoinStrictness::Asof)
        hash.update(join.asof_inequality);

    hash.update(join.clauses.size());
    for (const auto & clause : join.clauses)
    {
        hashColumns(clause.getKeyNames(JoinTableSide::Left), left_header, hash);
        hashColumns(clause.getKeyNames(JoinTableSide::Right), right_header, hash);
        for (size_t index = 0; index < clause.keys.size(); ++index)
            if (clause.keys[index].null_safe)
                hash.update(index);

        /// The columns holding the conditions of the clause that read one side only.
        hash.update(!clause.left_filter_column.empty());
        if (!clause.left_filter_column.empty())
            hashColumn(clause.left_filter_column, left_header, hash);
        hash.update(!clause.right_filter_column.empty());
        if (!clause.right_filter_column.empty())
            hashColumn(clause.right_filter_column, right_header, hash);
    }

    /// Columns added from the right side: by position, or by name for a table the join reads itself.
    hash.update(join.columns_added_by_join.size());
    for (const auto & name : join.columns_added_by_join)
        hashColumn(name, right_header, hash);

    /// A condition over both sides, evaluated by the join.
    if (join.mixed_condition)
    {
        hash.update(1);
        Block both_sides;
        for (const auto * side : {left_header, right_header})
        {
            if (side)
            {
                for (const auto & column : *side)
                    both_sides.insert(column);
            }
        }
        hashActionsDAG(join.mixed_condition->getActionsDAG(), &both_sides, hash);
    }
    else
        hash.update(0);
}

/// Hashes what a source reads: its table, columns, `FINAL` and filters.
void hashStep(const SourceStepWithFilter & source, SipHash & hash)
{
    if (const auto & snapshot = source.getStorageSnapshot())
        hashStorageID(snapshot->storage.getStorageID(), hash);

    hashColumns(source.requiredSourceColumns(), nullptr, hash);

    hash.update(source.isQueryWithFinal());

    if (const auto & prewhere = source.getPrewhereInfo())
        hashFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, nullptr, hash);
    else
        hash.update(0);

    if (const auto & row_level = source.getRowLevelFilter())
        hashFilter(row_level->actions, row_level->column_name, row_level->do_remove_column, nullptr, hash);
    else
        hash.update(0);
}

void hashStep(const ReadFromMergeTree & read, SipHash & hash)
{
    hashStep(static_cast<const SourceStepWithFilter &>(read), hash);

    hashColumns(read.getAllColumnNames(), nullptr, hash);
    hash.update(read.isQueryWithSampling());

    /// The projection read, if any. A projection part is named after its projection.
    const auto & analyzed_result = read.getAnalyzedResult();
    const bool reads_projection = analyzed_result && analyzed_result->readFromProjection();
    hash.update(reads_projection);
    if (reads_projection)
        hashString(analyzed_result->parts_with_ranges.front().data_part->name, hash);

    /// The projection indexes used, without the ranges they selected.
    const auto & projection_index_infos = read.getProjectionIndexReadDescription().read_infos;
    hash.update(projection_index_infos.size());
    for (const auto & info : projection_index_infos)
    {
        hashString(info.projection ? info.projection->name : "", hash);
        hash.update(info.prewhere_info != nullptr);
    }

    if (const auto & input_order = read.getInputOrder())
        hash.update(input_order->direction);
    else
        hash.update(0);

    if (const auto & prewhere = read.getDeferredPrewhereInfo())
        hashFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, nullptr, hash);
    else
        hash.update(0);

    if (const auto & row_level = read.getDeferredRowLevelFilter())
        hashFilter(row_level->actions, row_level->column_name, row_level->do_remove_column, nullptr, hash);
    else
        hash.update(0);

    /// The indexes the filter can use, without what they selected.
    if (const auto & indexes = read.getIndexes())
    {
        hash.update(indexes->key_condition != nullptr);
        hash.update(indexes->minmax_idx_condition != nullptr);
        hash.update(indexes->partition_pruner && !indexes->partition_pruner->isUseless());
        hash.update(indexes->use_skip_indexes);
        hash.update(indexes->skip_indexes.useful_indices.size());
        for (const auto & skip_index : indexes->skip_indexes.useful_indices)
            hashString(checkedRef(skip_index.index, "skip index").index.name, hash);
        if (indexes->skip_indexes.skip_index_for_top_k_filtering)
            hashString(indexes->skip_indexes.skip_index_for_top_k_filtering->index.name, hash);
    }
    else
        hash.update(0);
}

/// Hashes the expressions of `INTERPOLATE`.
void hashInterpolate(const InterpolateDescription & interpolate, const Block * header, SipHash & hash)
{
    Block actions_header;
    for (const auto * input : interpolate.actions.getInputs())
        actions_header.insert({nullptr, input->result_type, input->result_name});
    hashActionsDAG(interpolate.actions, &actions_header, hash);

    for (const auto * input : interpolate.actions.getInputs())
    {
        const auto it = std::ranges::find_if(
            interpolate.required_columns_map, [&](const auto & column) { return column.second.name == input->result_name; });
        if (it != interpolate.required_columns_map.end())
            hashColumn(it->first, header, hash);
        else
            hashColumn(input->result_name, header, hash);
    }

    hash.update(interpolate.result_columns_order.size());
    for (const auto & result : interpolate.result_columns_order)
        hashColumn(result, header, hash);
}

void hashOutputNames(const IQueryPlanStep & step, SipHash & hash)
{
    const auto & output_header = step.getOutputHeader();
    hash.update(output_header ? output_header->columns() : 0);
    if (output_header)
    {
        for (const auto & column : *output_header)
            hashString(column.name, hash);
    }
}

/// The header of the first input of a step.
const Block * firstInputHeader(const IQueryPlanStep & step)
{
    const auto & input_headers = step.getInputHeaders();
    return input_headers.empty() ? nullptr : input_headers.front().get();
}

/// What was chosen for each type of step.

void hashStep(const ExpressionStep & expression, SipHash & hash)
{
    hashActionsDAG(expression.getExpression(), firstInputHeader(expression), hash);
}

void hashStep(const FilterStep & filter, SipHash & hash)
{
    hashFilter(filter.getExpression(), filter.getFilterColumnName(), filter.removesFilterColumn(), firstInputHeader(filter), hash);
}

void hashStep(const TotalsHavingStep & totals_having, SipHash & hash)
{
    if (const auto * dag = totals_having.getActions())
        hashFilter(*dag, totals_having.getFilterColumnName(), false, firstInputHeader(totals_having), hash);
    else
        hash.update(0);
}

void hashStep(const ArrayJoinStep & array_join, SipHash & hash)
{
    const Block * header = firstInputHeader(array_join);
    hashColumns(array_join.getColumns(), header, hash);
    hash.update(array_join.isLeft());
    hash.update(array_join.isUnaligned());
    if (const auto & element_filter = array_join.getElementFilter())
        hashFilter(*element_filter, array_join.getElementFilterColumnName(), false, header, hash);
    else
        hash.update(0);
}

void hashStep(const AggregatingStep & aggregating, SipHash & hash)
{
    const Block * header = firstInputHeader(aggregating);
    hashAggregatorParams(aggregating.getParams(), header, hash);
    hashGroupingSets(aggregating.getGroupingSetsParamsList(), header, hash);
    hash.update(aggregating.isFinal());
    hash.update(aggregating.isGroupByUseNulls());
    hash.update(aggregating.inOrder());
    hash.update(aggregating.explicitSortingRequired());
    /// `isMergingSkipped` is left out: it depends on which parts were selected.
}

void hashStep(const MergingAggregatedStep & merging_aggregated, SipHash & hash)
{
    const Block * header = firstInputHeader(merging_aggregated);
    hashAggregatorParams(merging_aggregated.getParams(), header, hash);
    hashGroupingSets(merging_aggregated.getGroupingSetsParamsList(), header, hash);
}

void hashStep(const SortingStep & sorting, SipHash & hash)
{
    const Block * header = firstInputHeader(sorting);

    /// The limit is a literal; whether there is one is not.
    hash.update(sorting.getType());
    hash.update(sorting.getLimit() != 0);
    hash.update(sorting.getLimitWithTies() != 0);
    hashSortDescription(sorting.getSortDescription(), header, hash);
    hashSortDescription(sorting.getPartitionByDescription(), header, hash);
    hash.update(sorting.isPartialTopN());

    /// Whether `LIMIT BY` is applied to each sorted stream.
    hash.update(sorting.hasLimitByHint());
}

void hashStep(const FillingStep & filling, SipHash & hash)
{
    const Block * header = firstInputHeader(filling);

    /// The filled columns; the bounds and steps are literals.
    hashSortDescription(filling.getSortDescription(), header, hash);
    if (const auto & interpolate = filling.getInterpolateDescription())
    {
        hash.update(1);
        hashInterpolate(*interpolate, header, hash);
    }
    else
        hash.update(0);
}

void hashStep(const LimitStep & limit, SipHash & hash)
{
    /// The limit and offset are literals.
    hash.update(limit.withTies());
    hash.update(limit.alwaysReadTillEnd());
}

void hashStep(const LimitByStep & limit_by, SipHash & hash)
{
    hashColumns(limit_by.getColumns(), firstInputHeader(limit_by), hash);
}

void hashStep(const DistinctStep & distinct, SipHash & hash)
{
    const Block * header = firstInputHeader(distinct);
    hashColumns(distinct.getColumnNames(), header, hash);
    hash.update(distinct.isPreliminary());
    hash.update(distinct.isDeduplicationSkipped());
    hash.update(distinct.preservesInputOrder());
    hashSortDescription(distinct.getSortDescription(), header, hash);
}

void hashStep(const WindowStep & window, SipHash & hash)
{
    const Block * header = firstInputHeader(window);
    const auto & description = window.getWindowDescription();
    hashSortDescription(description.partition_by, header, hash);
    hashSortDescription(description.order_by, header, hash);
    /// The boundaries' offsets are literals; their kinds are not.
    hash.update(description.frame.type);
    hash.update(description.frame.begin_type);
    hash.update(description.frame.begin_preceding);
    hash.update(description.frame.end_type);
    hash.update(description.frame.end_preceding);

    hash.update(window.getWindowFunctions().size());
    for (const auto & function : window.getWindowFunctions())
    {
        hashString(function.getFunctionName(), hash);
        hashColumns(function.argument_names, header, hash);
    }
}

void hashStep(const IntersectOrExceptStep & intersect_or_except, SipHash & hash)
{
    hash.update(intersect_or_except.getOperator());
}

void hashStep(const JoinStep & join, SipHash & hash)
{
    const auto & input_headers = join.getInputHeaders();
    const Block * right_header = input_headers.size() > 1 ? input_headers[1].get() : nullptr;

    const auto & description = join.getDescription();
    const JoinShape shape
    {
        .algorithm = join.getAlgorithmTraits().name,
        .kind = description.getKind(),
        .strictness = description.getStrictness(),
        .asof_inequality = description.asof_inequality,
        .clauses = description.clauses,
        .columns_added_by_join = description.getColumnsAddedByJoin(),
        .mixed_condition = description.mixed_condition,
    };
    hashJoin(shape, firstInputHeader(join), right_header, hash);
}

void hashStep(const FilledJoinStep & filled_join, SipHash & hash)
{
    const auto & join = checkedRef(filled_join.getJoin(), "join");
    const auto & table_join = join.getTableJoin();

    JoinShape shape
    {
        .algorithm = join.getName(),
        .kind = table_join.kind(),
        .strictness = table_join.strictness(),
        .asof_inequality = table_join.getAsofInequality(),
        .clauses = {},
        .columns_added_by_join = table_join.columnsAddedByJoin().getNames(),
        .mixed_condition = table_join.getMixedJoinExpression(),
    };
    for (const auto & table_join_clause : table_join.getClauses())
    {
        auto & clause = shape.clauses.emplace_back();
        for (size_t i = 0; i < table_join_clause.keysCount(); ++i)
            clause.addKey(
                table_join_clause.key_names_left[i],
                table_join_clause.key_names_right[i],
                table_join_clause.nullsafe_compare_key_indexes.contains(i));
        std::tie(clause.left_filter_column, clause.right_filter_column) = table_join_clause.condColumnNames();
    }
    hashJoin(shape, firstInputHeader(filled_join), nullptr, hash);

    /// The `Join` table on the right side.
    const auto storage_join = table_join.getStorageJoin();
    hash.update(storage_join != nullptr);
    if (storage_join)
        hashStorageID(storage_join->getStorageID(), hash);
}

void hashStep(const ReadFromStorageStep & read_from_storage, SipHash & hash)
{
    hashStorageID(checkedRef(read_from_storage.getStorage(), "storage").getStorageID(), hash);
    hashOutputNames(read_from_storage, hash);
}

/// Any other source: the columns it produces.
void hashOtherSource(const IQueryPlanStep & source, SipHash & hash)
{
    hashOutputNames(source, hash);
}

/// Hashes the name of a step and, for the types handled here, what was chosen for it.
void hashAnyStep(const IQueryPlanStep & step, SipHash & hash)
{
    hashString(step.getName(), hash);

    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        hashStep(*expression, hash);
    else if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        hashStep(*filter, hash);
    else if (const auto * totals_having = typeid_cast<const TotalsHavingStep *>(&step))
        hashStep(*totals_having, hash);
    else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
        hashStep(*array_join, hash);
    else if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
        hashStep(*aggregating, hash);
    else if (const auto * merging_aggregated = typeid_cast<const MergingAggregatedStep *>(&step))
        hashStep(*merging_aggregated, hash);
    else if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
        hashStep(*sorting, hash);
    else if (const auto * filling = typeid_cast<const FillingStep *>(&step))
        hashStep(*filling, hash);
    else if (const auto * limit = typeid_cast<const LimitStep *>(&step))
        hashStep(*limit, hash);
    else if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
        hashStep(*limit_by, hash);
    else if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
        hashStep(*distinct, hash);
    else if (const auto * window = typeid_cast<const WindowStep *>(&step))
        hashStep(*window, hash);
    else if (const auto * intersect_or_except = typeid_cast<const IntersectOrExceptStep *>(&step))
        hashStep(*intersect_or_except, hash);
    else if (const auto * join = typeid_cast<const JoinStep *>(&step))
        hashStep(*join, hash);
    else if (const auto * filled_join = typeid_cast<const FilledJoinStep *>(&step))
        hashStep(*filled_join, hash);
    else if (const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(&step))
        hashStep(*read_from_merge_tree, hash);
    else if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(&step))
        hashStep(*source, hash);
    else if (const auto * read_from_storage = typeid_cast<const ReadFromStorageStep *>(&step))
        hashStep(*read_from_storage, hash);
    else if (step.getInputHeaders().empty())
        hashOtherSource(step, hash);
}

}

UInt64 hashQueryPlanShape(const PlanWalk & walk)
{
    if (walk.steps.empty())
        return 0;

    UnorderedMapWithMemoryTracking<UInt64, const VisitedStep *> steps_by_id;
    for (const auto & visited : walk.steps)
        steps_by_id.emplace(visited.id, &visited);

    /// The hash of the subtree under each step: its own choices, then the hashes of its children.
    UnorderedMapWithMemoryTracking<UInt64, UInt64> hashes;

    struct Frame
    {
        const VisitedStep * step = nullptr;
        size_t next_child = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    stack.push({.step = steps_by_id.at(walk.root_id)});
    while (!stack.empty())
    {
        auto & frame = stack.top();
        if (frame.next_child < frame.step->children.size())
        {
            const UInt64 child = frame.step->children[frame.next_child++];
            if (!hashes.contains(child))
                stack.push({.step = steps_by_id.at(child)});
            continue;
        }

        VectorWithMemoryTracking<UInt64> child_hashes;
        child_hashes.reserve(frame.step->children.size());
        for (UInt64 child : frame.step->children)
            child_hashes.push_back(hashes.at(child));

        /// The inputs that build the sets of `CreatingSetsStep` come in an order that depends on literals, so they are
        /// sorted.
        if (typeid_cast<const CreatingSetsStep *>(frame.step->step) && child_hashes.size() > 2)
            std::sort(child_hashes.begin() + 1, child_hashes.end());

        SipHash hash;
        hashAnyStep(*frame.step->step, hash);
        hash.update(child_hashes.size());
        for (UInt64 child_hash : child_hashes)
            hash.update(child_hash);
        hashes.emplace(frame.step->id, hash.get64());
        stack.pop();
    }

    return hashes.at(walk.root_id);
}

String formatQueryPlanShapeHash(UInt64 hash)
{
    return fmt::format("{:016x}", hash);
}

}
