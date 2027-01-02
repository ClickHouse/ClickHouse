#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/TTL/TTLAggregationAlgorithm.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/NestedUtils.h>

#include <Core/Settings.h>

#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool compile_aggregate_expressions;
    extern const SettingsBool empty_result_for_aggregation_by_empty_set;
    extern const SettingsBool enable_software_prefetch_in_aggregation;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 max_bytes_before_external_group_by;
    extern const SettingsDouble max_bytes_ratio_before_external_group_by;
    extern const SettingsUInt64 min_bytes_before_external_group_by;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 min_count_to_compile_aggregate_expression;
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const SettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const SettingsBool optimize_group_by_constant_keys;
    extern const SettingsBool enable_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_producing_buckets_out_of_order_in_aggregation;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{

bool isCoveredByGroupByOrSet(const TTLDescription & description, const std::string & column_name)
{
    return std::ranges::contains(description.group_by_keys, column_name)
        || std::ranges::contains(description.set_parts | std::views::transform(&TTLAggregateDescription::column_name), column_name);
}

std::pair<AggregateDescription, TTLAggregateDescription> prepareAnyAggregate(const ColumnWithTypeAndName & column, const ContextPtr & context)
{
    AggregateDescription aggregate;
    aggregate.column_name = column.name;
    aggregate.argument_names = {column.name};
    AggregateFunctionProperties properties;
    aggregate.function = AggregateFunctionFactory::instance().get("any", NullsAction::EMPTY, {column.type}, {}, properties);

    TTLAggregateDescription set_part;
    set_part.column_name = column.name;
    set_part.expression_result_column_name = column.name;
    set_part.expression = std::make_shared<ExpressionActions>(ActionsDAG(NamesAndTypesList{{column.name, aggregate.function->getResultType()}}), ExpressionActionsSettings(context));

    return {std::move(aggregate), std::move(set_part)};
}

TTLDescription addImplicitlyAggregatedColumns(TTLDescription description, const Block & header, const ContextPtr & context)
{
    for (const auto & column : header)
    {
        if (isCoveredByGroupByOrSet(description, column.name))
            continue;

        auto [aggregate, set_part] = prepareAnyAggregate(column, context);

        description.aggregate_descriptions.push_back(std::move(aggregate));
        description.set_parts.push_back(std::move(set_part));
    }

    return description;
}

}

TTLAggregationAlgorithm::TTLAggregationAlgorithm(
    const TTLExpressions & ttl_expressions_,
    const TTLDescription & description_,
    const TTLInfo & old_ttl_info_,
    time_t current_time_,
    bool force_,
    const Block & header_,
    const NamesAndTypesList & part_columns_,
    const MergeTreeData & storage_,
    const StorageMetadataPtr & metadata_snapshot_,
    bool already_aggregated_)
    : ITTLAlgorithm(ttl_expressions_, addImplicitlyAggregatedColumns(description_, header_, storage_.getContext()), old_ttl_info_, current_time_, force_)
    , header(header_)
    , already_aggregated(already_aggregated_)
{
    const auto & context = storage_.getContext();
    const auto & storage_columns = metadata_snapshot_->getColumns();
    Block header_of_stored_columns;
    for (const auto & column : header)
        if (storage_columns.hasPhysical(column.name))
            header_of_stored_columns.insert(column);

    if ((*storage_.getSettings())[MergeTreeSetting::share_nested_offsets])
    {
        const NameSet stored_columns = part_columns_.getNameSet();
        for (const auto & column : header)
            if (stored_columns.contains(column.name) && isArray(column.type) && !Nested::splitName(column.name).second.empty())
                nested_array_columns.push_back(column.name);
    }

    const auto & sorting_key = metadata_snapshot_->getSortingKey();
    if (!sorting_key.column_names.empty())
    {
        /// The sorting key may be calculated from subcolumns, which are not separate columns of the header.
        /// A merge calculates the sorting key before the TTL, so its header may already have a column named after
        /// a subcolumn, e.g. `n.a` for `ORDER BY n.a`. It holds the value calculated before `SET`, so the subcolumn
        /// is extracted from the stored column instead.
        auto sorting_key_dag = sorting_key.expression->getActionsDAG().clone();
        auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(header_of_stored_columns, sorting_key_dag.getRequiredColumnsNames(), context, &storage_columns);
        if (!extracting_subcolumns_dag.getNodes().empty())
            sorting_key_dag = ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(sorting_key_dag));

        sorting_key_expression = std::make_shared<ExpressionActions>(std::move(sorting_key_dag), ExpressionActionsSettings(context));
        sorting_key_required_columns = sorting_key_expression->getRequiredColumns();

        /// Both a merge and a mutation that executes `TTL GROUP BY` process all columns of the table.
        for (const auto & name : sorting_key_required_columns)
            if (!header.has(name))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Column {} is required to calculate the sorting key but is absent in the header of TTL GROUP BY", name);

        columns_to_replace = sorting_key_required_columns;
        if (!nested_array_columns.empty())
        {
            /// Replacing a sorting key column also replaces the sizes shared by its stored `Nested` siblings.
            UnorderedSetWithMemoryTracking<String> nested_tables;
            for (const auto & name : sorting_key_required_columns)
            {
                if (!isArray(header.getByName(name).type))
                    continue;

                auto [table, member] = Nested::splitName(name);
                if (!member.empty())
                    nested_tables.insert(std::move(table));
            }

            for (const auto & name : nested_array_columns)
                if (nested_tables.contains(Nested::extractTableName(name)) && !std::ranges::contains(sorting_key_required_columns, name))
                    columns_to_replace.push_back(name);
        }

        set_changes_sorting_key = std::ranges::any_of(description_.set_parts, [&](const TTLAggregateDescription & set_part)
            { return std::ranges::contains(sorting_key_required_columns, set_part.column_name); });

        for (size_t i = 0; i < sorting_key.column_names.size(); ++i)
        {
            bool reverse = !sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[i];
            sort_description.emplace_back(sorting_key.column_names[i], reverse ? -1 : 1, 1);
        }
    }

    current_key_value.resize(description.group_by_keys.size());

    const auto & keys = description.group_by_keys;

    key_columns.resize(description.group_by_keys.size());
    AggregateDescriptions aggregates = description.aggregate_descriptions;

    columns_for_aggregator.resize(description.aggregate_descriptions.size());
    const Settings & settings = storage_.getContext()->getSettingsRef();

    Aggregator::Params params(
        keys,
        aggregates,
        /*overflow_row_=*/false,
        settings[Setting::max_rows_to_group_by],
        settings[Setting::group_by_overflow_mode],
        /*group_by_two_level_threshold*/ 0,
        /*group_by_two_level_threshold_bytes*/ 0,
        Aggregator::Params::getMaxBytesBeforeExternalGroupBy(
            settings[Setting::max_bytes_before_external_group_by], settings[Setting::max_bytes_ratio_before_external_group_by]),
        settings[Setting::min_bytes_before_external_group_by],
        settings[Setting::empty_result_for_aggregation_by_empty_set],
        storage_.getContext()->getTempDataOnDisk(),
        settings[Setting::max_threads],
        settings[Setting::min_free_disk_space_for_temporary_data],
        settings[Setting::compile_aggregate_expressions],
        settings[Setting::min_count_to_compile_aggregate_expression],
        settings[Setting::max_block_size],
        settings[Setting::enable_software_prefetch_in_aggregation],
        /*only_merge=*/false,
        settings[Setting::optimize_group_by_constant_keys],
        settings[Setting::min_hit_rate_to_use_consecutive_keys_optimization],
        /*stats_collecting_params_=*/{},
        settings[Setting::enable_producing_buckets_out_of_order_in_aggregation],
        /*enable_parallel_single_level_merge_=*/false,
        /*enable_parallel_single_level_merge_by_index_=*/true,
        settings[Setting::enable_packed_string_keys_in_aggregation],
        settings[Setting::enable_fixed_and_packed_string_keys_in_aggregation],
        /* enable_adaptive_aggregator */ false,
        /* adaptive_aggregator_freeze_threshold */ 0,
        /* adaptive_aggregator_freeze_threshold_bytes */ 0,
        /* adaptive_aggregator_disable_thaw */ false,
        /* adaptive_aggregator_combine_rows */ false,
        /* use_aggregation_memory_tracker */ true);

    aggregator_header = header;
    const bool has_calculated_arguments = std::ranges::any_of(description.aggregate_descriptions, [&](const AggregateDescription & aggregate)
        { return std::ranges::any_of(aggregate.argument_names, [&](const String & name) { return !header.has(name); }); });
    for (const auto & set_part : description.set_parts)
    {
        if (!has_calculated_arguments || !set_part.expression_ast)
            continue;
        auto arguments_expression = set_part.buildArgumentsExpression(context);
        if (!arguments_expression)
            continue;

        auto arguments_dag = arguments_expression->getActionsDAG().clone();
        std::erase_if(arguments_dag.getOutputs(), [&](const ActionsDAG::Node * output) { return aggregator_header.has(output->result_name); });
        if (arguments_dag.getOutputs().empty())
            continue;
        arguments_dag.removeUnusedActions();

        Names names;
        for (const auto * output : arguments_dag.getOutputs())
        {
            names.push_back(output->result_name);
            aggregator_header.insert({output->result_type->createColumn(), output->result_type, output->result_name});
        }

        auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(header_of_stored_columns, arguments_dag.getRequiredColumnsNames(), context, &storage_columns);
        if (!extracting_subcolumns_dag.getNodes().empty())
            arguments_dag = ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(arguments_dag));

        argument_expressions.emplace_back(std::make_shared<ExpressionActions>(std::move(arguments_dag), ExpressionActionsSettings(context)), std::move(names));
    }

    aggregator = std::make_unique<Aggregator>(aggregator_header, params);

    /// The source part's rows for this rule are already aggregated: aggregating them again would
    /// recompute `SET` over one row per group instead of the rows it was aggregated from. Keep the
    /// source bounds and let `execute` pass the block through. Only set for a merge of a single
    /// source part whose entry for this rule is finished and which carries no patch parts.
    if (already_aggregated)
    {
        new_ttl_info = old_ttl_info;
        new_ttl_info.ttl_finished = true;
    }

    /// Retired until a row says otherwise: taking this from the pre-merge `old_ttl_info.max`
    /// instead would retire the rule on rows a patch applied by this merge moved past the TTL.
    new_ttl_info.ttl_finished = true;
}

void TTLAggregationAlgorithm::execute(Block & block)
{
    /// Rows of an already-aggregated part are passed through unchanged: aggregating them again
    /// would recompute `SET` over one row per group.
    if (already_aggregated)
        return;

    bool some_rows_were_aggregated = false;
    bool has_aggregated_rows = false;
    MutableColumns result_columns = header.cloneEmptyColumns();

    if (block.empty()) /// Empty block -- no more data, but we may still have some accumulated rows
    {
        if (!aggregation_result->empty() || !deleted_row_of_run.empty()) /// Still have some aggregated data, let's update TTL
        {
            has_aggregated_rows = finalizeAggregates(result_columns);
            appendDeletedRowOfRun(result_columns);
            some_rows_were_aggregated = true;
        }
        else /// No block, all aggregated, just finish
        {
            return;
        }
    }
    else
    {
        const auto & column_names = header.getNames();
        MutableColumns aggregate_columns = header.cloneEmptyColumns();

        auto ttl_column = executeExpressionAndGetColumn(ttl_expressions.expression, block, description.result_column);
        auto where_column = executeExpressionAndGetColumn(ttl_expressions.where_expression, block, description.where_result_column);
        PaddedPODArray<Int64> timestamps;
        extractTimestamps(ttl_column.get(), timestamps);

        /// Resolve columns by name once per block, not once per row.
        VectorWithMemoryTracking<const IColumn *> key_columns_in_block;
        key_columns_in_block.reserve(description.group_by_keys.size());
        for (const auto & key_column : description.group_by_keys)
            key_columns_in_block.push_back(block.getByName(key_column).column.get());

        VectorWithMemoryTracking<std::pair<const IColumn *, size_t>> columns_in_block_and_header;
        columns_in_block_and_header.reserve(column_names.size());
        for (const auto & name : column_names)
            columns_in_block_and_header.emplace_back(block.getByName(name).column.get(), header.getPositionByName(name));

        /// A mutation also reads the rows removed by a lightweight delete. They are never aggregated, never end a run, and an
        /// expired one starts a run.
        const IColumn * row_exists = block.has(RowExistsColumn::name) ? block.getByName(RowExistsColumn::name).column.get() : nullptr;

        size_t rows_aggregated = 0;
        size_t current_key_start = 0;
        size_t rows_with_current_key = 0;

        for (size_t i = 0; i < block.rows(); ++i)
        {
            Int64 cur_ttl = timestamps[i];
            bool where_filter_passed = !where_column || where_column->getBool(i);
            bool ttl_expired = isTTLExpired(cur_ttl) && where_filter_passed;
            const bool deleted = row_exists && !row_exists->getBool(i);

            bool same_as_current = true;
            for (size_t j = 0; j < key_columns_in_block.size(); ++j)
            {
                const IColumn * values_column = key_columns_in_block[j];
                if (!same_as_current || (*values_column)[i] != current_key_value[j])
                {
                    values_column->get(i, current_key_value[j]);
                    same_as_current = false;
                }
            }

            /// We are observing the row with new the aggregation key.
            /// In this case we definitely need to finish the current aggregation for the previuos key and
            /// write results to `result_columns`.
            const bool observing_new_key = !same_as_current;
            /// We are observing the row with the same aggregation key, but TTL is not expired anymore.
            /// In this case we need to finish aggregation here. The current row has to be written as is.
            const bool no_new_rows_to_aggregate_within_the_same_key = same_as_current && !ttl_expired && !deleted;
            /// The aggregation for this aggregation key is done.
            const bool need_to_flush_aggregation_state = observing_new_key || no_new_rows_to_aggregate_within_the_same_key;

            if (need_to_flush_aggregation_state)
            {
                if (rows_with_current_key)
                    calculateAggregates(aggregate_columns, current_key_start, rows_with_current_key);
                /// The state may also hold a group carried over from the previous block.
                if (finalizeAggregates(result_columns))
                {
                    has_aggregated_rows = true;
                    some_rows_were_aggregated = true;
                }

                current_key_start = rows_aggregated;
                rows_with_current_key = 0;
            }

            const bool run_is_open = rows_with_current_key || !aggregation_result->empty() || (!deleted_row_of_run.empty() && !deleted_row_is_held);
            if (deleted && (ttl_expired || run_is_open))
            {
                /// Only one deleted row of a run is kept, a held one included, so that the mask still has a zero.
                if (deleted_row_of_run.empty())
                {
                    deleted_row_of_run = header.cloneEmptyColumns();
                    for (const auto & [values_column, position] : columns_in_block_and_header)
                        deleted_row_of_run[position]->insertFrom(*values_column, i);
                    deleted_row_precedes_aggregated_row = !rows_with_current_key && aggregation_result->empty();
                }
                deleted_row_is_held = false;
            }
            else if (ttl_expired && !deleted)
            {
                deleted_row_is_held = false;
                ++rows_with_current_key;
                ++rows_aggregated;
                for (const auto & [values_column, position] : columns_in_block_and_header)
                    aggregate_columns[position]->insertFrom(*values_column, i);
            }
            else
            {
                /// A row the rule leaves in place: it is not expired, so the rule is not retired
                /// and the bounds must cover it even when this block aggregates nothing. A zero TTL
                /// never expires and contributes no bound, so it does not keep the rule schedulable.
                if (where_filter_passed && cur_ttl != 0)
                {
                    new_ttl_info.update(cur_ttl);
                    new_ttl_info.ttl_finished = false;
                }

                if (deleted_row_is_held)
                    appendDeletedRowOfRun(result_columns);
                for (const auto & [values_column, position] : columns_in_block_and_header)
                    result_columns[position]->insertFrom(*values_column, i);
            }
        }

        if (rows_with_current_key)
        {
            some_rows_were_aggregated = true;
            calculateAggregates(aggregate_columns, current_key_start, rows_with_current_key);
        }
    }

    block = header.cloneWithColumns(std::move(result_columns));
    restoreSortOrder(block, has_aggregated_rows);

    /// If some rows were aggregated we have to recalculate ttl info's
    if (some_rows_were_aggregated)
    {
        auto ttl_column_after_aggregation = executeExpressionAndGetColumn(ttl_expressions.expression, block, description.result_column);
        auto where_column_after_aggregation = executeExpressionAndGetColumn(ttl_expressions.where_expression, block, description.where_result_column);
        PaddedPODArray<Int64> timestamps;
        extractTimestamps(ttl_column_after_aggregation.get(), timestamps);
        for (size_t i = 0; i < block.rows(); ++i)
        {
            bool where_filter_passed = !where_column_after_aggregation || where_column_after_aggregation->getBool(i);
            if (where_filter_passed)
            {
                new_ttl_info.update(timestamps[i]);
                /// SET can move an aggregated row's TTL into the future, and then the rule is not retired.
                /// A zero TTL never expires and contributes no bound, so it does not keep the rule schedulable.
                if (timestamps[i] != 0 && !isTTLExpired(timestamps[i]))
                    new_ttl_info.ttl_finished = false;
            }
        }
    }
}

void TTLAggregationAlgorithm::calculateAggregates(const MutableColumns & aggregate_columns, size_t start_pos, size_t length)
{
    Columns aggregate_chunk;
    aggregate_chunk.reserve(aggregator_header.columns());
    for (const auto & name : header.getNames())
    {
        const auto & column = aggregate_columns[header.getPositionByName(name)];
        ColumnPtr chunk_column = column->cut(start_pos, length);
        aggregate_chunk.emplace_back(std::move(chunk_column));
    }

    for (const auto & [expression, names] : argument_expressions)
    {
        Block arguments;
        for (const auto & input : expression->getRequiredColumnsWithTypes())
            arguments.insert({aggregate_chunk[header.getPositionByName(input.name)], input.type, input.name});
        /// An argument may have no inputs, e.g. `sum(1)`, so the number of rows is passed explicitly.
        size_t num_rows = length;
        expression->execute(arguments, num_rows);
        for (const auto & name : names)
            aggregate_chunk.push_back(arguments.getByName(name).column);
    }

    aggregator->executeOnBlock(
        aggregate_chunk, /* row_begin= */ 0, length,
        aggregation_result, key_columns, columns_for_aggregator, no_more_keys,
        /* adaptive= */ nullptr);

}

void TTLAggregationAlgorithm::appendDeletedRowOfRun(MutableColumns & result_columns)
{
    for (size_t i = 0; i < deleted_row_of_run.size(); ++i)
        result_columns[i]->insertFrom(*deleted_row_of_run[i], 0);
    deleted_row_of_run.clear();
    deleted_row_is_held = false;
}

bool TTLAggregationAlgorithm::finalizeAggregates(MutableColumns & result_columns)
{
    const bool has_rows = !aggregation_result->empty();
    if (has_rows)
    {
        auto aggregated_res = aggregator->convertToChunks(*aggregation_result, true);
        auto res_header = aggregator->getParams().getHeader(aggregator_header, true);

        for (auto & agg_chunk : aggregated_res)
        {
            auto agg_block = res_header.cloneWithColumns(agg_chunk.chunk.detachColumns());

            for (const auto & it : description.set_parts)
            {
                it.expression->execute(agg_block);

                /// An aggregate is resolved on its argument types with `LowCardinality` removed
                /// recursively, so a column aggregated implicitly by `any` comes back without the
                /// wrappers `header` declares, at any depth. Restore them before appending it.
                const auto & result_column_type = header.getByName(it.column_name).type;
                auto & column_with_type = agg_block.getByName(it.expression_result_column_name);

                /// The expression can be a constant although it has an aggregate function,
                /// e.g. `max(x) + NULL` or `toTypeName(count())`, while the rows are appended to a full column.
                column_with_type.column = column_with_type.column->convertToFullColumnIfConst();

                if (!column_with_type.type->equals(*result_column_type)
                    && recursiveRemoveLowCardinality(result_column_type)->equals(*column_with_type.type))
                {
                    column_with_type.column = recursiveLowCardinalityTypeConversion(
                        column_with_type.column, column_with_type.type, result_column_type);
                    column_with_type.type = result_column_type;
                }
            }

            /// Since there might be intersecting columns between GROUP BY and SET, we prioritize
            /// the SET values over the GROUP BY because doing it the other way causes unexpected
            /// results.
            Block aggregated_rows;
            for (const auto & it : description.set_parts)
                aggregated_rows.insert({agg_block.getByName(it.expression_result_column_name).column->convertToFullColumnIfConst(),
                                        header.getByName(it.column_name).type, it.column_name});
            for (const auto & name : description.group_by_keys)
                if (!aggregated_rows.has(name))
                    aggregated_rows.insert({agg_block.getByName(name).column, header.getByName(name).type, name});

            if (!nested_array_columns.empty())
            {
                Block nested_arrays;
                for (const auto & name : nested_array_columns)
                    nested_arrays.insert(aggregated_rows.getByName(name));
                Nested::validateArraySizes(nested_arrays);
            }

            /// Implicit `any` skips NULLs and `SET` may assign a key column, so the aggregated row's key is not its first live row's.
            if (!deleted_row_of_run.empty() && isDeletedRowWrittenFirst(aggregated_rows))
                appendDeletedRowOfRun(result_columns);

            for (const auto & column : aggregated_rows)
                result_columns[header.getPositionByName(column.name)]->insertRangeFrom(*column.column, 0, agg_block.rows());
        }

        appendDeletedRowOfRun(result_columns);
    }
    else if (!deleted_row_of_run.empty())
    {
        /// Written with the next run's aggregated row, whose key `SET` may make less than its own.
        deleted_row_is_held = true;
    }

    aggregation_result->invalidate();
    return has_rows;
}

bool TTLAggregationAlgorithm::isDeletedRowWrittenFirst(const Block & aggregated_rows) const
{
    if (!sorting_key_expression || aggregated_rows.rows() == 0)
        return deleted_row_precedes_aggregated_row;

    Columns deleted_row;
    for (const auto & column : deleted_row_of_run)
        deleted_row.push_back(column->cloneResized(1));

    const Columns deleted_row_sort_key = calculateSortingKey(header.cloneWithColumns(deleted_row));
    const Columns aggregated_row_sort_key = calculateSortingKey(aggregated_rows);

    int res = 0;
    for (size_t j = 0; res == 0 && j < sort_description.size(); ++j)
        res = sort_description[j].direction
            * deleted_row_sort_key[j]->compareAt(0, 0, *aggregated_row_sort_key[j], sort_description[j].nulls_direction);

    return res < 0 || (res == 0 && deleted_row_precedes_aggregated_row);
}

Columns TTLAggregationAlgorithm::calculateSortingKey(const Block & block) const
{
    Block key_block;
    for (const auto & name : sorting_key_required_columns)
        key_block.insert(block.getByName(name));

    sorting_key_expression->execute(key_block);

    Columns sort_key;
    for (const auto & elem : sort_description)
        sort_key.push_back(key_block.getByName(elem.column_name).column->convertToFullColumnIfSparse());
    return sort_key;
}

void TTLAggregationAlgorithm::restoreSortOrder(Block & block, bool has_aggregated_rows)
{
    size_t num_rows = block.rows();
    if (num_rows == 0 || !sorting_key_expression)
        return;

    Columns required_columns;
    for (const auto & name : columns_to_replace)
        required_columns.push_back(block.getByName(name).column->convertToFullColumnIfSparse());

    /// The sorting key is calculated from the data rather than taken from the header: a mutation does not have
    /// the sorting key columns beyond the primary key, and after `SET` the sorting key columns of a merge hold
    /// the values calculated before it.
    Columns sort_key = calculateSortingKey(block);

    /// With a `SET` of a sorting key column, a deleted row in a block with aggregated rows takes the reference's key. It is
    /// the reference only when no block was emitted before and its own block has no live row.
    const IColumn * row_exists = nullptr;
    if (set_changes_sorting_key && has_aggregated_rows && block.has(RowExistsColumn::name))
        row_exists = block.getByName(RowExistsColumn::name).column.get();
    auto is_deleted = [&](size_t row) { return row_exists && !row_exists->getBool(row); };

    /// The row whose sorting key the previous row effectively has. A row with replaced columns never becomes
    /// the reference, because its key is equal to the key of the current reference row.
    const Columns * prev_sort_key = last_row_sort_key.empty() ? nullptr : &last_row_sort_key;
    const Columns * prev_required_columns = last_row_required_columns.empty() ? nullptr : &last_row_required_columns;
    size_t prev_row = 0;

    if (!prev_sort_key && row_exists)
    {
        for (size_t i = 0; i < num_rows; ++i)
        {
            if (!is_deleted(i))
            {
                prev_sort_key = &sort_key;
                prev_required_columns = &required_columns;
                prev_row = i;
                break;
            }
        }
    }

    /// Copies of `columns_to_replace`, with the replaced values. Created on the first violation.
    MutableColumns fixed_columns;

    for (size_t i = 0; i < num_rows; ++i)
    {
        int res = 0;
        for (size_t j = 0; prev_sort_key && res == 0 && j < sort_key.size(); ++j)
            res = sort_description[j].direction
                * (*prev_sort_key)[j]->compareAt(prev_row, i, *sort_key[j], sort_description[j].nulls_direction);

        const bool deleted = is_deleted(i);
        const bool violated = res > 0 || (res < 0 && deleted);

        if (violated && fixed_columns.empty())
        {
            for (const auto & column : required_columns)
            {
                fixed_columns.push_back(column->cloneEmpty());
                fixed_columns.back()->insertRangeFrom(*column, 0, i);
            }
        }

        if (violated)
        {
            for (size_t j = 0; j < required_columns.size(); ++j)
                fixed_columns[j]->insertFrom(*(*prev_required_columns)[j], prev_row);
        }
        else
        {
            for (size_t j = 0; j < fixed_columns.size(); ++j)
                fixed_columns[j]->insertFrom(*required_columns[j], i);

            if (!deleted || !prev_sort_key)
            {
                prev_sort_key = &sort_key;
                prev_required_columns = &required_columns;
                prev_row = i;
            }
        }
    }

    if (!fixed_columns.empty())
    {
        for (size_t j = 0; j < fixed_columns.size(); ++j)
        {
            required_columns[j] = std::move(fixed_columns[j]);
            block.getByName(columns_to_replace[j]).column = required_columns[j];
        }

        /// The sorting key is deterministic, so the replaced rows get the sorting key of their reference rows.
        sort_key = calculateSortingKey(block);
    }

    /// The sorting key columns of the header are used for the primary index, so they must correspond to the data.
    for (size_t j = 0; j < sort_key.size(); ++j)
    {
        const auto & name = sort_description[j].column_name;
        if (!block.has(name))
            continue;

        auto & column = block.getByName(name);
        const auto & type = sorting_key_expression->getSampleBlock().getByName(name).type;
        if (!column.type->equals(*type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Sorting key column {} has type {} in the header of TTL GROUP BY but the sorting key expression returns {}",
                name, column.type->getName(), type->getName());

        column.column = sort_key[j];
    }

    if (prev_sort_key == &sort_key)
    {
        last_row_sort_key.clear();
        for (const auto & column : sort_key)
            last_row_sort_key.push_back(column->cut(prev_row, 1));

        last_row_required_columns.clear();
        for (const auto & column : required_columns)
            last_row_required_columns.push_back(column->cut(prev_row, 1));
    }
}

void TTLAggregationAlgorithm::finalize(const MutableDataPartPtr & data_part) const
{
    /// The recomputed info covers exactly the rows this merge writes, zero bounds included; when the
    /// rule saw none, the merge writes none. Keeping the pre-merge info instead would leave a part
    /// emptied by an earlier rows TTL looking due for this rollup rule forever.
    TTLInfo output_ttl_info;
    if (has_final_ttl_info)
        output_ttl_info = final_ttl_info;
    else
        output_ttl_info.ttl_finished = true;

    /// The rule's own output moved rows past the expiry, but a later rule's rewrite brought them
    /// back: the final expired rows are due for the rollup again, so the rule must not retire.
    if (!new_ttl_info.ttl_finished.value_or(true))
        output_ttl_info.ttl_finished = false;

    data_part->ttl_infos.group_by_ttl[description.result_column] = output_ttl_info;
    data_part->ttl_infos.recalculatePartMinMaxTTL();
}

void TTLAggregationAlgorithm::updateTTLInfoFromBlock(const Block & block)
{
    if (!has_final_ttl_info)
    {
        final_ttl_info = TTLInfo();
        final_ttl_info.ttl_finished = true;
        has_final_ttl_info = true;
    }

    /// A later rule's `SET`, or its implicit `any()` over the group, rewrites the column this rule
    /// measures. Read the expression back from the block as it will be written, so the persisted
    /// bounds cover the final rows and not only this rule's intermediate output.
    auto ttl_column = executeExpressionAndGetColumn(ttl_expressions.expression, block, description.result_column);
    if (!ttl_column)
        return;

    auto where_column = executeExpressionAndGetColumn(ttl_expressions.where_expression, block, description.where_result_column);
    PaddedPODArray<Int64> timestamps;
    extractTimestamps(ttl_column.get(), timestamps);
    for (size_t i = 0; i < block.rows(); ++i)
    {
        bool where_filter_passed = !where_column || where_column->getBool(i);
        if (!where_filter_passed)
            continue;

        final_ttl_info.update(timestamps[i]);
        /// A final row that is not expired keeps the rule schedulable even when this rule's own output
        /// had already moved its TTL past the expiry. A zero TTL never expires and contributes no bound.
        if (timestamps[i] != 0 && !isTTLExpired(timestamps[i]))
            final_ttl_info.ttl_finished = false;
    }
}

}
