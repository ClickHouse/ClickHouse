#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/Sources/LazyReadReplacingFinalSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <fmt/format.h>
#include <limits>

namespace DB
{

namespace Setting
{
extern const SettingsUInt64 adaptive_aggregator_freeze_threshold;
extern const SettingsUInt64 adaptive_aggregator_freeze_threshold_bytes;
extern const SettingsBool adaptive_aggregator_disable_thaw;
extern const SettingsBool adaptive_aggregator_combine_arg_min_max;
extern const SettingsUInt64 aggregation_in_order_max_block_bytes;
extern const SettingsBool use_aggregation_memory_tracker;
extern const SettingsUInt64 aggregation_memory_efficient_merge_threads;
extern const SettingsBool collect_hash_table_stats_during_aggregation;
extern const SettingsBool enable_adaptive_aggregator;
extern const SettingsBool enable_packed_string_keys_in_aggregation;
extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
extern const SettingsBool enable_parallel_single_level_merge;
extern const SettingsBool enable_parallel_single_level_merge_by_index;
extern const SettingsBool enable_software_prefetch_in_aggregation;
extern const SettingsUInt64 group_by_two_level_threshold;
extern const SettingsUInt64 group_by_two_level_threshold_bytes;
extern const SettingsNonZeroUInt64 max_block_size;
extern const SettingsUInt64 max_size_to_preallocate_for_aggregation;
extern const SettingsMaxThreads max_threads;
extern const SettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
}

namespace ServerSetting
{
extern const ServerSettingsUInt64 max_entries_for_hash_table_stats;
}

LazyReadReplacingFinalSource::LazyReadReplacingFinalSource(
    StorageMetadataPtr metadata_snapshot_,
    const MergeTreeData & data_,
    ContextPtr query_context_,
    LazyFinalSharedStatePtr shared_state_)
    : IProcessor({}, {Block({ColumnWithTypeAndName{std::make_shared<DataTypeUInt64>(), "__global_row_index"}})})
    , metadata_snapshot(std::move(metadata_snapshot_))
    , data(data_)
    , query_context(std::move(query_context_))
    , shared_state(std::move(shared_state_))
{
}

IProcessor::Status LazyReadReplacingFinalSource::prepare()
{
    auto & output = outputs.front();
    if (output.isFinished())
    {
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    if (!output.canPush())
        return Status::PortFull;

    if (inputs.empty())
    {
        if (processors.empty())
            return Status::Ready;
        else
            return Status::UpdatePipeline;
    }

    /// Forward chunks
    auto & input = inputs.front();
    if (input.isFinished())
    {
        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    auto chunk = input.pull();
    output.push(std::move(chunk));
    return Status::PortFull;
}

static void calculateGlobalOffset(ActionsDAG & dag, ReadFromMergeTree & reading_step)
{
    const auto part_offset_columns = reading_step.addStartingPartOffsetAndPartOffset();
    const bool added_part_starting_offset = part_offset_columns.added_part_starting_offset;
    const bool added_part_offset = part_offset_columns.added_part_offset;
    DataTypePtr uint64_type = std::make_shared<DataTypeUInt64>();
    const auto * part_starting_offset_in = &dag.addInput("_part_starting_offset", uint64_type);
    const auto * part_offset_in = &dag.addInput("_part_offset", uint64_type);

    auto plus = FunctionFactory::instance().get("plus", nullptr);
    const auto * global_offset_node = &dag.addFunction(plus, {part_starting_offset_in, part_offset_in}, {});
    global_offset_node = &dag.addAlias(*global_offset_node, "__global_row_index");

    dag.getOutputs().push_back(global_offset_node);

    if (!added_part_starting_offset)
        dag.getOutputs().push_back(part_starting_offset_in);
    if (!added_part_offset)
        dag.getOutputs().push_back(part_offset_in);
}

namespace
{

/// Adds the column `LazyFinalSharedState::filter_column_name`: 1 for a row that passes all stages of `LazyFinalFilter`.
/// A stage is calculated only for the rows that pass the earlier stages, so a predicate cannot throw an exception
/// for a row that the read with these predicates would drop before it. No row is removed from the chunk.
class LazyFinalFilterTransform : public ISimpleTransform
{
public:
    LazyFinalFilterTransform(SharedHeader input_header, SharedHeader output_header, VectorWithMemoryTracking<ExpressionActionsPtr> stages_)
        : ISimpleTransform(std::move(input_header), std::move(output_header), false)
        , stages(std::move(stages_))
    {
    }

    String getName() const override { return "LazyFinalFilterTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        const size_t num_rows = chunk.getNumRows();
        auto result = ColumnUInt8::create(num_rows, static_cast<UInt8>(1));
        auto & result_data = result->getData();

        /// The rows that pass the stages calculated up to now, in the order of the chunk.
        Block block = getInputPort().getHeader().cloneWithColumns(chunk.getColumns());

        for (size_t stage = 0; stage < stages.size() && block.rows() > 0; ++stage)
        {
            stages[stage]->execute(block);

            /// The result of a function over a sparse column can be sparse.
            auto stage_column = block.getByName(LazyFinalSharedState::filter_column_name).column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
            block.erase(String(LazyFinalSharedState::filter_column_name));
            const auto & stage_data = assert_cast<const ColumnUInt8 &>(*stage_column).getData();

            size_t pos = 0;
            size_t num_passed = 0;
            for (auto & value : result_data)
            {
                if (value)
                {
                    value = stage_data[pos++];
                    num_passed += value;
                }
            }

            if (num_passed == 0)
                break;

            if (stage + 1 < stages.size() && num_passed < stage_data.size())
            {
                for (auto & column : block)
                    column.column = column.column->filter(stage_data, num_passed);
            }
        }

        /// The loop stops when no row is left, with the values of the last calculated stage in the result.
        chunk.addColumn(std::move(result));
    }

private:
    VectorWithMemoryTracking<ExpressionActionsPtr> stages;
};

class LazyFinalFilterStep : public ITransformingStep
{
public:
    LazyFinalFilterStep(const SharedHeader & input_header_, const LazyFinalFilter & filter_)
        : ITransformingStep(input_header_, makeOutputHeader(*input_header_), getTraits())
        , filter(filter_)
    {
        setStepDescription("Predicates for the newest rows");
    }

    [[nodiscard]] String getName() const override { return "LazyFinalFilter"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override
    {
        VectorWithMemoryTracking<ExpressionActionsPtr> stages;
        for (const auto & dag : filter.stages)
            stages.push_back(std::make_shared<ExpressionActions>(dag.clone(), settings.getActionsSettings()));

        pipeline.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<LazyFinalFilterTransform>(header, getOutputHeader(), stages);
        });
    }

    void updateOutputHeader() override { output_header = makeOutputHeader(*input_headers.front()); }

private:
    static ITransformingStep::Traits getTraits()
    {
        return ITransformingStep::Traits
        {
            {
                .returns_single_stream = false,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = true,
            }
        };
    }

    static SharedHeader makeOutputHeader(const Block & input_header)
    {
        Block header = input_header;
        header.insert({std::make_shared<DataTypeUInt8>(), String(LazyFinalSharedState::filter_column_name)});
        return std::make_shared<const Block>(std::move(header));
    }

    /// Owned by `LazyFinalSharedState`, which the owner of the plan with this step holds.
    const LazyFinalFilter & filter;
};

}

QueryPlan LazyReadReplacingFinalSource::buildPlanFromReadingStep(
    std::unique_ptr<ReadFromMergeTree> reading,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData & data,
    ContextPtr query_context,
    const LazyFinalFilter * filter)
{
    const auto & settings = query_context->getSettingsRef();
    const auto & sorting_key = metadata_snapshot->getSortingKey();
    const auto & merging_params = data.merging_params;

    QueryPlan plan;

    {
        ActionsDAG dag = sorting_key.expression->getActionsDAG().clone();
        calculateGlobalOffset(dag, *reading);

        plan.addStep(std::move(reading));

        /// Calculate the predicates of the query, before the sorting key expression can remove their columns.
        /// Only the value of the newest row of each key is used.
        /// One stage is a plain expression. `ExpressionStep` keeps the plan open for other optimizations,
        /// e.g. the aggregation in the order of the sorting key.
        if (filter && filter->stages.size() == 1)
        {
            auto filter_step = std::make_unique<ExpressionStep>(plan.getCurrentHeader(), filter->stages.front().clone());
            filter_step->setStepDescription("Predicates for the newest rows");
            plan.addStep(std::move(filter_step));
        }
        else if (filter)
        {
            plan.addStep(std::make_unique<LazyFinalFilterStep>(plan.getCurrentHeader(), *filter));
        }

        plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag)));
    }

    static constexpr auto filter_column_name = LazyFinalSharedState::filter_column_name;

    /// When there's a version column, compute a tiebreaker for argMax so that
    /// equal versions resolve to the last inserted row (highest __global_row_index).
    /// For version types ≤ 64 bits, pack (version, __global_row_index) into UInt128.
    /// For wider types, use tuple(version, __global_row_index).
    /// When there's no version column, just use max(__global_row_index).
    ///
    /// With `filter`, the value of the predicates is the lowest bit of the packed value, below the row index:
    /// the order of the rows stays the same, and one `max` gives the newest row and the value of its predicates
    /// without one more aggregate function. `__global_row_index` is an offset in the parts, it is far below 2^63.
    /// With `tuple`, the value of the predicates is a separate `argMax`.
    bool has_version = !merging_params.version_column.empty();
    static constexpr auto tiebreaker_column_name = "__lazy_final_tiebreaker";
    bool filter_is_packed = false;

    auto shift_by_one = [](ActionsDAG & dag, const ActionsDAG::Node * node, const char * function_name)
    {
        auto one_type = std::make_shared<DataTypeUInt8>();
        const auto * one = &dag.addColumn(one_type->createColumnConst(0, Field(UInt8(1))), one_type, "__shift_1");
        return &dag.addFunction(FunctionFactory::instance().get(function_name, nullptr), {node, one}, {});
    };

    if (has_version)
    {
        const auto & header = plan.getCurrentHeader();
        auto version_type = header->getByName(merging_params.version_column).type;
        WhichDataType which(version_type);
        bool use_packed = which.isNativeUInt() || which.isNativeInt() || which.isDate() || which.isDate32() || which.isDateTime();

        ActionsDAG dag(header->getColumnsWithTypeAndName());
        const auto * version_node = &dag.findInOutputs(merging_params.version_column);
        const auto * row_index_node = &dag.findInOutputs("__global_row_index");

        if (use_packed)
        {
            auto to_uint128 = FunctionFactory::instance().get("toUInt128", nullptr);
            auto bit_shift_left = FunctionFactory::instance().get("bitShiftLeft", nullptr);
            auto plus_func = FunctionFactory::instance().get("plus", nullptr);

            /// For signed types (and Date32 which is Int32 internally),
            /// widen to Int64 first, then flip the sign bit
            /// to convert signed order to unsigned order.
            if (which.isNativeInt() || which.isDate32())
            {
                auto to_int64 = FunctionFactory::instance().get("toInt64", nullptr);
                auto reinterpret_func = FunctionFactory::instance().get("reinterpretAsUInt64", nullptr);
                auto bitxor_func = FunctionFactory::instance().get("bitXor", nullptr);
                auto sign_bit_type = std::make_shared<DataTypeUInt64>();
                auto sign_bit_column = sign_bit_type->createColumnConst(0, Field(UInt64(1) << 63));
                const auto * sign_bit_node = &dag.addColumn(std::move(sign_bit_column), std::move(sign_bit_type), "__sign_bit");
                const auto * version_int64 = &dag.addFunction(to_int64, {version_node}, {});
                const auto * version_uint64 = &dag.addFunction(reinterpret_func, {version_int64}, {});
                version_node = &dag.addFunction(bitxor_func, {version_uint64, sign_bit_node}, {});
            }

            const auto * version_128 = &dag.addFunction(to_uint128, {version_node}, {});
            const auto * row_index_128 = &dag.addFunction(to_uint128, {row_index_node}, {});
            auto shift_type = std::make_shared<DataTypeUInt8>();
            auto shift_column = shift_type->createColumnConst(0, Field(UInt8(64)));
            const auto * shift_amount = &dag.addColumn(std::move(shift_column), std::move(shift_type), "__shift_64");
            const auto * shifted = &dag.addFunction(bit_shift_left, {version_128, shift_amount}, {});
            if (filter)
            {
                const auto * filter_128 = &dag.addFunction(to_uint128, {&dag.findInOutputs(filter_column_name)}, {});
                row_index_128 = &dag.addFunction(plus_func, {shift_by_one(dag, row_index_128, "bitShiftLeft"), filter_128}, {});
                filter_is_packed = true;
            }
            const auto * tiebreaker = &dag.addFunction(plus_func, {shifted, row_index_128}, {});
            tiebreaker = &dag.addAlias(*tiebreaker, tiebreaker_column_name);
            dag.getOutputs().push_back(tiebreaker);
        }
        else
        {
            auto tuple_func = FunctionFactory::instance().get("tuple", query_context);
            const auto * tiebreaker = &dag.addFunction(tuple_func, {version_node, row_index_node}, {});
            tiebreaker = &dag.addAlias(*tiebreaker, tiebreaker_column_name);
            dag.getOutputs().push_back(tiebreaker);
        }

        plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag)));
    }
    else if (filter)
    {
        const auto & header = plan.getCurrentHeader();
        ActionsDAG dag(header->getColumnsWithTypeAndName());
        const auto * shifted = shift_by_one(dag, &dag.findInOutputs("__global_row_index"), "bitShiftLeft");
        const auto * tiebreaker = &dag.addFunction(
            FunctionFactory::instance().get("plus", nullptr), {shifted, &dag.findInOutputs(filter_column_name)}, {});
        tiebreaker = &dag.addAlias(*tiebreaker, tiebreaker_column_name);
        dag.getOutputs().push_back(tiebreaker);
        filter_is_packed = true;

        plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag)));
    }

    {
        const auto & header = plan.getCurrentHeader();
        AggregateFunctionProperties properties;
        AggregateDescriptions aggregates;
        auto uint64_type = std::make_shared<DataTypeUInt64>();

        String argmax_row_index_name;
        String argmax_is_deleted_name;
        String argmax_filter_name;
        String max_packed_name;

        if (filter_is_packed)
        {
            /// max(__tiebreaker): the packed value has both the row index and the value of the predicates.
            max_packed_name = fmt::format("max({})", tiebreaker_column_name);

            AggregateDescription desc;
            desc.function = AggregateFunctionFactory::instance().get(
                "max", NullsAction::EMPTY, {header->getByName(tiebreaker_column_name).type}, {}, properties);
            desc.argument_names = {tiebreaker_column_name};
            desc.column_name = max_packed_name;
            aggregates.push_back(std::move(desc));
        }

        if (has_version)
        {
            auto tiebreaker_type = header->getByName(tiebreaker_column_name).type;

            if (!filter_is_packed)
            {
                argmax_row_index_name = fmt::format("argMax(__global_row_index, {})", tiebreaker_column_name);

                /// argMax(__global_row_index, __tiebreaker)
                AggregateDescription desc;
                desc.function = AggregateFunctionFactory::instance().get(
                    "argMax", NullsAction::EMPTY, {uint64_type, tiebreaker_type}, {}, properties);
                desc.argument_names = {"__global_row_index", tiebreaker_column_name};
                desc.column_name = argmax_row_index_name;
                aggregates.push_back(std::move(desc));
            }

            /// argMax(is_deleted, __tiebreaker) if is_deleted column exists
            if (!merging_params.is_deleted_column.empty())
            {
                argmax_is_deleted_name = fmt::format("argMax({}, {})", merging_params.is_deleted_column, tiebreaker_column_name);
                auto is_deleted_type = header->getByName(merging_params.is_deleted_column).type;

                AggregateDescription desc2;
                desc2.function = AggregateFunctionFactory::instance().get(
                    "argMax", NullsAction::EMPTY, {is_deleted_type, tiebreaker_type}, {}, properties);
                desc2.argument_names = {merging_params.is_deleted_column, tiebreaker_column_name};
                desc2.column_name = argmax_is_deleted_name;
                aggregates.push_back(std::move(desc2));
            }
        }
        else if (!filter_is_packed)
        {
            /// No version column — just pick the last inserted row.
            argmax_row_index_name = "max(__global_row_index)";

            AggregateDescription desc;
            desc.function = AggregateFunctionFactory::instance().get(
                "max", NullsAction::EMPTY, {uint64_type}, {}, properties);
            desc.argument_names = {"__global_row_index"};
            desc.column_name = argmax_row_index_name;
            aggregates.push_back(std::move(desc));
        }

        /// The value of the predicates for the newest row of the key, when it is not in the packed value.
        if (filter && !filter_is_packed)
        {
            argmax_filter_name = fmt::format("argMax({}, {})", filter_column_name, tiebreaker_column_name);

            AggregateDescription desc;
            desc.function = AggregateFunctionFactory::instance().get(
                "argMax",
                NullsAction::EMPTY,
                {header->getByName(filter_column_name).type, header->getByName(tiebreaker_column_name).type},
                {},
                properties);
            desc.argument_names = {filter_column_name, tiebreaker_column_name};
            desc.column_name = argmax_filter_name;
            aggregates.push_back(std::move(desc));
        }

        /// The cache key is stamped later by `setAggregationHashTableCacheKeys` when this plan is
        /// optimized in `work` (key == 0 keeps preallocation disabled until then), but the other
        /// fields must be real, exactly like in `Planner`: with a default-constructed
        /// `max_entries_for_hash_table_stats` of 0 this dedup aggregation would keep no statistics
        /// at all, so repeated `FINAL` queries would never get a size hint for it.
        const auto stats_collecting_params = StatsCollectingParams(
            /*key_=*/0,
            settings[Setting::collect_hash_table_stats_during_aggregation],
            query_context->getServerSettings()[ServerSetting::max_entries_for_hash_table_stats],
            settings[Setting::max_size_to_preallocate_for_aggregation]);

        Aggregator::Params params(
            sorting_key.column_names,
            aggregates,
            /*overflow_row_=*/false,
            /*max_rows_to_group_by_=*/0,
            /*group_by_overflow_mode_=*/OverflowMode::THROW,
            /*group_by_two_level_threshold_=*/settings[Setting::group_by_two_level_threshold],
            /*group_by_two_level_threshold_bytes_=*/settings[Setting::group_by_two_level_threshold_bytes],
            /*max_bytes_before_external_group_by_=*/0,
            /*min_bytes_before_external_group_by_=*/0,
            /*empty_result_for_aggregation_by_empty_set_=*/true,
            /*tmp_data_scope_=*/nullptr,
            /*max_threads_=*/settings[Setting::max_threads],
            /*min_free_disk_space_=*/0,
            /*compile_aggregate_expressions_=*/false,
            /*min_count_to_compile_aggregate_expression_=*/0,
            /*max_block_size_=*/settings[Setting::max_block_size],
            /*enable_prefetch_=*/settings[Setting::enable_software_prefetch_in_aggregation],
            /*only_merge_=*/false,
            /*optimize_group_by_constant_keys_=*/false,
            /*min_hit_rate_to_use_consecutive_keys_optimization_=*/settings[Setting::min_hit_rate_to_use_consecutive_keys_optimization],
            stats_collecting_params,
            /*enable_producing_buckets_out_of_order_in_aggregation_=*/false,
            /*serialize_string_with_zero_byte_=*/false,
            /*enable_parallel_single_level_merge_=*/settings[Setting::enable_parallel_single_level_merge],
            /*enable_parallel_single_level_merge_by_index_=*/settings[Setting::enable_parallel_single_level_merge_by_index],
            /*enable_packed_string_keys_=*/settings[Setting::enable_packed_string_keys_in_aggregation],
            /*enable_fixed_and_packed_string_keys_=*/settings[Setting::enable_fixed_and_packed_string_keys_in_aggregation],
            /*enable_adaptive_aggregator_=*/settings[Setting::enable_adaptive_aggregator],
            /*adaptive_aggregator_freeze_threshold_=*/settings[Setting::adaptive_aggregator_freeze_threshold],
            /*adaptive_aggregator_freeze_threshold_bytes_=*/settings[Setting::adaptive_aggregator_freeze_threshold_bytes],
            /*adaptive_aggregator_disable_thaw_=*/settings[Setting::adaptive_aggregator_disable_thaw],
            /*adaptive_aggregator_combine_arg_min_max_=*/settings[Setting::adaptive_aggregator_combine_arg_min_max],
            /*use_aggregation_memory_tracker_=*/settings[Setting::use_aggregation_memory_tracker]);

        auto merge_threads = settings[Setting::max_threads];
        auto temporary_data_merge_threads = settings[Setting::aggregation_memory_efficient_merge_threads]
            ? static_cast<size_t>(settings[Setting::aggregation_memory_efficient_merge_threads])
            : static_cast<size_t>(settings[Setting::max_threads]);

        auto aggregating_step = std::make_unique<AggregatingStep>(
            plan.getCurrentHeader(),
            std::move(params),
            /*grouping_sets_params_=*/GroupingSetsParamsList{},
            /*final_=*/true,
            /*max_block_size_=*/settings[Setting::max_block_size],
            /*aggregation_in_order_max_block_bytes_=*/settings[Setting::aggregation_in_order_max_block_bytes],
            /*merge_threads_=*/merge_threads,
            /*temporary_data_merge_threads_=*/temporary_data_merge_threads,
            /*storage_has_evenly_distributed_read_=*/false,
            /*group_by_use_nulls_=*/false,
            /*sort_description_for_merging_=*/SortDescription{},
            /*group_by_sort_description_=*/SortDescription{},
            /*should_produce_results_in_order_of_bucket_number_=*/false,
            /*memory_bound_merging_of_aggregation_results_enabled_=*/false,
            /*explicit_sorting_required_for_aggregation_in_order_=*/false);
        plan.addStep(std::move(aggregating_step));

        /// Rename aggregate columns back to original names and project only needed columns.
        {
            const auto & agg_header = plan.getCurrentHeader();
            ActionsDAG rename_dag(plan.getCurrentHeader()->getColumnsWithTypeAndName());
            const auto & inputs = rename_dag.getInputs();

            const ActionsDAG::Node * row_index_node = nullptr;
            const ActionsDAG::Node * filter_node = nullptr;
            if (filter_is_packed)
            {
                /// The lower 64 bits are the row index and, in the lowest bit, the value of the predicates.
                const auto * packed_node = inputs[agg_header->getPositionByName(max_packed_name)];
                if (!WhichDataType(packed_node->result_type).isUInt64())
                {
                    auto mask_type = std::make_shared<DataTypeUInt128>();
                    const auto * mask = &rename_dag.addColumn(
                        mask_type->createColumnConst(0, Field(UInt128(std::numeric_limits<UInt64>::max()))), mask_type, "__lower_64_bits");
                    packed_node = &rename_dag.addFunction(FunctionFactory::instance().get("bitAnd", nullptr), {packed_node, mask}, {});
                    packed_node = &rename_dag.addFunction(FunctionFactory::instance().get("toUInt64", nullptr), {packed_node}, {});
                }

                row_index_node = shift_by_one(rename_dag, packed_node, "bitShiftRight");
                filter_node = shift_by_one(rename_dag, packed_node, "bitAnd");
                filter_node = &rename_dag.addFunction(FunctionFactory::instance().get("toUInt8", nullptr), {filter_node}, {});
            }
            else
            {
                row_index_node = inputs[agg_header->getPositionByName(argmax_row_index_name)];
                if (filter)
                    filter_node = inputs[agg_header->getPositionByName(argmax_filter_name)];
            }
            row_index_node = &rename_dag.addAlias(*row_index_node, "__global_row_index");

            auto & outputs = rename_dag.getOutputs();
            outputs.clear();
            outputs.push_back(row_index_node);
            if (filter_node)
            {
                filter_node = &rename_dag.addAlias(*filter_node, filter_column_name);
                outputs.push_back(filter_node);
            }
            /// `is_deleted` must be the last output, the filter below takes it from the back.
            if (!merging_params.is_deleted_column.empty())
            {
                const auto * is_deleted_node = inputs[agg_header->getPositionByName(argmax_is_deleted_name)];
                is_deleted_node = &rename_dag.addAlias(*is_deleted_node, merging_params.is_deleted_column);
                outputs.push_back(is_deleted_node);
            }

            plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(rename_dag)));
        }

        /// Filter out rows where is_deleted is set, and remove the column.
        if (!merging_params.is_deleted_column.empty())
        {
            ActionsDAG is_deleted_filter_dag(plan.getCurrentHeader()->getColumnsWithTypeAndName());
            auto not_func = FunctionFactory::instance().get("not", nullptr);
            const auto * not_node = &is_deleted_filter_dag.addFunction(not_func, {is_deleted_filter_dag.getOutputs().back()}, {});
            is_deleted_filter_dag.getOutputs().back() = not_node;
            plan.addStep(
                std::make_unique<FilterStep>(
                    plan.getCurrentHeader(), std::move(is_deleted_filter_dag), not_node->result_name, /*remove_filter_column=*/true));
        }

        /// Drop the rows that do not pass the predicates of the query, so that the other columns
        /// are read lazily only for the rows of the result.
        if (filter)
        {
            auto filter_step = std::make_unique<FilterStep>(
                plan.getCurrentHeader(),
                ActionsDAG(plan.getCurrentHeader()->getColumnsWithTypeAndName()),
                filter_column_name,
                /*remove_filter_column=*/true);
            filter_step->setStepDescription("Newest rows that pass the predicates");
            plan.addStep(std::move(filter_step));
        }
    }

    return plan;
}

void LazyReadReplacingFinalSource::work()
{
    auto & reading = shared_state->reading_step;
    chassert(reading);

    auto plan = buildPlanFromReadingStep(std::move(reading), metadata_snapshot, data, query_context, shared_state->filter.get());

    auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(query_context), BuildQueryPipelineSettings(query_context));

    auto pipe = QueryPipelineBuilder::getPipe(std::move(*builder), resources);
    pipe.resize(1);

    pipeline_output = pipe.getOutputPort(0);
    processors = Pipe::detachProcessors(std::move(pipe));
}

void LazyReadReplacingFinalSource::updatePipeline(PipelineUpdate & update)
{
    update.to_add = std::move(processors);

    inputs.emplace_back(pipeline_output->getHeader(), this);
    connect(*pipeline_output, inputs.back());
    inputs.back().setNeeded();

    /// We need to retag the processors in order to track their execution time correctly in EXPLAIN ANALYZE
    for (auto & processor : update.to_add)
        processor->inheritQueryPlanStepFromParent(*this, getQueryPlanStepGroup());
}

}
