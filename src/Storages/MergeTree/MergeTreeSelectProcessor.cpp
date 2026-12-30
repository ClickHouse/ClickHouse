#include <Storages/MergeTree/MergeTreeSelectProcessor.h>

#include <Columns/ColumnLazy.h>
#include <Columns/ColumnString.h>
#include <Columns/FilterDescription.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeUUID.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <city.h>
#include <Core/Settings.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryConditionCacheTimeConditions.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PredicateStatisticsLog.h>
#include <Interpreters/extractStringValueFilters.h>
#include <Processors/Chunk.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/TopKThresholdTracker.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeIndexReadResultPool.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>

#include <Common/OpenTelemetryTraceContext.h>
#include <Common/DateLUTImpl.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>

#include <base/memcmpSmall.h>

#include <boost/functional/hash.hpp>

namespace
{

/// Identifies which replica a span belongs to: the callbacks of the initiator-local replica run
/// on the initiator, so the host of the span alone is not enough.
struct ReplicaSpanIdentity
{
    size_t replica_num = 0;
    size_t replicas_count = 0;
    String stream_id;
};

template <typename Func>
struct TelemetryWrapper
{
    TelemetryWrapper(Func callback_, ProfileEvents::Event event_, std::string span_name_, ReplicaSpanIdentity identity_)
        : callback(std::move(callback_)), event(event_), span_name(std::move(span_name_)), identity(std::move(identity_))
    {
    }

    template <typename... Args>
    auto operator()(Args &&... args)
    {
        DB::OpenTelemetry::SpanHolder span(span_name);
        /// Attributes are built only for a traced query.
        if (span.isTraceEnabled())
        {
            span.addAttribute("clickhouse.replica_num", identity.replica_num);
            span.addAttribute("clickhouse.replicas_count", identity.replicas_count);
            span.addAttributeIfNotEmpty("clickhouse.stream_id", identity.stream_id);
        }
        DB::ProfileEventTimeIncrement<DB::Time::Microseconds> increment(event);
        return callback(std::forward<Args>(args)...);
    }

private:
    Func callback;
    ProfileEvents::Event event;
    std::string span_name;
    ReplicaSpanIdentity identity;
};

}

namespace ProfileEvents
{
extern const Event ParallelReplicasAnnouncementMicroseconds;
extern const Event ParallelReplicasReadRequestMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool apply_string_filters_during_scan;
    extern const SettingsUInt64 predicate_statistics_sample_rate;
}

namespace ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}

ParallelReadingExtension::ParallelReadingExtension(
    MergeTreeAllRangesCallback all_callback_,
    MergeTreeReadTaskCallback callback_,
    size_t number_of_current_replica_,
    size_t total_nodes_count_,
    String stream_id_)
    : number_of_current_replica(number_of_current_replica_)
    , total_nodes_count(total_nodes_count_)
    , stream_id(std::move(stream_id_))
{
    ReplicaSpanIdentity identity{.replica_num = number_of_current_replica, .replicas_count = total_nodes_count, .stream_id = stream_id};

    all_callback = TelemetryWrapper<MergeTreeAllRangesCallback>{
        std::move(all_callback_), ProfileEvents::ParallelReplicasAnnouncementMicroseconds, "ParallelReplicasAnnouncement", identity};

    callback = TelemetryWrapper<MergeTreeReadTaskCallback>{
        std::move(callback_), ProfileEvents::ParallelReplicasReadRequestMicroseconds, "ParallelReplicasReadRequest", std::move(identity)};
}

std::optional<InitialAllRangesAnnouncementResponse> ParallelReadingExtension::sendInitialRequest(
    CoordinationMode mode,
    RangesInDataPartsDescription description,
    size_t mark_segment_size,
    size_t min_marks_per_request,
    bool wants_analyzed_ranges) const
{
    return all_callback(InitialAllRangesAnnouncement{
        mode, std::move(description), number_of_current_replica, mark_segment_size, min_marks_per_request, stream_id, wants_analyzed_ranges});
}

std::optional<ParallelReadResponse> ParallelReadingExtension::sendReadRequest(
    CoordinationMode mode, size_t min_marks_per_request) const
{
    return callback(ParallelReadRequest{mode, number_of_current_replica, min_marks_per_request, {}, stream_id});
}

std::optional<ParallelReadResponse> ParallelReadingExtension::sendReadInOrderRequest(
    CoordinationMode mode, size_t min_marks_per_request, const RangesInDataPartsDescription & description) const
{
    return callback(ParallelReadRequest{mode, number_of_current_replica, min_marks_per_request, description, stream_id});
}

MergeTreeIndexBuildContext::MergeTreeIndexBuildContext(
    RangesByIndex read_ranges_,
    ProjectionRangesByIndex projection_read_ranges_,
    MergeTreeIndexReadResultPoolPtr index_reader_pool_,
    PartRemainingMarks part_remaining_marks_)
    : read_ranges(std::move(read_ranges_))
    , projection_read_ranges(std::move(projection_read_ranges_))
    , index_reader_pool(std::move(index_reader_pool_))
    , part_remaining_marks(std::move(part_remaining_marks_))
{
    chassert(index_reader_pool);
}

void MergeTreeIndexBuildContext::addAnalyzedReadRanges(size_t part_index, const MarkRanges & ranges)
{
    auto & part_ranges = read_ranges.at(part_index).ranges;
    if (parts_with_analyzed_ranges.insert(part_index).second)
        part_ranges.clear();

    part_ranges.insert(part_ranges.end(), ranges.begin(), ranges.end());
    std::sort(part_ranges.begin(), part_ranges.end());

    /// Merge adjacent ranges, as `optimizeRanges` in `RangesInPatchParts.cpp` does.
    MarkRanges merged;
    for (const auto & range : part_ranges)
    {
        if (!merged.empty() && merged.back().end >= range.begin)
            merged.back().end = std::max(merged.back().end, range.end);
        else
            merged.push_back(range);
    }
    part_ranges = std::move(merged);
}

void MergeTreeIndexBuildContext::setPartsEvaluatedPerTask(const RangesInDataParts & parts)
{
    for (const auto & part : parts)
    {
        auto it = parts_evaluated_per_task.find(part.part_index_in_query);
        if (it != parts_evaluated_per_task.end())
            std::call_once(it->second->decided, [&] { it->second->per_task = true; });
    }
}

MergeTreeIndexReadResultPtr MergeTreeIndexBuildContext::getPreparedIndexReadResult(const MergeTreeReadTask & task) const
{
    const size_t part_index = task.getInfo().part_index_in_query;
    const auto & skip_input = read_ranges.at(part_index);
    auto & remaining_marks = part_remaining_marks.at(part_index).value;
    /// When the last task of the part is done with the marks it reads, the result of the part, if any, is released.
    const size_t task_marks = task.getNumMarksToRead();
    const auto release_task_marks = [&]
    {
        if (remaining_marks.fetch_sub(task_marks, std::memory_order_acq_rel) == task_marks)
            index_reader_pool->clear(part_index);
    };

    bool evaluate_for_task = evaluate_skip_indexes_per_task;
    if (evaluate_for_task && min_marks_to_evaluate_skip_indexes_per_task)
    {
        auto & part = *parts_evaluated_per_task.at(part_index);
        std::call_once(part.decided, [&] { part.per_task = task_marks >= min_marks_to_evaluate_skip_indexes_per_task; });
        evaluate_for_task = part.per_task;
    }

    if (evaluate_for_task)
    {
        const auto & alter_conversions = task.getInfo().alter_conversions;
        auto result = index_reader_pool->buildSkipIndexReadResult(
            task.getInfo().data_part_info,
            SkipIndexReadInput{task.getMarkRanges(), skip_input.read_hints, skip_input.part_starting_offset_in_query},
            task.getMainReader().getStorageSnapshot()->metadata,
            alter_conversions->getColumnsInvalidatingIndexes(),
            alter_conversions->getValueUpdatedColumns(),
            task.getSkipIndexReaders());
        release_task_marks();
        return result;
    }

    auto it = projection_read_ranges.find(part_index);
    static RangesInDataParts empty_parts_ranges;
    const auto & projection_parts_ranges = it != projection_read_ranges.end() ? it->second : empty_parts_ranges;

    const auto & storage_snapshot = task.getMainReader().getStorageSnapshot();
    const auto all_updated_columns = task.getInfo().alter_conversions->getColumnsInvalidatingIndexes();
    const auto & value_updated_columns = task.getInfo().alter_conversions->getValueUpdatedColumns();
    auto index_read_result = index_reader_pool->getOrBuildIndexReadResult(
        part_index, task.getInfo().data_part_info, skip_input, projection_parts_ranges, storage_snapshot->metadata, all_updated_columns, value_updated_columns);

    /// Atomically subtract the number of marks this task will read from the total remaining marks. If the
    /// remaining marks after subtraction reach zero, this is the last task for the part, and we can trigger
    /// cleanup of any per-part cached resources (e.g., skip index read result or projection index bitmaps).
    release_task_marks();

    return index_read_result;
}

/// A mark that the primary key skips against the top-K threshold has all its rows beyond the threshold, so the
/// `__topKFilter` would have dropped all of them. With the filter as a conjunct of the PREWHERE, the mark does not
/// match the PREWHERE either, and the query condition cache entry of the PREWHERE is salted with the top-K plan
/// (see `MergeTreeSelectProcessor::read`), so it is only reused by the same plan over the same parts.
static bool prewhereFiltersByTopKThreshold(const PrewhereInfoPtr & prewhere_info, const MergeTreeReaderSettings & reader_settings)
{
    if (!prewhere_info || !reader_settings.query_condition_cache_top_k_salt)
        return false;

    const ActionsDAG::Node * output = nullptr;
    for (const auto * node : prewhere_info->prewhere_actions.getOutputs())
    {
        if (node->result_name == prewhere_info->prewhere_column_name)
        {
            output = node;
            break;
        }
    }
    if (!output || !VirtualColumnUtils::isDeterministicAllowingTopKFilter(output))
        return false;

    auto is_top_k_filter = [](const ActionsDAG::Node * node)
    {
        return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "__topKFilter";
    };
    if (is_top_k_filter(output))
        return true;
    if (output->type != ActionsDAG::ActionType::FUNCTION || output->function_base->getName() != "and")
        return false;
    return std::ranges::any_of(output->children, is_top_k_filter);
}

/// Determine the condition under which PREWHERE-filtered granules can be recorded in the query
/// condition cache. A deterministic PREWHERE condition is cached under its own hash. A condition
/// that is non-deterministic only because of folded current-time constants (e.g.
/// `time >= now() - INTERVAL 10 DAY`) is cached under the hash of the deterministic condition
/// derived by rounding the constants onto a time grid (issue #115504). Since this is a write
/// side, the rounding must *strengthen* the condition: "PREWHERE matched no rows of this granule"
/// then implies "the derived condition matches no rows of this granule". The consult side in
/// MergeTreeDataSelectExecutor::filterPartsByQueryConditionCache probes the weakened variant.
std::optional<std::pair<UInt64, String>> MergeTreeSelectProcessor::getPrewhereConditionForQueryConditionCache(
    const PrewhereInfoPtr & prewhere_info, const MergeTreeReaderSettings & reader_settings)
{
    std::optional<std::pair<UInt64, String>> result;
    if (!prewhere_info || !reader_settings.use_query_condition_cache)
        return result;

    for (const auto * output : prewhere_info->prewhere_actions.getOutputs())
    {
        if (output->result_name == prewhere_info->prewhere_column_name)
        {
            if (VirtualColumnUtils::isDeterministic(output))
            {
                result.emplace(
                    queryConditionCacheHash(output->getHash(), reader_settings.query_condition_cache_settings_salt),
                    prewhere_info->prewhere_actions.getNames()[0]);
                break;
            }

            /// A TopK read composes the dynamic `__topKFilter` into the PREWHERE, so the
            /// granules it drops depend on the running threshold. They can still be
            /// recorded: for a fixed plan and data the threshold only tightens, so a
            /// granule with no surviving rows has no row that could have reached the
            /// final top-N. The entry is keyed with the TopK plan salt (mirroring the
            /// WHERE write path in `updateQueryConditionCache` and the consult in
            /// `filterPartsByQueryConditionCache`), so only the same TopK plan, part set,
            /// and post-PREWHERE predicate ever reuses it. The consult side salts every
            /// non-deterministic PREWHERE of a TopK read, so do the same here, also for a
            /// condition involving the current time. The latter never contains `__topKFilter`
            /// (see `deriveDeterministicTimeCondition`), so its granule drops do not depend on
            /// the running threshold.
            const auto & top_k_salt = reader_settings.query_condition_cache_top_k_salt;
            std::optional<std::pair<UInt64, String>> condition;
            if (top_k_salt && VirtualColumnUtils::isDeterministicAllowingTopKFilter(output))
            {
                condition.emplace(output->getHash(), prewhere_info->prewhere_actions.getNames()[0]);
            }
            else if (reader_settings.use_query_condition_cache_for_time_conditions)
            {
                if (auto derived = deriveDeterministicTimeCondition(
                        output,
                        TimeConditionRounding::Strengthen,
                        reader_settings.query_condition_cache_time_condition_grid_factor,
                        time(nullptr)))
                    condition.emplace(derived->hash, derived->condition);
            }

            if (condition && top_k_salt)
            {
                /// `size_t` (not `UInt64`) so `boost::hash_combine` binds on platforms where
                /// they differ (e.g. Apple, where `size_t` is `unsigned long` but `UInt64` is
                /// `unsigned long long`).
                size_t condition_hash = queryConditionCacheHash(condition->first, reader_settings.query_condition_cache_settings_salt);
                boost::hash_combine(condition_hash, *top_k_salt);
                result.emplace(condition_hash, std::move(condition->second));
            }
            else if (condition)
            {
                result.emplace(
                    queryConditionCacheHash(condition->first, reader_settings.query_condition_cache_settings_salt),
                    std::move(condition->second));
            }
            break;
        }
    }
    return result;
}

MergeTreeSelectProcessor::MergeTreeSelectProcessor(
    MergeTreeReadPoolPtr pool_,
    MergeTreeSelectAlgorithmPtr algorithm_,
    const FilterDAGInfoPtr & row_level_filter_,
    const PrewhereInfoPtr & prewhere_info_,
    const IndexReadTasks & index_read_tasks_,
    const ExpressionActionsSettings & actions_settings_,
    const MergeTreeReaderSettings & reader_settings_,
    MergeTreeIndexBuildContextPtr merge_tree_index_build_context_,
    LazyMaterializingRowsPtr lazy_materializing_rows_)
    : pool(std::move(pool_))
    , algorithm(std::move(algorithm_))
    , row_level_filter(row_level_filter_)
    , prewhere_info(prewhere_info_)
    , actions_settings(actions_settings_)
    , prewhere_actions(getPrewhereActions(
          row_level_filter,
          prewhere_info,
          index_read_tasks_,
          actions_settings,
          reader_settings_.enable_multiple_prewhere_read_steps,
          reader_settings_.force_short_circuit_execution,
          reader_settings_.read_ahead_prewhere_columns))
    , reader_settings(reader_settings_)
    , prewhere_filters_by_top_k_threshold(prewhereFiltersByTopKThreshold(prewhere_info, reader_settings))
    , result_header(transformHeader(pool->getHeader(), row_level_filter, prewhere_info))
    , merge_tree_index_build_context(std::move(merge_tree_index_build_context_))
    , lazy_materializing_rows(std::move(lazy_materializing_rows_))
{
    for (const auto & step : prewhere_actions.steps)
        if (step->actions)
            set_spillables.add(step->actions->getActionsDAG());

    if (prewhere_info && reader_settings.use_query_condition_cache)
    {
        prewhere_condition_for_query_condition_cache = getPrewhereConditionForQueryConditionCache(prewhere_info, reader_settings);

        /// Only a read step of its own evaluates the query conjuncts apart from the runtime filter, see `MergeTreeReadersChain`.
        if (!prewhere_condition_for_query_condition_cache && reader_settings.query_condition_cache_key_for_runtime_filtered_prewhere
            && std::ranges::any_of(prewhere_actions.steps, [](const auto & step) { return step->type == PrewhereExprStep::Filter && step->is_query_prewhere; }))
        {
            prewhere_condition_for_query_condition_cache = reader_settings.query_condition_cache_key_for_runtime_filtered_prewhere;
            prewhere_query_condition_cache_records_dropped_marks = true;
        }
    }

    if (const auto & top_k_final_threshold = reader_settings.query_condition_cache_top_k_final_threshold;
        top_k_final_threshold && prewhere_filters_by_top_k_threshold && prewhere_condition_for_query_condition_cache)
        top_k_column_position = result_header.findPositionByName(top_k_final_threshold->column_name);

    bool has_prewhere_actions_steps = !prewhere_actions.steps.empty();
    if (has_prewhere_actions_steps)
        LOG_TEST(log, "PREWHERE condition was split into {} steps", prewhere_actions.steps.size());

    if (prewhere_info || has_prewhere_actions_steps)
        LOG_TEST(log, "PREWHERE conditions: {}, Original PREWHERE DAG:\n{}\nPREWHERE actions:\n{}",
            has_prewhere_actions_steps ? prewhere_actions.dumpConditions() : std::string("<nullptr>"),
            prewhere_info ? prewhere_info->prewhere_actions.dumpDAG() : std::string("<nullptr>"),
            has_prewhere_actions_steps ? prewhere_actions.dump() : std::string("<nullptr>"));
}

bool MergeTreeSelectProcessor::readsCountedRows() const
{
    /// After a main read from a projection, the granules of the parent part are read here for the first time.
    return lazy_materializing_rows && !lazy_materializing_rows->projection_parts_by_parent_part_offsets;
}

String MergeTreeSelectProcessor::getName() const
{
    return fmt::format("MergeTreeSelect(pool: {}, algorithm: {})", pool->getName(), algorithm->getName());
}

/// Inserts the steps that read the virtual columns of indexes, each right before the first step that uses them,
/// so that an index is read only for the rows that passed the preceding steps. Columns that no step uses are read last.
/// Those must be separate steps, one per index, because index readers cannot read physical columns from table.
static void addIndexReadSteps(PrewhereExprSteps & steps, const IndexReadTasks & index_read_tasks, const ExpressionActionsSettings & actions_settings)
{
    if (index_read_tasks.empty())
        return;

    /// Virtual column of an index -> position of the first step that uses it.
    /// Columns that no step uses are read after the last step.
    std::unordered_map<String, size_t> first_step_using_column;
    for (const auto & [_, index_task] : index_read_tasks)
    {
        for (const auto & column : index_task.columns)
            first_step_using_column.emplace(column.name, steps.size());
    }

    for (size_t i = 0; i < steps.size(); ++i)
    {
        Names required_columns = steps[i]->actions
            ? steps[i]->actions->getActionsDAG().getRequiredColumnsNames()
            : Names{steps[i]->filter_column_name};

        for (const auto & name : required_columns)
        {
            if (auto it = first_step_using_column.find(name); it != first_step_using_column.end())
                it->second = std::min(it->second, i);
        }
    }

    /// Position of the first step that uses the columns -> columns to read, one element per index read task.
    std::vector<std::vector<NamesAndTypesList>> columns_to_read_by_step(steps.size() + 1, std::vector<NamesAndTypesList>(index_read_tasks.size()));

    size_t task_idx = 0;
    for (const auto & [_, index_task] : index_read_tasks)
    {
        for (const auto & column : index_task.columns)
        {
            size_t first_step_pos = first_step_using_column.at(column.name);
            columns_to_read_by_step[first_step_pos][task_idx].emplace_back(column.name, column.type);
        }

        ++task_idx;
    }

    PrewhereExprSteps result;

    for (size_t i = 0; i <= steps.size(); ++i)
    {
        for (const auto & columns : columns_to_read_by_step[i])
        {
            if (columns.empty())
                continue;

            auto index_read_step = std::make_shared<PrewhereExprStep>();
            index_read_step->type = PrewhereExprStep::None;
            index_read_step->actions = std::make_shared<ExpressionActions>(ActionsDAG(columns), actions_settings);
            index_read_step->perform_alter_conversions = true;
            result.push_back(std::move(index_read_step));
        }

        if (i < steps.size())
            result.push_back(std::move(steps[i]));
    }

    steps = std::move(result);
}

PrewhereExprInfo MergeTreeSelectProcessor::getPrewhereActions(
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info,
    const IndexReadTasks & index_read_tasks,
    const ExpressionActionsSettings & actions_settings,
    bool enable_multiple_prewhere_read_steps,
    bool force_short_circuit_execution,
    bool read_ahead_prewhere_columns)
{
    PrewhereExprInfo prewhere_actions;

    if (row_level_filter)
    {
        PrewhereExprStep row_level_filter_step
        {
            .type = PrewhereExprStep::Filter,
            .actions = std::make_shared<ExpressionActions>(row_level_filter->actions.clone(), actions_settings),
            .filter_column_name = row_level_filter->column_name,
            .remove_filter_column = row_level_filter->do_remove_column,
            .need_filter = true,
            .perform_alter_conversions = true,
            .columns_overwritten_by_chain = {},
            .mutation_version = std::nullopt,
        };

        prewhere_actions.steps.emplace_back(std::make_shared<PrewhereExprStep>(std::move(row_level_filter_step)));
    }

    if (prewhere_info &&
        (!enable_multiple_prewhere_read_steps || !tryBuildPrewhereSteps(prewhere_info, actions_settings, prewhere_actions, force_short_circuit_execution, read_ahead_prewhere_columns, &index_read_tasks)))
    {
        const bool prewhere_is_entirely_query_predicate
            = prewhereIsEntirelyQueryPredicate(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name);

        PrewhereExprStep prewhere_step
        {
            .type = PrewhereExprStep::Filter,
            .actions = std::make_shared<ExpressionActions>(prewhere_info->prewhere_actions.clone(), actions_settings),
            .filter_column_name = prewhere_info->prewhere_column_name,
            .remove_filter_column = prewhere_info->remove_prewhere_column,
            .need_filter = prewhere_info->need_filter,
            .perform_alter_conversions = true,
            .columns_overwritten_by_chain = {},
            .mutation_version = std::nullopt,
            /// A single fused step cannot separate the user predicate from a synthesized dynamic filter, so it
            /// is counted only when it is entirely a user query predicate. A step that carries a dynamic filter
            /// -- solely (`ORDER BY ... LIMIT` top-K or a join runtime filter) or mixed with a user predicate --
            /// reports nothing, rather than attributing the dynamic filter's rejections to PREWHERE.
            .is_query_prewhere = prewhere_is_entirely_query_predicate,
            .is_synthesized_dynamic_filter = !prewhere_is_entirely_query_predicate,
        };

        prewhere_actions.steps.emplace_back(std::make_shared<PrewhereExprStep>(std::move(prewhere_step)));
    }

    addIndexReadSteps(prewhere_actions.steps, index_read_tasks, actions_settings);
    return prewhere_actions;
}

StringValueFiltersPtr MergeTreeSelectProcessor::getStringValueFilters(
    const PrewhereInfoPtr & prewhere_info, const FilterDAGInfoPtr & row_level_filter, bool has_patch_parts, const Settings & settings)
{
    /// The readers check every value of the corresponding String columns and read non-matching values as empty strings.
    /// This is allowed only when PREWHERE is guaranteed to filter out the non-matching rows (`need_filter`),
    /// so that the replaced values can never appear in the query result.
    if (!settings[Setting::apply_string_filters_during_scan] || !prewhere_info || !prewhere_info->need_filter)
        return nullptr;

    /// Patches are applied to the rows matched by their sorting key values, which must not be substituted.
    if (has_patch_parts)
        return nullptr;

    return extractStringValueFilters(
        prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, row_level_filter ? &row_level_filter->actions : nullptr);
}

ChunkAndProgress
MergeTreeSelectProcessor::readCurrentTask(MergeTreeReadTask & current_task, IMergeTreeSelectAlgorithm & task_algorithm) const
{
    if (!current_task.getReadersChain().isInitialized())
    {
        auto index_read_result = current_task.readIndexes(merge_tree_index_build_context);
        current_task.initializeReadersChain(
            prewhere_actions, std::move(index_read_result), lazy_materializing_rows,
            read_steps_performance_counters, reader_settings.collect_predicate_statistics);
    }

    auto res = task_algorithm.readFromTask(current_task);

    /// Loaded after the PREWHERE of the block ran, so a block filtered without the rows equal to the threshold is never recorded.
    const auto & rows_equal_to_threshold_dropped = reader_settings.top_k_filter_rows_equal_to_threshold_dropped;
    const bool record_in_query_condition_cache = reader_settings.use_query_condition_cache
        && (!rows_equal_to_threshold_dropped || !rows_equal_to_threshold_dropped->load(std::memory_order_relaxed));

    if (res.row_count)
    {
        /// Reorder the columns according to result_header
        Columns ordered_columns;
        ordered_columns.reserve(result_header.columns());
        for (size_t i = 0; i < result_header.columns(); ++i)
        {
            auto name = result_header.getByPosition(i).name;
            ordered_columns.push_back(res.block.getByName(name).column);
        }

        auto chunk = Chunk(ordered_columns, res.row_count);
        const auto & data_part_info = current_task.getInfo().data_part_info;

        if (add_part_level)
            chunk.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(data_part_info->getPartInfo().level));

        const UUID query_condition_cache_table_id = getQueryConditionCacheTableUUID(*data_part_info);
        if (record_in_query_condition_cache && query_condition_cache_table_id != UUIDHelpers::Nil)
        {
            /// The attached marks let the downstream FilterTransform record WHERE-filtered marks
            /// into the QueryConditionCache. Skip attaching them when on-fly mutations run ahead of
            /// the filter, otherwise a mutation-filtered mark would poison the cache for a later
            /// apply_mutations_on_fly = 0 query.
            if (!current_task.appliesMutationsBeforePrewhere())
            {
                String part_name
                    = data_part_info->isProjectionPart() ? fmt::format("{}:{}", data_part_info->getParentPartName(), data_part_info->getPartName()) : data_part_info->getPartName();
                chunk.getChunkInfos().add(std::make_shared<MarkRangesInfo>(
                    query_condition_cache_table_id,
                    part_name,
                    data_part_info->getIndexGranularity().getMarksCount(),
                    data_part_info->getIndexGranularity().hasFinalMark(),
                    res.read_mark_ranges));
            }

            /// Some rows survived PREWHERE, but individual granules within this batch may
            /// still have been fully filtered out. Record those granules immediately so that
            /// future queries can skip them without waiting for an entire batch to be zero.
            const auto & unmatched_marks
                = prewhere_query_condition_cache_records_dropped_marks ? res.prewhere_dropped_mark_ranges : res.unmatched_mark_ranges;
            if (prewhere_info && !unmatched_marks.empty()
                && !current_task.readersChainCanSkipMarksBeforePrewhere(prewhere_filters_by_top_k_threshold)
                && !current_task.appliesMutationsBeforePrewhere()
                && !row_level_filter)
                current_task.addPrewhereUnmatchedMarks(unmatched_marks);
        }

        return ChunkAndProgress{
            .chunk = std::move(chunk), .num_read_rows = res.num_read_rows, .num_read_bytes = res.num_read_bytes,
            .is_finished = false, .read_mark_ranges = std::move(res.read_mark_ranges),
            .result_rows_per_mark = std::move(res.result_rows_per_mark)};
    }

    /// Suppress PREWHERE attribution when a reader earlier in the chain (skip-index or projection-index)
    /// can skip whole marks before PREWHERE evaluates them. In that case `res.read_mark_ranges` may
    /// include marks that were filtered by the index, and recording them under the PREWHERE predicate's
    /// hash would poison the QueryConditionCache: later queries that share the same PREWHERE predicate
    /// hash would skip those marks even though the predicate alone matches their rows. See Issue #104781.
    /// On-fly mutations and patch parts filter rows ahead of PREWHERE for the same reason. A row-level
    /// security filter is also prepended before PREWHERE (getPrewhereActions), yet this write keys only
    /// on the query PREWHERE hash, so a mark hidden by a row policy would be wrongly attributed to the
    /// PREWHERE predicate and read by a later query without that policy.
    if (record_in_query_condition_cache && prewhere_info
        && !current_task.readersChainCanSkipMarksBeforePrewhere(prewhere_filters_by_top_k_threshold)
        && !current_task.appliesMutationsBeforePrewhere()
        && !row_level_filter)
        current_task.addPrewhereUnmatchedMarks(
            prewhere_query_condition_cache_records_dropped_marks ? res.prewhere_dropped_mark_ranges : res.read_mark_ranges);

    return {Chunk(), res.num_read_rows, res.num_read_bytes, false, std::move(res.read_mark_ranges), {}};
}

void MergeTreeSelectProcessor::setQueryConditionCacheSink(
    QueryConditionCacheSinkPtr sink, const UUID & table_uuid, std::optional<std::pair<UInt64, String>> prewhere_condition)
{
    query_condition_cache_sink = std::move(sink);
    query_condition_cache_table_uuid = table_uuid;
    prewhere_condition_for_query_condition_cache = std::move(prewhere_condition);
    prewhere_query_condition_cache_records_dropped_marks = false;
}

UUID MergeTreeSelectProcessor::getQueryConditionCacheTableUUID(const IMergeTreeDataPartInfoForReader & data_part_info) const
{
    if (auto data_part = data_part_info.getDataPart())
        return data_part->storage.getStorageID().uuid;
    return query_condition_cache_table_uuid;
}

void MergeTreeSelectProcessor::setVirtualRowConversions(
    ExpressionActionsPtr virtual_row_conversions_, Block pk_block_header_, bool read_in_reverse_order_)
{
    virtual_row_conversions = std::move(virtual_row_conversions_);
    pk_block_header = std::move(pk_block_header_);
    read_in_reverse_order = read_in_reverse_order_;
}

ChunkAndProgress MergeTreeSelectProcessor::buildVirtualRowFromIndex(
    const MergeTreeReadTask & current_task, const MarkRanges & read_mark_ranges) const
{
    if (!virtual_row_conversions || read_mark_ranges.empty())
        return {};

    const auto & data_part_info = current_task.getInfo().data_part_info;
    const auto & index = data_part_info->getIndexPtr();

    /// Forward order: the source will next produce data starting at back().end.
    /// Reverse order: MergeTreeInReverseOrderSelectAlgorithm returns chunks in reverse.
    /// After returning a chunk from marks [a, b), the next chunk covers earlier marks ending at a.
    /// So front().begin is the boundary of the next output.
    size_t next_mark = read_in_reverse_order
        ? read_mark_ranges.front().begin
        : read_mark_ranges.back().end;

    size_t num_pk_columns = pk_block_header.columns();
    if (index->size() < num_pk_columns)
        return {};

    bool has_value = std::ranges::all_of(*index, [&](const auto & col) { return col->size() > next_mark; });
    if (!has_value)
        return {};

    ColumnsWithTypeAndName pk_columns;
    pk_columns.reserve(num_pk_columns);
    for (size_t j = 0; j < num_pk_columns; ++j)
    {
        const auto & header_col = pk_block_header.getByPosition(j);
        auto column = header_col.column->cloneEmpty();
        column->insert((*(*index)[j])[next_mark]);
        pk_columns.push_back({std::move(column), header_col.type, header_col.name});
    }
    Block pk_block(std::move(pk_columns));

    Columns empty_columns;
    empty_columns.reserve(result_header.columns());
    for (size_t i = 0; i < result_header.columns(); ++i)
        empty_columns.push_back(result_header.getByPosition(i).type->createColumn()->cloneEmpty());

    Chunk chunk(std::move(empty_columns), 0);
    auto part_level = data_part_info->getPartInfo().level;
    chunk.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(part_level, pk_block, virtual_row_conversions));

    return {std::move(chunk), 0, 0, false, {}, {}};
}

ChunkAndProgress MergeTreeSelectProcessor::read()
{
    if (pending_virtual_row)
    {
        auto result = std::move(*pending_virtual_row);
        pending_virtual_row.reset();
        return result;
    }

    while (!is_cancelled)
    {
        try
        {
            if (!task || algorithm->needNewTask(*task))
            {
                /// Update the query condition cache for filters in PREWHERE stage.
                /// Skip the write when a reader earlier in the chain (skip-index or projection-index)
                /// could have filtered marks before PREWHERE saw them, to avoid attributing those
                /// marks to the PREWHERE predicate hash. See Issue #104781.
                /// On-fly mutations and patch parts filter rows ahead of PREWHERE for the same reason.
                /// A row-level security filter is also prepended before PREWHERE, yet this write keys
                /// only on the query PREWHERE hash, so a mark hidden by a row policy must not be attributed
                /// to the PREWHERE predicate (a later query without the policy would skip rows it should see).
                if (reader_settings.use_query_condition_cache && task && prewhere_info
                    && prewhere_condition_for_query_condition_cache
                    && !task->readersChainCanSkipMarksBeforePrewhere(prewhere_filters_by_top_k_threshold)
                    && !task->appliesMutationsBeforePrewhere()
                    && !row_level_filter
                    && getQueryConditionCacheTableUUID(*task->getInfo().data_part_info) != UUIDHelpers::Nil)
                {
                    QueryConditionCacheSinkPtr query_condition_cache = query_condition_cache_sink
                        ? query_condition_cache_sink
                        : Context::getGlobalContextInstance()->getQueryConditionCache();
                    const auto & data_part_info = task->getInfo().data_part_info;

                    String part_name = data_part_info->isProjectionPart()
                        ? fmt::format("{}:{}", data_part_info->getParentPartName(), data_part_info->getPartName())
                        : data_part_info->getPartName();
                    query_condition_cache->write(
                        getQueryConditionCacheTableUUID(*data_part_info),
                        part_name,
                        prewhere_condition_for_query_condition_cache->first,
                        prewhere_condition_for_query_condition_cache->second,
                        task->getPrewhereUnmatchedMarks(),
                        data_part_info->getIndexGranularity().getMarksCount(),
                        data_part_info->getIndexGranularity().hasFinalMark());
                }

                task = algorithm->getNewTask(*pool, task.get());
            }

            if (!task)
            {
                all_tasks_read = true;
                break;
            }

            /// QueryConditionCache needs the concrete part's storage id; skip for borrowed parts.
            if (storage_id.empty() && task->getInfo().data_part_info->getDataPart())
            {
                storage_id = task->getInfo().data_part_info->getDataPart()->storage.getStorageID();
                prewhere_step_offset = task->getInfo().mutation_steps.size();
            }
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
                break;
            throw;
        }

        auto result = readCurrentTask(*task, *algorithm);

        if (top_k_column_position && result.chunk.getNumRows())
            recordTopKBestValues(*task, result);

        /// Emit a virtual row update after each block, carrying the next mark's PK boundary.
        /// This allows MergingSortedTransform to reprioritize sources when:
        /// - PREWHERE filters all rows (merge gets updated position without actual data)
        /// - A downstream filter (WHERE, JOIN) removes all rows (virtual row passes through filters)
        if (virtual_row_conversions && !result.is_finished)
        {
            auto vrow = buildVirtualRowFromIndex(*task, result.read_mark_ranges);
            if (vrow.chunk)
                pending_virtual_row.emplace(std::move(vrow));
        }

        return result;
    }

    return {Chunk(), 0, 0, true, {}, {}};
}

MergeTreeSelectProcessor::~MergeTreeSelectProcessor()
{
    writeTopKQueryConditionCacheEntries();
}

/// The row of `[begin, end)` that sorts first, comparing unsigned bytes as `ColumnString::compareAt` does. Nothing sorts
/// before an empty string, so an ascending scan stops at the first one.
static size_t findTopKBestRowOfStrings(const ColumnString & column, size_t begin, size_t end, int direction)
{
    size_t best_row = begin;
    std::string_view best = column.getDataAt(begin);
    for (size_t row = begin + 1; row < end && !(direction > 0 && best.empty()); ++row)
    {
        std::string_view value = column.getDataAt(row);
        if (direction * memcmpSmallAllowOverflow15(
                reinterpret_cast<const UInt8 *>(value.data()), value.size(), reinterpret_cast<const UInt8 *>(best.data()), best.size()) < 0)
        {
            best = value;
            best_row = row;
        }
    }
    return best_row;
}

void MergeTreeSelectProcessor::giveUpTopKBestValues()
{
    top_k_gave_up = true;
    pending_top_k_granules.clear();
    auto & state = *reader_settings.query_condition_cache_top_k_final_threshold;
    state.stopped.store(true, std::memory_order_relaxed);
    state.reserved_payload_bytes.fetch_sub(std::exchange(reserved_top_k_bytes, 0), std::memory_order_relaxed);
}

void MergeTreeSelectProcessor::recordTopKBestValues(const MergeTreeReadTask & current_task, const ChunkAndProgress & result)
{
    auto & state = *reader_settings.query_condition_cache_top_k_final_threshold;
    const auto & rows_equal_to_threshold_dropped = reader_settings.top_k_filter_rows_equal_to_threshold_dropped;
    if (top_k_gave_up || state.stopped.load(std::memory_order_relaxed)
        || (rows_equal_to_threshold_dropped && rows_equal_to_threshold_dropped->load(std::memory_order_relaxed)))
        return;

    /// The guards of the PREWHERE writes to the query condition cache, see `read`.
    const auto & data_part_info = current_task.getInfo().data_part_info;
    if (!reader_settings.use_query_condition_cache || !data_part_info->getDataPart()
        || current_task.readersChainCanSkipMarksBeforePrewhere(prewhere_filters_by_top_k_threshold)
        || current_task.appliesMutationsBeforePrewhere() || row_level_filter)
        return;

    const auto & rows_per_mark = result.result_rows_per_mark;
    ColumnPtr column = result.chunk.getColumns()[*top_k_column_position];
    if (rows_per_mark.empty() || typeid_cast<const ColumnLazy *>(column.get()))
    {
        giveUpTopKBestValues();
        return;
    }

    column = column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
    const auto * string_column = typeid_cast<const ColumnString *>(column.get());
    if (!string_column && !canFindTopKBestRowOfNumbers(*column))
    {
        giveUpTopKBestValues();
        return;
    }

    String part_name = data_part_info->isProjectionPart()
        ? fmt::format("{}:{}", data_part_info->getParentPartName(), data_part_info->getPartName())
        : data_part_info->getPartName();
    const UUID table_uuid = data_part_info->getDataPart()->storage.getStorageID().uuid;
    if (pending_top_k_granules.empty() || pending_top_k_granules.back().part_name != part_name
        || pending_top_k_granules.back().table_uuid != table_uuid)
        pending_top_k_granules.push_back(PendingTopKGranules{
            .table_uuid = table_uuid,
            .part_name = std::move(part_name),
            .marks_count = data_part_info->getIndexGranularity().getMarksCount(),
            .has_final_mark = data_part_info->getIndexGranularity().hasFinalMark(),
            .marks = {},
            .best_values = column->cloneEmpty()});
    auto * pending = &pending_top_k_granules.back();

    const int direction = state.threshold_tracker->getDirection();
    size_t begin = 0;
    for (const auto & [mark, num_rows] : rows_per_mark)
    {
        const size_t end = begin + num_rows;
        std::optional<size_t> best_row;
        if (end <= column->size())
            best_row = string_column ? findTopKBestRowOfStrings(*string_column, begin, end, direction)
                                     : findTopKBestRowOfNumbers(*column, begin, end, direction);

        const size_t bytes = best_row ? sizeof(size_t) + column->byteSizeAt(*best_row) : 0;
        if (!best_row || state.reserved_payload_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes > state.max_payload_bytes)
        {
            if (best_row)
                state.reserved_payload_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            giveUpTopKBestValues();
            return;
        }
        reserved_top_k_bytes += bytes;

        if (!pending->marks.empty() && mark < pending->marks.back())
        {
            pending_top_k_granules.push_back(PendingTopKGranules{
                .table_uuid = pending->table_uuid,
                .part_name = pending->part_name,
                .marks_count = pending->marks_count,
                .has_final_mark = pending->has_final_mark,
                .marks = {},
                .best_values = column->cloneEmpty()});
            pending = &pending_top_k_granules.back();
        }

        pending->best_values->insertFrom(*column, *best_row);
        pending->marks.push_back(mark);
        begin = end;
    }

    if (begin != column->size())
        giveUpTopKBestValues();
}

void MergeTreeSelectProcessor::writeTopKQueryConditionCacheEntries() noexcept
{
    const auto & state = reader_settings.query_condition_cache_top_k_final_threshold;
    if (!state)
        return;
    state->reserved_payload_bytes.fetch_sub(std::exchange(reserved_top_k_bytes, 0), std::memory_order_relaxed);

    const auto & rows_equal_to_threshold_dropped = reader_settings.top_k_filter_rows_equal_to_threshold_dropped;
    if (pending_top_k_granules.empty() || !all_tasks_read || is_cancelled || top_k_gave_up
        || (rows_equal_to_threshold_dropped && rows_equal_to_threshold_dropped->load(std::memory_order_relaxed)))
        return;

    try
    {
        /// The threshold only tightens, so a granule whose rows all sort strictly beyond it holds no row of the result.
        /// A granule with a row equal to it stays: that row may tie-break into the result.
        const auto & tracker = *state->threshold_tracker;
        if (!tracker.isSet())
            return;

        auto global_context = Context::getGlobalContextInstance();
        auto query_condition_cache = global_context ? global_context->getQueryConditionCache() : nullptr;
        if (!query_condition_cache)
            return;

        for (const auto & entry : pending_top_k_granules)
        {
            /// A granule read in several slices is beyond only if all of them are.
            MarkRanges beyond;
            for (size_t i = 0; i < entry.marks.size();)
            {
                const size_t mark = entry.marks[i];
                bool is_beyond = true;
                for (; i < entry.marks.size() && entry.marks[i] == mark; ++i)
                    is_beyond = is_beyond && !tracker.isValueInsideThreshold((*entry.best_values)[i]);
                if (!is_beyond)
                    continue;
                if (!beyond.empty() && beyond.back().end == mark)
                    ++beyond.back().end;
                else
                    beyond.emplace_back(mark, mark + 1);
            }

            if (!beyond.empty())
                query_condition_cache->write(
                    entry.table_uuid,
                    entry.part_name,
                    prewhere_condition_for_query_condition_cache->first,
                    prewhere_condition_for_query_condition_cache->second,
                    beyond,
                    entry.marks_count,
                    entry.has_final_mark);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "While writing the TopK granules beyond the final threshold to the query condition cache");
    }
}

/// Cancels all internal operations for this select processor, including cancelling any ongoing index reads.
void MergeTreeSelectProcessor::cancel() noexcept
{
    is_cancelled = true;

    if (merge_tree_index_build_context)
        merge_tree_index_build_context->index_reader_pool->cancel();
}

Block MergeTreeSelectProcessor::transformHeader(
    Block block,
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info)
{
    auto transformed = SourceStepWithFilter::applyPrewhereActions(std::move(block), row_level_filter, prewhere_info);
    return transformed;
}

static String dumpStatistics(const ReadStepsPerformanceCounters & counters)
{
    WriteBufferFromOwnString out;
    const auto & index_counter = counters.getIndexCounter();
    if (index_counter)
        out << fmt::format("index step rows_read: {}, ", index_counter->rows_read.load());

    const auto & all_counters = counters.getCounters();
    for (size_t i = 0; i < all_counters.size(); ++i)
    {
        out << fmt::format("step {} rows_read: {} rows_passed: {}", i,
            all_counters[i]->rows_read.load(), all_counters[i]->rows_passed_filter.load());
        if (i + 1 < all_counters.size())
            out << ", ";
    }
    return out.str();
}

void MergeTreeSelectProcessor::logPredicateStatistics() const
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return;

    UInt64 sample_rate = query_context->getSettingsRef()[Setting::predicate_statistics_sample_rate];
    if (sample_rate == 0)
        return;

    if (sample_rate > 1)
    {
        auto qid = CurrentThread::getQueryId();
        if (CityHash_v1_0_2::CityHash64(qid.data(), qid.size()) % sample_rate != 0)
            return;
    }

    auto predicate_stats_log = query_context->getPredicateStatisticsLog();
    if (!predicate_stats_log)
        return;

    if (storage_id.database_name.empty())
        return;

    const auto & counters = read_steps_performance_counters.getCounters();
    std::vector<size_t> filter_step_indices;
    for (size_t i = 0; i < prewhere_actions.steps.size(); ++i)
    {
        const auto & step = *prewhere_actions.steps[i];
        if (step.type == PrewhereExprStep::Filter && !step.filter_column_name.empty() && step.actions)
            filter_step_indices.push_back(i);
    }

    if (filter_step_indices.empty())
        return;

    size_t first = prewhere_step_offset + filter_step_indices.front();
    size_t last = prewhere_step_offset + filter_step_indices.back();

    if (last >= counters.size() || !counters[first] || !counters[last])
        return;

    UInt64 whole_input = counters[first]->rows_read;
    UInt64 whole_passed = counters[last]->rows_passed_filter;

    if (whole_input == 0)
        return;

    Float64 whole_selectivity = static_cast<Float64>(whole_passed) / static_cast<Float64>(whole_input);

    time_t now = time(nullptr);
    UInt16 today = static_cast<UInt16>(DateLUT::instance().toDayNum(now));
    String query_id(CurrentThread::getQueryId());

    for (size_t step_i : filter_step_indices)
    {
        const auto & step = prewhere_actions.steps[step_i];
        size_t counter_i = prewhere_step_offset + step_i;

        if (counter_i >= counters.size() || !counters[counter_i] || !step->actions)
            continue;

        UInt64 input_rows = counters[counter_i]->rows_read.load();
        UInt64 passed_rows = counters[counter_i]->rows_passed_filter.load();

        if (input_rows == 0)
            continue;

        Float64 step_selectivity = static_cast<Float64>(passed_rows) / static_cast<Float64>(input_rows);

        predicate_stats_log->add([&](PredicateStatisticsLogElement & element)
        {
            element.event_date = today;
            element.event_time = now;
            element.database = storage_id.database_name;
            element.table = storage_id.table_name;
            element.query_id = query_id;
            element.predicate_expression = step->actions->getActionsDAG().dumpDAG();
            element.input_rows = input_rows;
            element.passed_rows = passed_rows;
            element.filter_selectivity = step_selectivity;
            element.total_input_rows = whole_input;
            element.total_passed_rows = whole_passed;
            element.total_selectivity = whole_selectivity;
        });
    }
}

void MergeTreeSelectProcessor::onFinish() const
{
    LOG_TEST(log, "Read steps statistics: {}", dumpStatistics(read_steps_performance_counters));
    logPredicateStatistics();
}

}
