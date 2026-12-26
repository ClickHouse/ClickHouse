#include <Storages/MergeTree/MergeTreeIndexReadResultPool.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Processors/TopKThresholdTracker.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Storages/MergeTree/MergeTreeReadPoolProjectionIndex.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/ConditionTemplate.h>

#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <algorithm>

namespace CurrentMetrics
{
    extern const Metric FilteringMarksWithSecondaryKeys;
}

namespace ProfileEvents
{
    extern const Event FilteringMarksWithSecondaryKeysMicroseconds;
    extern const Event SelectedMarks;
    extern const Event SkipIndexesOnDataReadEvaluatedMarks;
    extern const Event SkipIndexesOnDataReadEvaluatedMarksPerTask;
    extern const Event SelectedRanges;
    extern const Event RuntimeFilterGranulesConsidered;
    extern const Event RuntimeFilterGranulesDropped;
    extern const Event RuntimeFilterIndexReadResultRebuilds;
    extern const Event TopKGranulesSkippedByPrimaryKey;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
    extern const char slowdown_skip_index_read_result_build[];
    extern const char index_read_result_pause_before_runtime_filters[];
}

namespace
{

/// Index analysis may merge two selected ranges across a gap of up to `min_marks_for_seek` marks, because reading
/// the gap is cheaper than seeking past it, even when the gap lies between two input ranges. Here the result only
/// tells which marks of the input are selected, and the marks between two input ranges were excluded before
/// (for example, the exact ranges of the exact count optimization), so keep only the marks of the input.
/// Both sequences are sorted and non-intersecting.
MarkRanges intersectWithInput(const MarkRanges & ranges, const MarkRanges & input)
{
    MarkRanges res;
    const auto * input_it = input.begin();
    for (const auto & range : ranges)
    {
        while (input_it != input.end() && input_it->end <= range.begin)
            ++input_it;

        for (const auto * it = input_it; it != input.end() && it->begin < range.end; ++it)
        {
            MarkRange intersection(std::max(range.begin, it->begin), std::min(range.end, it->end));
            if (!res.empty() && res.back().end == intersection.begin)
                res.back().end = intersection.end;
            else
                res.push_back(intersection);
        }
    }
    return res;
}

}

MergeTreeSkipIndexReader::MergeTreeSkipIndexReader(
    UsefulSkipIndexes skip_indexes_,
    IndexReadTasks index_read_tasks_,
    ConditionTemplate<KeyCondition>::Ptr key_condition_rpn_template_,
    bool use_for_disjunctions_,
    MarkCachePtr mark_cache_,
    UncompressedCachePtr uncompressed_cache_,
    VectorSimilarityIndexCachePtr vector_similarity_index_cache_,
    MergeTreeReaderSettings reader_settings_,
    DynamicPredicateBuilder dynamic_predicate_builder_,
    bool prune_primary_key_,
    MergeTreeIndices dynamic_skip_indexes_,
    DynamicSkipIndexFilter dynamic_skip_index_filter_,
    ContextPtr context_,
    LoggerPtr log_)
    : skip_indexes(std::move(skip_indexes_))
    , index_read_tasks(std::move(index_read_tasks_))
    , key_condition_rpn_template(std::move(key_condition_rpn_template_))
    , use_for_disjunctions(use_for_disjunctions_)
    , mark_cache(std::move(mark_cache_))
    , uncompressed_cache(std::move(uncompressed_cache_))
    , vector_similarity_index_cache(std::move(vector_similarity_index_cache_))
    , reader_settings(std::move(reader_settings_))
    , dynamic_predicate_builder(std::move(dynamic_predicate_builder_))
    , prune_primary_key(prune_primary_key_)
    , dynamic_skip_indexes(std::move(dynamic_skip_indexes_))
    , dynamic_skip_index_filter(std::move(dynamic_skip_index_filter_))
    , context(std::move(context_))
    , log(std::move(log_))
{
}

void MergeTreeSkipIndexReader::setTopKPrimaryKeyPruning(size_t primary_key_column_position, TopKThresholdTrackerPtr tracker)
{
    top_k_primary_key_column_position = primary_key_column_position;
    top_k_threshold_tracker = std::move(tracker);
}

void MergeTreeSkipIndexReader::setGlobalRowIndexPruning(DynamicPredicateBuilder predicate_builder)
{
    global_row_index_predicate_builder = std::move(predicate_builder);

    /// An atom of the predicate is recognized as an atom on this key by the name of its argument, so the expression
    /// must be built exactly as `convertRuntimeFilterToKeyConditionDAG` builds it.
    auto uint64_type = make_intrusive<DataTypeUInt64>();
    ActionsDAG key_dag;
    const auto & part_offset = key_dag.addInput("_part_offset", uint64_type);
    const auto & part_starting_offset = key_dag.addInput("_part_starting_offset", uint64_type);
    const auto & global_row_index
        = key_dag.addFunction(FunctionFactory::instance().get("plus", context), {&part_offset, &part_starting_offset}, {});
    if (global_row_index.result_name != runtime_filter_global_row_index_node_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected name {} of the global row index key, expected {}",
            global_row_index.result_name, runtime_filter_global_row_index_node_name);
    key_dag.getOutputs() = {&global_row_index};

    global_row_index_key_expression = std::make_shared<ExpressionActions>(std::move(key_dag), ExpressionActionsSettings{});
}

PrefetchedSkipIndex::PrefetchedSkipIndex(String index_name_, std::unique_ptr<MergeTreeIndexReader> reader_)
    : index_name(std::move(index_name_))
    , reader(std::move(reader_))
{
}

PrefetchedSkipIndex::PrefetchedSkipIndex(PrefetchedSkipIndex &&) noexcept = default;
PrefetchedSkipIndex & PrefetchedSkipIndex::operator=(PrefetchedSkipIndex &&) noexcept = default;
PrefetchedSkipIndex::~PrefetchedSkipIndex() = default;

std::optional<PrefetchedSkipIndex> MergeTreeSkipIndexReader::prefetch(
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const SkipIndexReadInput & input,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns,
    Priority priority)
{
    if (is_cancelled || input.ranges.empty() || hasRuntimeFilters()
        || !canPrefetchIndex(prefetch_budget.get(), reader_settings, *part_info->getDataPartStorage()))
        return {};

    for (const auto & index_and_condition : skip_indexes.useful_indices)
    {
        const auto & index = index_and_condition.index;
        if (!MergeTreeDataSelectExecutor::canUseIndex(index, metadata_snapshot, all_updated_columns, value_updated_columns, context, &part_info->getSecondaryIndexColumnTypes()))
            continue;

        /// `filterMarksUsingIndex` passes over an index without a file.
        if (!index->getDeserializedFormat(*part_info, index->getFileName()))
            continue;

        if (index->isVectorSimilarityIndex())
            return {};

        auto reader = MergeTreeDataSelectExecutor::createSkipIndexReader(
            index, part_info, input.ranges, reader_settings, mark_cache.get(), uncompressed_cache.get(),
            vector_similarity_index_cache.get(), prefetch_budget.get());

        auto condition = index_and_condition.condition_template->generateForPart(*part_info);
        reader->prefetchBeginOfRange(input.ranges.front().begin / index->index.granularity, condition.get(), priority);
        return PrefetchedSkipIndex(index->index.name, std::move(reader));
    }

    return {};
}

size_t MergeTreeSkipIndexReader::getMaxGranularityOfPlainSkipIndexes() const
{
    if (skip_indexes.skip_index_for_top_k_filtering || top_k_primary_key_column_position || hasRuntimeFilters())
        return 0;
    size_t max_granularity = 0;
    for (const auto & index : skip_indexes.useful_indices)
    {
        /// An evaluation of a text index costs about the same over any ranges: it looks the tokens up in the dictionary
        /// of the whole part and may scan the dictionary for patterns. It skips that scan when the scan costs more than
        /// reading the rows of its ranges, which it usually does over the ranges of one task, losing the pruning.
        if (index.index->isTextIndex())
            return 0;
        max_granularity = std::max<size_t>(max_granularity, index.index->index.granularity);
    }
    return max_granularity;
}

bool MergeTreeSkipIndexReader::hasRuntimeFilters() const
{
    /// The dynamic predicate can prune only through the primary key, the global row index
    /// (`_part_starting_offset + _part_offset`) or the skip indexes on its keys (`dynamic_skip_indexes`).
    return (dynamic_predicate_builder && (prune_primary_key || !dynamic_skip_indexes.empty())) || global_row_index_predicate_builder;
}

bool MergeTreeSkipIndexReader::needsRebuildWithRuntimeFilters(const SkipIndexReadResult & result) const
{
    return result.built_before_runtime_filters && runtime_filters_ready && runtime_filters_ready()
        && std::ranges::find(result.granules_selected, true) != result.granules_selected.end();
}

SkipIndexReadResultPtr MergeTreeSkipIndexReader::read(
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const SkipIndexReadInput & input,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns,
    SkipIndexReadersOfPart * readers_of_part,
    PrefetchedSkipIndex * prefetched,
    const SkipIndexReadResult * result_before_runtime_filters)
{
    CurrentMetrics::Increment metric(CurrentMetrics::FilteringMarksWithSecondaryKeys);

    /// A build again starts from the granules that the result built before the JOIN runtime filters were ready selected,
    /// and only prunes them by the filters.
    MarkRanges ranges;
    if (result_before_runtime_filters)
    {
        const auto & selected = result_before_runtime_filters->granules_selected;
        for (size_t i = 0; i < selected.size(); ++i)
        {
            if (!selected[i])
                continue;
            const size_t mark = result_before_runtime_filters->first_mark + i;
            if (!ranges.empty() && ranges.back().end == mark)
                ++ranges.back().end;
            else
                ranges.emplace_back(mark, mark + 1);
        }
    }
    else
        ranges = input.ranges;
    size_t total_granules = ranges.getNumberOfMarks();
    /// A build again evaluates no skip index.
    if (!result_before_runtime_filters)
        ProfileEvents::increment(ProfileEvents::SkipIndexesOnDataReadEvaluatedMarks, total_granules);
    if (readers_of_part)
        ProfileEvents::increment(ProfileEvents::SkipIndexesOnDataReadEvaluatedMarksPerTask, total_granules);

    /// index analysis lists only the indexes that it applies itself
    auto add_used_index = [&](const String & index_name)
    {
        /// a borrowed part on a stateless worker has no data part
        auto data_part = part_info->getDataPart();
        if (data_part && context->hasQueryContext())
            context->getQueryContext()->addUsedDataSkippingIndex(data_part->storage.getStorageID(), index_name);
    };

    IndexGranulesMap index_granules;

    /// The same RPN template must be used for sizing the bitset, recording and merging the partial results.
    const KeyCondition * rpn_template_for_part = use_for_disjunctions && !result_before_runtime_filters
        ? &key_condition_rpn_template->generateForPart(*part_info) : nullptr;

    /// The marks of the input: those of a part, or of a task's ranges, a small piece of the part.
    size_t first_mark = 0;
    size_t end_mark = 0;
    if (!ranges.empty())
    {
        first_mark = std::ranges::min(ranges, {}, &MarkRange::begin).begin;
        end_mark = std::ranges::max(ranges, {}, &MarkRange::end).end;
    }

    MergeTreeDataSelectExecutor::PartialDisjunctionResult partial_eval_results;
    if (rpn_template_for_part)
        partial_eval_results.init(first_mark, end_mark - first_mark, rpn_template_for_part->getRPN().size());

    /// in a disjunction the indexes exclude granules together in the merge below
    Names indexes_without_own_drops;

    const VectorWithMemoryTracking<MergeTreeIndexWithCondition> no_indices;
    for (const auto & index_and_condition : result_before_runtime_filters ? no_indices : skip_indexes.useful_indices)
    {
        if (is_cancelled)
            return {};

        if (ranges.empty())
            break;

        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::FilteringMarksWithSecondaryKeysMicroseconds);

        if (auto result = MergeTreeDataSelectExecutor::canUseIndex(index_and_condition.index, metadata_snapshot, all_updated_columns, value_updated_columns, context, &part_info->getSecondaryIndexColumnTypes()); !result)
        {
            LOG_TRACE(log, "Cannot use skip index for part {}. Reason: {}", part_info->getPartName(), result.error().text);
            continue;
        }

        /// The reader of the look-ahead serves its index while the ranges are those it was made for.
        MergeTreeIndexReader * prefetched_reader = nullptr;
        if (prefetched && prefetched->reader)
        {
            if (ranges != input.ranges)
                prefetched->reader.reset();
            else if (prefetched->index_name == index_and_condition.index->index.name)
                prefetched_reader = prefetched->reader.get();
        }

        std::unique_ptr<MergeTreeIndexReader> * kept_reader = nullptr;
        if (readers_of_part)
        {
            auto [reader_it, first_task] = readers_of_part->readers.try_emplace(index_and_condition.index->index.name);
            /// Empty on the first task: `filterMarksUsingIndex` creates the reader in it, or leaves it empty if the part
            /// has no file of the index, which tells the later tasks to skip the index.
            if (!first_task && !reader_it->second)
                continue;
            kept_reader = &reader_it->second;
        }

        auto [filtered_ranges, filtered_hints] = MergeTreeDataSelectExecutor::filterMarksUsingIndex(
            index_and_condition.index,
            index_and_condition.condition_template->generateForPart(*part_info),
            tryGetIndexReadTask(index_read_tasks, index_and_condition.index->index.name),
            rpn_template_for_part,
            part_info,
            ranges,
            input.read_hints,
            reader_settings,
            mark_cache.get(),
            uncompressed_cache.get(),
            vector_similarity_index_cache.get(),
            use_for_disjunctions,
            partial_eval_results,
            context->getProcessListElementSafe(),
            log,
            prefetch_budget.get(),
            prefetched_reader,
            kept_reader);

        if (prefetched_reader)
            prefetched->reader.reset();

        ranges = intersectWithInput(filtered_ranges, ranges);
        if (ranges.getNumberOfMarks() < total_granules)
            add_used_index(index_and_condition.index->index.name);
        else if (rpn_template_for_part && index_and_condition.index->getDeserializedFormat(*part_info, index_and_condition.index->getFileName()))
            indexes_without_own_drops.push_back(index_and_condition.index->index.name);

        for (auto & [name, granule] : filtered_hints.index_granules)
            index_granules[name] = std::move(granule);

        /// One line per task would flood the log.
        if (!readers_of_part)
            LOG_DEBUG(log, "Index {} has dropped {}/{} granules in part {}", index_and_condition.index->index.name,
                (total_granules - ranges.getNumberOfMarks()), total_granules, part_info->getPartName());
        total_granules = ranges.getNumberOfMarks();
    }

    if (rpn_template_for_part)
    {
        ranges = intersectWithInput(MergeTreeDataSelectExecutor::mergePartialResultsForDisjunctions(
                            *part_info, ranges, *rpn_template_for_part,
                            partial_eval_results, reader_settings, log), ranges);

        if (ranges.getNumberOfMarks() < total_granules)
            for (const auto & index_name : indexes_without_own_drops)
                add_used_index(index_name);

        if (!readers_of_part)
            LOG_DEBUG(log, "Final set of granules after AND/OR processing : {} out of {} in part {}",
                ranges.getNumberOfMarks(), total_granules, part_info->getPartName());
        total_granules = ranges.getNumberOfMarks();
    }

    /// Prune with a predicate known only at read time (e.g. a JOIN's collected keys). The primary key and skip indexes
    /// get a predicate on their keys only, and the global row index a predicate on it only: the conditions recognize their
    /// keys by name, so with one predicate a column named like the global row index expression would be taken for it.
    /// Pruning by the global row index relies on the rows of a granule having consecutive indexes, starting at
    /// `part_starting_offset_in_query` plus the granule's first row. In a projection part `_part_offset` is not the position
    /// of the row in that part (it may be the offset in the parent part stored by the projection), so the projection part
    /// is not pruned this way.
    const bool use_global_row_index = global_row_index_predicate_builder && !part_info->isProjectionPart();
    bool built_before_runtime_filters = false;
    bool runtime_filter_granules_considered = result_before_runtime_filters && result_before_runtime_filters->runtime_filter_granules_considered;
    if ((dynamic_predicate_builder || use_global_row_index) && !ranges.empty())
    {
        /// Checked before the predicates are built: a filter that arrives in between only causes one more build.
        built_before_runtime_filters = runtime_filters_ready && !runtime_filters_ready();
        ActionsDAG predicate_dag;
        const ActionsDAG::Node * predicate = dynamic_predicate_builder ? dynamic_predicate_builder(predicate_dag) : nullptr;
        ActionsDAG global_row_index_predicate_dag;
        const ActionsDAG::Node * global_row_index_predicate
            = use_global_row_index ? global_row_index_predicate_builder(global_row_index_predicate_dag) : nullptr;

        if (predicate || global_row_index_predicate)
        {
            const size_t granules_before = ranges.getNumberOfMarks();
            ActionsDAGWithInversionPushDown filter_dag(predicate, context, /*boolean_context=*/true);
            ActionsDAGWithInversionPushDown global_row_index_filter_dag(global_row_index_predicate, context, /*boolean_context=*/true);

            if ((prune_primary_key && predicate) || global_row_index_predicate)
            {
                /// Both conditions are checked in one pass over the ranges. Without its own predicate, the primary key
                /// condition is always unknown and keeps every granule.
                const ActionsDAGWithInversionPushDown no_predicate(nullptr, context, /*boolean_context=*/true);
                const auto & primary_key = metadata_snapshot->getPrimaryKey();
                KeyCondition dynamic_key_condition(prune_primary_key ? filter_dag : no_predicate, context, primary_key);

                /// The condition has a single key: the global row index (see `setGlobalRowIndexPruning`). It is passed as
                /// the total offset condition: `markRangesFromPKRange` checks it against the range of global row indexes
                /// of each granule.
                std::optional<KeyCondition> total_offset_condition;
                if (global_row_index_predicate)
                    total_offset_condition.emplace(
                        global_row_index_filter_dag,
                        context,
                        Names{String(runtime_filter_global_row_index_node_name)},
                        global_row_index_key_expression);

                ranges = intersectWithInput(MergeTreeDataSelectExecutor::markRangesFromPKRange(
                    *part_info,
                    ranges,
                    input.part_starting_offset_in_query,
                    metadata_snapshot,
                    dynamic_key_condition,
                    /*part_offset_condition=*/nullptr,
                    total_offset_condition ? &*total_offset_condition : nullptr,
                    /*exact_ranges=*/nullptr,
                    /*pk_to_minmax_slot=*/nullptr,
                    context->getSettingsRef(),
                    log), ranges);
                total_granules = ranges.getNumberOfMarks();
            }

            MergeTreeDataSelectExecutor::PartialDisjunctionResult no_disjunctions;
            for (const auto & index_helper : dynamic_skip_indexes)
            {
                if (!predicate || ranges.empty())
                    break;
                if (dynamic_skip_index_filter && !dynamic_skip_index_filter(*index_helper))
                    continue;
                if (auto can_use = MergeTreeDataSelectExecutor::canUseIndex(index_helper, metadata_snapshot, all_updated_columns, value_updated_columns, context, &part_info->getSecondaryIndexColumnTypes()); !can_use)
                    continue;

                auto condition = index_helper->createIndexCondition(filter_dag.predicate, context);
                if (!condition || condition->alwaysUnknownOrTrue())
                    continue;

                auto [filtered_ranges, filtered_hints] = MergeTreeDataSelectExecutor::filterMarksUsingIndex(
                    index_helper,
                    condition,
                    /*index_read_task=*/ nullptr,
                    /*key_condition_rpn_template=*/nullptr,
                    part_info,
                    ranges,
                    input.read_hints,
                    reader_settings,
                    mark_cache.get(),
                    uncompressed_cache.get(),
                    vector_similarity_index_cache.get(),
                    /*use_skip_indexes_for_disjunctions=*/false,
                    no_disjunctions,
                    context->getProcessListElementSafe(),
                    log,
                    prefetch_budget.get(),
                    /*prefetched_reader=*/ nullptr);
                ranges = intersectWithInput(filtered_ranges, ranges);
                if (ranges.getNumberOfMarks() < total_granules)
                    add_used_index(index_helper->index.name);
                total_granules = ranges.getNumberOfMarks();
            }

            const size_t granules_after = ranges.getNumberOfMarks();
            /// Once per part: a build without any ready filter counts nothing.
            if (!runtime_filter_granules_considered)
                ProfileEvents::increment(ProfileEvents::RuntimeFilterGranulesConsidered, granules_before);
            runtime_filter_granules_considered = true;
            ProfileEvents::increment(ProfileEvents::RuntimeFilterGranulesDropped, granules_before - granules_after);
            LOG_DEBUG(log, "Dynamic read-time predicate dropped {}/{} granules in part {}",
                granules_before - granules_after, granules_before, part_info->getPartName());
        }
    }

    /// A build again only drops granules that the build before counted.
    if (!result_before_runtime_filters)
    {
        ProfileEvents::increment(ProfileEvents::SelectedMarks, ranges.getNumberOfMarks());
        ProfileEvents::increment(ProfileEvents::SelectedRanges, ranges.size());
    }

    /// Placed before the cancellation check below, so tests can reliably
    /// cancel the query mid-build and exercise the null-result path.
    fiu_do_on(FailPoints::slowdown_skip_index_read_result_build, { sleepForMilliseconds(300); });

    if (is_cancelled)
        return {};

    /// A build again keeps the rest of the result built before.
    auto res = result_before_runtime_filters ? std::make_shared<SkipIndexReadResult>(*result_before_runtime_filters)
                                             : std::make_shared<SkipIndexReadResult>();
    res->built_before_runtime_filters = built_before_runtime_filters;
    res->runtime_filter_granules_considered = runtime_filter_granules_considered;
    res->first_mark = first_mark;
    res->for_task = readers_of_part != nullptr;
    res->granules_selected.assign(end_mark - first_mark, false);
    for (const auto & range : ranges)
    {
        for (auto i = range.begin; i < range.end; ++i)
            res->granules_selected[i - first_mark] = true;
    }

    if (result_before_runtime_filters)
    {
        ProfileEvents::increment(ProfileEvents::RuntimeFilterIndexReadResultRebuilds);
        return res;
    }

    res->index_granules = std::move(index_granules);

    /// The minmax index for TopK filtering is subject to the same staleness check as the other skip
    /// indexes: a pending mutation that rewrites, drops or renames its column leaves the part with an
    /// index file that does not describe the values a read returns, so pruning marks by the running
    /// threshold against it would drop rows the query has to see.
    if (skip_indexes.skip_index_for_top_k_filtering && skip_indexes.threshold_tracker
        && MergeTreeDataSelectExecutor::canUseIndex(skip_indexes.skip_index_for_top_k_filtering, metadata_snapshot, all_updated_columns, value_updated_columns, context, &part_info->getSecondaryIndexColumnTypes()))
    {
        res->min_max_index_for_top_k = MergeTreeDataSelectExecutor::getMinMaxIndexGranules(
            part_info,
            skip_indexes.skip_index_for_top_k_filtering,
            ranges,
            skip_indexes.threshold_tracker->getDirection(),
            true,/*access_by_mark*/
            reader_settings,
            mark_cache.get(),
            uncompressed_cache.get(),
            vector_similarity_index_cache.get());

        res->threshold_tracker = skip_indexes.threshold_tracker;
        if (res->min_max_index_for_top_k && !ranges.empty())
            add_used_index(skip_indexes.skip_index_for_top_k_filtering->index.name);
    }

    res->may_skip_granules_besides_top_k_primary_key
        = !skip_indexes.useful_indices.empty() || use_for_disjunctions || hasRuntimeFilters() || res->min_max_index_for_top_k;

    /// Projection parts have a primary key of their own, which the position was not computed for.
    if (top_k_primary_key_column_position && top_k_threshold_tracker && !part_info->isProjectionPart())
    {
        if (auto data_part = part_info->getDataPart())
        {
            /// The index may hold fewer columns than the primary key has (`primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`).
            auto primary_index = data_part->getIndex();
            if (primary_index && *top_k_primary_key_column_position < primary_index->size())
            {
                res->primary_index_for_top_k = primary_index;
                res->top_k_primary_key_column_position = *top_k_primary_key_column_position;
                res->threshold_tracker = top_k_threshold_tracker;
            }
        }
    }

    return res;
}

bool SkipIndexReadResult::isGranuleBeyondTopKThreshold(size_t mark) const
{
    const Columns & index = *primary_index_for_top_k;
    const size_t position = top_k_primary_key_column_position;
    const IColumn & key_column = *index[position];

    /// The index has one row per granule start, plus one for the end of the last granule when the part has a final mark.
    const size_t index_rows = key_column.size();
    if (mark >= index_rows)
        return false;

    const int direction = threshold_tracker->getDirection();

    /// Inside a granule the key column is sorted only while the key columns before it stay constant, which the
    /// index rows at both ends of the granule show. The first key column is sorted throughout the part, so for it
    /// the granule start alone bounds the granule from below; bounding it from above always needs the next index row.
    const bool needs_next_row = position > 0 || direction < 0;
    if (needs_next_row && mark + 1 >= index_rows)
        return false;

    for (size_t i = 0; i < position; ++i)
        if (index[i]->compareAt(mark, mark + 1, *index[i], /*nan_direction_hint=*/ 1) != 0)
            return false;

    /// ASC: the granule start is the smallest value of the granule; every row is beyond the threshold when it is.
    /// DESC: the next granule start is not smaller than any value of the granule; every row is beyond the threshold when it is.
    Field granule_bound;
    key_column.get(direction > 0 ? mark : mark + 1, granule_bound);

    /// A different `Field` type means the part stores the key in another type than the query sees (a pending
    /// type change): comparing would be meaningless, so read the granule.
    if (granule_bound.isNull() || granule_bound.getType() != threshold_tracker->getValue().getType())
        return false;

    return !threshold_tracker->isValueInsideThreshold(granule_bound);
}

ProjectionIndexBitmap::ProjectionIndexBitmap(BitmapType bitmap_type)
    : type(bitmap_type)
{
    if (type == BitmapType::Bitmap32)
        data.bitmap32 = roaring::api::roaring_bitmap_create();
    else
        data.bitmap64 = roaring::api::roaring64_bitmap_create();
}

ProjectionIndexBitmap::~ProjectionIndexBitmap()
{
    if (type == BitmapType::Bitmap32)
    {
        if (data.bitmap32)
            roaring_bitmap_free(data.bitmap32);
    }
    else
    {
        if (data.bitmap64)
            roaring64_bitmap_free(data.bitmap64);
    }
}

ProjectionIndexBitmapPtr ProjectionIndexBitmap::create32()
{
    return std::make_shared<ProjectionIndexBitmap>(BitmapType::Bitmap32);
}

ProjectionIndexBitmapPtr ProjectionIndexBitmap::create64()
{
    return std::make_shared<ProjectionIndexBitmap>(BitmapType::Bitmap64);
}

void ProjectionIndexBitmap::intersectWith(const ProjectionIndexBitmap & other) // NOLINT
{
    chassert(type == other.type);
    if (type == BitmapType::Bitmap32)
        roaring_bitmap_and_inplace(data.bitmap32, other.data.bitmap32);
    else
        roaring64_bitmap_and_inplace(data.bitmap64, other.data.bitmap64);
}

void ProjectionIndexBitmap::unionWith(const ProjectionIndexBitmap & other) // NOLINT
{
    chassert(type == other.type);
    if (type == BitmapType::Bitmap32)
        roaring_bitmap_or_inplace(data.bitmap32, other.data.bitmap32);
    else
        roaring64_bitmap_or_inplace(data.bitmap64, other.data.bitmap64);
}

size_t ProjectionIndexBitmap::cardinality() const
{
    if (type == BitmapType::Bitmap32)
        return roaring_bitmap_get_cardinality(data.bitmap32);
    else
        return roaring64_bitmap_get_cardinality(data.bitmap64);
}

bool ProjectionIndexBitmap::empty() const
{
    if (type == BitmapType::Bitmap32)
        return roaring_bitmap_is_empty(data.bitmap32);
    else
        return roaring64_bitmap_is_empty(data.bitmap64);
}

template <typename Offset>
bool ProjectionIndexBitmap::contains(std::type_identity_t<Offset> value)
{
    static_assert(
        std::is_same_v<Offset, UInt32> || std::is_same_v<Offset, UInt64>,
        "ProjectionIndexBitmap::contains<> supports only UInt32 or UInt64");

    if constexpr (std::is_same_v<Offset, UInt32>)
    {
        chassert(type == BitmapType::Bitmap32);
        return roaring_bitmap_contains(data.bitmap32, value);
    }
    else
    {
        chassert(type == BitmapType::Bitmap64);
        return roaring64_bitmap_contains(data.bitmap64, value);
    }
}

template <typename Offset>
void ProjectionIndexBitmap::add(std::type_identity_t<Offset> value)
{
    static_assert(
        std::is_same_v<Offset, UInt32> || std::is_same_v<Offset, UInt64>,
        "ProjectionIndexBitmap::add<> supports only UInt32 or UInt64");

    if constexpr (std::is_same_v<Offset, UInt32>)
    {
        chassert(type == BitmapType::Bitmap32);
        roaring_bitmap_add(data.bitmap32, value);
    }
    else
    {
        chassert(type == BitmapType::Bitmap64);
        roaring64_bitmap_add(data.bitmap64, value);
    }
}

template <typename Offset>
void ProjectionIndexBitmap::addBulk(const std::type_identity_t<Offset> * values, size_t size)
{
    static_assert(
        std::is_same_v<Offset, UInt32> || std::is_same_v<Offset, UInt64>,
        "ProjectionIndexBitmap::addBulk<> supports only UInt32 or UInt64");

    if constexpr (std::is_same_v<Offset, UInt32>)
    {
        chassert(type == BitmapType::Bitmap32);
        roaring::api::roaring_bulk_context_t context{};
        for (size_t i = 0; i < size; ++i)
            roaring_bitmap_add_bulk(data.bitmap32, &context, values[i]);
    }
    else
    {
        chassert(type == BitmapType::Bitmap64);
        roaring::api::roaring64_bulk_context_t context{};
        for (size_t i = 0; i < size; ++i)
            roaring64_bitmap_add_bulk(data.bitmap64, &context, values[i]);
    }
}

bool ProjectionIndexBitmap::rangeAllZero(size_t begin, size_t end) const
{
    if (type == BitmapType::Bitmap32)
    {
        roaring::api::roaring_uint32_iterator_t it;
        roaring_iterator_init(data.bitmap32, &it);
        if (!roaring_uint32_iterator_move_equalorlarger(&it, static_cast<UInt32>(begin)))
            return true;

        return it.current_value >= end;
    }
    else
    {
        chassert(type == BitmapType::Bitmap64);
        /// NOTE: roaring64 requires a heap-allocated opaque iterator (unlike 32-bit)
        auto * it = roaring::api::roaring64_iterator_create(data.bitmap64);
        /// There is no way to recover a failed allocation inside roaring64.
        /// See https://github.com/RoaringBitmap/CRoaring/issues/638
        if (it == nullptr)
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Failed to allocate roaring64 iterator");

        if (!roaring::api::roaring64_iterator_move_equalorlarger(it, begin))
        {
            roaring::api::roaring64_iterator_free(it);
            return true;
        }

        auto val = roaring64_iterator_value(it);
        roaring::api::roaring64_iterator_free(it);
        return val >= end;
    }
}


bool ProjectionIndexBitmap::appendToFilter(PaddedPODArray<UInt8> & filter, size_t starting_row, size_t num_rows) const
{
    size_t old_size = filter.size();
    filter.resize_fill(old_size + num_rows);
    UInt8 * pos = &filter[old_size];
    size_t ending_row = starting_row + num_rows;

    if (type == BitmapType::Bitmap32)
    {
        roaring::api::roaring_uint32_iterator_t it;
        roaring_iterator_init(data.bitmap32, &it);
        if (!roaring_uint32_iterator_move_equalorlarger(&it, static_cast<UInt32>(starting_row)))
            return false;

        bool has_value = false;
        while (it.current_value < ending_row)
        {
            has_value = true;
            pos[it.current_value - starting_row] = 1;
            if (!roaring_uint32_iterator_advance(&it))
                break;
        }
        return has_value;
    }
    else
    {
        chassert(type == BitmapType::Bitmap64);
        /// NOTE: roaring64 requires a heap-allocated opaque iterator (unlike 32-bit)
        auto * it = roaring::api::roaring64_iterator_create(data.bitmap64);
        /// There is no way to recover a failed allocation inside roaring64.
        /// See https://github.com/RoaringBitmap/CRoaring/issues/638
        if (it == nullptr)
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Failed to allocate roaring64 iterator");

        if (!roaring::api::roaring64_iterator_move_equalorlarger(it, starting_row))
        {
            roaring::api::roaring64_iterator_free(it);
            return false;
        }

        auto val = roaring64_iterator_value(it);
        bool has_value = false;
        while (val < ending_row)
        {
            has_value = true;
            pos[val - starting_row] = 1;
            if (!roaring::api::roaring64_iterator_advance(it))
                break;
            val = roaring64_iterator_value(it);
        }
        roaring::api::roaring64_iterator_free(it);
        return has_value;
    }
}

template bool ProjectionIndexBitmap::contains<UInt32>(UInt32 value);
template bool ProjectionIndexBitmap::contains<UInt64>(UInt64 value);

template void ProjectionIndexBitmap::add<UInt32>(UInt32 value);
template void ProjectionIndexBitmap::add<UInt64>(UInt64 value);

template void ProjectionIndexBitmap::addBulk<UInt32>(const UInt32 * values, size_t size);
template void ProjectionIndexBitmap::addBulk<UInt64>(const UInt64 * values, size_t size);

SingleProjectionIndexReader::SingleProjectionIndexReader(
    std::shared_ptr<MergeTreeReadPoolProjectionIndex> pool,
    PrewhereInfoPtr prewhere_info,
    const ExpressionActionsSettings & actions_settings,
    const MergeTreeReaderSettings & reader_settings)
    : projection_index_read_pool(std::move(pool))
    , processor(std::make_unique<MergeTreeSelectProcessor>(
          std::static_pointer_cast<IMergeTreeReadPool>(projection_index_read_pool),
          std::make_unique<MergeTreeProjectionIndexSelectAlgorithm>(),
          nullptr /*row_level_filter*/,
          std::move(prewhere_info),
          IndexReadTasks{} /*index_read_tasks*/,
          actions_settings,
          reader_settings))
{
}

ProjectionIndexBitmapPtr SingleProjectionIndexReader::read(const RangesInDataPart & ranges, const PartOffsetRanges & parent_ranges)
{
    bool can_use_32bit_part_offset = parent_ranges.max_part_offset <= std::numeric_limits<UInt32>::max();

    auto task = projection_index_read_pool->getTask(ranges);
    MergeTreeProjectionIndexSelectAlgorithm algorithm;
    auto res = can_use_32bit_part_offset ? ProjectionIndexBitmap::create32() : ProjectionIndexBitmap::create64();

    /// Start reading chunks from the projection index reader.
    /// Each chunk contains a column of UInt64 offsets that we insert into the bitmap.
    try
    {
        while (!processor->is_cancelled && !task->isFinished())
        {
            auto chunk = processor->readCurrentTask(*task, algorithm);
            if (chunk.chunk)
            {
                if (chunk.chunk.getNumRows() > 0)
                {
                    chassert(chunk.chunk.getColumns().size() == 1);
                    auto offset_column = chunk.chunk.getColumns()[0]->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
                    const auto & offsets = assert_cast<const ColumnUInt64 &>(*offset_column);

                    auto add_offsets = [&]<typename Offset>(Offset)
                    {
                        if (parent_ranges.isContiguousFullRange())
                        {
                            for (auto offset : offsets.getData())
                                res->add<Offset>(static_cast<Offset>(offset));
                        }
                        else
                        {
                            for (auto offset : offsets.getData())
                            {
                                if (parent_ranges.contains(offset))
                                    res->add<Offset>(static_cast<Offset>(offset));
                            }
                        }
                    };
                    if (can_use_32bit_part_offset)
                        add_offsets(UInt32{});
                    else
                        add_offsets(UInt64{});
                }
            }
        }
    }
    catch (const Exception & e)
    {
        /// The filter also runs on rows the query does not read, so only an error evaluating it disables the projection index for this part.
        if (isQueryOuterGuardError(e.code()) || !task->getReadersChain().prewhereEvaluationFailed())
            throw;
        return nullptr;
    }

    /// If the read was cancelled, return nullptr to avoid using an incomplete index bitmap.
    if (processor->is_cancelled)
        res = nullptr;

    return res;
}

void SingleProjectionIndexReader::cancel() noexcept
{
    processor->cancel();
}

namespace
{

/// Cuts `ranges` into `num_tasks` consecutive pieces, the first `marks % num_tasks` of them one mark longer.
std::vector<MarkRanges> splitMarkRanges(const MarkRanges & ranges, size_t num_tasks)
{
    size_t marks = ranges.getNumberOfMarks();
    auto marks_in_piece = [&](size_t piece) { return marks / num_tasks + (piece < marks % num_tasks ? 1 : 0); };

    std::vector<MarkRanges> pieces(num_tasks);
    size_t piece = 0;
    size_t marks_left_in_piece = marks_in_piece(0);
    for (auto range : ranges)
    {
        while (range.begin < range.end)
        {
            size_t take = std::min(range.end - range.begin, marks_left_in_piece);
            pieces[piece].push_back(MarkRange(range.begin, range.begin + take));
            range.begin += take;
            marks_left_in_piece -= take;
            if (marks_left_in_piece == 0 && piece + 1 < num_tasks)
            {
                ++piece;
                marks_left_in_piece = marks_in_piece(piece);
            }
        }
    }
    return pieces;
}

}

ProjectionIndexReadTasks::ProjectionIndexReadTasks(
    SingleProjectionIndexReader & reader_, const RangesInDataPart & ranges, size_t num_tasks)
    : reader(reader_)
    , parent_ranges(ranges.parent_ranges)
{
    for (const auto & piece : splitMarkRanges(ranges.ranges, num_tasks))
        tasks.emplace_back(
            ranges.data_part, ranges.parent_part, ranges.part_index_in_query, ranges.part_starting_offset_in_query, piece, ranges.read_hints);
    bitmaps.resize(tasks.size());
}

void ProjectionIndexReadTasks::run() noexcept
{
    while (!failed.load(std::memory_order_relaxed))
    {
        size_t task_index = next_task.fetch_add(1, std::memory_order_relaxed);
        if (task_index >= tasks.size())
            break;

        try
        {
            bitmaps[task_index] = reader.read(tasks[task_index], parent_ranges);
            if (!bitmaps[task_index])
                failed = true;
        }
        catch (...)
        {
            std::lock_guard lock(exception_mutex);
            if (!exception)
                exception = std::current_exception();
            failed = true;
        }
    }
}

ProjectionIndexBitmapPtr ProjectionIndexReadTasks::finish()
{
    if (exception)
        std::rethrow_exception(exception);

    if (failed)
        return nullptr;

    ProjectionIndexBitmapPtr result = std::move(bitmaps[0]);
    for (size_t i = 1; i < bitmaps.size(); ++i)
        result->unionWith(*bitmaps[i]);
    return result;
}

void ProjectionIndexReadSharing::run(ProjectionIndexReadTasks & tasks)
{
    {
        std::lock_guard lock(mutex);
        current = &tasks;
        ++generation;
    }
    helpers_cv.notify_all();

    tasks.run();

    /// `tasks` must outlive every helper that runs them.
    std::unique_lock lock(mutex);
    current = nullptr;
    builder_cv.wait(lock, [&] { return running == 0; });
}

void ProjectionIndexReadSharing::finish()
{
    {
        std::lock_guard lock(mutex);
        finished = true;
    }
    helpers_cv.notify_all();
}

void ProjectionIndexReadSharing::help()
{
    std::unique_lock lock(mutex);
    if (finished || helpers >= max_helpers)
        return;

    ++helpers;
    size_t seen_generation = 0;
    while (true)
    {
        helpers_cv.wait(lock, [&] { return finished || (current && generation != seen_generation); });
        if (finished)
            break;

        seen_generation = generation;
        auto * tasks = current;
        ++running;
        lock.unlock();
        tasks->run();
        lock.lock();
        --running;
        if (running == 0)
            builder_cv.notify_one();
    }
    --helpers;
}

MergeTreeProjectionIndexReader::MergeTreeProjectionIndexReader(
    ProjectionIndexReaderByName projection_index_readers_,
    size_t min_rows_for_concurrent_read_,
    size_t min_bytes_for_concurrent_read_,
    size_t min_read_task_size_)
    : projection_index_readers(std::move(projection_index_readers_))
    , min_rows_for_concurrent_read(min_rows_for_concurrent_read_)
    , min_bytes_for_concurrent_read(min_bytes_for_concurrent_read_)
    , min_read_task_size(min_read_task_size_)
{
}

ProjectionIndexBitmapPtr MergeTreeProjectionIndexReader::readProjectionPart(
    SingleProjectionIndexReader & reader, const RangesInDataPart & ranges, ProjectionIndexReadSharing & sharing) const
{
    size_t total_marks = ranges.getMarksCount();
    if (max_threads_per_part > 1 && total_marks >= 2)
    {
        const auto & granularity_info = ranges.data_part->index_granularity_info;
        size_t min_marks_per_task = MergeTreeDataSelectExecutor::minMarksForConcurrentRead(
            min_rows_for_concurrent_read,
            min_bytes_for_concurrent_read,
            granularity_info.fixed_index_granularity,
            granularity_info.mark_type.adaptive ? granularity_info.index_granularity_bytes : 0,
            min_read_task_size,
            total_marks);

        size_t max_tasks = total_marks / min_marks_per_task;
        if (max_tasks >= 2)
        {
            /// A few tasks per thread balance threads of different speed.
            ProjectionIndexReadTasks tasks(reader, ranges, std::min(max_tasks, 4 * max_threads_per_part));
            sharing.run(tasks);
            return tasks.finish();
        }
    }

    return reader.read(ranges, ranges.parent_ranges);
}

ProjectionIndexBitmapPtr MergeTreeProjectionIndexReader::read(const RangesInDataParts & projection_parts, ProjectionIndexReadSharing & sharing)
{
    /// Fewest rows first, so the intersection becomes empty sooner.
    std::vector<const RangesInDataPart *> projection_parts_by_rows;
    projection_parts_by_rows.reserve(projection_parts.size());
    for (const auto & ranges : projection_parts)
        projection_parts_by_rows.push_back(&ranges);
    std::ranges::stable_sort(projection_parts_by_rows, {}, [](const RangesInDataPart * ranges) { return ranges->getRowsCount(); });

    ProjectionIndexBitmapPtr projection_index_bitmap;
    for (const auto * ranges : projection_parts_by_rows)
    {
        const auto & proj_name = ranges->data_part->name;
        auto & reader = projection_index_readers.at(proj_name);
        auto res = readProjectionPart(reader, *ranges, sharing);

        /// If any bitmap is missing (cancellation, or a filter the projection cannot evaluate), the projection index becomes invalid.
        if (!res)
            return nullptr;

        if (projection_index_bitmap)
            projection_index_bitmap->intersectWith(*res);
        else
            projection_index_bitmap = std::move(res);

        if (projection_index_bitmap->empty())
            break;
    }

    return projection_index_bitmap;
}

void MergeTreeProjectionIndexReader::cancel() noexcept
{
    for (auto && [_, reader] : projection_index_readers)
        reader.cancel();
}

bool MergeTreeIndexReadResult::canSkipAnyMark() const
{
    return skip_index_read_result || projection_index_read_result;
}

bool MergeTreeIndexReadResult::canSkipAnyMarkBesidesTopKPrimaryKey() const
{
    return (skip_index_read_result && skip_index_read_result->may_skip_granules_besides_top_k_primary_key) || projection_index_read_result;
}

bool MergeTreeIndexReadResult::canSkipMark(size_t mark, const MergeTreeIndexGranularity & index_granularity) const
{
    if (skip_index_read_result)
    {
        const auto & skip_result = *skip_index_read_result;
        if (mark < skip_result.first_mark || mark - skip_result.first_mark >= skip_result.granules_selected.size())
        {
            /// A task asks only about its own marks: skipping another would drop its rows silently.
            if (skip_result.for_task)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark {} is outside the marks [{}, {}) the skip indexes of a task were evaluated over",
                    mark, skip_result.first_mark, skip_result.first_mark + skip_result.granules_selected.size());
            /// The result of a part covers only the span of its ranges: a mark outside it is not in the ranges at all
            /// (the primary key dropped it), so it is skipped, like a mark the indexes did not select.
            return true;
        }

        if (!skip_result.granules_selected[mark - skip_result.first_mark])
            return true;

        if (skip_result.threshold_tracker && skip_result.threshold_tracker->isSet() && skip_result.min_max_index_for_top_k)
        {
            auto granule_num = skip_result.min_max_index_for_top_k->granules_map[mark];
            if (!skip_result.threshold_tracker->isValueInsideThreshold(
                    skip_result.min_max_index_for_top_k->granules[granule_num].min_or_max_value))
                return true;
        }

        if (skip_result.threshold_tracker && skip_result.threshold_tracker->isSet() && skip_result.primary_index_for_top_k
            && skip_result.isGranuleBeyondTopKThreshold(mark))
        {
            ProfileEvents::increment(ProfileEvents::TopKGranulesSkippedByPrimaryKey);
            return true;
        }
    }

    if (projection_index_read_result)
    {
        size_t begin = index_granularity.getMarkStartingRow(mark);
        size_t end = begin + index_granularity.getMarkRows(mark);

        if (projection_index_read_result->rangeAllZero(begin, end))
            return true;
    }

    return false;
}

MergeTreeIndexReadResultPool::MergeTreeIndexReadResultPool(
    MergeTreeSkipIndexReaderPtr skip_index_reader_, MergeTreeProjectionIndexReaderPtr projection_index_reader_)
    : skip_index_reader(std::move(skip_index_reader_))
    , projection_index_reader(std::move(projection_index_reader_))
    , log(getLogger("MergeTreeIndexReadResultPool"))
{
    chassert(skip_index_reader || projection_index_reader);
}

MergeTreeIndexReadResultPtr
MergeTreeIndexReadResultPool::getOrBuildIndexReadResult(
    size_t part_index,
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const SkipIndexReadInput & input,
    const RangesInDataParts & projection_parts,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns)
{
    {
        std::shared_lock lock(index_read_result_registry_mutex);
        auto it = index_read_result_registry.find(part_index);
        if (it != index_read_result_registry.end() && it->second.result)
            return it->second.result;
    }

    std::unique_lock lock(index_read_result_registry_mutex);
    auto it = index_read_result_registry.find(part_index);

    /// A result built before the JOIN runtime filters were ready is replaced once they are, by this task building it again.
    MergeTreeIndexReadResultPtr result_before_runtime_filters;
    while (it != index_read_result_registry.end() && skip_index_reader)
    {
        auto promise = it->second.promise;
        auto future = it->second.future;
        auto sharing = it->second.sharing;
        lock.unlock();
        if (sharing)
            sharing->help();
        auto res = future.get();
        if (!res || !res->skip_index_read_result || !skip_index_reader->needsRebuildWithRuntimeFilters(*res->skip_index_read_result))
            return res;

        lock.lock();
        it = index_read_result_registry.find(part_index);
        /// Otherwise another task has replaced it with the result it builds again, which this task waits for.
        if (it != index_read_result_registry.end() && it->second.promise == promise)
        {
            index_read_result_registry.erase(it);
            it = index_read_result_registry.end();
            result_before_runtime_filters = std::move(res);
        }
    }

    if (it == index_read_result_registry.end())
    {
        /// A build again does not read the projection indexes.
        auto new_sharing = projection_index_reader && !result_before_runtime_filters
            ? std::make_shared<ProjectionIndexReadSharing>(projection_index_reader->maxThreadsPerPart() - 1)
            : nullptr;
        const auto & entry = index_read_result_registry.emplace(part_index, IndexReadResultEntry(std::move(new_sharing))).first->second;
        auto promise = entry.promise;
        auto sharing = entry.sharing;

        std::shared_ptr<PrefetchedSkipIndexEntry> prefetched_entry;
        if (auto prefetched_it = prefetched_skip_indexes.find(part_index); prefetched_it != prefetched_skip_indexes.end())
            prefetched_entry = prefetched_it->second;

        /// Waiters may be inside `help` from now on, so it is released on every exit.
        SCOPE_EXIT({
            if (sharing)
                sharing->finish();
        });
        lock.unlock();
        try
        {
            if (result_before_runtime_filters)
            {
                LOG_DEBUG(log, "Building the index read result of part {} again: the JOIN runtime filters arrived after it was built",
                    part_info->getPartName());
                auto res = result_before_runtime_filters;
                auto skip_index_res = skip_index_reader->read(part_info, input, metadata_snapshot, all_updated_columns,
                    value_updated_columns, /*readers_of_part=*/ nullptr, /*prefetched=*/ nullptr, result_before_runtime_filters->skip_index_read_result.get());
                /// Unless cancelled. The result built before is still correct, it only prunes less.
                if (skip_index_res)
                {
                    res = std::make_shared<MergeTreeIndexReadResult>(*result_before_runtime_filters);
                    res->skip_index_read_result = std::move(skip_index_res);
                }
                promise->set_value(res);
                keepBuiltResult(part_index, promise, res);
                return res;
            }

            MergeTreeIndexReadResultPtr res;
            if (skip_index_reader)
            {
                /// Waits for a look-ahead in progress, and keeps one that has not started from starting.
                std::optional<PrefetchedSkipIndex> prefetched;
                if (prefetched_entry)
                {
                    std::lock_guard entry_lock(prefetched_entry->mutex);
                    prefetched_entry->taken = true;
                    if (prefetched_entry->exception)
                        std::rethrow_exception(prefetched_entry->exception);
                    prefetched = std::exchange(prefetched_entry->index, std::nullopt);
                }

                auto skip_index_res = skip_index_reader->read(
                    part_info, input, metadata_snapshot, all_updated_columns, value_updated_columns,
                    /*readers_of_part=*/ nullptr, prefetched ? &*prefetched : nullptr);
                if (skip_index_res)
                {
                    res = std::make_shared<MergeTreeIndexReadResult>();
                    res->skip_index_read_result = std::move(skip_index_res);
                }
            }

            const bool part_excluded_by_skip_indexes = res
                && std::ranges::find(res->skip_index_read_result->granules_selected, true) == res->skip_index_read_result->granules_selected.end();

            if (projection_index_reader && !part_excluded_by_skip_indexes)
            {
                auto projection_index_res = projection_index_reader->read(projection_parts, *sharing);
                if (projection_index_res)
                {
                    if (!res)
                        res = std::make_shared<MergeTreeIndexReadResult>();
                    res->projection_index_read_result = std::move(projection_index_res);
                }
            }

            /// Lets a test make the JOIN runtime filters arrive between the build of the result and its use.
            if (res && res->skip_index_read_result && res->skip_index_read_result->built_before_runtime_filters)
                FailPointInjection::pauseFailPoint(FailPoints::index_read_result_pause_before_runtime_filters);

            promise->set_value(res);
            keepBuiltResult(part_index, promise, res);
            return res;
        }
        catch (...)
        {
            promise->set_value(nullptr);
            throw;
        }
    }
    else
    {
        auto future = it->second.future;
        auto sharing = it->second.sharing;
        lock.unlock();
        if (sharing)
            sharing->help();
        return future.get();
    }
}

void MergeTreeIndexReadResultPool::prefetch(
    size_t part_index,
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const SkipIndexReadInput & input,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns,
    Priority priority)
{
    if (!skip_index_reader)
        return;

    auto entry = std::make_shared<PrefetchedSkipIndexEntry>();
    {
        std::lock_guard lock(index_read_result_registry_mutex);
        if (index_read_result_registry.contains(part_index) || !prefetched_skip_indexes.emplace(part_index, entry).second)
            return;
    }

    std::lock_guard entry_lock(entry->mutex);
    if (entry->taken)
        return;

    try
    {
        entry->index = skip_index_reader->prefetch(part_info, input, metadata_snapshot, all_updated_columns, value_updated_columns, priority);
    }
    catch (...)
    {
        entry->exception = std::current_exception();
    }
}

MergeTreeIndexReadResultPtr MergeTreeIndexReadResultPool::buildSkipIndexReadResult(
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const SkipIndexReadInput & input,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns,
    SkipIndexReadersOfPart * readers_of_part) const
{
    chassert(skip_index_reader && !projection_index_reader);
    auto skip_index_res = skip_index_reader->read(
        part_info, input, metadata_snapshot, all_updated_columns, value_updated_columns, readers_of_part);
    if (!skip_index_res)
        return nullptr;
    auto res = std::make_shared<MergeTreeIndexReadResult>();
    res->skip_index_read_result = std::move(skip_index_res);
    return res;
}

void MergeTreeIndexReadResultPool::keepBuiltResult(
    size_t part_index, const std::shared_ptr<std::promise<MergeTreeIndexReadResultPtr>> & promise, const MergeTreeIndexReadResultPtr & result)
{
    if (!result || (result->skip_index_read_result && result->skip_index_read_result->built_before_runtime_filters))
        return;

    std::lock_guard lock(index_read_result_registry_mutex);
    auto it = index_read_result_registry.find(part_index);
    if (it != index_read_result_registry.end() && it->second.promise == promise)
        it->second.result = result;
}

void MergeTreeIndexReadResultPool::clear(size_t part_index)
{
    std::lock_guard lock(index_read_result_registry_mutex);
    index_read_result_registry.erase(part_index);

    /// A look-ahead of the part that starts after it is done finds the entry and does nothing.
    auto done = std::make_shared<PrefetchedSkipIndexEntry>();
    done->taken = true;
    prefetched_skip_indexes[part_index] = std::move(done);
}

void MergeTreeIndexReadResultPool::cancel() noexcept
{
    if (skip_index_reader)
        skip_index_reader->cancel();

    if (projection_index_reader)
        projection_index_reader->cancel();
}

}
