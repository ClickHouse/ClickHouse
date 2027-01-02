#include <IO/Operators.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/MergeTreeReaderIndex.h>
#include <Storages/MergeTree/MergeTreeReaderTextIndex.h>
#include <Storages/MergeTree/MergeTreeIndexReadResultPool.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PartPrewhere.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

const IndexReadTask * tryGetIndexReadTask(const IndexReadTasks & index_read_tasks, const String & index_name)
{
    auto it = index_read_tasks.find(index_name);
    return it != index_read_tasks.end() ? &it->second : nullptr;
}

NamesAndTypesList IndexReadTask::getNamesAndTypesList() const
{
    NamesAndTypesList res;
    for (const auto & column : columns)
        res.emplace_back(column.name, column.type);
    return res;
}

String MergeTreeReadTaskColumns::dump() const
{
    WriteBufferFromOwnString s;
    for (size_t i = 0; i < pre_columns.size(); ++i)
        s << "STEP " << i << ":\n" << pre_columns[i].toString() << "\n";

    s << "MAIN:\n" << columns.toString() << "\n";

    for (size_t i = 0; i < patch_columns.size(); ++i)
    {
        s << "PATCH " << i << ":\n" << patch_columns[i].toString() << "\n";
        if (i < patch_subcolumns_to_extract.size() && !patch_subcolumns_to_extract[i].empty())
            s << "PATCH " << i << " EXTRACTED: " << patch_subcolumns_to_extract[i].toString() << "\n";
    }

    return s.str();
}

Names MergeTreeReadTaskColumns::getAllColumnNames() const
{
    Names res;
    for (const auto & step_columns : pre_columns)
    {
        for (const auto & column : step_columns)
            res.push_back(column.name);
    }

    for (const auto & column : columns)
        res.push_back(column.name);

    return res;
}

void MergeTreeReadTaskColumns::moveAllColumnsFromPrewhere()
{
    for (auto & step_columns : pre_columns)
        columns.splice(columns.end(), std::move(step_columns));

    pre_columns.clear();
}

void MergeTreeReadTask::Readers::updateAllMarkRanges(const MarkRanges & ranges, const std::vector<MarkRanges> & patches_ranges)
{
    main->updateAllMarkRanges(ranges);

    for (auto & reader : prewhere)
        reader->updateAllMarkRanges(ranges);

    if (patches.size() != patches_ranges.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Patches ranges count mismatch, readers: {}, ranges: {}",
            patches.size(), patches_ranges.size());
    }

    for (size_t i = 0; i < patches.size(); ++i)
        patches[i]->getReader()->updateAllMarkRanges(patches_ranges[i]);
}

void MergeTreeReadTask::Readers::updateReadRequestMap(const MarkRangesPtr & request_map, const std::vector<MarkRangesPtr> & patch_request_maps)
{
    main->updateReadRequestMap(request_map);

    for (auto & reader : prewhere)
        reader->updateReadRequestMap(request_map);

    if (!patch_request_maps.empty() && patch_request_maps.size() != patches.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got {} patch request maps for {} patch readers", patch_request_maps.size(), patches.size());

    for (size_t i = 0; i < patch_request_maps.size(); ++i)
        patches[i]->getReader()->updateReadRequestMap(patch_request_maps[i]);
}

MergeTreeReadTask::MergeTreeReadTask(
    MergeTreeReadTaskInfoPtr info_,
    Readers readers_,
    MarkRanges mark_ranges_,
    std::vector<MarkRanges> patches_mark_ranges_,
    const BlockSizeParams & block_size_params_,
    MergeTreeBlockSizePredictorPtr size_predictor_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : info(std::move(info_))
    , readers(std::move(readers_))
    , mark_ranges(std::move(mark_ranges_))
    , patches_mark_ranges(std::move(patches_mark_ranges_))
    , block_size_params(block_size_params_)
    , size_predictor(std::move(size_predictor_))
    , updater(std::move(updater_))
{
    setReadRangesRegistry();
}

void MergeTreeReadTask::setReadRangesRegistry()
{
    if (!updater)
        return;

    const auto & registry = updater->getReadRangesRegistry();
    readers.main->setReadRangesRegistry(registry);
    for (auto & reader : readers.prewhere)
        reader->setReadRangesRegistry(registry);
}

/// Returns pointer to the index if all columns in the read step belongs to the read step for that index.
static const IndexReadTask * getIndexReadTaskForReadStep(const IndexReadTasks & index_read_tasks, const NamesAndTypesList & columns_to_read, const IMergeTreeDataPartInfoForReader & part_info)
{
    if (index_read_tasks.empty())
        return nullptr;

    std::unordered_map<String, String> column_to_index;

    for (const auto & [index_name, index_task] : index_read_tasks)
    {
        for (const auto & column : index_task.columns)
            column_to_index[column.name] = index_name;
    }

    String index_for_step;
    bool has_non_index_columns = false;

    for (const auto & column : columns_to_read)
    {
        auto it = column_to_index.find(column.name);

        if (it == column_to_index.end())
        {
            has_non_index_columns = true;
        }
        else if (index_for_step.empty())
        {
            index_for_step = it->second;
        }
        else if (index_for_step != it->second)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Found columns for multiple indexes ({} and {}) in one read step", index_for_step, it->second);
        }
    }

    /// Allow mixing index columns with regular columns when the regular columns are dependencies for evaluating
    /// default expressions of text index virtual columns (e.g., for partially materialized text indexes).
    if (!index_for_step.empty() && has_non_index_columns)
        return nullptr;

    if (index_for_step.empty())
        return nullptr;

    /// The index may be not materialized in this part or cannot be read in it (e.g. pending patches).
    /// Then there is nothing for the index reader to do, so let the main reader handle the step
    /// and evaluate the virtual column's default expression instead.
    const auto & index_task = index_read_tasks.at(index_for_step);
    if (!canReadTextIndexInPart(*index_task.index.index, part_info))
        return nullptr;

    return &index_task;
}

MergeTreeReaderPtr MergeTreeReadTask::ReusableReaders::tryTake(const NamesAndTypesList & columns, bool is_index_reader)
{
    if (!is_index_reader && readers.main && info.task_columns.columns == columns)
        return std::move(readers.main);

    for (size_t i = 0; i < readers.prewhere.size(); ++i)
    {
        auto & reader = readers.prewhere[i];
        if (reader && info.task_columns.pre_columns[i] == columns
            && is_index_reader == (dynamic_cast<const MergeTreeReaderTextIndex *>(reader.get()) != nullptr))
            return std::move(reader);
    }
    return nullptr;
}

MergeTreeReadTask::Readers MergeTreeReadTask::createReaders(
    const MergeTreeReadTaskInfoPtr & read_info,
    const Extras & extras,
    const MarkRanges & ranges,
    const std::vector<MarkRanges> & patches_ranges,
    const MarkRangesPtr & read_request_map,
    const std::vector<MarkRangesPtr> & patch_read_request_maps,
    ReusableReaders * reusable_readers)
{
    Readers new_readers;

    auto reader_settings = extras.reader_settings;
    if (read_info->part_prewhere)
        reader_settings.string_value_filters = read_info->part_prewhere->string_value_filters;

    auto create_reader = [&](const NamesAndTypesList & columns_to_read, bool is_prewhere)
    {
        if (reusable_readers)
        {
            if (auto reader = reusable_readers->tryTake(columns_to_read, /*is_index_reader=*/ false))
            {
                reader->setStringValueFilters(reader_settings.string_value_filters);
                return reader;
            }
        }

        return createMergeTreeReader(
            read_info->data_part_info,
            columns_to_read,
            extras.storage_snapshot,
            read_info->data_part_info->getStorageSettings(),
            ranges,
            read_info->const_virtual_fields,
            extras.uncompressed_cache,
            extras.columns_cache,
            extras.mark_cache,
            is_prewhere ? nullptr : read_info->deserialization_prefixes_cache.get(),
            reader_settings,
            extras.value_size_map,
            extras.profile_callback);
    };

    new_readers.main = create_reader(read_info->task_columns.columns, false);

    bool is_vector_search = read_info->read_hints.vector_search_results.has_value();
    if (is_vector_search)
        new_readers.main->setReadHints(read_info->read_hints, read_info->task_columns.columns);

    for (const auto & pre_columns_per_step : read_info->task_columns.pre_columns)
    {
        /// Index-read-tasks (skip-index-on-data-read) are coordinator-only, so the concrete part
        /// is present whenever the list is non-empty; skip the concrete access otherwise.
        const IndexReadTask * index_read_task = read_info->index_read_tasks.empty()
            ? nullptr
            : getIndexReadTaskForReadStep(read_info->index_read_tasks, pre_columns_per_step, *read_info->data_part_info);

        if (index_read_task)
        {
            auto reader = reusable_readers ? reusable_readers->tryTake(pre_columns_per_step, /*is_index_reader=*/ true) : nullptr;
            if (!reader)
                reader = createMergeTreeReaderIndex(
                    new_readers.main.get(),
                    *index_read_task,
                    pre_columns_per_step,
                    read_info->read_hints.index_granules);
            new_readers.prewhere.push_back(std::move(reader));
        }
        else
        {
            new_readers.prewhere.push_back(create_reader(pre_columns_per_step, true));
        }

        if (is_vector_search)
            new_readers.prewhere.back()->setReadHints(read_info->read_hints, pre_columns_per_step);
    }

    auto create_patch_reader = [&](size_t part_idx)
    {
        return createMergeTreeReader(
            read_info->patch_parts[part_idx].part,
            read_info->task_columns.patch_columns[part_idx],
            extras.storage_snapshot,
            read_info->data_part_info->getStorageSettings(),
            patches_ranges[part_idx],
            read_info->const_virtual_fields,
            extras.uncompressed_cache,
            extras.columns_cache,
            extras.mark_cache,
            /*deserialization_prefixes_cache=*/ nullptr,
            extras.reader_settings,
            extras.value_size_map,
            extras.profile_callback);
    };

    const auto & patch_subcolumns_to_extract = read_info->task_columns.patch_subcolumns_to_extract;
    for (size_t i = 0; i < read_info->patch_parts.size(); ++i)
    {
        new_readers.patches.push_back(getPatchReader(
            read_info->patch_parts[i],
            create_patch_reader(i),
            i < patch_subcolumns_to_extract.size() ? patch_subcolumns_to_extract[i] : NamesAndTypesList{},
            extras.patch_join_cache));
    }

    const auto & map = read_request_map ? read_request_map : read_info->read_request_map;
    const auto & patch_maps = patch_read_request_maps.empty() ? read_info->patch_read_request_maps : patch_read_request_maps;
    if (map || !patch_maps.empty())
        new_readers.updateReadRequestMap(map, patch_maps);

    return new_readers;
}

MergeTreeReadersChain MergeTreeReadTask::createReadersChain(
    const Readers & task_readers,
    const PrewhereExprInfo & prewhere_actions,
    const ReadStepsPerformanceCounters & read_steps_performance_counters,
    bool collect_predicate_statistics)
{
    if (prewhere_actions.steps.size() != task_readers.prewhere.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "PREWHERE steps count mismatch, actions: {}, readers: {}",
            prewhere_actions.steps.size(), task_readers.prewhere.size());
    }

    std::vector<MergeTreeRangeReader> range_readers;

    size_t num_readers = prewhere_actions.steps.size() + task_readers.prewhere.size() + 1;
    range_readers.reserve(num_readers);

    /// Compute a combined flag: true only if ALL readers in the chain support incomplete granules.
    /// This ensures that the first reader in the chain (which decides batch boundaries) does not
    /// create mid-mark boundaries when a later reader cannot handle them.
    bool can_read_incomplete_granules = task_readers.main->canReadIncompleteGranules()
        && std::ranges::all_of(task_readers.prewhere, [](const auto & reader)
        {
            return reader->canReadIncompleteGranules();
        });

    /// Only hand counters to the readers when system.predicate_statistics_log collection is on.
    /// Otherwise the per-granule counter updates are dead work (see MergeTreeRangeReader).
    auto index_counter = collect_predicate_statistics
        ? read_steps_performance_counters.getCounterForIndexStep() : nullptr;
    auto step_counter = [&](size_t step) -> ReadStepPerformanceCountersPtr
    {
        return collect_predicate_statistics ? read_steps_performance_counters.getCountersForStep(step) : nullptr;
    };

    if (task_readers.prepared_index)
    {
        range_readers.emplace_back(
            task_readers.prepared_index.get(),
            Block{},
            /*prewhere_info_=*/ nullptr,
            index_counter,
            /*main_reader_=*/ false,
            can_read_incomplete_granules);
    }

    size_t counter_idx = 0;
    for (size_t i = 0; i < prewhere_actions.steps.size(); ++i)
    {
        range_readers.emplace_back(
            task_readers.prewhere[i].get(),
            range_readers.empty() ? Block{} : range_readers.back().getSampleBlock(),
            prewhere_actions.steps[i].get(),
            step_counter(counter_idx),
            /*main_reader_=*/ false,
            can_read_incomplete_granules);
        ++counter_idx;
    }

    if (!task_readers.main->getColumns().empty())
    {
        range_readers.emplace_back(
            task_readers.main.get(),
            range_readers.empty() ? Block{} : range_readers.back().getSampleBlock(),
            /*prewhere_info_=*/ nullptr,
            step_counter(counter_idx),
            /*main_reader_=*/ true,
            can_read_incomplete_granules);
    }

    return MergeTreeReadersChain{std::move(range_readers), task_readers.patches};
}

MergeTreeIndexReadResultPtr MergeTreeReadTask::readIndexes(const MergeTreeIndexBuildContextPtr & index_build_context)
{
    if (!index_build_context)
        return nullptr;

    if (index_build_context->evaluate_skip_indexes_per_task && !readers.skip_index_readers)
        readers.skip_index_readers = std::make_shared<SkipIndexReadersOfPart>();

    auto index_read_result = index_build_context->getPreparedIndexReadResult(*this);

    /// Pass pre-computed text index granules to prewhere readers.
    /// The granules were captured during filterMarksUsingIndex in MergeTreeSkipIndexReader::read.
    if (index_read_result && index_read_result->skip_index_read_result)
    {
        const auto & granules = index_read_result->skip_index_read_result->index_granules;
        for (auto & reader : readers.prewhere)
        {
            if (auto * text_reader = dynamic_cast<MergeTreeReaderTextIndex *>(reader.get()))
                text_reader->setPrecomputedGranule(granules);
        }
    }

    return index_read_result;
}

NameSet MergeTreeReadTask::getTextIndexColumnsToCompute(const MergeTreeIndexReadResultPtr & index_read_result)
{
    /// Nothing is read from the part, so do not analyze an index that the index analysis did not reach.
    if (index_read_result && index_read_result->skip_index_read_result
        && std::ranges::none_of(index_read_result->skip_index_read_result->granules_selected, std::identity{}))
        return {};

    NameSet result;
    for (auto & reader : readers.prewhere)
        if (auto * text_reader = dynamic_cast<MergeTreeReaderTextIndex *>(reader.get()))
            result.merge(text_reader->getColumnsToCompute());
    return result;
}

void MergeTreeReadTask::changeInfo(MergeTreeReadTaskInfoPtr new_info, Extras extras)
{
    if (readers_chain.isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot change the info of a read task that is being read");

    IndexGranulesMap index_granules;
    for (const auto & reader : readers.prewhere)
        if (const auto * text_reader = dynamic_cast<const MergeTreeReaderTextIndex *>(reader.get()))
            index_granules.emplace(text_reader->getIndexName(), text_reader->getGranule());

    extras.value_size_map = readers.main->getAvgValueSizeHints();
    const auto read_request_map = readers.main->getReadRequestMap();

    ReusableReaders reusable_readers{*info, readers};
    auto new_readers = createReaders(new_info, extras, mark_ranges, patches_mark_ranges, read_request_map, {}, &reusable_readers);
    new_readers.skip_index_readers = std::move(readers.skip_index_readers);

    for (auto & reader : new_readers.prewhere)
        if (auto * text_reader = dynamic_cast<MergeTreeReaderTextIndex *>(reader.get()))
            text_reader->setPrecomputedGranule(index_granules);

    info = std::move(new_info);
    readers = std::move(new_readers);
    size_predictor = info->shared_size_predictor ? std::make_unique<MergeTreeBlockSizePredictor>(*info->shared_size_predictor) : nullptr;
    setReadRangesRegistry();
}

void MergeTreeReadTask::initializeReadersChain(
    const PrewhereExprInfo & prewhere_actions,
    MergeTreeIndexReadResultPtr index_read_result,
    LazyMaterializingRowsPtr lazy_materializing_rows,
    const ReadStepsPerformanceCounters & read_steps_performance_counters,
    bool collect_predicate_statistics)
{
    if (readers_chain.isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Range readers chain is already initialized");

    /// A task of the same part inherits the readers of the previous task (`releaseReaders`), the index reader with the
    /// result of that task among them. Evaluated per task, that result covers only the marks of the previous task, and
    /// once the query is cancelled the evaluation returns no result to replace it, so it must not stay.
    readers.prepared_index.reset();

    /// This filter will later be used to filter granules during the first reading step.
    if (index_read_result || lazy_materializing_rows || info->delete_bitmap)
    {
        const PaddedPODArray<UInt64> * part_rows = nullptr;
        if (lazy_materializing_rows)
            part_rows = &lazy_materializing_rows->rows_in_parts[getInfo().part_index_in_query];

        readers.prepared_index = std::make_unique<MergeTreeReaderIndex>(
            readers.main.get(), std::move(index_read_result), part_rows, info->delete_bitmap);
    }

    PrewhereExprInfo all_prewhere_actions;

    for (const auto & step : info->mutation_steps)
        all_prewhere_actions.steps.push_back(step);

    for (const auto & step : info->part_prewhere ? info->part_prewhere->steps->steps : prewhere_actions.steps)
        all_prewhere_actions.steps.push_back(step);

    /// The counters are per step of the query's PREWHERE, which the part's own steps do not match.
    readers_chain = createReadersChain(
        readers, all_prewhere_actions, read_steps_performance_counters,
        collect_predicate_statistics && !info->part_prewhere);
}

UInt64 MergeTreeReadTask::estimateNumRows() const
{
    if (!size_predictor)
    {
        if (block_size_params.preferred_block_size_bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Size predictor is not set, it might lead to a performance degradation");
        return static_cast<size_t>(block_size_params.max_block_size_rows);
    }

    /// Calculates number of rows will be read using preferred_block_size_bytes.
    /// Can't be less than avg_index_granularity.
    size_t rows_to_read = size_predictor->estimateNumRows(block_size_params.preferred_block_size_bytes);
    if (!rows_to_read)
        return rows_to_read;

    const auto & index_granularity = info->data_part_info->getIndexGranularity();

    /// The first read of a range starts at `mark_ranges.front().begin`, but the readers chain is still at its previous
    /// position (mark 0, or the end of the previous range). Size the read by the new range's first granule.
    const bool starting_new_range = readers_chain.isCurrentRangeFinished() && !mark_ranges.empty();
    chassert(!starting_new_range || mark_ranges.front().begin < mark_ranges.front().end);

    const size_t current_mark = starting_new_range ? mark_ranges.front().begin : readers_chain.currentMark();
    const size_t read_rows_in_current_granule = starting_new_range ? 0 : readers_chain.numReadRowsInCurrentGranule();
    const size_t total_row_in_current_granule
        = starting_new_range ? index_granularity.getMarkRows(current_mark) : readers_chain.numRowsInCurrentGranule();
    rows_to_read = std::max(total_row_in_current_granule, rows_to_read);

    if (block_size_params.preferred_max_column_in_block_size_bytes)
    {
        /// Calculates number of rows will be read using preferred_max_column_in_block_size_bytes.
        auto rows_to_read_for_max_size_column
            = size_predictor->estimateNumRowsForMaxSizeColumn(block_size_params.preferred_max_column_in_block_size_bytes);

        double filtration_ratio = std::max(block_size_params.min_filtration_ratio, 1.0 - size_predictor->filtered_rows_ratio);
        auto rows_to_read_for_max_size_column_with_filtration
            = static_cast<size_t>(static_cast<double>(rows_to_read_for_max_size_column) / filtration_ratio);

        /// If preferred_max_column_in_block_size_bytes is used, number of rows to read can be less than current_index_granularity.
        rows_to_read = std::min(rows_to_read, rows_to_read_for_max_size_column_with_filtration);
    }

    const size_t unread_rows_in_current_granule
        = starting_new_range ? total_row_in_current_granule : readers_chain.numPendingRowsInCurrentGranule();
    if (unread_rows_in_current_granule >= rows_to_read)
        return rows_to_read;

    return index_granularity.countRowsForRows(current_mark, rows_to_read, read_rows_in_current_granule);
}

MergeTreeReadTask::BlockAndProgress MergeTreeReadTask::read()
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeReadTask::read");
    if (size_predictor)
        size_predictor->startBlock();

    UInt64 recommended_rows = estimateNumRows();
    UInt64 rows_to_read = std::max(static_cast<UInt64>(1), std::min(block_size_params.max_block_size_rows, recommended_rows));

    /// A block that is a whole stripe of the columns cache is read whole, beyond `rows_to_read`, because it shares the
    /// columns of the cache. But the functions and filters of the query run over the whole block and copy what passes,
    /// so the rows that pass the filters of `PREWHERE` must stay within `rows_to_read`, which keeps a block of wide rows
    /// to `preferred_block_size_bytes`. A selective `PREWHERE` lets whole stripes be read, as the filtered rows cost
    /// little to the later steps. Never beyond `max_block_size_rows`, which a `LIMIT` lowers to read no more than it needs.
    UInt64 max_stripe_block_rows = block_size_params.max_block_size_rows;
    if (size_predictor)
    {
        double filtration_ratio = std::max(block_size_params.min_filtration_ratio, 1.0 - size_predictor->filtered_rows_ratio);
        double rows_before_filtration = static_cast<double>(rows_to_read) / filtration_ratio;
        if (rows_before_filtration < static_cast<double>(max_stripe_block_rows))
            max_stripe_block_rows = std::max(rows_to_read, static_cast<UInt64>(rows_before_filtration));
    }

    auto read_result = readers_chain.read(rows_to_read, mark_ranges, patches_mark_ranges, max_stripe_block_rows);

    /// All rows were filtered. Repeat.
    if (read_result.num_rows == 0)
        read_result.columns.clear();

    const auto & sample_block = readers_chain.getSampleBlock();
    if (read_result.num_rows != 0 && sample_block.columns() != read_result.columns.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Inconsistent number of columns got from MergeTreeRangeReader. "
                        "Have {} in sample block and {} columns in list",
                        toString(sample_block.columns()), toString(read_result.columns.size()));

    /// TODO: check columns have the same types as in header.
    UInt64 num_filtered_rows = read_result.numReadRows() - read_result.num_rows;

    size_t num_read_rows = read_result.numReadRows();
    size_t num_read_bytes = read_result.numBytesRead();

    if (size_predictor)
    {
        size_predictor->updateFilteredRowsRation(read_result.numReadRows(), num_filtered_rows);
        if (!read_result.columns.empty())
            size_predictor->update(sample_block, read_result.columns, read_result.num_rows);
    }

    Block block;
    if (read_result.num_rows != 0)
    {
        for (auto & column : read_result.columns)
        {
            /// We may have columns that have other references, usually it is a constant column that has been created during analysis
            /// (that will not be const here anymore, i.e. after materialize()). The contract is - not to shrink if column is shared.
            /// But if some subcolumns are shared, we'll clone them via IColumn::mutate() and then safely shrink.
            /// Shrinking reallocates the column, so don't do it if only a little memory would be freed (e.g. for small blocks).
            /// A constant is skipped: `shrinkToFit` does nothing for it, and `mutate` would copy its value if it is shared.
            static constexpr size_t min_bytes_to_free_by_shrinking = 4096;
            if (!isColumnConst(*column) && column->use_count() == 1
                && column->allocatedBytes() >= column->byteSize() + min_bytes_to_free_by_shrinking)
            {
                auto mutable_column = IColumn::mutate(std::move(column));
                mutable_column->shrinkToFit();
                column = std::move(mutable_column);
            }
        }
        block = sample_block.cloneWithColumns(read_result.columns);
    }

    const bool use_query_condition_cache = readers.main->getMergeTreeReaderSettings().use_query_condition_cache;
    BlockAndProgress res = {
        .block = std::move(block),
        .read_mark_ranges = read_result.read_mark_ranges,
        .unmatched_mark_ranges = use_query_condition_cache ? read_result.computeUnmatchedMarkRanges() : MarkRanges{},
        .prewhere_dropped_mark_ranges = use_query_condition_cache ? readers_chain.takePrewhereDroppedMarks() : MarkRanges{},
        .row_count = read_result.num_rows,
        .num_read_rows = num_read_rows,
        .num_read_bytes = num_read_bytes };

    return res;
}

void MergeTreeReadTask::addPrewhereUnmatchedMarks(const MarkRanges & mark_ranges_)
{
    prewhere_unmatched_marks.insert(prewhere_unmatched_marks.end(), mark_ranges_.begin(), mark_ranges_.end());
}

bool MergeTreeReadTask::readersChainCanSkipMarksBeforePrewhere(bool prewhere_filters_by_top_k_threshold) const
{
    /// Only `prepared_index` (a `MergeTreeReaderIndex`) sits ahead of the PREWHERE readers in the
    /// reader chain and is able to skip whole marks via `canSkipMark`.
    if (!readers.prepared_index)
        return false;
    return prewhere_filters_by_top_k_threshold ? readers.prepared_index->canSkipAnyMarkBesidesTopKPrimaryKey()
                                               : readers.prepared_index->canSkipAnyMark();
}

bool MergeTreeReadTask::appliesMutationsBeforePrewhere() const
{
    /// On-fly mutations (lightweight UPDATE/DELETE) and patch parts are spliced into the readers
    /// chain ahead of PREWHERE (see initializeReadersChain). They drop or rewrite rows before
    /// PREWHERE evaluates them, so a mark can become fully non-matching only because of the
    /// mutation, not because of the PREWHERE predicate itself. Such marks must not be attributed
    /// to the predicate in the QueryConditionCache, otherwise a later query that shares the same
    /// predicate but does not apply the mutations (apply_mutations_on_fly = 0) would wrongly skip
    /// them. The read path already bypasses the cache in this case; this keeps the write path
    /// symmetric.
    ///
    /// Only filters that vary between queries count. A materialized lightweight delete does not:
    /// `_row_exists` is committed part data, so every query reading the part sees the same rows.
    /// Its step lands in `mutation_steps` too, hence the checks below instead of testing that list.
    /// (`apply_deleted_mask = 0` is the exception and skips the cache entirely, see
    /// MergeTreeReaderSettings::createFromContext.)
    if (!info->patch_parts.empty())
        return true;

    /// Not `alter_conversions->hasMutations()`: a pending mutation that touches no column this
    /// query reads produces no step and rewrites nothing the query observes.
    if (info->has_on_fly_mutation_steps)
        return true;

    /// An unmaterialized lightweight delete is applied from the mutations snapshot at read time.
    return info->alter_conversions && info->alter_conversions->hasLightweightDelete();
}

}
