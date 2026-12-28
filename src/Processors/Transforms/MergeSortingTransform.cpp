#include <Processors/Transforms/MergeSortingTransform.h>

#include <algorithm>
#include <limits>

#include <Processors/Sources/ExternalMergeSource.h>
#include <Processors/Transforms/BufferingFileTransforms.h>
#include <Processors/Merges/GroupLimitSortedTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The final merge holds about one block of every temporary file, so a file is written in at least this many blocks.
constexpr size_t MIN_BLOCKS_IN_SPILLED_RUN = 8;

}

namespace FailPoints
{
    extern const char merge_sorting_transform_remerge_pause[];
}

MergeSortingTransform::MergeSortingTransform(
    SharedHeader header,
    const SortDescription & description_,
    size_t max_merged_block_size_,
    size_t max_block_bytes_,
    UInt64 limit_,
    bool increase_sort_description_compile_attempts,
    size_t max_bytes_before_remerge_,
    double remerge_lowered_memory_bytes_ratio_,
    size_t max_bytes_in_block_before_external_sort_,
    size_t max_bytes_in_query_before_external_sort_,
    size_t min_bytes_in_block_before_external_sort_,
    TemporaryDataOnDiskScopePtr tmp_data_,
    size_t min_free_disk_space_,
    size_t max_external_merge_fan_in_,
    TopKThresholdTrackerPtr threshold_tracker_,
    MergeSorter::Mode merge_mode_,
    ProfileEvents::Event external_merge_event_)
    : SortingTransform(std::move(header), description_, max_merged_block_size_, limit_, increase_sort_description_compile_attempts)
    , max_bytes_before_remerge(max_bytes_before_remerge_)
    , remerge_lowered_memory_bytes_ratio(remerge_lowered_memory_bytes_ratio_)
    , max_bytes_in_block_before_external_sort(max_bytes_in_block_before_external_sort_)
    , max_bytes_in_query_before_external_sort(max_bytes_in_query_before_external_sort_)
    , min_bytes_in_block_before_external_sort(min_bytes_in_block_before_external_sort_)
    , tmp_data(std::move(tmp_data_))
    , min_free_disk_space(min_free_disk_space_)
    , max_block_bytes(max_block_bytes_)
    , max_external_merge_fan_in(max_external_merge_fan_in_)
    , threshold_tracker(threshold_tracker_)
    , merge_mode(merge_mode_)
    , external_merge_event(external_merge_event_)
{
    chassert(merge_mode != MergeSorter::Mode::LimitGroupRows || limit_ == 0);
    row_bytes_countable = MergeSorter::canCountRowBytes(header_without_constants);
}

void MergeSortingTransform::updatePipeline(PipelineUpdate & update)
{
    if (stage == Stage::Serialize)
    {
        if (!processors.empty())
        {
            /// Attach the writer of the run that `consume` prepared.
            update.to_add = std::move(processors);
            outputs.emplace_back(header_without_constants, this);
            connect(outputs.back(), write_sink->getPort());
            inputs.emplace_back(Block(), this);
            connect(write_sink->getCompletionPort(), inputs.back());
            return;
        }

        /// The writer has finished the file: take the file and detach the writer, which completes the spill (see
        /// `prepareSerialize`).
        runs.emplace_back(write_sink->releaseFile());
        disconnect(outputs.back(), write_sink->getPort());
        disconnect(write_sink->getCompletionPort(), inputs.back());
        outputs.pop_back();
        inputs.pop_back();
        update.to_remove.push_back(std::move(write_sink));
        return;
    }

    /// Attach the external merge that `generate` created.
    update.to_add = std::move(processors);
    inputs.emplace_back(header_without_constants, this);
    connect(update.to_add.front()->getOutputs().front(), inputs.back());
}

IProcessor::Status MergeSortingTransform::prepareSerialize()
{
    /// `updatePipeline` detaches the writer once it has finished the file, which completes the spill.
    if (!write_sink)
        return Status::Finished;

    auto status = SortingTransform::prepareSerialize();
    if (status != Status::Finished)
        return status;

    /// The run is written; wait until its writer has finished the file.
    auto & completion = inputs.back();
    if (!completion.isFinished())
    {
        completion.setNeeded();
        return Status::NeedData;
    }
    return Status::UpdatePipeline;
}

void MergeSortingTransform::consume(Chunk chunk)
{
    /** Algorithm:
      * - read to memory blocks from source stream;
      * - if too many of them and if external sorting is enabled,
      *   - merge all blocks to sorted stream and write it to temporary file;
      * - at the end, `ExternalMergeSource` merges all sorted streams from temporary files and also from rest of
      *   blocks in memory; when there are too many files, it first merges some of them into new files.
      */

    /// Taken even with nothing to sort: the chunk is passed on as is to a nested sort.
    if (auto input = chunk.getChunkInfos().extract<ChunkInfoSortInputRows>())
    {
        sort_input_rows += input->input_rows;
        rows_after_partial_sort += chunk.getNumRows();
    }

    /// If there were only const columns in sort description, then there is no need to sort.
    /// Return the chunk as is.
    if (description.empty())
    {
        generated_chunk = std::move(chunk);
        return;
    }

    removeConstColumns(chunk);
    compactReplicatedColumns(chunk);

    sum_rows_in_blocks += chunk.getNumRows();
    const size_t chunk_bytes = chunk.allocatedBytes();
    sum_bytes_in_blocks += chunk_bytes;
    full_threshold_new_bytes += chunk_bytes;
    lowered_bytes_since_lookup += chunk_bytes;
    chunks.push_back(std::move(chunk));

    /// Remerge buffered chunks when the row limit can discard enough rows to reduce memory use. When a
    /// spill is due, the kept bytes count too, so that a useful remerge runs before spilling.
    const size_t bytes_for_remerge = isSpillDue() ? sum_bytes_in_blocks : sum_bytes_in_blocks - bytes_kept_by_remerge;
    /// The same for the full-threshold window.
    const size_t full_threshold_bytes_for_remerge
        = isSpillDue() ? full_threshold_kept_bytes + full_threshold_new_bytes : full_threshold_new_bytes;
    const bool full_threshold_due = full_threshold_bytes_for_remerge > max_bytes_before_remerge;
    const bool forced_by_threshold_tracker
        = threshold_tracker && (static_cast<double>(sum_rows_in_blocks) > static_cast<double>(limit) * 1.5);
    if ((chunks.size() > 1
        && limit
        /// Equivalent to `limit * 2 < sum_rows_in_blocks`, which wraps for the huge limits that
        /// mean "no limit" and then spuriously asks for a remerge. 2 is just a guess.
        && limit < (sum_rows_in_blocks + 1) / 2
        && remerge_is_useful
        && max_bytes_before_remerge
        && (full_threshold_due || loweredThresholdRemergeDue(bytes_for_remerge))) || forced_by_threshold_tracker)
    {
        remerge(full_threshold_due || forced_by_threshold_tracker);
    }

    /// Spill buffered chunks as one sorted, compressed file when both enabled memory thresholds
    /// are exceeded. The temporary-file reservation in `prepareSpill` checks the available disk space.
    if (isSpillDue())
    {
        write_sink = prepareSpill();
        processors.emplace_back(write_sink);
        stage = Stage::Serialize;
    }
}

bool MergeSortingTransform::isSpillDue() const
{
    /// On the full-threshold window: held less, the spill would come later, under a block costly to sort.
    const size_t held_without_lowering = full_threshold_kept_bytes + full_threshold_new_bytes;
    if (min_bytes_in_block_before_external_sort)
        return held_without_lowering > min_bytes_in_block_before_external_sort
            && ((max_bytes_in_block_before_external_sort && held_without_lowering > max_bytes_in_block_before_external_sort)
                || (max_bytes_in_query_before_external_sort && getCurrentQueryMemoryUsage() > static_cast<Int64>(max_bytes_in_query_before_external_sort)));

    return max_bytes_in_block_before_external_sort && held_without_lowering > max_bytes_in_block_before_external_sort
        && (!max_bytes_in_query_before_external_sort || getCurrentQueryMemoryUsage() > static_cast<Int64>(max_bytes_in_query_before_external_sort));
}

ProcessorMemoryStats MergeSortingTransform::getMemoryStats() const
{
    /// The resident chunks remain spillable after EOF, until ownership passes to a merger.
    if (chunks.empty() || description.empty() || !tmp_data)
        return {};

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = sum_bytes_in_blocks;
    /// One merged block is alive while it is being written. It has no more rows than are held, which also keeps the
    /// estimate from overflowing for a huge `max_block_size`.
    if (sum_rows_in_blocks)
        res.need_reserved_memory_bytes = sum_bytes_in_blocks / sum_rows_in_blocks * std::min<size_t>(max_merged_block_size, sum_rows_in_blocks);
    return res;
}

size_t MergeSortingTransform::spill(size_t /*at_least_bytes*/)
{
    size_t bytes = getMemoryStats().spillable_memory_bytes;
    if (!bytes)
        return 0;

    auto sink = prepareSpill();
    while (auto chunk = merge_sorter->read())
    {
        if (isCancelled())
            break;
        /// Duplicate-only reads must not become empty blocks in the spill file.
        if (chunk.hasRows())
            sink->consume(std::move(chunk));
    }
    merge_sorter.reset();
    sink->onFinish();
    runs.emplace_back(sink->releaseFile());
    return bytes;
}

std::shared_ptr<BufferingToFileSink> MergeSortingTransform::prepareSpill()
{
    if (!tmp_data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TemporaryDataOnDisk is not set for MergeSortingTransform");

    LOG_TRACE(log, "Will dump sorting block ({}, limit: {}) to disk (query memory: {}, limit: {})",
        formatReadableSizeWithBinarySuffix(sum_bytes_in_blocks),
        formatReadableSizeWithBinarySuffix(max_bytes_in_block_before_external_sort),
        formatReadableSizeWithBinarySuffix(getCurrentQueryMemoryUsage()),
        formatReadableSizeWithBinarySuffix(max_bytes_in_query_before_external_sort));

    /// Reserving the buffered size plus `min_free_disk_space` enforces the free-space requirement.
    size_t reserve_size = getTemporaryFileReserveSize(sum_bytes_in_blocks, min_free_disk_space);
    SharedHeader shared_header_without_constants = std::make_shared<const Block>(header_without_constants);
    TemporaryBlockStreamHolder tmp_stream(shared_header_without_constants, tmp_data, reserve_size);
    const size_t spill_block_bytes = max_block_bytes
        ? std::min(max_block_bytes, std::max<size_t>(1, sum_bytes_in_blocks / MIN_BLOCKS_IN_SPILLED_RUN)) : 0;
    merge_sorter = std::make_unique<MergeSorter>(
        shared_header_without_constants, std::move(chunks), description, max_merged_block_size, limit,
        merge_mode, spill_block_bytes);
    /// The merged output keeps the block size of `max_block_bytes`, not of the smaller spill blocks.
    if (runs.empty())
        external_merge_block_size = max_block_bytes && merge_sorter->getInputRows()
            ? MergeSorter::calculateMaxMergedBlockSize(
                max_merged_block_size, max_block_bytes, merge_sorter->getInputRows(), merge_sorter->getInputBytes())
            : max_merged_block_size;
    auto sink = std::make_shared<BufferingToFileSink>(shared_header_without_constants, std::move(tmp_stream), log);

    sum_bytes_in_blocks = 0;
    sum_rows_in_blocks = 0;
    bytes_kept_by_remerge = 0;
    sort_input_rows = 0;
    rows_after_partial_sort = 0;
    full_threshold_kept_bytes = 0;
    full_threshold_new_bytes = 0;
    forgetLoweredResult();
    return sink;
}

void MergeSortingTransform::serialize()
{
    current_chunk = merge_sorter->read();
    if (!current_chunk)
        merge_sorter.reset();
    /// A read of `MergeSorter::Mode::LimitGroupRows` that consumes only duplicates returns no rows. The
    /// run gets no block for it, and the next call reads on.
    else if (!current_chunk.hasRows())
        current_chunk.clear();
}

void MergeSortingTransform::generate()
{
    if (!generated_prefix)
    {
        if (runs.empty())
        {
            merge_sorter = std::make_unique<MergeSorter>(
                std::make_shared<const Block>(header_without_constants),
                std::move(chunks),
                description,
                max_merged_block_size,
                limit,
                merge_mode);
        }
        else
        {
            ProfileEvents::increment(external_merge_event);
            LOG_INFO(log, "There are {} temporary sorted parts to merge", runs.size());
            processors.emplace_back(createExternalMerge());
        }

        generated_prefix = true;
    }

    if (merge_sorter)
    {
        generated_chunk = merge_sorter->read();
        if (!generated_chunk)
        {
            merge_sorter.reset();
        }
        /// A read that consumes only duplicates returns no rows, which are not output.
        else if (!generated_chunk.hasRows())
        {
            generated_chunk.clear();
        }
        else
        {
            /// The sorted result is complete, so the row at `limit` is the K-th value of this stream:
            /// the exact final threshold with a single stream, and never tighter than it with several.
            /// Publishing it lets a reader judge its data against it once the sorting is done, which
            /// `remerge` alone does not guarantee.
            if (threshold_tracker && limit && !generated_threshold_published)
            {
                const size_t rows = generated_chunk.getNumRows();
                if (rows_generated + rows >= limit)
                {
                    if (auto sort_column_position = header_without_constants.findPositionByName(description.front().column_name))
                    {
                        Field value;
                        generated_chunk.getColumns()[*sort_column_position]->get(limit - rows_generated - 1, value);
                        threshold_tracker->testAndSet(value);
                    }
                    generated_threshold_published = true;
                }
                rows_generated += rows;
            }
            enrichChunkWithConstants(generated_chunk);
        }
    }
}

ProcessorPtr MergeSortingTransform::createExternalMerge()
{
    auto header = std::make_shared<const Block>(header_without_constants);
    SourcePtr tail;
    if (!chunks.empty())
        tail = std::make_shared<MergeSorterSource>(
            header, std::move(chunks), description, max_merged_block_size, limit, merge_mode);
    /// a merge of runs cannot keep the ties, so it takes no limit then
    auto merge_sorted = [header, description = description, block_size = external_merge_block_size,
                         limit = merge_mode == MergeSorter::Mode::WithTies ? 0 : limit](const SharedHeaders & headers)
    {
        return std::make_shared<MergingSortedTransform>(
            header,
            headers.size(),
            description,
            block_size,
            /*max_block_size_bytes=*/0,
            /*max_dynamic_subcolumns=*/std::nullopt,
            SortingQueueStrategy::Batch,
            limit,
            /*always_read_till_end_=*/false,
            /*out_row_sources_buf_=*/nullptr,
            /*use_average_block_sizes=*/false,
            /*apply_virtual_row_conversions=*/false);
    };
    ExternalMergeSource::MergeFactory merge = merge_sorted;
    ExternalMergeSource::MergeFactory final_merge = merge_sorted;
    if (merge_mode == MergeSorter::Mode::LimitGroupRows)
    {
        /// The merges in memory and the intermediate merges keep one row per key in each input, which
        /// the window `[0, 1)` requires.
        merge = [header, description = description, block_size = external_merge_block_size](
                    const SharedHeaders & headers) -> ProcessorPtr
        {
            return std::make_shared<GroupLimitSortedTransform>(
                "DistinctSortedTransform", headers, header, description, /*seen_rows_column=*/ std::nullopt,
                /*precedence_description=*/ SortDescription{}, /*group_offset=*/ 0, /*group_limit_end=*/ 1,
                block_size, /*max_block_size_bytes=*/ 0);
        };
        final_merge = merge;
    }
    else if (threshold_tracker && limit)
    {
        /// The final merge produces the sorted result of the stream, so it publishes the value at the limit.
        /// Without temporary files, `generate` publishes it from the merge in memory instead.
        final_merge = [merge_sorted, tracker = threshold_tracker, sort_column = description.front().column_name,
                       limit = limit](const SharedHeaders & headers) -> ProcessorPtr
        {
            auto merging_sorted = merge_sorted(headers);
            merging_sorted->setTopKThresholdTracker(tracker, sort_column, limit);
            return merging_sorted;
        };
    }
    ExternalMergeSource::Groups groups;
    groups.emplace_back(std::move(runs), std::move(merge));
    return std::make_shared<ExternalMergeSource>(
        header, std::move(groups), std::move(tail), std::move(final_merge), max_external_merge_fan_in, tmp_data,
        min_free_disk_space, log);
}


size_t MergeSortingTransform::remergeThreshold() const
{
    /// Nothing to lower: the sort keeps more than `limit` rows (`LIMIT WITH TIES` keeps the equal rows too), or the
    /// bytes of the rows cannot be counted without visiting the elements of an `Array`.
    if (merge_mode != MergeSorter::Mode::PreserveRows || rows_after_partial_sort >= sort_input_rows || !row_bytes_countable)
        return max_bytes_before_remerge;

    /// Lowered by the share of rows that reach the merge: a re-merge copies `limit` rows either way. In `double`:
    /// the maximum setting value overflows `size_t`.
    const double scaled = static_cast<double>(max_bytes_before_remerge) * static_cast<double>(rows_after_partial_sort)
        / static_cast<double>(sort_input_rows);
    const size_t scaled_bytes = scaled >= static_cast<double>(max_bytes_before_remerge)
        ? max_bytes_before_remerge
        : static_cast<size_t>(scaled);
    /// At least a few chunks of `limit` rows apart, or 2 MiB per stream: each re-merge costs a merge and a log record.
    constexpr size_t min_bytes = 2 * 1024 * 1024;
    const size_t few_chunks = 4 * limit * (sum_bytes_in_blocks / std::max<size_t>(1, sum_rows_in_blocks));
    return std::min(max_bytes_before_remerge, std::max({scaled_bytes, few_chunks, min_bytes}));
}

void MergeSortingTransform::forgetLoweredResult()
{
    lowered_result_known = false;
    lowered_result_understated = false;
    lowered_bytes_since_lookup = 0;
}

bool MergeSortingTransform::loweredThresholdRemergeDue(size_t bytes_for_remerge)
{
    /// A spill follows this chunk whatever is held: only the full-threshold re-merge is made before it.
    if (isSpillDue() || bytes_for_remerge <= remergeThreshold())
        return false;

    /// Judged by the rows the re-merge would keep, found without copying once per quarter of the threshold, or 1 MiB,
    /// of chunks; the chunks since are added, which can only overstate them.
    const double ratio = remerge_lowered_memory_bytes_ratio;
    const double input = static_cast<double>(sum_bytes_in_blocks);

    /// The merge holds up to 3x its result: columns grow to twice their bytes, a reallocation keeps the old buffer too.
    /// The budget: what the sort holds before it reacts without the lowering, the threshold or the spill level.
    const size_t spill_bytes_limit = min_bytes_in_block_before_external_sort
        ? min_bytes_in_block_before_external_sort
        : max_bytes_in_block_before_external_sort;
    double held_next = spill_bytes_limit && spill_bytes_limit < max_bytes_before_remerge
        ? static_cast<double>(spill_bytes_limit)
        : static_cast<double>(max_bytes_before_remerge);
    /// The query may have less room than that: a finite input can end below the threshold.
    if (const std::optional<UInt64> available = getCurrentQueryAvailableMemory())
        held_next = std::min(held_next, input + static_cast<double>(*available));

    const size_t lookup_again_after = std::max<size_t>(remergeThreshold() / 4, 1024 * 1024);
    if (!lowered_result_known || lowered_bytes_since_lookup >= lookup_again_after)
    {
        /// Only as many rows are measured as a result that pays off and fits could hold. A non-positive ratio takes
        /// any result, a NaN none.
        const double never_understated = static_cast<double>(std::numeric_limits<size_t>::max()) / 2.0;
        const double by_ratio = ratio > 0.0 ? input / ratio : (ratio <= 0.0 ? never_understated : 0.0);
        const double max_result = std::min(by_ratio, (held_next - input) / 3.0);
        if (!(max_result > 0.0))
            return false;

        lowered_result_bytes = MergeSorter::byteSizeOfMergedRows(
            header_without_constants,
            chunks,
            description,
            static_cast<size_t>(std::min<UInt64>(limit, sum_rows_in_blocks)),
            static_cast<size_t>(std::min(max_result, never_understated)));
        lowered_result_understated = static_cast<double>(lowered_result_bytes) > max_result;
        lowered_result_known = true;
        lowered_bytes_since_lookup = 0;
    }

    /// Not all the rows were measured: they already hold too much to pay off or to fit.
    if (lowered_result_understated)
        return false;
    const double result = static_cast<double>(lowered_result_bytes + lowered_bytes_since_lookup);

    const bool pays_off = ratio <= 0.0 || result * ratio <= input;
    return pays_off && input + 3.0 * result <= held_next;
}

void MergeSortingTransform::remerge(bool at_full_threshold)
{
    LOG_DEBUG(log, "Re-merging intermediate ORDER BY data ({} blocks with {} rows) to save memory consumption", chunks.size(), sum_rows_in_blocks);

    const size_t full_threshold_window = full_threshold_kept_bytes + full_threshold_new_bytes;
    /// Spare capacity is released only for blocks cut to `limit` rows; with full blocks the re-merge keeps its cost.
    const bool cut_by_partial_sort = rows_after_partial_sort < sort_input_rows;

    /// NOTE Maybe concat all blocks and partial sort will be faster than merge?
    /// At the lowered threshold the result is cut to `limit` rows and reserves nothing: its columns grow to at
    /// most twice the bytes of their rows.
    const size_t remerge_block_size = at_full_threshold
        ? max_merged_block_size
        : static_cast<size_t>(
              std::max<UInt64>(1, std::min<UInt64>({max_merged_block_size, limit, sum_rows_in_blocks})));
    MergeSorter remerge_sorter(
        std::make_shared<const Block>(header_without_constants),
        std::move(chunks),
        description,
        remerge_block_size,
        limit,
        at_full_threshold ? merge_mode : MergeSorter::Mode::PreserveRows,
        /*preferred_block_bytes=*/0,
        /*group_limit=*/1,
        at_full_threshold ? std::numeric_limits<size_t>::max() : 0);

    Chunks new_chunks;
    size_t new_sum_rows_in_blocks = 0;
    size_t new_sum_bytes_in_blocks = 0;
    /// Before the spare capacity is released: what the sort keeps without the lowering.
    size_t new_sum_bytes_unshrunk = 0;

    while (true)
    {
        /// A pass merges every accumulated block, so it is not bounded by one output block, and
        /// the `read` below would start another one; poll before each read, so a cancelled query
        /// stops at the next block instead of finishing the pass. The check is
        /// `CurrentThread::checkIfNotCancelled` and not `IProcessor::isCancelled`: the executor
        /// also sets the processor flag for `CancelReason::CancelledByTimeout`
        /// (`timeout_overflow_mode = 'break'`) and for `PartialResult`, where the query must still
        /// return the rows it has.
        FailPointInjection::pauseFailPoint(FailPoints::merge_sorting_transform_remerge_pause);
        CurrentThread::checkIfNotCancelled();

        auto chunk = remerge_sorter.read();
        if (!chunk)
            break;

        const size_t num_rows = chunk.getNumRows();
        new_sum_bytes_unshrunk += chunk.allocatedBytes();

        if (cut_by_partial_sort)
        {
            Columns columns = chunk.detachColumns();
            for (auto & column : columns)
            {
                if (auto mutable_column = IColumn::mutate(std::move(column)))
                {
                    mutable_column->shrinkToFit();
                    column = std::move(mutable_column);
                }
            }
            chunk.setColumns(std::move(columns), num_rows);
        }

        new_sum_rows_in_blocks += num_rows;
        new_sum_bytes_in_blocks += chunk.allocatedBytes();
        new_chunks.emplace_back(std::move(chunk));
    }

    LOG_DEBUG(log, "Memory usage is lowered from {} to {}", ReadableSize(sum_bytes_in_blocks), ReadableSize(new_sum_bytes_in_blocks));

    if (at_full_threshold)
    {
        full_threshold_kept_bytes = new_sum_bytes_unshrunk;
        full_threshold_new_bytes = 0;
    }

    /// If the memory consumption was not lowered enough - we will not perform remerge anymore.
    /// Judged only without the lowering, on its window.
    if (at_full_threshold && remerge_lowered_memory_bytes_ratio > 0.0 && (static_cast<double>(new_sum_bytes_in_blocks) * remerge_lowered_memory_bytes_ratio > static_cast<double>(full_threshold_window)))
    {
        remerge_is_useful = false;
        LOG_DEBUG(log, "Re-merging is not useful (memory usage was not lowered by remerge_sort_lowered_memory_bytes_ratio={})", remerge_lowered_memory_bytes_ratio);
    }

    chunks = std::move(new_chunks);
    sum_rows_in_blocks = new_sum_rows_in_blocks;
    sum_bytes_in_blocks = new_sum_bytes_in_blocks;
    bytes_kept_by_remerge = new_sum_bytes_in_blocks;
    /// The next re-merge judges the chunks accumulated since this one.
    sort_input_rows = 0;
    rows_after_partial_sort = 0;
    forgetLoweredResult();

    /// Publish the updated TopK value if optimization is ON
    if (threshold_tracker && sum_rows_in_blocks == limit && chunks.size() == 1)
    {
        Field value;
        /// Chunk columns follow `header_without_constants` order; the first sort column
        /// is not necessarily at position 0 (e.g. lazy materialization can place a
        /// WHERE-only column before it). Resolve its actual position by name.
        chassert(!description.empty());
        size_t sort_column_position = header_without_constants.getPositionByName(description.front().column_name);
        chunks[0].getColumns()[sort_column_position]->get(limit - 1, value);
        threshold_tracker->testAndSet(value);
        LOG_DEBUG(log, "TopK threshold tracker is updated");
    }
}

}
