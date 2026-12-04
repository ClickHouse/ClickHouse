#include <Processors/Transforms/MergeSortingTransform.h>

#include <algorithm>
#include <iterator>
#include <utility>

#include <Processors/Transforms/BufferingFileTransforms.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Merges/DistinctSortedTransform.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Common/Exception.h>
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
    TemporaryDataOnDiskScopePtr tmp_data_,
    size_t min_free_disk_space_,
    TopKThresholdTrackerPtr threshold_tracker_,
    MergeSorter::Mode merge_mode_,
    ProfileEvents::Event external_merge_event_)
    : SortingTransform(header, description_, max_merged_block_size_, limit_, increase_sort_description_compile_attempts)
    , max_bytes_before_remerge(max_bytes_before_remerge_)
    , remerge_lowered_memory_bytes_ratio(remerge_lowered_memory_bytes_ratio_)
    , max_bytes_in_block_before_external_sort(max_bytes_in_block_before_external_sort_)
    , max_bytes_in_query_before_external_sort(max_bytes_in_query_before_external_sort_)
    , tmp_data(std::move(tmp_data_))
    , min_free_disk_space(min_free_disk_space_)
    , max_block_bytes(max_block_bytes_)
    , threshold_tracker(threshold_tracker_)
    , merge_mode(merge_mode_)
    , external_merge_event(external_merge_event_)
{
    chassert(merge_mode == MergeSorter::Mode::PreserveRows || limit_ == 0);

    for (const auto & column : header_without_constants)
    {
        ColumnPtr full = column.column->convertToFullColumnIfSparse()->convertToFullColumnIfConst();
        const bool sorted_by = std::any_of(description.begin(), description.end(), [&](const SortColumnDescription & d)
        {
            return d.column_name == column.name;
        });
        if (sorted_by)
            full = full->convertToFullColumnIfReplicated();
        auto empty = full->cloneEmpty();
        empty->reserve(1);
        const size_t one_row = empty->allocatedBytes();
        empty->reserve(2);
        merged_reserve_bytes_per_row += empty->allocatedBytes() - one_row;
    }
}

void MergeSortingTransform::updatePipeline(PipelineUpdate & update)
{
    auto & processors_to_add = update.to_add;
    processors_to_add = std::move(processors);

    if (inputs.size() == 1)
    {
        /// Add external_merging_sorted.
        processors_to_add.emplace_back(external_merging_sorted);
        inputs.emplace_back(header_without_constants, this);
        connect(external_merging_sorted->getOutputs().front(), inputs.back());
    }

    auto & source = processors_to_add.front();

    external_merging_sorted->addInput(header_without_constants);
    connect(source->getOutputs().back(), external_merging_sorted->getInputs().back());

    if (stage == Stage::Serialize)
    {
        auto & sink = *std::next(processors_to_add.begin());
        /// Serialize
        outputs.emplace_back(header_without_constants, this);
        connect(sink->getOutputs().front(), source->getInputs().front());
        connect(getOutputs().back(), sink->getInputs().back());
    }

    for (auto & spilled_source : spilled_sources)
    {
        processors_to_add.emplace_back(spilled_source);
        external_merging_sorted->addInput(header_without_constants);
        connect(spilled_source->getOutputs().front(), external_merging_sorted->getInputs().back());
    }
    spilled_sources.clear();

    if (stage == Stage::Generate)
        external_merging_sorted->setHaveAllInputs();
}

void MergeSortingTransform::consume(Chunk chunk)
{
    /** Algorithm:
      * - read to memory blocks from source stream;
      * - if too many of them and if external sorting is enabled,
      *   - merge all blocks to sorted stream and write it to temporary file;
      * - at the end, merge all sorted streams from temporary files and also from rest of blocks in memory.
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
    full_threshold_new_rows += chunk.getNumRows();
    chunks.push_back(std::move(chunk));

    /** If significant amount of data was accumulated, perform preliminary merging step.
      * When a spill is due, the kept bytes count too, so that a useful re-merge runs before spilling.
      */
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

    /** If too many of them and if external sorting is enabled,
      *  will merge blocks that we have in memory at this moment and write merged stream to temporary (compressed) file.
      * NOTE. It's possible to check free space in filesystem.
      */
    if (isSpillDue())
    {
        auto sink = prepareSpill();
        auto source = std::make_shared<BufferingFromFileSource>(sink->getPort().getSharedHeader(), sink->getHolder(), log);
        processors.emplace_back(source);
        processors.emplace_back(sink);
        stage = Stage::Serialize;
    }
}

bool MergeSortingTransform::isSpillDue() const
{
    /// On the full-threshold window: held less, the spill would come later, under a block costly to sort.
    const size_t held_without_lowering = full_threshold_kept_bytes + full_threshold_new_bytes;
    return max_bytes_in_block_before_external_sort && held_without_lowering > max_bytes_in_block_before_external_sort
        && (!max_bytes_in_query_before_external_sort
            || getCurrentQueryMemoryUsage() > static_cast<Int64>(max_bytes_in_query_before_external_sort));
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
    spilled_sources.emplace_back(std::make_shared<BufferingFromFileSource>(
        sink->getPort().getSharedHeader(), std::move(sink->getHolder()), log));
    return bytes;
}

std::shared_ptr<BufferingToFileSink> MergeSortingTransform::prepareSpill()
{
    if (!tmp_data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TemporaryDataOnDisk is not set for MergeSortingTransform");
    temporary_files_num++;

    LOG_TRACE(log, "Will dump sorting block ({}, limit: {}) to disk (query memory: {}, limit: {})",
        formatReadableSizeWithBinarySuffix(sum_bytes_in_blocks),
        formatReadableSizeWithBinarySuffix(max_bytes_in_block_before_external_sort),
        formatReadableSizeWithBinarySuffix(getCurrentQueryMemoryUsage()),
        formatReadableSizeWithBinarySuffix(max_bytes_in_query_before_external_sort));

    /// If there's less free disk space than reserve_size, an exception will be thrown
    size_t reserve_size = getTemporaryFileReserveSize(sum_bytes_in_blocks, min_free_disk_space);
    SharedHeader shared_header_without_constants = std::make_shared<const Block>(header_without_constants);
    TemporaryBlockStreamHolder tmp_stream(shared_header_without_constants, tmp_data, reserve_size);
    merge_sorter = std::make_unique<MergeSorter>(
        shared_header_without_constants, std::move(chunks), description, max_merged_block_size, limit,
        merge_mode, max_block_bytes);
    auto sink = std::make_shared<BufferingToFileSink>(shared_header_without_constants, std::move(tmp_stream), log);

    if (!external_merging_sorted)
    {
        bool have_all_inputs = false;

        if (merge_mode == MergeSorter::Mode::MergeUniqueChunks)
        {
            /// The merges in memory make each input unique, as `DistinctSortedTransform` requires.
            external_merging_sorted = std::make_shared<DistinctSortedTransform>(
                SharedHeaders{}, shared_header_without_constants, description,
                /*already_emitted_flag_column=*/ std::nullopt, merge_sorter->getMaxMergedBlockSize(), have_all_inputs);
        }
        else
        {
            bool use_average_block_sizes = false;
            bool apply_virtual_row = false;

            auto merging_sorted = std::make_shared<MergingSortedTransform>(
                shared_header_without_constants,
                0,
                description,
                merge_sorter->getMaxMergedBlockSize(),
                /*max_merged_block_size_bytes=*/0,
                /*max_dynamic_subcolumns=*/std::nullopt,
                SortingQueueStrategy::Batch,
                limit,
                /*always_read_till_end_=*/ false,
                /*out_row_sources_buf=*/ nullptr,
                use_average_block_sizes,
                apply_virtual_row,
                /*virtual_row_prefetch_window=*/ 0,
                have_all_inputs);

            /// With external sorting this merge produces the sorted result of the stream, so it
            /// publishes the value at the limit instead of `generate` (see there).
            if (threshold_tracker && limit)
                merging_sorted->setTopKThresholdTracker(threshold_tracker, description.front().column_name, limit);

            external_merging_sorted = std::move(merging_sorted);
        }
    }

    sum_bytes_in_blocks = 0;
    sum_rows_in_blocks = 0;
    bytes_kept_by_remerge = 0;
    sort_input_rows = 0;
    rows_after_partial_sort = 0;
    full_threshold_kept_bytes = 0;
    full_threshold_new_bytes = 0;
    full_threshold_kept_rows = 0;
    full_threshold_new_rows = 0;
    lowered_result_known = false;
    return sink;
}

void MergeSortingTransform::serialize()
{
    current_chunk = merge_sorter->read();
    if (!current_chunk)
        merge_sorter.reset();
    /// A read of `MergeSorter::Mode::MergeUniqueChunks` that consumes only duplicates returns no rows. The
    /// run gets no block for it, and the next call reads on.
    else if (!current_chunk.hasRows())
        current_chunk.clear();
}

void MergeSortingTransform::generate()
{
    if (!generated_prefix)
    {
        if (temporary_files_num == 0)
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
            LOG_INFO(log, "There are {} temporary sorted parts to merge", temporary_files_num);

            processors.emplace_back(
                std::make_shared<MergeSorterSource>(
                    std::make_shared<const Block>(header_without_constants),
                    std::move(chunks),
                    description,
                    max_merged_block_size,
                    limit,
                    merge_mode));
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

size_t MergeSortingTransform::remergeThreshold() const
{
    /// Nothing to lower: the partial sort did not cut the blocks since the previous re-merge.
    if (rows_after_partial_sort >= sort_input_rows)
        return max_bytes_before_remerge;

    /// A re-merge copies `limit` rows: the fewer reach it per input row, the lower the threshold for the same copy
    /// work. In `double`: the maximum setting value overflows `size_t`.
    const double scaled = static_cast<double>(max_bytes_before_remerge) * static_cast<double>(rows_after_partial_sort)
        / static_cast<double>(sort_input_rows);
    const size_t scaled_bytes = scaled >= static_cast<double>(max_bytes_before_remerge)
        ? max_bytes_before_remerge
        : static_cast<size_t>(scaled);
    /// At least a few chunks of `limit` rows between re-merges, or 1 MiB: each costs a merge and a log record.
    constexpr size_t min_bytes = 1024 * 1024;
    const size_t few_chunks = 4 * limit * (sum_bytes_in_blocks / std::max<size_t>(1, sum_rows_in_blocks));
    return std::min(max_bytes_before_remerge, std::max({scaled_bytes, few_chunks, min_bytes}));
}

bool MergeSortingTransform::loweredThresholdRemergeDue(size_t bytes_for_remerge)
{
    /// A spill follows this chunk whatever is held: only the full-threshold re-merge is made before it.
    if (isSpillDue() || bytes_for_remerge <= remergeThreshold())
        return false;

    /// The rows the re-merge would keep may be the widest ones; found without copying, they decide whether it is
    /// made. They only change when a chunk brings a row that ranks before the last of them.
    if (!lowered_result_known
        || MergeSorter::firstRowRanksBefore(
            header_without_constants, lowered_last_kept_row, chunks.back(), description))
    {
        const size_t rows = static_cast<size_t>(std::min<UInt64>(limit, sum_rows_in_blocks));
        lowered_result_bytes = MergeSorter::byteSizeOfMergedRows(
            header_without_constants, chunks, description, rows, &lowered_last_kept_row);
        lowered_result_known = true;
    }
    const double result = static_cast<double>(lowered_result_bytes);
    const double input = static_cast<double>(sum_bytes_in_blocks);

    /// It must lower the memory by the ratio, as the full-threshold re-merge is judged; a NaN or huge ratio never
    /// passes, a non-positive one always does.
    const bool pays_off = remerge_lowered_memory_bytes_ratio <= 0.0
        || result * remerge_lowered_memory_bytes_ratio <= input;
    if (!pays_off)
        return false;

    /// The merge reserves its input rows, up to `limit`, and holds up to 3x its result (a merged `ColumnString`
    /// grows by reallocation, old and new buffer at once, to up to twice its bytes); without the lowering the sort
    /// then holds at least `max_bytes_before_remerge`, or the chunks and one block at a spill.
    const double reserved_rows
        = static_cast<double>(std::min<UInt64>({sum_rows_in_blocks, max_merged_block_size, limit}));
    const double held_next = max_bytes_in_block_before_external_sort
            && max_bytes_in_block_before_external_sort < max_bytes_before_remerge
        ? static_cast<double>(max_bytes_in_block_before_external_sort) + spillBlockBytes()
        : static_cast<double>(max_bytes_before_remerge);
    return input + reserved_rows * static_cast<double>(merged_reserve_bytes_per_row) + 3.0 * result <= held_next;
}

double MergeSortingTransform::spillBlockBytes() const
{
    const size_t rows = full_threshold_kept_rows + full_threshold_new_rows;
    if (!rows)
        return 0.0;
    const size_t bytes = full_threshold_kept_bytes + full_threshold_new_bytes;
    /// The block a spill merges: cut down to `max_block_bytes` by the average row, reserved by the row and filled
    /// with up to twice the bytes of its rows.
    const size_t block_rows
        = MergeSorter::calculateMaxMergedBlockSize(max_merged_block_size, max_block_bytes, rows, bytes);
    const double average_row = static_cast<double>(bytes) / static_cast<double>(rows);
    return static_cast<double>(std::min(rows, block_rows))
        * (static_cast<double>(merged_reserve_bytes_per_row) + 2.0 * average_row);
}

void MergeSortingTransform::remerge(bool at_full_threshold)
{
    LOG_DEBUG(log, "Re-merging intermediate ORDER BY data ({} blocks with {} rows) to save memory consumption", chunks.size(), sum_rows_in_blocks);

    /// The window of the full-threshold re-merge.
    const size_t full_threshold_window = full_threshold_kept_bytes + full_threshold_new_bytes;
    /// Spare capacity is released only when the blocks were cut to `limit` rows; with full blocks the re-merge
    /// keeps its cost.
    const bool cut_by_partial_sort = rows_after_partial_sort < sort_input_rows;

    /// NOTE Maybe concat all blocks and partial sort will be faster than merge?
    /// A re-merge at the lowered threshold keeps `limit` rows: its block is cut to them, so that the merged columns
    /// reserve no more.
    const size_t remerge_block_size = at_full_threshold
        ? max_merged_block_size
        : static_cast<size_t>(
              std::max<UInt64>(1, std::min<UInt64>({max_merged_block_size, limit, sum_rows_in_blocks})));
    MergeSorter remerge_sorter(
        std::make_shared<const Block>(header_without_constants),
        std::move(chunks),
        description,
        remerge_block_size,
        limit);

    Chunks new_chunks;
    size_t new_sum_rows_in_blocks = 0;
    size_t new_sum_bytes_in_blocks = 0;
    /// Before the spare capacity is released: what the sort keeps without the lowering.
    size_t new_sum_bytes_unshrunk = 0;

    while (auto chunk = remerge_sorter.read())
    {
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

    /// A re-merge without the lowering keeps its result and judges the chunks since; one at the lowered threshold
    /// leaves the window alone.
    if (at_full_threshold)
    {
        full_threshold_kept_bytes = new_sum_bytes_unshrunk;
        full_threshold_new_bytes = 0;
        full_threshold_kept_rows = new_sum_rows_in_blocks;
        full_threshold_new_rows = 0;
    }

    /// If the memory consumption was not lowered enough - we will not perform remerge anymore.
    /// Only a re-merge at the full threshold is judged, on the window the sort would see without the lowering.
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
    lowered_result_known = false;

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
