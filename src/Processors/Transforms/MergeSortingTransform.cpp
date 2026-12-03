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

    /// The row count of the partial sort is taken here even when there is nothing to sort: the chunk
    /// is passed on as is, and a nested sort must not find this info on it.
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
    /// The sort without the lowered threshold counts every chunk since its previous re-merge, as it arrived.
    full_threshold_new_bytes += chunk_bytes;
    chunks.push_back(std::move(chunk));

    /** If significant amount of data was accumulated, perform preliminary merging step.
      * When a spill is due, the kept bytes count too, so that a useful re-merge runs before spilling.
      */
    const size_t bytes_for_remerge = isSpillDue() ? sum_bytes_in_blocks : sum_bytes_in_blocks - bytes_kept_by_remerge;
    /// The re-merge without the lowering is due on its own window: the chunks accumulated since its previous one,
    /// kept chunk counted when a spill is due.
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
    /// Judged on what the sort would hold without the lowered threshold. Held less, it would spill later, and a
    /// block whose partial sort needs much memory could be sorted on top of what is still held.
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

    /// A re-merge copies `limit` rows; with `rows_after_partial_sort` of `sort_input_rows` input rows reaching this
    /// transform since the previous re-merge, the same copy work per input row allows a proportionally lower threshold.
    /// The product is computed in `double` and capped before it is converted back: the maximum setting value is not
    /// representable as `size_t` once it has been rounded up.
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

bool MergeSortingTransform::loweredThresholdRemergeDue(size_t bytes_for_remerge) const
{
    /// A spill is due on the window without the lowering and follows this chunk whatever is held: only the re-merge
    /// at the full threshold is made before it, as it is without the lowering.
    if (isSpillDue() || bytes_for_remerge <= remergeThreshold())
        return false;

    /// A re-merge holds its input and its result at once, and how large the result is, is only known once it is made:
    /// the rows it keeps may be the widest ones. They are found without copying them instead, and the re-merge waits
    /// while they are too many. The re-merge at the full threshold is made in the meantime, as it is made without the
    /// lowering.
    const size_t rows = static_cast<size_t>(std::min<UInt64>(limit, sum_rows_in_blocks));
    const double result = static_cast<double>(
        MergeSorter::byteSizeOfMergedRows(header_without_constants, chunks, description, rows));
    const double input = static_cast<double>(sum_bytes_in_blocks);

    /// It has to lower the memory by `remerge_sort_lowered_memory_bytes_ratio`, the measure the re-merge at the full
    /// threshold is judged by. The ratio is an unrestricted float: NaN and huge values leave every re-merge to the
    /// full threshold, and one that is not positive never fails the check, as it never does there.
    const bool pays_off = remerge_lowered_memory_bytes_ratio <= 0.0
        || result * remerge_lowered_memory_bytes_ratio <= input;
    if (!pays_off)
        return false;

    /// A merged column of strings keeps up to twice the bytes of its rows, and grows by reallocation, which holds the
    /// old and the new buffer at once: a re-merge holds up to three times its result besides its input. What the sort
    /// does next without the lowering holds more than that: the re-merge at the full threshold has
    /// `max_bytes_before_remerge` of chunks in memory, and a spill at `max_bytes_before_external_sort` the chunks
    /// and one merged block of at most `max_merged_block_size` rows. The lowered one is made only while it holds less.
    const double average_row_bytes
        = static_cast<double>(sum_bytes_in_blocks) / static_cast<double>(std::max<size_t>(1, sum_rows_in_blocks));
    const double one_merged_block
        = average_row_bytes * static_cast<double>(std::min(max_merged_block_size, sum_rows_in_blocks));
    const double held_next = max_bytes_in_block_before_external_sort
            && max_bytes_in_block_before_external_sort < max_bytes_before_remerge
        ? static_cast<double>(max_bytes_in_block_before_external_sort) + one_merged_block
        : static_cast<double>(max_bytes_before_remerge);
    return input + 3.0 * result <= held_next;
}

void MergeSortingTransform::remerge(bool at_full_threshold)
{
    LOG_DEBUG(log, "Re-merging intermediate ORDER BY data ({} blocks with {} rows) to save memory consumption", chunks.size(), sum_rows_in_blocks);

    /// The window the sort without the lowering sees here: the chunk it kept plus the chunks accumulated since.
    const size_t full_threshold_window = full_threshold_kept_bytes + full_threshold_new_bytes;
    /// The merged chunks release their spare capacity only when the partial sort cut the blocks of this
    /// re-merge down to `limit` rows: with full blocks the re-merge keeps its previous cost and benefit.
    const bool cut_by_partial_sort = rows_after_partial_sort < sort_input_rows;

    /// NOTE Maybe concat all blocks and partial sort will be faster than merge?
    MergeSorter remerge_sorter(std::make_shared<const Block>(header_without_constants), std::move(chunks), description, max_merged_block_size, limit);

    Chunks new_chunks;
    size_t new_sum_rows_in_blocks = 0;
    size_t new_sum_bytes_in_blocks = 0;
    /// The result as the re-merge made it, before the spare capacity is released: that is what the sort without
    /// the lowering keeps.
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

    /// This was one of the re-merges the sort makes without the lowered threshold: it keeps the result from now on,
    /// and the next one judges the chunks accumulated since. A re-merge at the lowered threshold was made because
    /// its result pays off, and leaves the window as it is.
    if (at_full_threshold)
    {
        full_threshold_kept_bytes = new_sum_bytes_unshrunk;
        full_threshold_new_bytes = 0;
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
