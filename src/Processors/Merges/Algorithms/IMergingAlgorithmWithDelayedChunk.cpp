#include <Processors/Merges/Algorithms/IMergingAlgorithmWithDelayedChunk.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Common/CurrentThread.h>


namespace DB
{

IMergingAlgorithmWithDelayedChunk::IMergingAlgorithmWithDelayedChunk(SharedHeader header_, size_t num_inputs, SortDescription description_)
    : description(std::move(description_))
    , header(std::move(header_))
    , current_inputs(num_inputs)
    , cursors(num_inputs)
    , inputs_origin_merge_tree_part_level(num_inputs)
{
}

void IMergingAlgorithmWithDelayedChunk::initializeQueue(Inputs inputs)
{
    current_inputs = std::move(inputs);

    for (size_t source_num = 0; source_num < current_inputs.size(); ++source_num)
    {
        if (!current_inputs[source_num].chunk)
            continue;

        cursors[source_num] = SortCursorImpl(
            *header,
            current_inputs[source_num].chunk.getColumns(),
            current_inputs[source_num].chunk.getNumRows(),
            description,
            source_num,
            current_inputs[source_num].permutation);

        inputs_origin_merge_tree_part_level[source_num] = getPartLevelFromChunk(current_inputs[source_num].chunk);
    }

    /// A single-column key without a collation compares cheaply even through the generic
    /// `SortCursor`, so it keeps the heap container (see `sortDescriptionCompareIsExpensive`).
    /// The algorithms consume rows one by one, so the batches only pay off by saving
    /// comparisons: with a cheap comparator the detection is skipped altogether.
    bool compare_is_expensive = sortDescriptionCompareIsExpensive(description);
    queue = SortingQueueForCursor<SortCursor, SortingQueueStrategy::Batch>(cursors, compare_is_expensive, compare_is_expensive);
}

void IMergingAlgorithmWithDelayedChunk::updateCursor(Input & input, size_t source_num)
{
    auto & current_input = current_inputs[source_num];

    /// Extend lifetime of last chunk.
    last_chunk.swap(current_input.chunk);
    last_chunk_sort_columns = std::move(cursors[source_num].sort_columns);

    current_input.swap(input);
    cursors[source_num].reset(current_input.chunk.getColumns(), *header, current_input.chunk.getNumRows(), current_input.permutation);

    inputs_origin_merge_tree_part_level[source_num] = getPartLevelFromChunk(current_input.chunk);

    queue.push(cursors[source_num]);
}

void IMergingAlgorithmWithDelayedChunk::checkCancellation()
{
    CurrentThread::checkIfNotCancelled();
}

}
