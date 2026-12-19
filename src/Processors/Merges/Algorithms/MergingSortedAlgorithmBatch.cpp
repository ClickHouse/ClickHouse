#include <Processors/Merges/Algorithms/MergingSortedAlgorithm.h>


namespace DB
{

void MergingSortedAlgorithm::initializeBatchQueue()
{
    queue_variants.callOnBatchVariant([&](auto & queue)
    {
        using QueueType = std::decay_t<decltype(queue)>;
        queue = QueueType(cursors);
    });
}

void MergingSortedAlgorithm::pushToBatchQueue(size_t source_num)
{
    queue_variants.callOnBatchVariant([&](auto & queue)
    {
        queue.push(cursors[source_num]);
    });
}

IMergingAlgorithm::Status MergingSortedAlgorithm::mergeBatch()
{
    return queue_variants.callOnBatchVariant([&](auto & queue)
    {
        return mergeBatchImpl(queue);
    });
}

template <typename TSortingQueue>
IMergingAlgorithm::Status MergingSortedAlgorithm::mergeBatchImpl(TSortingQueue & queue)
{
    /// Take rows in required order and put them into `merged_data`, while the rows are no more than `max_block_size`
    while (queue.isValid())
    {
        if (merged_data.hasEnoughRows())
            return Status(merged_data.pull());

        auto [current_ptr, initial_batch_size] = queue.current();
        auto current = *current_ptr;

        /// A one-row batch cannot be shortened: `hasEnoughRows` has just checked the block limits and there is no `limit`.
        if (initial_batch_size == 1 && !limit && !current.impl->isLast())
        {
            insertRow(*current.impl);
            queue.next(1);
            continue;
        }

        bool batch_skip_last_row = false;
        if (current.impl->isLast(initial_batch_size) && current_inputs[current.impl->order].skip_last_row)
        {
            batch_skip_last_row = true;

            if (initial_batch_size == 1)
            {
                /// Get the next block from the corresponding source, if there is one.
                queue.removeTop();
                return Status(current.impl->order);
            }
        }

        UInt64 merged_rows = merged_data.mergedRows();
        size_t updated_batch_size = initial_batch_size;

        if (merged_rows + updated_batch_size > merged_data.maxBlockSize())
        {
            batch_skip_last_row = false;
            updated_batch_size -= merged_rows + updated_batch_size - merged_data.maxBlockSize();
        }

        /// A chunk moved whole is never clipped to the block limits; only the `limit` checks below read its batch size.
        const bool insert_whole_chunk = current.impl->isFirst()
            && current.impl->isLast(initial_batch_size)
            && !current_inputs[current.impl->order].skip_last_row;

        if (!insert_whole_chunk || limit)
        {
            const size_t insertable_rows = updated_batch_size - static_cast<size_t>(batch_skip_last_row);
            const size_t rows_before_flush = merged_data.rowsToInsertBeforeFlush(
                current.impl->all_columns,
                current.impl->getRow(),
                insertable_rows,
                current.impl->rows,
                source_extra_bytes_per_row[current.impl->order]);

            if (rows_before_flush < insertable_rows)
            {
                batch_skip_last_row = false;
                updated_batch_size = rows_before_flush;
            }
        }

        bool limit_reached = false;

        if (limit && merged_rows + updated_batch_size >= limit && !batch_skip_last_row)
        {
            updated_batch_size -= merged_rows + updated_batch_size - limit;
            limit_reached = true;
        }
        else if (limit && merged_rows + updated_batch_size > limit)
        {
            batch_skip_last_row = false;
            updated_batch_size -= merged_rows + updated_batch_size - limit;
            limit_reached = true;
        }

        if (unlikely(insert_whole_chunk))
        {
            /** This is special optimization if current cursor is totally less than next cursor.
              * We want to insert current cursor chunk directly in merged data.
              *
              * First if merged_data is not empty we need to flush it.
              * We will get into the same condition on next mergeBatch call.
              *
              * Then we can insert chunk directly in merged data.
              */
            if (merged_data.mergedRows() != 0)
                return Status(merged_data.pull());

            insertChunk(current.impl->order);

            /// We will get the next block from the corresponding source, if there is one.
            queue.removeTop();

            auto result = Status(merged_data.pull(), limit_reached);
            if (!limit_reached)
                result.required_source = current.impl->order;

            return result;
        }

        size_t insert_rows_size = updated_batch_size - static_cast<size_t>(batch_skip_last_row);
        insertRows(*current.impl, insert_rows_size);

        if (limit_reached)
            break;

        if (!current->isLast(updated_batch_size))
        {
            queue.next(updated_batch_size);
        }
        else
        {
            /// We will get the next block from the corresponding source, if there is one.
            queue.removeTop();
            return Status(current.impl->order);
        }
    }

    return Status(merged_data.pull(), true);
}

}
