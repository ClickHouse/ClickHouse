#include <Processors/Transforms/RecentKeysFilterTransform.h>

#include <Common/HashTable/Hash.h>

namespace DB
{

RecentKeysFilterTransform::RecentKeysFilterTransform(
    SharedHeader header, ColumnNumbers key_columns_, const RecentKeysFilter::Window & window, ChunkCoalescer::Target coalesce)
    : ICoalescingFilterTransform(header, coalesce)
    , key_columns(key_columns_)
    , recent_keys_filter(*header, std::move(key_columns_), window)
{
}

void RecentKeysFilterTransform::filter(Chunk & chunk)
{
    const size_t num_rows = chunk.getNumRows();
    if (!num_rows)
        return;

    /// The filter compares keys bit for bit, so it needs equal hashes only for bit-equal keys, which the weak
    /// hash of the key columns gives. Only the rows that the filter looks up are hashed.
    const auto & columns = chunk.getColumns();
    const auto hash_rows = [&](size_t first_row)
    {
        hashes.assign(num_rows - first_row, WEAK_HASH32_INITIAL_VALUE);
        for (const auto position : key_columns)
            columns[position]->computeHashInto(first_row, num_rows, hashes.data(), false);
        return hashes.data();
    };
    const size_t dropped = recent_keys_filter.filter(columns, num_rows, hash_rows, keep);
    if (!dropped)
        return;

    const size_t kept_rows = num_rows - dropped;
    Columns kept_columns = chunk.detachColumns();
    for (auto & column : kept_columns)
        column = column->filter(keep, kept_rows);
    chunk.setColumns(std::move(kept_columns), kept_rows);
}

}
