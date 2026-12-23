#pragma once

#include <Columns/ColumnBatch.h>
#include <Common/PODArray.h>
#include <Processors/Chunk.h>

#include <algorithm>

namespace DB
{

/// Chunk-local half-open range of rows `[start, start + length)`.
struct ChunkRowRange
{
    UInt64 start = 0;
    UInt64 length = 0;
};

/// Selects ordered, disjoint slices of one source chunk. Both `ChunkRowRange` and the buffered
/// slices of negative `LIMIT BY` provide a start and a length.
template <typename Slices>
UInt64 materializeSlicesIntoChunk(Chunk & chunk, Columns source_columns, const Slices & slices)
{
    chassert(!slices.empty());
    const UInt64 first = slices.front().start;
    UInt64 end = first;
    UInt64 rows = 0;
    for (const auto & slice : slices)
    {
        chassert(slice.length && slice.start >= end);
        end = slice.start + slice.length;
        rows += slice.length;
    }

    /// A columnless chunk only needs the output row count. Whole columns can be reused as they are.
    chassert(source_columns.empty() || end <= source_columns.front()->size());
    if (!source_columns.empty() && rows != source_columns.front()->size())
    {
        /// Adjacent slices such as `[1, 3)` and `[3, 5)` need a single cut. A gap
        /// makes the span longer than the selected rows, so build a mask instead.
        if (end - first == rows)
            ColumnBatch(source_columns).cut(first, rows);
        else
        {
            IColumn::Filter mask(source_columns.front()->size(), 0);
            for (const auto & slice : slices)
                std::fill_n(mask.begin() + slice.start, slice.length, UInt8{1});
            ColumnBatch(source_columns).filter(mask, rows);
        }
    }
    chunk.setColumns(std::move(source_columns), rows);
    return rows;
}

}
