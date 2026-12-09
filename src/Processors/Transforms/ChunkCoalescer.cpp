#include <Processors/Transforms/ChunkCoalescer.h>

#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Interpreters/Squashing.h>
#include <base/defines.h>

#include <ranges>
#include <utility>

namespace DB
{

ChunkCoalescer::ChunkCoalescer(const Block & header, Target target_)
    : target(target_)
{
    for (size_t position = 0; position < header.columns(); ++position)
        if (const auto & column = header.getByPosition(position).column; column && isColumnConst(*column))
            constants.emplace_back(position, column);
}

bool ChunkCoalescer::add(Chunk chunk, UInt64 input_rows_)
{
    chassert(chunk.getChunkInfos().empty());
    input_rows += input_rows_;
    if (chunk.hasRows())
    {
        rows += chunk.getNumRows();
        bytes += chunk.bytes();
        chunks.push_back(std::move(chunk));
    }
    return !chunks.empty()
        && (rows >= target.rows || (target.bytes && bytes >= target.bytes) || input_rows / MAX_INPUT_BLOCKS >= target.rows);
}

Chunk ChunkCoalescer::release()
{
    chassert(!chunks.empty());
    const UInt64 num_rows = std::exchange(rows, 0);
    bytes = 0;
    input_rows = 0;
    auto held = std::exchange(chunks, {});
    if (held.size() == 1)
        return std::move(held.front());

    /// `Squashing` turns a constant into a full column. So the constants leave the chunks before the join,
    /// from the last one down to keep the positions of the others, and return in ascending order after it.
    for (auto & chunk : held)
    {
        const UInt64 chunk_rows = chunk.getNumRows();
        Columns columns = chunk.detachColumns();
        for (const auto & [position, _] : constants | std::views::reverse)
            columns.erase(columns.begin() + position);
        chunk.setColumns(std::move(columns), chunk_rows);
    }
    Columns columns = Squashing::squashWithoutChunkInfo(std::move(held)).detachColumns();
    for (const auto & [position, column] : constants)
        columns.insert(columns.begin() + position, column->cloneResized(num_rows));
    return Chunk(std::move(columns), num_rows);
}

}
