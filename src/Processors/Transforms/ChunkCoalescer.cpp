#include <Processors/Transforms/ChunkCoalescer.h>

#include <Interpreters/Squashing.h>
#include <base/defines.h>

#include <utility>

namespace DB
{

bool ChunkCoalescer::add(Chunk chunk, UInt64 input_rows_)
{
    chassert(chunk.getChunkInfos().empty());
    input_rows += input_rows_;
    if (chunk.hasRows())
    {
        rows += chunk.getNumRows();
        chunks.push_back(std::move(chunk));
    }
    return !chunks.empty() && (rows >= min_rows || input_rows / MAX_INPUT_BLOCKS >= min_rows);
}

Chunk ChunkCoalescer::release()
{
    chassert(!chunks.empty());
    rows = 0;
    input_rows = 0;
    auto held = std::exchange(chunks, {});
    if (held.size() == 1)
        return std::move(held.front());
    return Squashing::squashWithoutChunkInfo(std::move(held));
}

}
