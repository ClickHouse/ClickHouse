#include <Processors/ChunkHints.h>


namespace DB
{

ChunkInfo::Ptr ChunkHints::merge(const ChunkInfo::Ptr &) const
{
    return std::make_shared<ChunkHints>();
}

ChunkHints::Bounds ChunkHints::extractBounds(Chunk & chunk, const Columns & columns)
{
    Bounds bounds;
    const auto hints = chunk.getChunkInfos().extract<ChunkHints>();
    if (!hints)
        return bounds;

    for (const auto & column_hints : hints->columns)
    {
        if (!column_hints.range)
            continue;

        for (size_t position = 0; position < columns.size(); ++position)
            if (columns[position].get() == column_hints.column.get())
                bounds.push_back({.position = position, .range = *column_hints.range});
    }
    return bounds;
}

void ChunkHints::attachBounds(Chunk & chunk, const Bounds & bounds, const Columns & columns)
{
    if (bounds.empty())
        return;

    auto hints = std::make_shared<ChunkHints>();
    hints->columns.reserve(bounds.size());
    for (const auto & bound : bounds)
        hints->columns.push_back({.column = columns[bound.position], .range = bound.range});
    chunk.getChunkInfos().add(std::move(hints));
}

}
