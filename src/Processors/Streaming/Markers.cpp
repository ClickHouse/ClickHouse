#include <Processors/Streaming/Markers.h>

namespace DB
{

Chunk IdleMarker::create(const Block & header)
{
    Chunk chunk(header.cloneEmptyColumns(), 0);
    chunk.getChunkInfos().add(std::make_shared<IdleMarker>());
    return chunk;
}

Chunk ActiveMarker::create(const Block & header)
{
    Chunk chunk(header.cloneEmptyColumns(), 0);
    chunk.getChunkInfos().add(std::make_shared<ActiveMarker>());
    return chunk;
}

Chunk WatermarkMarker::create(const Block & header, Field watermark_)
{
    auto marker = std::make_shared<WatermarkMarker>();
    marker->watermark = std::move(watermark_);

    Chunk chunk(header.cloneEmptyColumns(), 0);
    chunk.getChunkInfos().add(std::move(marker));
    return chunk;
}

Chunk BarrierMarker::create(const Block & header, String snapshot_id_)
{
    auto marker = std::make_shared<BarrierMarker>();
    marker->snapshot_id = std::move(snapshot_id_);

    Chunk chunk(header.cloneEmptyColumns(), 0);
    chunk.getChunkInfos().add(std::move(marker));
    return chunk;
}

bool isMarker(const Chunk & chunk)
{
    return chunk.getChunkInfos().has<IdleMarker>()
        || chunk.getChunkInfos().has<ActiveMarker>()
        || chunk.getChunkInfos().has<WatermarkMarker>()
        || chunk.getChunkInfos().has<BarrierMarker>();
}

}
