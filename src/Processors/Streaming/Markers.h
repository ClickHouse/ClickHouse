#pragma once

#include <Processors/Chunk.h>

#include <Core/Field.h>
#include <Core/Block.h>

namespace DB
{

struct IdleMarker : public ChunkInfoCloneable<IdleMarker>
{
    static Chunk create(const Block & header);
};

struct ActiveMarker : public ChunkInfoCloneable<ActiveMarker>
{
    static Chunk create(const Block & header);
};

struct WatermarkMarker : public ChunkInfoCloneable<WatermarkMarker>
{
    Field watermark;

    static Chunk create(const Block & header, Field watermark_);
};

struct BarrierMarker : public ChunkInfoCloneable<BarrierMarker>
{
    String snapshot_id;

    static Chunk create(const Block & header, String snapshot_id_);
};

bool isMarker(const Chunk & chunk);

}
