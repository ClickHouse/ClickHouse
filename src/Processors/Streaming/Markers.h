#pragma once

#include <Processors/Chunk.h>

#include <Core/Field.h>

namespace DB
{

class Block;

}


namespace DB
{

struct IdleMarker : public ChunkInfoCloneable<IdleMarker>
{
    static Chunk create(const Block & header);
};

struct WatermarkMarker : public ChunkInfoCloneable<WatermarkMarker>
{
    Field watermark;

    static Chunk create(const Block & header, Field watermark_);
};

}
