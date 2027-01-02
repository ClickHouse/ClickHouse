#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/QueryPlan/GPUChunk.h>

namespace DB
{

class TableJoin;

class IGPUJoin
{
public:
    virtual ~IGPUJoin() = default;

    [[nodiscard]] virtual const TableJoin & getTableJoin() const = 0;

    virtual void addBlockToJoin(GPUChunkPtr chunk) = 0;

    virtual void onBuildPhaseFinish() = 0;

    virtual GPUChunkPtr joinBlock(GPUChunkPtr chunk) = 0;
};

}

#endif
