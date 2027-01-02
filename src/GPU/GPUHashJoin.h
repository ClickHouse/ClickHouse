#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/CudfHashJoin.cuh>
#include <GPU/GPUMemory.h>
#include <GPU/IGPUJoin.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block_fwd.h>

#include <memory>
#include <vector>

namespace DB::GPU
{

class GPUHashJoin : public IGPUJoin
{
public:
    static const char * whyNotSupported(const TableJoin & table_join);

    GPUHashJoin(
        std::shared_ptr<const TableJoin> table_join_,
        const Block & left_header,
        const Block & right_header,
        StreamPtr build_stream_);

    [[nodiscard]] const TableJoin & getTableJoin() const override { return *table_join; }

    void addBlockToJoin(GPUChunkPtr chunk) override;

    void onBuildPhaseFinish() override;

    GPUChunkPtr joinBlock(GPUChunkPtr chunk) override;

private:
    const std::shared_ptr<const TableJoin> table_join;
    const StreamPtr build_stream;
    std::vector<GPUChunkPtr> right_side_chunks;
    std::unique_ptr<CudfHashJoin> cudf_hash_join;
};

}

#endif
