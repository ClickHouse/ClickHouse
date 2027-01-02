#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

#include <memory>

namespace DB::GPU
{

class IJoinedBlock
{
public:
    virtual ~IJoinedBlock() = default;

    virtual DeviceBlock block() const = 0;
};

class CudfHashJoin
{
public:
    __host__ CudfHashJoin(GPUSpan<int32_t> left_keys, GPUSpan<int32_t> right_keys, cuda::stream_ref build_stream);
    __host__ ~CudfHashJoin();

    CudfHashJoin(const CudfHashJoin &) = delete;
    CudfHashJoin & operator=(const CudfHashJoin &) = delete;

    __host__ void addBlockToJoin(DeviceBlock block);

    __host__ void onBuildPhaseFinish();

    __host__ IJoinedBlock * joinBlock(DeviceBlock block, cuda::stream_ref stream) const;

private:
    class Impl;
    std::unique_ptr<Impl> impl;
};

using CudfHashJoinPtr = std::shared_ptr<CudfHashJoin>;

}
