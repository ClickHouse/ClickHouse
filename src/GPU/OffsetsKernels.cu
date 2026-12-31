#include <GPU/OffsetsKernels.cuh>

#include <GPU/Cudf.cuh>

#include <rmm/exec_policy.hpp>

#include <thrust/iterator/transform_iterator.h>
#include <thrust/scan.h>
#include <thrust/transform.h>

#include <string>

namespace DB::GPU
{

namespace
{

/// Saturates at `limit + 1`, which keeps it associative and free of overflow.
struct SaturatingAdd
{
    uint64_t limit;

    __device__ uint64_t operator()(uint64_t a, uint64_t b) const { return a > limit || b > limit || a > limit - b ? limit + 1 : a + b; }
};

struct ClampTo
{
    uint64_t limit;

    __device__ uint64_t operator()(uint64_t size) const { return size > limit ? limit + 1 : size; }
};

struct AtMost
{
    uint64_t limit;

    __device__ uint64_t operator()(uint64_t offset) const { return offset > limit ? limit : offset; }
};

}

__host__ void offsetsFromSizesWithin(uint64_t * offsets, size_t count, uint64_t limit, uint64_t * end, cuda::stream_ref stream)
{
    if (count == 0)
    {
        *end = 0;
        return;
    }

    guarded("turning " + std::to_string(count) + " string sizes into offsets", [&]
    {
        const auto policy = rmm::exec_policy_nosync(stream);
        uint64_t * const ends = offsets + 1;
        const auto sizes = thrust::make_transform_iterator(ends, ClampTo{limit});
        thrust::inclusive_scan(policy, sizes, sizes + count, ends, SaturatingAdd{limit});
        checkCuda(
            cudaMemcpyAsync(end, ends + count - 1, sizeof(uint64_t), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the end of the strings back");
        thrust::transform(policy, ends, ends + count, ends, AtMost{limit});
    });
}

}
