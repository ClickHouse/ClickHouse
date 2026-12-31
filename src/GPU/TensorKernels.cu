#include <GPU/TensorKernels.cuh>

#include <GPU/Cudf.cuh>

#include <rmm/exec_policy.hpp>

#include <thrust/tabulate.h>

#include <string>

namespace DB::GPU
{

namespace
{

template <typename T>
struct ElementOfRow
{
    const T * elements;
    size_t width;

    __device__ T operator()(size_t row) const { return elements[row * width]; }
};

template <typename T>
__host__ void copyElements(const char * from, size_t width, size_t index, size_t rows, char * to, cuda::stream_ref stream)
{
    T * const result = reinterpret_cast<T *>(to);
    thrust::tabulate(
        rmm::exec_policy_nosync(stream), result, result + rows, ElementOfRow<T>{reinterpret_cast<const T *>(from) + index, width});
}

template <typename T>
struct ElementOfRowAt
{
    const T * elements;
    size_t width;
    const int32_t * positions;

    __device__ T operator()(size_t index) const
    {
        const size_t row = index / width;
        return elements[static_cast<size_t>(positions[row]) * width + (index - row * width)];
    }
};

template <typename T>
__host__ void copyRows(const char * from, size_t width, const int32_t * positions, size_t rows, char * to, cuda::stream_ref stream)
{
    T * const result = reinterpret_cast<T *>(to);
    thrust::tabulate(
        rmm::exec_policy_nosync(stream),
        result,
        result + rows * width,
        ElementOfRowAt<T>{reinterpret_cast<const T *>(from), width, positions});
}

}

__host__ void copyElementOfRows(
    const char * from, GPUElementType type, size_t width, size_t index, size_t rows, char * to, cuda::stream_ref stream)
{
    if (index >= width)
        throwGPUError("an element past the end of a row of a tensor on the device");

    guarded("taking an element of " + std::to_string(rows) + " tensors", [&]
    {
        switch (type)
        {
            case GPUElementType::Float32: copyElements<float>(from, width, index, rows, to, stream); return;
            case GPUElementType::Float64: copyElements<double>(from, width, index, rows, to, stream); return;
            default: throwGPUError("a tensor on the device of elements other than Float32 and Float64");
        }
    });
}

__host__ void copyRowsAt(
    const char * from, GPUElementType type, size_t width, const int32_t * positions, size_t rows, char * to, cuda::stream_ref stream)
{
    guarded("compacting tensors to " + std::to_string(rows) + " rows", [&]
    {
        switch (type)
        {
            case GPUElementType::Float32: copyRows<float>(from, width, positions, rows, to, stream); return;
            case GPUElementType::Float64: copyRows<double>(from, width, positions, rows, to, stream); return;
            case GPUElementType::Int8:
            case GPUElementType::UInt8: copyRows<uint8_t>(from, width, positions, rows, to, stream); return;
            default: throwGPUError("a tensor on the device of elements other than Float32, Float64, Int8 and UInt8");
        }
    });
}

}
