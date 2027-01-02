#pragma once

#include <array>
#include <memory>
#include <tuple>
#include <utility>

#include <cuda/stream>
#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

#include <cstddef>
#include <cstdint>
#include <exception>

namespace cudf
{
class table;
class table_view;
}

namespace DB::GPU
{

/// Resets the last error of the CUDA runtime, so that it is not taken for the error of a later call.
__host__ inline void clearDeviceError()
{
    cudaGetLastError();
}

/// Runs `body`, which queues work on `stream`. If it throws, waits for what it queued before the exception goes on, as
/// that work may still read or write memory that the unwinding frees, and that the pools give to other queries.
template <typename Body>
__host__ void waitOnFailure(cuda::stream_ref stream, Body && body)
{
    try
    {
        body();
    }
    catch (...)
    {
        cudaStreamSynchronize(stream.get());
        clearDeviceError();
        throw;
    }
}

/// The most rows of a batch on the device: cuDF takes at most this many rows in a column, and the kernels index the
/// rows with 32 bits.
constexpr size_t max_batch_rows = (1UL << 31) - 1;

[[noreturn]] __host__ void throwGPUError(const char * message);

[[noreturn]] __host__ void throwCudaError(cudaError_t status, const char * message);

__host__ inline void checkCuda(cudaError_t status, const char * message)
{
    if (status != cudaSuccess)
        throwCudaError(status, message);
}

/// Runs `body`, a call of the `cuda::` library of CCCL, which throws `cuda::cuda_error`, as one of `checkCuda`.
template <typename Body>
__host__ decltype(auto) checkCudaCall(const char * message, Body && body)
{
    try
    {
        return body();
    }
    catch (const cuda::cuda_error & error)
    {
        throwCudaError(static_cast<cudaError_t>(error.status()), message);
    }
}

/// Makes the work queued on `waiter` from now on wait on the device for the work queued on `producer` until now.
__host__ inline void waitFor(cuda::stream_ref waiter, cuda::stream_ref producer)
{
    checkCudaCall("Cannot make a stream of the device wait for another", [&] { waiter.wait(producer); });
}

/// The legacy default stream, which every other blocking stream waits for, and the per-thread default one.
__host__ inline bool isDefaultStream(cuda::stream_ref stream)
{
    return stream.get() == cudaStreamLegacy || stream.get() == nullptr;
}

__host__ bool isClickHouseException(const std::exception & exception);

/// Shared by code of libstdc++ and libc++, whose `std::span` differ.
template <typename T>
struct GPUSpan
{
    const T * values = nullptr;
    size_t count = 0;

    __host__ GPUSpan() = default;

    __host__ GPUSpan(const T * values_, size_t count_)
        : values(values_), count(count_)
    {
    }

    template <typename Container, typename = typename Container::value_type>
    __host__ GPUSpan(const Container & container) /// NOLINT
        : values(container.data()), count(container.size())
    {
    }

    __host__ const T & operator[](size_t index) const { return values[index]; }

    __host__ size_t size() const { return count; }
    __host__ bool empty() const { return count == 0; }

    __host__ const T * begin() const { return values; }
    __host__ const T * end() const { return values + count; }
};

enum class GPUElementType : int
{
    UInt8 = 0,
    UInt16 = 1,
    UInt32 = 2,
    UInt64 = 3,
    Int8 = 4,
    Int16 = 5,
    Int32 = 6,
    Int64 = 7,
    Float32 = 8,
    Float64 = 9,
    String = 10,
};

enum class GPUAggregationKind : int
{
    Sum = 0,
    Min = 1,
    Max = 2,
    Count = 3,
    Mean = 4,
    VarPop = 5,
    VarSamp = 6,
    StddevPop = 7,
    StddevSamp = 8,
    /// Of `x * x`: only a partial result of a variance, not an aggregate of a query.
    SumSquares = 9,
};

/// A variance or a standard deviation, which is finished of a `count`, a `sum` and a `SumSquares`.
__host__ __device__ constexpr bool isVariance(GPUAggregationKind aggregation)
{
    return aggregation == GPUAggregationKind::VarPop || aggregation == GPUAggregationKind::VarSamp
        || aggregation == GPUAggregationKind::StddevPop || aggregation == GPUAggregationKind::StddevSamp;
}

struct GPUGroupByAggregate
{
    static constexpr uint32_t no_column = ~uint32_t{0};

    GPUAggregationKind aggregation;
    uint32_t column;
    GPUElementType result_type;
};

enum class GPUCodec : int
{
    LZ4 = 0,
    ZSTD = 1,
    /// Expanded by chunks, each a call of nvcomp, see `CompressedHostColumn::append`.
    GDEFLATE = 2,
    /// A block the host expanded, of a codec the device does not, which the device copies as it is.
    NONE = 3,
};

enum class GPUColumnKind : int
{
    Fixed = 0,
    Variable = 1,
};

__host__ __device__ constexpr GPUColumnKind columnKindOf(GPUElementType type)
{
    return type == GPUElementType::String ? GPUColumnKind::Variable : GPUColumnKind::Fixed;
}

struct DeviceFixedColumn
{
    const GPUElementType element_type = GPUElementType::UInt8;
    const char * const data = nullptr;
    const size_t rows = 0;
};

/// `offsets` holds `rows + 1` values, and may be null when `rows` is 0. `chars_bytes` is at least where the last row ends:
/// the bytes may go on after it.
struct DeviceVariableColumn
{
    const uint64_t * const offsets = nullptr;
    const char * const chars = nullptr;
    const size_t rows = 0;
    const size_t chars_bytes = 0;
};

/// The rows of the device that a filter keeps, a bit each in 32-bit words; without words, all of them.
struct DeviceBitmask
{
    const uint32_t * words = nullptr;
    size_t rows = 0;

    __host__ bool keepsAll() const { return words == nullptr; }
};

struct DeviceColumnView
{
    GPUColumnKind kind;
    union
    {
        DeviceFixedColumn fixed;
        DeviceVariableColumn variable;
    };
    const uint8_t * null_mask = nullptr;

    __host__ DeviceColumnView() : kind(GPUColumnKind::Fixed), fixed{} { }
    __host__ DeviceColumnView(const DeviceFixedColumn & fixed_) : kind(GPUColumnKind::Fixed), fixed(fixed_) { } /// NOLINT
    __host__ DeviceColumnView(const DeviceVariableColumn & variable_) : kind(GPUColumnKind::Variable), variable(variable_) { } /// NOLINT

    __host__ size_t rows() const { return kind == GPUColumnKind::Fixed ? fixed.rows : variable.rows; }

    __host__ GPUElementType type() const { return kind == GPUColumnKind::Fixed ? fixed.element_type : GPUElementType::String; }
};

class DeviceBlock
{
public:
    __host__ explicit DeviceBlock(GPUSpan<DeviceColumnView> && columns_)
        : columns(std::move(columns_))
    {
    }

    [[nodiscard]] const GPUSpan<DeviceColumnView> & getColumns() const
    {
        return columns;
    }

    [[nodiscard]] __host__ std::unique_ptr<cudf::table_view> convertBlock() const;

private:
    GPUSpan<DeviceColumnView> columns;
};

using DeviceBlockPtr = std::shared_ptr<DeviceBlock>;

struct HostColumnView
{
    GPUElementType element_type;
    char * data = nullptr;
    size_t rows = 0;
};

__host__ __device__ constexpr bool isInteger(GPUElementType type)
{
    return type != GPUElementType::Float32 && type != GPUElementType::Float64 && type != GPUElementType::String;
}

__host__ __device__ constexpr bool isUnsigned(GPUElementType type)
{
    return type == GPUElementType::UInt8 || type == GPUElementType::UInt16 || type == GPUElementType::UInt32 || type == GPUElementType::UInt64;
}

__host__ __device__ constexpr size_t sizeOf(GPUElementType type)
{
    switch (type)
    {
        case GPUElementType::UInt8:
        case GPUElementType::Int8:
            return 1;
        case GPUElementType::UInt16:
        case GPUElementType::Int16:
            return 2;
        case GPUElementType::UInt32:
        case GPUElementType::Int32:
        case GPUElementType::Float32:
            return 4;
        case GPUElementType::UInt64:
        case GPUElementType::Int64:
        case GPUElementType::Float64:
            return 8;
        case GPUElementType::String:
            return 0;
    }
    return 0;
}

}
