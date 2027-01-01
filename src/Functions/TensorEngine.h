#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Functions/TensorLayout.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <tensor_engine.h>

#include <array>
#include <atomic>
#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// Conversions between ClickHouse and Tensor Engine (see `tensor_engine.h`).
namespace TensorEngine
{

inline void checkVersion()
{
    if (te_abi_version() != TE_ABI_VERSION)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected version of the ABI of the tensor library: {}, expected {}", te_abi_version(), TE_ABI_VERSION);
}

inline uint32_t getDType(TypeIndex element_type)
{
    switch (element_type)
    {
        case TypeIndex::Float32: return TE_FLOAT32;
        case TypeIndex::Float64: return TE_FLOAT64;
        case TypeIndex::Int8: return TE_INT8;
        case TypeIndex::Int16: return TE_INT16;
        case TypeIndex::Int32: return TE_INT32;
        case TypeIndex::Int64: return TE_INT64;
        case TypeIndex::UInt8: return TE_UINT8;
        case TypeIndex::UInt16: return TE_UINT16;
        case TypeIndex::UInt32: return TE_UINT32;
        case TypeIndex::UInt64: return TE_UINT64;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements of a tensor: {}", element_type);
    }
}

inline TypeIndex getElementType(uint32_t dtype)
{
    switch (dtype)
    {
        case TE_FLOAT32: return TypeIndex::Float32;
        case TE_FLOAT64: return TypeIndex::Float64;
        case TE_INT8: return TypeIndex::Int8;
        case TE_INT16: return TypeIndex::Int16;
        case TE_INT32: return TypeIndex::Int32;
        case TE_INT64: return TypeIndex::Int64;
        case TE_UINT8: return TypeIndex::UInt8;
        case TE_UINT16: return TypeIndex::UInt16;
        case TE_UINT32: return TypeIndex::UInt32;
        case TE_UINT64: return TypeIndex::UInt64;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements from the tensor library: {}", dtype);
    }
}

inline te_descriptor makeDescriptor(const TensorLayout & layout)
{
    return {
        .dtype = getDType(layout.element_type),
        .encoding = TE_PLAIN,
        .rank = static_cast<uint32_t>(layout.getRank()),
        .shape = layout.shape.data()};
}

/// Adds the memory that the last computation of Tensor Engine on this thread used to the `ProfileEvents` of the query, and
/// updates the metric of the weights on the GPU. Call it with the result of every function that computes, before the check
/// of the code. Returns the code.
int32_t recordMemory(int32_t code);

/// Only updates the metric of the weights on the GPU. Call it after a model or a constant is released.
void updateGPUWeightBytes();

/// The identity of a new constant for `te_batch::cache_key`. It is unique in the process, since the GPU keeps its copies of
/// the constants for the whole process.
inline std::array<uint8_t, 16> newConstantIdentity()
{
    static std::atomic<UInt64> last{0};
    std::array<uint8_t, 16> identity{};
    const UInt64 number = ++last;
    std::memcpy(identity.data(), &number, sizeof(number));
    return identity;
}

/// Whether Tensor Engine has a device, on a stream of the GPU engine of the server, so that `te_matmul_on_device` can take
/// the memory of that engine. Set at the start of the server.
inline std::atomic<bool> shares_gpu{false};

/// Whether Tensor Engine has a device, on any stream.
inline std::atomic<bool> uses_gpu{false};

/// Drops the device copy of the constant with the 16-byte `identity`, see `te_forget_constant`. It does not throw, since
/// it is called from destructors.
inline void forgetConstant(const uint8_t * identity)
{
    te_error error{};
    if (te_forget_constant(identity, &error) != TE_OK)
        LOG_WARNING(getLogger("TensorGraph"), "Cannot drop a constant from the GPU: {}", std::string_view(error.message));
    updateGPUWeightBytes();
}

/// Runs the direct products with constant inputs on `cu_stream`, a stream of the primary context of the device, which
/// stays owned by the caller until `releaseGPU`. See `te_gpu_set_stream`.
inline void useGPUStream(void * cu_stream)
{
    te_error error{};
    if (te_gpu_set_stream(0, cu_stream, &error) == TE_OK)
    {
        shares_gpu = true;
        uses_gpu = true;
        return;
    }
    LOG_WARNING(getLogger("TensorGraph"), "Cannot use the GPU stream, the products with constant inputs run on the CPU: {}", std::string_view(error.message));
}

/// Stops the use of the GPU: the products run on the CPU, and the device, with its cached weights, is dropped.
inline void releaseGPU()
{
    shares_gpu = false;
    uses_gpu = false;
    te_gpu_set_device(-1, nullptr);
    updateGPUWeightBytes();
}

/// Uses the CUDA device `index` for the direct products with constant inputs. If the device cannot be used,
/// for example because there is no CUDA device, the products run on the CPU.
inline void useGPU(int32_t index)
{
    te_error error{};
    if (te_gpu_set_device(index, &error) == TE_OK)
    {
        uses_gpu = true;
        return;
    }
    LOG_WARNING(getLogger("TensorGraph"), "Cannot use the GPU, the products with constant inputs run on the CPU: {}", std::string_view(error.message));
}

/// `mismatch_error_code` is for the arguments whose element types or shapes do not fit.
inline void checkError(int32_t code, const te_error & error, std::string_view function_name, int mismatch_error_code)
{
    if (code == TE_OK)
        return;

    int error_code = ErrorCodes::LOGICAL_ERROR;
    switch (code)
    {
        case TE_UNSUPPORTED_DTYPE:
        case TE_DTYPE_MISMATCH:
        case TE_UNSUPPORTED_RANK:
        case TE_SHAPE_MISMATCH:
            error_code = mismatch_error_code;
            break;
        case TE_SIZE_OVERFLOW:
            error_code = ErrorCodes::TOO_LARGE_ARRAY_SIZE;
            break;
        case TE_RESOURCE_EXHAUSTED:
            error_code = ErrorCodes::CANNOT_ALLOCATE_MEMORY;
            break;
        case TE_INVALID_GRAPH:
        case TE_INPUT_MISMATCH:
            error_code = ErrorCodes::BAD_ARGUMENTS;
            break;
        case TE_INDEX_OUT_OF_RANGE:
            error_code = ErrorCodes::ARGUMENT_OUT_OF_BOUND;
            break;
        default:
            break;
    }
    throw Exception(error_code, "Cannot execute function {}: {}", function_name, std::string_view(error.message));
}

}

}

#endif
