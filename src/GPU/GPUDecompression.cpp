#include <GPU/GPUDecompression.h>

#if USE_GPU

#include <GPU/CompressedHostColumn.h>
#include <GPU/GPUDevice.h>
#include <GPU/GPUMemory.h>

#include <Common/Exception.h>
#include <base/scope_guard.h>

#include <nvcomp/gdeflate.h>
#include <nvcomp/lz4.h>
#include <nvcomp/zstd.h>

#if USE_TENSOR_ENGINE
#    include <tensor_engine.h>
#endif

#include <algorithm>
#include <cstring>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
    extern const int GPU_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace DB::GPU
{

namespace
{

void checkNvcomp(nvcompStatus_t status, const char * what)
{
    if (status != nvcompSuccess)
        throw Exception(ErrorCodes::GPU_ERROR, "{}: nvcomp status {}", what, static_cast<int>(status));
}

/// Calls `call` with the functions of nvcomp that expand `codec`: the one that sizes its scratch space, the one that queues
/// the expansion, and the options they take.
template <typename Call>
void withNvcompCodec(GPUCodec codec, Call && call)
{
    switch (codec)
    {
        case GPUCodec::LZ4:
            call(nvcompBatchedLZ4DecompressGetTempSize, nvcompBatchedLZ4DecompressAsync, nvcompBatchedLZ4DecompressDefaultOpts);
            return;
        case GPUCodec::ZSTD:
            call(nvcompBatchedZstdDecompressGetTempSize, nvcompBatchedZstdDecompressAsync, nvcompBatchedZstdDecompressDefaultOpts);
            return;
        case GPUCodec::GDEFLATE:
            call(
                nvcompBatchedGdeflateDecompressGetTempSize,
                nvcompBatchedGdeflateDecompressAsync,
                nvcompBatchedGdeflateDecompressDefaultOpts);
            return;
        case GPUCodec::NONE:
            break;
    }
    throw Exception(ErrorCodes::GPU_ERROR, "GPU codec {} that nvcomp does not expand", static_cast<int>(codec));
}

template <typename T>
T * arrayAt(char * base, size_t & offset, size_t count)
{
    T * const values = reinterpret_cast<T *>(base + offset);
    offset += count * sizeof(T);
    return values;
}

/// The chunks of one codec that one batched call of nvcomp expands, in the arrays it takes: where each is on the device,
/// and where it goes. nvcomp expands a chunk by a warp, so that thousands in one launch fill the device, and their
/// statuses are checked with one wait on the device.
struct NvcompBatch
{
    GPUCodec codec;
    std::vector<const void *> compressed;
    std::vector<void *> destinations;
    std::vector<size_t> compressed_bytes;
    std::vector<size_t> decompressed_bytes;
    size_t decompressed_total = 0;
    size_t max_decompressed = 0;

    size_t size() const { return compressed.size(); }

    void add(const char * from, size_t from_bytes, char * to, size_t to_bytes)
    {
        compressed.push_back(from);
        compressed_bytes.push_back(from_bytes);
        destinations.push_back(to);
        decompressed_bytes.push_back(to_bytes);
        decompressed_total += to_bytes;
        max_decompressed = std::max(max_decompressed, to_bytes);
    }
};

}

struct DecompressionBatch::State
{
    explicit State(cuda::stream_ref stream_) : stream(stream_) { }

    NvcompBatch & batchOf(GPUCodec codec)
    {
        for (NvcompBatch & batch : batches)
        {
            if (batch.codec == codec)
                return batch;
        }
        NvcompBatch & batch = batches.emplace_back();
        batch.codec = codec;
        return batch;
    }

    /// Queues the call of nvcomp, with its arguments in `codec.arguments`, and the copy of its statuses back to
    /// `codec.results`.
    void launch(const NvcompBatch & batch, DecompressionStatuses::Codec & codec);

    /// Queues the expansion of `encoded_blocks`, after that of the chunks they are in.
    void launchTensorEngine(DecompressionStatuses & statuses);

    void clear()
    {
        batches.clear();
#if USE_TENSOR_ENGINE
        encoded_blocks.clear();
#endif
        uploaded.clear();
    }

    const cuda::stream_ref stream;

    /// The compressed bytes of each column on the device, and the blocks for Tensor Engine that nvcomp expands.
    std::vector<DeviceBuffer> uploaded;
    std::vector<NvcompBatch> batches;
#if USE_TENSOR_ENGINE
    std::vector<te_encoded_block> encoded_blocks;
#endif

    /// Reused by each codec in the order of the stream.
    DeviceBuffer device_arguments{stream};
    DeviceBuffer device_results{stream};
    DeviceBuffer device_temp{stream};
};

DecompressionBatch::DecompressionBatch(cuda::stream_ref stream)
    : state(std::make_unique<State>(stream))
{
}

DecompressionBatch::~DecompressionBatch() = default;

#if USE_TENSOR_ENGINE
namespace
{

uint32_t tensorEngineTypeOf(GPUElementType element_type)
{
    switch (element_type)
    {
        case GPUElementType::UInt8: return TE_UINT8;
        case GPUElementType::UInt16: return TE_UINT16;
        case GPUElementType::UInt32: return TE_UINT32;
        case GPUElementType::UInt64: return TE_UINT64;
        case GPUElementType::Int8: return TE_INT8;
        case GPUElementType::Int16: return TE_INT16;
        case GPUElementType::Int32: return TE_INT32;
        case GPUElementType::Int64: return TE_INT64;
        case GPUElementType::Float32: return TE_FLOAT32;
        case GPUElementType::Float64: return TE_FLOAT64;
        case GPUElementType::String: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A block of the codec `ALP` or `T64` in a column of strings");
}

}
#endif

void DecompressionBatch::add(const CompressedHostColumn & column, [[maybe_unused]] GPUElementType element_type, char * destination)
{
    if (column.empty())
        return;

    const cuda::stream_ref stream = state->stream;
    std::vector<const char *> segments;
    segments.reserve(column.used_segments);
    for (size_t i = 0; i < column.used_segments; ++i)
    {
        DeviceBuffer & segment = state->uploaded.emplace_back(stream);
        segment.append(bytesOf(column.segments[i]));
        segments.push_back(segment.data());
    }
    char * const intermediate = state->uploaded.emplace_back(stream).grow(column.intermediate_bytes);

    /// The chunks expand one after another: nvcomp takes destinations of any alignment, see
    /// `nvcompBatchedZstdDecompressGetRequiredAlignments`.
    for (const auto & chunk : column.chunks)
    {
        const char * const from = segments[chunk.from.segment] + chunk.from.offset;
        char * const to = (chunk.is_intermediate ? intermediate : destination) + chunk.destination;
        if (chunk.codec == GPUCodec::NONE)
            checkCuda(
                cudaMemcpyAsync(to, from, chunk.decompressed_bytes, cudaMemcpyDeviceToDevice, stream.get()),
                "Cannot copy a block that is not compressed within the device");
        else
            state->batchOf(chunk.codec).add(from, chunk.compressed_bytes, to, chunk.decompressed_bytes);
    }

#if USE_TENSOR_ENGINE
    for (const auto & block : column.encoded_blocks)
        state->encoded_blocks.push_back({
            .data = block.stored ? segments[block.stored->segment] + block.stored->offset : intermediate + block.intermediate,
            .byte_len = block.bytes,
            .output = destination + block.destination,
            .output_len = block.decompressed_bytes,
            .dtype = tensorEngineTypeOf(element_type),
        });
#endif
}

DecompressionStatuses DecompressionBatch::expand()
{
    /// The buffers are freed in the order of the stream, after what is queued on it.
    SCOPE_EXIT({ state->clear(); });

    /// The pinned memory of each codec of its own, as the device reads and fills it after this returns. If a codec fails
    /// to be queued, what the others queued is waited for before their memory is freed.
    DecompressionStatuses statuses;
    statuses.codecs.resize(state->batches.size());
    waitOnFailure(state->stream, [&]
    {
        for (size_t i = 0; i < state->batches.size(); ++i)
        {
            statuses.codecs[i].decompressed_bytes = state->batches[i].decompressed_bytes;
            state->launch(state->batches[i], statuses.codecs[i]);
        }
        state->launchTensorEngine(statuses);
    });
    return statuses;
}

void DecompressionBatch::State::launch(const NvcompBatch & batch, DecompressionStatuses::Codec & codec)
{
    const size_t num_chunks = batch.size();
    const size_t vector_bytes = num_chunks * sizeof(void *);
    const size_t arguments_bytes = 4 * vector_bytes;
    static_assert(sizeof(void *) == sizeof(size_t));

    PinnedBuffer & host_arguments = codec.arguments;
    char * const arguments = growBy(host_arguments, arguments_bytes);
    memcpy(arguments, batch.compressed.data(), vector_bytes);
    memcpy(arguments + vector_bytes, batch.destinations.data(), vector_bytes);
    memcpy(arguments + 2 * vector_bytes, batch.compressed_bytes.data(), vector_bytes);
    memcpy(arguments + 3 * vector_bytes, batch.decompressed_bytes.data(), vector_bytes);

    waitOnFailure(stream, [&]
    {
        device_arguments.clear();
        device_arguments.append(bytesOf(host_arguments));

        size_t offset = 0;
        const void * const * d_compressed = arrayAt<const void *>(device_arguments.data(), offset, num_chunks);
        void * const * d_destinations = arrayAt<void *>(device_arguments.data(), offset, num_chunks);
        const size_t * d_compressed_bytes = arrayAt<size_t>(device_arguments.data(), offset, num_chunks);
        const size_t * d_decompressed_bytes = arrayAt<size_t>(device_arguments.data(), offset, num_chunks);

        const size_t results_bytes = num_chunks * (sizeof(size_t) + sizeof(nvcompStatus_t));
        device_results.clear();
        device_results.grow(results_bytes);

        offset = 0;
        size_t * d_actual_bytes = arrayAt<size_t>(device_results.data(), offset, num_chunks);
        nvcompStatus_t * d_statuses = arrayAt<nvcompStatus_t>(device_results.data(), offset, num_chunks);

        withNvcompCodec(batch.codec, [&](auto get_temp_bytes, auto decompress, const auto & options)
        {
            size_t temp_bytes = 0;
            checkNvcomp(
                get_temp_bytes(num_chunks, batch.max_decompressed, options, &temp_bytes, batch.decompressed_total, stream.get()),
                "Cannot size nvcomp's scratch space");
            device_temp.clear();
            device_temp.grow(temp_bytes);

            checkNvcomp(
                decompress(
                    d_compressed,
                    d_compressed_bytes,
                    d_decompressed_bytes,
                    d_actual_bytes,
                    num_chunks,
                    device_temp.data(),
                    temp_bytes,
                    d_destinations,
                    options,
                    d_statuses,
                    stream.get()),
                "Cannot decompress on the device");
        });

        appendFromDevice(codec.results, device_results.data(), results_bytes, stream);
    });
}

void DecompressionBatch::State::launchTensorEngine([[maybe_unused]] DecompressionStatuses & statuses)
{
#if USE_TENSOR_ENGINE
    if (encoded_blocks.empty())
        return;

    waitOnFailure(stream, [&]
    {
        const size_t failures_bytes = encoded_blocks.size() * sizeof(uint32_t);
        device_results.clear();
        char * const failures = device_results.grow(failures_bytes);
        const size_t scratch_bytes = te_decode_scratch_bytes(encoded_blocks.data(), encoded_blocks.size());
        device_temp.clear();
        char * const scratch = device_temp.grow(scratch_bytes);

        int device = 0;
        checkCuda(cudaGetDevice(&device), "Cannot tell the current CUDA device");
        te_error error;
        if (te_decode_on_device(
                device,
                encoded_blocks.data(),
                encoded_blocks.size(),
                scratch,
                scratch_bytes,
                reinterpret_cast<uint32_t *>(failures),
                stream.get(),
                &error)
            != TE_OK)
            throw Exception(ErrorCodes::GPU_ERROR, "The tensor library cannot expand blocks: {}", error.message);
        appendFromDevice(statuses.tensor_engine_failures, failures, failures_bytes, stream);
    });
#endif
}

void DecompressionStatuses::check() const
{
    for (const Codec & codec : codecs)
    {
        const size_t num_chunks = codec.decompressed_bytes.size();
        size_t offset = 0;
        char * const results = const_cast<char *>(codec.results.data());
        const size_t * actual_bytes = arrayAt<size_t>(results, offset, num_chunks);
        const nvcompStatus_t * statuses = arrayAt<nvcompStatus_t>(results, offset, num_chunks);

        for (size_t i = 0; i < num_chunks; ++i)
        {
            if (statuses[i] != nvcompSuccess)
                throw Exception(ErrorCodes::GPU_ERROR, "Block {} did not decompress: nvcomp status {}", i, static_cast<int>(statuses[i]));
            if (actual_bytes[i] != codec.decompressed_bytes[i])
                throw Exception(
                    ErrorCodes::GPU_ERROR, "Block {} expanded to {} bytes, expected {}", i, actual_bytes[i], codec.decompressed_bytes[i]);
        }
    }

    const auto * const failures = reinterpret_cast<const uint32_t *>(tensor_engine_failures.data());
    for (size_t i = 0; i < tensor_engine_failures.size() / sizeof(uint32_t); ++i)
        if (failures[i] != 0)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Block {} of the codec `ALP` or `T64` is corrupted", i);
}

}

#endif
