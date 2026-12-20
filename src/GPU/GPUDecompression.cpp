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

#include <algorithm>
#include <cstring>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int GPU_ERROR;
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

    const cuda::stream_ref stream;

    /// The compressed bytes of each column on the device.
    std::vector<DeviceBuffer> uploaded;
    std::vector<NvcompBatch> batches;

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

void DecompressionBatch::add(const CompressedHostColumn & column, char * destination)
{
    if (column.empty())
        return;

    const cuda::stream_ref stream = state->stream;
    DeviceBuffer & device_column = state->uploaded.emplace_back(stream);
    device_column.append(bytesOf(column.bytes));
    const char * const uploaded = device_column.data();

    /// The chunks expand one after another: nvcomp takes destinations of any alignment, see
    /// `nvcompBatchedZstdDecompressGetRequiredAlignments`.
    for (const auto & chunk : column.chunks)
    {
        if (chunk.codec == GPUCodec::NONE)
            checkCuda(
                cudaMemcpyAsync(destination, uploaded + chunk.offset, chunk.decompressed_bytes, cudaMemcpyDeviceToDevice, stream.get()),
                "Cannot copy a block the host expanded within the device");
        else
            state->batchOf(chunk.codec).add(uploaded + chunk.offset, chunk.compressed_bytes, destination, chunk.decompressed_bytes);
        destination += chunk.decompressed_bytes;
    }
}

DecompressionStatuses DecompressionBatch::expand()
{
    /// The buffers are freed in the order of the stream, after what is queued on it.
    SCOPE_EXIT({
        state->batches.clear();
        state->uploaded.clear();
    });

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
}

}

#endif
