#include <GPU/QueryPlan/GPUReadSource.h>

#if USE_GPU

#include <GPU/GPUDeviceBatch.h>
#include <GPU/GPUHostBatch.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUChunk.h>
#include <GPU/QueryPlan/GPUReadPlan.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>

#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Common/ProfileEvents.h>

#include <cuda_runtime_api.h>

#include <array>
#include <optional>
#include <variant>

namespace ProfileEvents
{
    extern const Event GPUDecompressionBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

using Reader = MergeTreeCompressedColumnsReader;

void checkCodec(const Reader::ColumnBlock & block, const String & column_name, const IMergeTreeDataPart & part)
{
    if (GPU::codecOf(block.block.method))
        return;
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Column {}{} of part {} is compressed with method {:#x}, which the device cannot expand",
        column_name,
        block.stream == Reader::Stream::Sizes ? ".size" : "",
        part.name,
        static_cast<UInt16>(block.block.method));
}

/// Two batches of compressed blocks in pinned memory, filled in turn and sent to the device on one stream, which expands
/// them there. One is filled while the device expands the other, and it is filled again only once the device is done with
/// it, when the host checks what the device found of its blocks.
class PinnedBatches
{
public:
    explicit PinnedBatches(const std::vector<GPU::GPUElementType> & column_types)
    {
        for (Batch & batch : batches)
        {
            batch.host.columns.resize(column_types.size());
            for (size_t i = 0; i < column_types.size(); ++i)
                batch.host.columns[i].type = column_types[i];
        }
    }

    ~PinnedBatches()
    {
        /// The device reads the pinned memory until it is done.
        cudaStreamSynchronize(stream->get());
    }

    const std::shared_ptr<GPU::StreamPtr> & sharedStream() const { return stream; }

    /// Adds a block to the batch being filled.
    void add(const Reader::ColumnBlock & block)
    {
        Batch & batch = filling();
        GPU::GPUHostColumn & column = batch.host.columns[block.column];
        (block.stream == Reader::Stream::Sizes ? column.sizes : column.values)
            .append(block.block.method, block.block.payload, block.block.decompressed_bytes, block.skipped, block.kept);
        batch.bytes += block.kept;
    }

    struct Sent
    {
        GPU::GPUFuture<GPU::GPUDeviceBatch> batch;
        /// The bytes its blocks keep, as they expand.
        size_t bytes = 0;
    };

    /// Sends the batch being filled, of `rows` rows, to the device, and goes on to fill the other.
    Sent send(size_t rows)
    {
        Batch & batch = filling();
        batch.host.rows = rows;
        GPU::GPUUpload upload = GPU::copyHostToDevice(batch.host, stream);
        batch.check.emplace(std::move(upload.check));
        current = (current + 1) % batches.size();
        return {.batch = std::move(upload.batch), .bytes = batch.bytes};
    }

    /// Once the device is done with every batch sent, checks them.
    void finish()
    {
        for (Batch & batch : batches)
            checkAndClear(batch);
    }

private:
    struct Batch
    {
        GPU::GPUHostBatch host;
        size_t bytes = 0;
        /// While the device reads it.
        std::optional<GPU::GPUFuture<GPU::GPUUploadCheck>> check;
    };

    Batch & filling()
    {
        Batch & batch = batches[current];
        checkAndClear(batch);
        return batch;
    }

    static void checkAndClear(Batch & batch)
    {
        if (!batch.check)
            return;
        const GPU::GPUUploadCheck check = std::move(*batch.check).get();
        batch.check.reset();
        check.check();
        batch.host.clear();
        batch.bytes = 0;
    }

    const std::shared_ptr<GPU::StreamPtr> stream = std::make_shared<GPU::StreamPtr>(GPU::createStream());
    std::array<Batch, 2> batches;
    size_t current = 0;
};

class GPUReadSource : public ISource
{
public:
    GPUReadSource(std::shared_ptr<GPUReadPool> pool_, std::shared_ptr<const GPUReadSettings> settings_, QueryStatusPtr query_status_)
        : ISource(gpuPortHeader(), /*enable_auto_progress=*/false)
        , pool(std::move(pool_))
        , settings(std::move(settings_))
        , query_status(std::move(query_status_))
        , batches(settings->column_types)
    {
    }

    String getName() const override { return "GPUReadFromCompressedColumns"; }

protected:
    Chunk generate() override
    {
        while (const auto piece = nextPiece())
        {
            checkCancelled();
            if (const auto * block = std::get_if<Reader::ColumnBlock>(&*piece))
            {
                stage(*block);
                continue;
            }
            /// A range ends: the blocks staged since the last make the batch of its rows.
            return sendBatch(std::get<Reader::RangeEnd>(*piece).rows);
        }
        batches.finish();
        return {};
    }

private:
    struct OpenPart
    {
        DataPartPtr part;
        std::unique_ptr<Reader> reader;
    };

    /// The next block or end of a range of the parts, which the reader of the part reads, and the next part is opened while
    /// one is read, so that its first blocks are read in the background.
    std::optional<Reader::Piece> nextPiece()
    {
        while (true)
        {
            if (!current)
            {
                current = ahead ? std::move(ahead) : openNextPart();
                if (!current)
                    return {};
                current->reader->prefetchStart();
                ahead = openNextPart();
                if (ahead)
                    ahead->reader->prefetchStart();
            }
            if (auto piece = current->reader->readNext())
                return piece;
            current.reset();
        }
    }

    std::optional<OpenPart> openNextPart()
    {
        const auto * piece = pool->take();
        if (!piece)
            return {};
        const IMergeTreeDataPart & part = *piece->part;
        auto reader = std::make_unique<Reader>(
            part, settings->columns, settings->reader_settings, batchRangesOf(part, piece->ranges, settings->batch_rows));
        return OpenPart{.part = piece->part, .reader = std::move(reader)};
    }

    void checkCancelled() const
    {
        if (isCancelled())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
        if (query_status)
            query_status->checkTimeLimit();
    }

    void stage(const Reader::ColumnBlock & block)
    {
        checkCodec(block, settings->columns[block.column].name, *current->part);
        ProfileEvents::increment(ProfileEvents::GPUDecompressionBytes, block.block.payload.size());
        batches.add(block);
    }

    Chunk sendBatch(size_t rows)
    {
        PinnedBatches::Sent sent = batches.send(rows);
        /// For each batch as it is read, so that the rows read count when the query ends before the part does.
        progress(rows, sent.bytes);

        const auto & stream = batches.sharedStream();
        /// The memory of the batch is freed in the order of its stream, which outlives it.
        auto batch = std::make_shared<GPU::GPUDeviceBatch>(std::move(sent.batch).waitOn(cuda::stream_ref{stream->get()}));
        auto chunk = std::make_shared<GPUChunk>(stream, batch->rows());
        for (const auto & column : batch->columns())
            chunk->addColumn(column.view());
        chunk->holdMemory(std::move(batch));
        return toChunk(std::move(chunk));
    }

    const std::shared_ptr<GPUReadPool> pool;
    const std::shared_ptr<const GPUReadSettings> settings;
    const QueryStatusPtr query_status;
    PinnedBatches batches;
    /// The part being read, and the next one, opened ahead.
    std::optional<OpenPart> current;
    std::optional<OpenPart> ahead;
};

}

std::shared_ptr<ISource> makeGPUReadSource(
    std::shared_ptr<GPUReadPool> pool, std::shared_ptr<const GPUReadSettings> settings, QueryStatusPtr query_status)
{
    return std::make_shared<GPUReadSource>(std::move(pool), std::move(settings), std::move(query_status));
}

}

#endif
