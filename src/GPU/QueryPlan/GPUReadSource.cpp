#include <GPU/QueryPlan/GPUReadSource.h>

#if USE_GPU

#include <GPU/GPUDeviceBatch.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUChunk.h>
#include <GPU/QueryPlan/GPUPinnedBatches.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>

#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Common/ProfileEvents.h>

#include <optional>
#include <utility>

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
    /// A batch per call: a range of marks of the task being read.
    Chunk generate() override
    {
        while (true)
        {
            if (!current && !openNextTask())
            {
                batches.finish();
                return {};
            }
            const auto rows = current->reader->nextRange();
            if (!rows)
            {
                current.reset();
                continue;
            }
            while (const auto block = current->reader->readBlock())
            {
                checkCancelled();
                stage(*block);
            }
            return sendBatch(*rows);
        }
    }

private:
    struct OpenPart
    {
        DataPartPtr part;
        std::unique_ptr<Reader> reader;
    };

    /// Makes the next task the current one, and opens the one after it, so that its first blocks are read in the background
    /// while this one is read. False if there is none.
    bool openNextTask()
    {
        current = ahead ? std::move(ahead) : openTask();
        if (!current)
            return false;
        current->reader->prefetchStart();
        ahead = openTask();
        if (ahead)
            ahead->reader->prefetchStart();
        return true;
    }

    std::optional<OpenPart> openTask()
    {
        const auto * task = pool->take();
        if (!task)
            return {};
        auto reader = std::make_unique<Reader>(*task->data_part, settings->columns, settings->reader_settings, task->ranges);
        return OpenPart{.part = task->data_part, .reader = std::move(reader)};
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
        bytes_staged += block.kept;
    }

    Chunk sendBatch(size_t rows)
    {
        GPU::GPUFuture<GPU::GPUDeviceBatch> sent = batches.send(rows);
        /// For each batch as it is read, so that the rows read count when the query ends before the part does: the bytes of
        /// its blocks, as they expand.
        progress(rows, std::exchange(bytes_staged, 0));

        const auto & stream = batches.stream();
        /// The memory of the batch is freed in the order of its stream, which outlives it.
        auto batch = std::make_shared<GPU::GPUDeviceBatch>(std::move(sent).waitOn(cuda::stream_ref{stream->get()}));
        auto chunk = std::make_shared<GPUChunk>(stream, batch->rows());
        for (const auto & column : batch->columns())
            chunk->addColumn(column.view());
        chunk->holdMemory(std::move(batch));
        return toChunk(std::move(chunk));
    }

    const std::shared_ptr<GPUReadPool> pool;
    const std::shared_ptr<const GPUReadSettings> settings;
    const QueryStatusPtr query_status;
    GPUPinnedBatches batches;
    /// Of the batch being filled: the bytes its blocks keep, as they expand.
    size_t bytes_staged = 0;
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
