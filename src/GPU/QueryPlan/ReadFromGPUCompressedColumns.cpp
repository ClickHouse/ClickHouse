#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>

#if USE_GPU

#include <GPU/GPUColumns.h>
#include <GPU/GPUDeviceBatch.h>
#include <GPU/GPUHostBatch.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUChunk.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Common/JSONBuilder.h>
#include <Common/ProfileEvents.h>

#include <cuda_runtime_api.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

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

using PartToRead = ReadFromGPUCompressedColumns::PartToRead;

struct SharedState
{
    std::vector<PartToRead> parts;
    MergeTreeReaderSettings reader_settings = MergeTreeReaderSettings::createFromSettings();
    /// The columns read, and the element types the device takes them as.
    std::vector<NameAndTypePair> read_columns;
    std::vector<GPU::GPUElementType> column_types;
    /// The rows of a batch at most, a range of marks each.
    size_t batch_rows = 0;
    size_t num_readers = 1;

    std::atomic<size_t> next_part{0};
};

using SharedStatePtr = std::shared_ptr<SharedState>;

GPU::GPUCodec codecOrThrow(UInt8 method, const String & column_name, const IMergeTreeDataPart & part)
{
    const auto codec = GPU::codecOf(method);
    if (!codec)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Column {} of part {} is compressed with method {:#x}, which the device cannot expand",
            column_name,
            part.name,
            static_cast<UInt16>(method));
    return *codec;
}

/// What cuDF takes as the rows of a column.
constexpr size_t max_batch_rows = (1UL << 31) - 1;

/// The rows of a batch of `batch_bytes` on the device. A row of a `String` takes its bytes and its size there, as many as
/// a row of the column takes in the parts on average, and those of the parts of no rows a byte and a size: counting it as
/// one byte, a batch of `l_shipmode` of TPC-H took twelve times its share, and 32 readers ran out of the 24 GB of an A10G.
size_t batchRowsOf(const SharedState & state, size_t batch_bytes)
{
    size_t rows = 0;
    for (const auto & part : state.parts)
        rows += part.part->rows_count;

    double row_bytes = 0;
    for (size_t i = 0; i < state.read_columns.size(); ++i)
    {
        const GPU::GPUElementType type = state.column_types[i];
        if (type != GPU::GPUElementType::String)
        {
            row_bytes += static_cast<double>(GPU::sizeOf(type));
            continue;
        }

        size_t bytes = 0;
        for (const auto & part : state.parts)
            bytes += part.part->getColumnSize(state.read_columns[i].name).data_uncompressed;
        row_bytes += rows == 0 ? 1.0 + sizeof(UInt64) : std::max(static_cast<double>(bytes) / static_cast<double>(rows), 1.0 + sizeof(UInt64));
    }
    return std::clamp<size_t>(static_cast<size_t>(static_cast<double>(batch_bytes) / std::max(row_bytes, 1.0)), 1, max_batch_rows);
}

/// Of the memory of the device, the share that the batches of all readers take at once at most. Each reader holds about a
/// batch being expanded, one waiting for a lane and one being grouped, with their compressed bytes and the temporary
/// memory of nvcomp: over cold TPC-H SF100 on S3 on an A10G, 32 readers of batches of 256 MiB of `GROUP BY l_shipmode`
/// ran out of its 24 GB, and of 128 MiB took 1.4 s, as long as of 64 MiB.
constexpr size_t device_memory_share_of_batches = 8;

/// The bytes of a batch: `batch_bytes`, unless the batches of `num_readers` readers take more than their share of the
/// memory of the device.
size_t batchBytesFor(size_t batch_bytes, size_t num_readers)
{
    size_t free_bytes = 0;
    size_t total_bytes = 0;
    GPU::checkCuda(cudaMemGetInfo(&free_bytes, &total_bytes), "Cannot get the memory of the device");
    return std::min(batch_bytes, total_bytes / device_memory_share_of_batches / std::max<size_t>(num_readers, 1));
}

/// The `ranges` of `part`, or all of its marks, cut into ranges of at most `batch_rows` rows, a granule at least: a batch
/// each, which every column has exactly by its marks.
MarkRanges batchRangesOf(const IMergeTreeDataPart & part, const MarkRanges & ranges, size_t batch_rows)
{
    const auto & granularity = *part.index_granularity;
    const MarkRanges whole = ranges.empty() ? MarkRanges{MarkRange(0, granularity.getMarksCountWithoutFinal())} : ranges;
    MarkRanges result;
    for (const MarkRange & range : whole)
    {
        size_t begin = range.begin;
        while (begin < range.end)
        {
            size_t end = begin + 1;
            size_t rows = granularity.getMarkRows(begin);
            while (end < range.end && rows + granularity.getMarkRows(end) <= batch_rows)
                rows += granularity.getMarkRows(end++);
            result.push_back(MarkRange(begin, end));
            begin = end;
        }
    }
    return result;
}

/// A piece smaller than this is not split: a reader gathers about a batch of rows before the device groups them.
constexpr size_t min_rows_to_split = 1UL << 20;

/// Splits the parts into at least `min_pieces` pieces of mark ranges, the largest in two each time, so that every reader
/// has rows to read however few parts there are.
void splitPartsAmongReaders(std::vector<PartToRead> & parts, size_t min_pieces)
{
    /// No parts are left of a read whose indexes leave no marks.
    if (parts.empty() || parts.size() >= min_pieces)
        return;

    struct Piece
    {
        DataPartPtr part;
        MarkRanges ranges;
        size_t rows = 0;
    };

    std::vector<Piece> pieces;
    pieces.reserve(min_pieces);
    for (auto & part_to_read : parts)
    {
        const auto & granularity = *part_to_read.part->index_granularity;
        MarkRanges ranges = part_to_read.ranges.empty() ? MarkRanges{MarkRange(0, granularity.getMarksCountWithoutFinal())} : part_to_read.ranges;
        const size_t rows = granularity.getRowsCountInRanges(ranges);
        pieces.push_back({.part = part_to_read.part, .ranges = std::move(ranges), .rows = rows});
    }

    while (pieces.size() < min_pieces)
    {
        auto largest = std::ranges::max_element(pieces, {}, &Piece::rows);
        if (largest->rows < 2 * min_rows_to_split)
            break;

        const auto & granularity = *largest->part->index_granularity;
        Piece second{.part = largest->part, .ranges = {}, .rows = 0};
        if (largest->ranges.size() > 1)
        {
            /// From the range at which the rows so far pass half.
            size_t rows_before = 0;
            size_t split_at = 0;
            while (split_at + 1 < largest->ranges.size() && rows_before + granularity.getRowsCountInRange(largest->ranges[split_at]) <= largest->rows / 2)
                rows_before += granularity.getRowsCountInRange(largest->ranges[split_at++]);
            if (split_at == 0)
                split_at = 1;
            second.ranges.assign(largest->ranges.begin() + split_at, largest->ranges.end());
            largest->ranges.resize(split_at);
        }
        else
        {
            MarkRange & range = largest->ranges.front();
            if (range.end - range.begin < 2)
                break;
            const size_t middle = (range.begin + range.end) / 2;
            second.ranges.push_back(MarkRange(middle, range.end));
            range.end = middle;
        }
        second.rows = granularity.getRowsCountInRanges(second.ranges);
        largest->rows -= second.rows;
        pieces.push_back(std::move(second));
    }

    parts.clear();
    parts.reserve(pieces.size());
    for (auto & piece : pieces)
        parts.push_back({.part = std::move(piece.part), .ranges = std::move(piece.ranges)});
}

/// Readers of parts on a remote disk: the read is bound by requests in flight. Over cold TPC-H SF100 on S3 on an A10G,
/// 32 readers against 16 took Q1 from 4.5 s to 3.8 s and Q6 from 2.6 s to 2.1 s; 48 gained little more.
constexpr size_t remote_disk_readers = 32;

/// Of a part on a remote disk, the bytes a stream reads at a time, at least: each read is a request in flight, and a
/// reader reads a stream as long as its columns, so that larger reads take fewer of them for the same bytes.
constexpr size_t remote_read_buffer_bytes = 4UL << 20;

/// Readers of parts on a local disk. A reader and its upload wait for the device at every batch, so two leave the device
/// idle: cold TPC-H Q1 over SF100 in ZSTD on an A10G took 4.0 s with two readers and 3.1 s with four. Each reader holds a
/// batch on the device, and eight with batches of 256 MiB ran out of its 24 GB, while more readers of smaller batches
/// were no faster.
constexpr size_t local_disk_readers = 4;

size_t automaticReaders(const SharedState & state)
{
    if (std::ranges::any_of(state.parts, [](const PartToRead & part) { return part.part->isStoredOnRemoteDisk(); }))
        return remote_disk_readers;
    return local_disk_readers;
}

/// The read is a pipeline of processors, whose chunks carry only a chunk info:
///
///     GPUCompressedBlocks ×N -> GPUUpload ×N
///
/// A source reads parts and stages their compressed blocks in pinned memory, a batch of whole ranges of marks per chunk,
/// see `GPUHostColumn`. Its upload sends them to the device, which expands them there, on a stream of its own.

/// Staged blocks of a reader, which go back to its pool once the last chunk that holds them is gone.
struct StagedBatchHolder
{
    StagedBatchHolder(std::unique_ptr<GPU::GPUHostBatch> batch_, std::shared_ptr<GPU::GPUHostBatchPool> pool_)
        : batch(std::move(batch_)), pool(std::move(pool_))
    {
    }

    StagedBatchHolder(const StagedBatchHolder &) = delete;
    StagedBatchHolder & operator=(const StagedBatchHolder &) = delete;

    std::unique_ptr<GPU::GPUHostBatch> batch;
    std::shared_ptr<GPU::GPUHostBatchPool> pool;

    ~StagedBatchHolder()
    {
        if (batch)
            pool->give(std::move(batch));
    }
};

struct StagedBatchInfo : public ChunkInfoCloneable<StagedBatchInfo>
{
    explicit StagedBatchInfo(std::shared_ptr<StagedBatchHolder> holder_) : holder(std::move(holder_)) { }
    std::shared_ptr<StagedBatchHolder> holder;
};

template <typename Info>
std::shared_ptr<Info> infoOrThrow(Chunk & chunk, std::string_view processor)
{
    auto info = chunk.getChunkInfos().extract<Info>();
    if (!info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A chunk without the chunk info that {} takes", processor);
    return info;
}

/// Reads the parts no other source took yet, one at a time, and emits their compressed blocks, staged in pinned memory,
/// a batch per chunk. It does not use the device.
class GPUCompressedBlocksSource : public ISource
{
public:
    GPUCompressedBlocksSource(SharedStatePtr state_, QueryStatusPtr query_status_)
        : ISource(gpuPortHeader(), /*enable_auto_progress=*/false)
        , state(std::move(state_))
        , query_status(std::move(query_status_))
        , pool(std::make_shared<GPU::GPUHostBatchPool>())
        , batch(pool->take(state->column_types))
    {
    }

    String getName() const override { return "GPUCompressedBlocks"; }

protected:
    Chunk generate() override
    {
        while (true)
        {
            if (!current)
            {
                /// The next part is opened while this one is read, and its first pieces are read in the background.
                current = ahead ? std::move(ahead) : openNextPart();
                if (!current)
                    return {};
                current->reader->prefetchStart();
                ahead = openNextPart();
                if (ahead)
                    ahead->reader->prefetchStart();
            }

            const auto piece = current->reader->readNext();
            if (!piece)
            {
                progress(current->reader->rowsRead(), current->bytes);
                current.reset();
                continue;
            }

            if (isCancelled())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
            if (query_status)
                query_status->checkTimeLimit();

            if (const auto * block = std::get_if<Reader::ColumnBlock>(&*piece))
            {
                stage(*block);
                continue;
            }

            /// The range ends: the blocks staged since the last batch make the batch of its rows.
            batch->rows = std::get<Reader::RangeEnd>(*piece).rows;
            return stagedChunk(std::exchange(batch, pool->take(state->column_types)));
        }
    }

private:
    using Reader = MergeTreeCompressedColumnsReader;

    /// A part opened, and of its columns read, the bytes they expand to.
    struct OpenPart
    {
        DataPartPtr part;
        std::unique_ptr<Reader> reader;
        size_t bytes = 0;
    };

    void stage(const Reader::ColumnBlock & block)
    {
        const String & name = state->read_columns[block.column].name;
        codecOrThrow(block.block.method, block.stream == Reader::Stream::Sizes ? name + ".size" : name, *current->part);
        ProfileEvents::increment(ProfileEvents::GPUDecompressionBytes, block.block.payload.size());
        GPU::GPUHostColumn & column = batch->columns[block.column];
        (block.stream == Reader::Stream::Sizes ? column.sizes : column.values)
            .append(block.block.method, block.block.payload, block.block.decompressed_bytes, block.skipped, block.kept);
        current->bytes += block.kept;
    }

    /// Opens the next part no source took yet, of the columns read, in ranges of a batch each.
    std::optional<OpenPart> openNextPart()
    {
        const size_t part_index = state->next_part.fetch_add(1);
        if (part_index >= state->parts.size())
            return std::nullopt;

        const PartToRead & part_to_read = state->parts[part_index];
        const IMergeTreeDataPart & part = *part_to_read.part;
        auto reader = std::make_unique<Reader>(
            part, state->read_columns, state->reader_settings, batchRangesOf(part, part_to_read.ranges, state->batch_rows));
        return OpenPart{.part = part_to_read.part, .reader = std::move(reader)};
    }

    Chunk stagedChunk(std::unique_ptr<GPU::GPUHostBatch> staged) const
    {
        Chunk chunk(Columns{}, std::max<size_t>(staged->rows, 1));
        chunk.getChunkInfos().add(std::make_shared<StagedBatchInfo>(
            std::make_shared<StagedBatchHolder>(std::move(staged), pool)));
        return chunk;
    }

    const SharedStatePtr state;
    const QueryStatusPtr query_status;
    const std::shared_ptr<GPU::GPUHostBatchPool> pool;
    /// The blocks staged since the last range ended.
    std::unique_ptr<GPU::GPUHostBatch> batch;
    /// The part being read, and the next one, opened ahead.
    std::optional<OpenPart> current;
    std::optional<OpenPart> ahead;
};

/// Sends the staged blocks of a reader to the device and expands them there, on a stream of its own: the rows of a batch on
/// the device per chunk, of the columns read.
class GPUUploadTransform : public ISimpleTransform
{
public:
    GPUUploadTransform()
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
    {
    }

    String getName() const override { return "GPUUpload"; }

protected:
    void transform(Chunk & chunk) override
    {
        auto info = infoOrThrow<StagedBatchInfo>(chunk, getName());
        auto batch = std::make_shared<GPU::GPUDeviceBatch>(
            GPU::copyHostToDevice(*info->holder->batch, stream).waitOn(cuda::stream_ref{stream->get()}));
        info.reset();

        /// The batch is freed in the order of the stream, which outlives it.
        auto device_batch = std::make_shared<GPUChunk>(stream, batch->rows());
        for (const auto & column : batch->columns())
            device_batch->addColumn(column.view());
        device_batch->holdMemory(std::move(batch));
        chunk = toChunk(std::move(device_batch));
    }

private:
    const std::shared_ptr<GPU::StreamPtr> stream = std::make_shared<GPU::StreamPtr>(GPU::createStream());
};

}

ReadFromGPUCompressedColumns::ReadFromGPUCompressedColumns(
    SharedHeader output_header_,
    std::vector<PartToRead> parts_,
    StorageSnapshotPtr storage_snapshot_,
    ContextPtr context_,
    size_t batch_bytes_,
    size_t num_readers_)
    : ISourceStep(std::move(output_header_))
    , parts(std::move(parts_))
    , storage_snapshot(std::move(storage_snapshot_))
    , context(std::move(context_))
    , batch_bytes(batch_bytes_)
    , num_readers(num_readers_)
{
    if (output_header->columns() == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A read on the GPU of no columns");
}

void ReadFromGPUCompressedColumns::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto state = std::make_shared<SharedState>();
    state->parts = std::move(parts);
    state->reader_settings = MergeTreeReaderSettings::createFromContext(context);
    auto & remote_buffer_size = state->reader_settings.read_settings.remote_fs_settings.buffer_size;
    remote_buffer_size = std::max(remote_buffer_size, remote_read_buffer_bytes);
    state->num_readers = num_readers != 0 ? num_readers : automaticReaders(*state);

    for (const auto & column : *output_header)
    {
        state->read_columns.emplace_back(column.name, column.type);
        state->column_types.push_back(GPU::uploadTypeOrThrow(*column.type));
    }

    /// Of the parts whole, before a large one is read in pieces, a reader each.
    state->batch_rows = batchRowsOf(*state, batchBytesFor(batch_bytes, state->num_readers));
    splitPartsAmongReaders(state->parts, 2 * state->num_readers);

    const size_t num_sources = std::max<size_t>(1, std::min(state->num_readers, state->parts.size()));
    Pipes sources;
    sources.reserve(num_sources);
    for (size_t i = 0; i < num_sources; ++i)
        sources.emplace_back(std::make_shared<GPUCompressedBlocksSource>(state, settings.process_list_element));
    Pipe pipe = Pipe::unitePipes(std::move(sources));
    pipe.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUUploadTransform>(); });

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

void ReadFromGPUCompressedColumns::describeActions(FormatSettings & format_settings) const
{
    format_settings.out << format_settings.detail_prefix << "Parts: " << parts.size() << "\n";
    if (const size_t ranged = std::ranges::count_if(parts, [](const auto & part) { return !part.ranges.empty(); }))
        format_settings.out << format_settings.detail_prefix << "Parts read in ranges of marks: " << ranged << "\n";
    format_settings.out << format_settings.detail_prefix << "Columns: ";
    for (size_t i = 0; i < output_header->columns(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << output_header->getByPosition(i).name;
    format_settings.out << "\n";
}

void ReadFromGPUCompressedColumns::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Parts", parts.size());
    map.add("Parts Read In Ranges", std::ranges::count_if(parts, [](const auto & part) { return !part.ranges.empty(); }));

    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : *output_header)
        columns_array->add(column.name);
    map.add("Columns", std::move(columns_array));
}

}

#endif
