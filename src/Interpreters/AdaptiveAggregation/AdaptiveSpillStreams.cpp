#include <Interpreters/AdaptiveAggregation/AdaptiveSpillStreams.h>

#include <algorithm>
#include <limits>
#include <utility>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char adaptive_aggregation_spill_no_room_to_append[];
}

namespace
{

/// Each partition holds compression input, compressed output and a file buffer. Together they
/// target an eighth of the spill threshold, with a floor for small or absent thresholds.
constexpr size_t min_buffer_bytes = 4 << 10;

TemporaryDataOnDiskScopePtr
scopeOfStreams(const TemporaryDataOnDiskScopePtr & tmp_data, size_t streams, size_t max_bytes_before_external_group_by)
{
    if (!tmp_data)
        return nullptr;
    const auto & settings = tmp_data->getSettings();
    const size_t buffers_share = max_bytes_before_external_group_by / (8 * 3 * streams);
    return tmp_data->childScope(settings.metrics, std::min(settings.buffer_size, std::max(buffers_share, min_buffer_bytes)));
}

/// The high bit marks a single group whose states follow its record in the stream.
constexpr UInt8 streamed_flag = 0x80;

/// A hot partition has one sequential reader. While the owner processes one buffer, a job
/// reads and decompresses the next. The job never waits for the owner or for another pool job.
class PartitionReadAhead final : public ReadBuffer
{
public:
    PartitionReadAhead(std::unique_ptr<ReadBuffer> in_, ThreadPool & pool)
        : ReadBuffer(nullptr, 0)
        , in(std::move(in_))
        , current(DBMS_DEFAULT_BUFFER_SIZE)
        , pending(DBMS_DEFAULT_BUFFER_SIZE)
        , reader(pool, ThreadName::AGGREGATOR_POOL)
    {
        fill();
    }

private:
    void fill() { pending_size = in->read(pending.data(), pending.size()); }

    bool nextImpl() override
    {
        reader.waitForAllToFinishAndRethrowFirstError();
        if (!pending_size)
            return false;

        current.swap(pending);
        BufferBase::set(current.data(), pending_size, 0);
        if (pending_size == current.size())
            reader.enqueueAndKeepTrack([this] { fill(); });
        else
            pending_size = 0;
        return true;
    }

    std::unique_ptr<ReadBuffer> in;
    PODArray<char> current;
    PODArray<char> pending;
    size_t pending_size = 0;
    ThreadPoolCallbackRunnerLocal<void> reader;
};

}

AdaptiveSpillStreams::AdaptiveSpillStreams(
    size_t partitions, const TemporaryDataOnDiskScopePtr & tmp_data, size_t max_bytes_before_external_group_by)
    : partition_scope(scopeOfStreams(tmp_data, partitions, max_bytes_before_external_group_by))
    , partition_streams(partitions)
{
}

size_t AdaptiveSpillStreams::largeStateBytes() const
{
    size_t bytes = 0;
    for (const auto & stream : partition_streams)
        bytes += stream.largeStateBytes();
    return bytes;
}

AdaptiveSpillStreams::Writer::Writer(AdaptiveSpillStreams & streams_, size_t bytes, size_t min_free_disk_space_)
    : streams(streams_)
    , min_free_disk_space(min_free_disk_space_)
    , unwritten_bytes(bytes)
{
    if (!streams.partition_scope)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write to temporary file because temporary file is not initialized");
    streams.has_spilled.store(true, std::memory_order_relaxed);
}

size_t AdaptiveSpillStreams::Writer::appendStagedRecords(size_t partition, const PartitionedRecordBuffer & records)
{
    UInt64 bytes = 0;
    records.forEachChunk(partition, [&](std::string_view chunk) { bytes += chunk.size(); });
    return appendBlock(partition, BlockKind::StagedRecords, bytes, records.recordsOf(partition), 0, [&](WriteBuffer & out)
    {
        records.forEachChunk(partition, [&](std::string_view chunk) { out.write(chunk.data(), chunk.size()); });
    });
}

size_t AdaptiveSpillStreams::Writer::appendGroups(
    size_t partition, BlockKind kind, std::string_view records, size_t groups, size_t large_state_bytes)
{
    return appendBlock(partition, kind, records.size(), groups, large_state_bytes, [&](WriteBuffer & out)
    {
        out.write(records.data(), records.size());
    });
}

size_t AdaptiveSpillStreams::Writer::appendBlock(
    size_t partition, BlockKind kind, UInt64 bytes, size_t count, size_t large_state_bytes,
    absl::FunctionRef<void(WriteBuffer &)> write_records)
{
    PartitionStream & to = streams.partition_streams[partition];
    {
        std::lock_guard lock(to.mutex);
        WriteBuffer & out = open(to);
        try
        {
            writeBinaryLittleEndian(static_cast<UInt8>(kind), out);
            writeBinaryLittleEndian(bytes, out);
            write_records(out);
        }
        catch (...)
        {
            to.write_failure = std::current_exception();
            throw;
        }
        to.record_count += count;
        to.large_state_bytes += large_state_bytes;
    }
    unwritten_bytes -= std::min<size_t>(unwritten_bytes, bytes);
    return bytes;
}

WriteBuffer & AdaptiveSpillStreams::Writer::startStreamedGroup(size_t partition, BlockKind kind, std::string_view header)
{
    PartitionStream & to = streams.partition_streams[partition];
    group_lock = std::unique_lock(to.mutex);
    auto & out = open(to);
    streamed = &to;
    writeBinaryLittleEndian(static_cast<UInt8>(static_cast<UInt8>(kind) | streamed_flag), out);
    writeBinaryLittleEndian(static_cast<UInt64>(header.size()), out);
    group_begin = out.count();
    header_size = header.size();
    out.write(header.data(), header.size());
    return out;
}

size_t AdaptiveSpillStreams::Writer::finishStreamedGroup()
{
    auto & out = *streamed->stream;
    const size_t bytes = out.count() - group_begin;
    streamed->streamed_sizes.push_back(bytes - header_size);
    streamed->large_state_bytes += bytes - header_size;
    unwritten_bytes -= std::min(unwritten_bytes, bytes);
    ++streamed->record_count;
    streamed = nullptr;
    group_lock.unlock();
    return bytes;
}

void AdaptiveSpillStreams::Writer::failStreamedGroup()
{
    if (streamed)
        streamed->write_failure = std::current_exception();
}

TemporaryDataBuffer & AdaptiveSpillStreams::Writer::open(PartitionStream & partition)
{
    if (partition.write_failure)
        std::rethrow_exception(partition.write_failure);
    auto & stream = partition.stream;
    size_t reserve_size = getTemporaryFileReserveSize(unwritten_bytes, min_free_disk_space);
    if (!stream)
    {
        stream = std::make_unique<TemporaryDataBuffer>(streams.partition_scope, reserve_size);
        return *stream;
    }

    /// Stands for a disk that has no room left for the appends of the later spills.
    fiu_do_on(FailPoints::adaptive_aggregation_spill_no_room_to_append,
    {
        reserve_size = std::numeric_limits<size_t>::max();
    });
    space_check.beforeAppend(*stream, reserve_size);
    return *stream;
}

bool AdaptiveSpillStreams::PartitionStream::readBack(
    absl::FunctionRef<bool(BlockKind, PaddedSpan<const char>, SpilledGroupStream *)> callback, ThreadPool * read_ahead)
{
    if (!stream)
        return true;

    auto in = stream->read();
    const size_t stream_bytes = stream->getStat().uncompressed_size;
    if (read_ahead && large_state_bytes > DBMS_DEFAULT_BUFFER_SIZE)
        in = std::make_unique<PartitionReadAhead>(std::move(in), *read_ahead);

    size_t group = 0;
    PaddedPODArray<char> records;
    while (!in->eof())
    {
        UInt8 tag = 0;
        readBinaryLittleEndian(tag, *in);
        const auto kind = static_cast<BlockKind>(tag & ~streamed_flag);
        const bool is_streamed = (tag & streamed_flag) != 0;
        if (kind > BlockKind::NullGroup || (is_streamed && (kind == BlockKind::StagedRecords || group >= streamed_sizes.size())))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid adaptive aggregation spill block tag {}", static_cast<unsigned>(tag));

        UInt64 bytes = 0;
        readBinaryLittleEndian(bytes, *in);
        if (!bytes || in->count() > stream_bytes || bytes > stream_bytes - in->count())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid adaptive aggregation spill block size {}", bytes);
        records.resize(bytes);
        in->readStrict(records.data(), bytes);
        if (is_streamed)
        {
            const size_t size = streamed_sizes[group];
            ++group;
            LimitReadBuffer states(*in, {.read_no_less = size, .read_no_more = size});
            SpilledGroupStream streamed{states, size};
            if (!callback(kind, records, &streamed))
                return false;
            states.ignoreAll();
        }
        else if (!callback(kind, records, nullptr))
            return false;
    }
    if (in->count() != stream_bytes || group != streamed_sizes.size())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Incomplete adaptive aggregation spill stream");
    return true;
}

}
