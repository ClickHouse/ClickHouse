#if defined(OS_LINUX) || defined(OS_DARWIN)

#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <filesystem>
#include <future>
#include <mutex>
#include <optional>
#include <thread>

#include <netinet/in.h>
#include <sys/socket.h>

#include <gtest/gtest.h>
#include <fmt/format.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentMetrics.h>
#include <Common/ErrorCodes.h>
#include <Common/KernelFileDescriptor.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Compression/CompressionFactory.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/Block.h>
#include <Core/DistributedExecutionFormats.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/ISink.h>
#include <Processors/LimitTransform.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/MergeRuntimeFiltersStep.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/MergeRuntimeFiltersTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/receiveExchangeStreams.h>
#include <Server/DistributedQuery/ExchangeConnections.h>
#include <Server/DistributedQuery/ExchangeServer.h>
#include <Server/DistributedQuery/FutureConnection.h>
#include <Server/DistributedQuery/StreamingExchangeDeserializingTransform.h>
#include <Server/DistributedQuery/StreamingExchangeLookup.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Server/DistributedQuery/StreamingExchangeSerializingTransform.h>
#include <Server/DistributedQuery/StreamingExchangeSink.h>
#include <Server/DistributedQuery/StreamingExchangeSource.h>
#include <Server/DistributedQuery/tests/FakeExchangePeer.h>
#include <base/sanitizer_defs.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Common/VectorWithMemoryTracking.h>

namespace ProfileEvents
{
    extern const Event StreamingExchangeSendBytes;
    extern const Event StreamingExchangeSendCalls;
    extern const Event StreamingExchangeReceiveBytes;
    extern const Event StreamingExchangePacketsSent;
    extern const Event StreamingExchangePacketsReceived;
    extern const Event StreamingExchangeSendQueueFullMicroseconds;
    extern const Event StreamingExchangeEarlyCloses;
    extern const Event RuntimeFilterReceivesAbandoned;
}

namespace CurrentMetrics
{
    extern const Metric StreamingExchangeSinksWithFullSendQueue;
}

namespace DB::ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int EXCHANGE_PEER_DISCONNECTED;
    extern const int PROTOCOL_VERSION_MISMATCH;
    extern const int UNEXPECTED_PACKET_FROM_CLIENT;
}

using namespace DB;

namespace
{

SharedHeader makeHeader()
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, "v")});
}

Chunk makeChunk(size_t first_value, size_t rows)
{
    auto column = ColumnUInt64::create();
    for (size_t row = 0; row < rows; ++row)
        column->insertValue(first_value + row);
    return Chunk(Columns{std::move(column)}, rows);
}

/// Pseudo-random values that do not compress; `state` carries the generator from chunk to chunk.
/// A linear congruential generator; it wraps by design.
Chunk NO_SANITIZE_UNSIGNED_OVERFLOW makeIncompressibleChunk(size_t rows, UInt64 & state)
{
    auto column = ColumnUInt64::create();
    for (size_t row = 0; row < rows; ++row)
    {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        column->insertValue(state);
    }
    return Chunk(Columns{std::move(column)}, rows);
}

std::shared_ptr<AggregatedChunkInfo> makeAggregatedInfo(Int32 bucket_num, UInt64 chunk_num)
{
    auto info = std::make_shared<AggregatedChunkInfo>();
    info->bucket_num = bucket_num;
    info->chunk_num = chunk_num;
    return info;
}

/// Keeps every chunk it gets, for the assertions after the run. Its `gate` holds the first chunk back
/// until released, which stalls the receiving pipeline and with it the sender behind the socket.
class CollectingSink : public ISink
{
public:
    /// With `hold_chunks` the sink keeps its first chunk waiting until `release`.
    explicit CollectingSink(SharedHeader header, bool hold_chunks = false) : ISink(std::move(header)), released(!hold_chunks) { }

    String getName() const override { return "CollectingSink"; }

    void release()
    {
        std::lock_guard lock(mutex);
        released = true;
        gate.notify_all();
    }

    Chunks chunks;

protected:
    void consume(Chunk chunk) override
    {
        std::unique_lock lock(mutex);
        gate.wait(lock, [this] { return released; });
        chunks.push_back(std::move(chunk));
    }

private:
    std::mutex mutex;
    std::condition_variable gate;
    bool released;
};

/// A real exchange server on a loopback port with its own rendezvous table.
struct LoopbackExchange
{
    ExchangeConnectionsPtr connections = std::make_shared<ExchangeConnections>();
    ExchangeServer server{"127.0.0.1", 0, /*listen_backlog=*/ 64, connections};

    LoopbackExchange() { server.start(); }
};

/// Runs `pipeline` to the end, or until `should_cancel` returns true; returns the code it threw with, if any.
std::optional<int> run(QueryPipeline & pipeline, size_t threads, const std::function<bool()> & should_cancel = {})
{
    pipeline.setNumThreads(threads);
    CompletedPipelineExecutor executor(pipeline);
    if (should_cancel)
        executor.setCancelCallback(should_cancel, /*interactive_timeout_ms_=*/ 10);
    try
    {
        executor.execute();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return std::nullopt;
}

/// The sending task: `chunks_per_stream` streams, each serializing its chunks, into one real sink on
/// `connection`, as the send steps arrange it.
QueryPipeline makeSendingPipeline(
    const SharedHeader & header,
    std::vector<Chunks> chunks_per_stream,
    FutureConnectionPtr connection,
    bool advisory = false,
    size_t max_held_state_packet_bytes = 0,
    CompressionCodecPtr codec = CompressionCodecFactory::instance().getDefaultCodec(),
    size_t packet_target_bytes = StreamingExchangeProtocol::TARGET_DATA_PACKET_BODY_BYTES)
{
    Pipes pipes;
    for (auto & chunks : chunks_per_stream)
        pipes.emplace_back(std::make_shared<SourceFromChunks>(header, std::move(chunks)));

    QueryPipelineBuilder builder;
    builder.init(Pipe::unitePipes(std::move(pipes)));
    builder.addSimpleTransform([&](const SharedHeader & stream_header)
    {
        return std::make_shared<StreamingExchangeSerializingTransform>(
            stream_header, codec, DistributedExecutionFormatsVersion{}, max_held_state_packet_bytes,
            StreamingExchangeProtocol::DEFAULT_MAX_DATA_PACKET_BODY_BYTES, advisory, packet_target_bytes);
    });
    builder.resize(1);
    builder.setSinks([&](const SharedHeader & stream_header, Pipe::StreamType)
    {
        return std::make_shared<StreamingExchangeSink>(stream_header, connection, "stream", DistributedExecutionFormatsVersion{}, advisory);
    });
    return QueryPipelineBuilder::getPipeline(std::move(builder));
}

QueryPipeline makeSendingPipeline(const SharedHeader & header, std::vector<Chunks> chunks_per_stream, LoopbackExchange & exchange)
{
    return makeSendingPipeline(header, std::move(chunks_per_stream), exchange.connections->getConnection("query", "stream"));
}

/// The receiving task: one real source connected to `port`. With `source_hands_packets` a
/// deserializer follows the source, as the receive steps arrange it; otherwise the source deserializes.
/// With `limit_rows` the receiver stops after that many rows, as a `LIMIT` does.
QueryPipeline makeReceivingPipeline(
    const SharedHeader & header,
    UInt16 port,
    bool source_hands_packets,
    std::shared_ptr<CollectingSink> sink,
    std::optional<UInt64> limit_rows = {},
    bool advisory = false)
{
    auto source = std::make_shared<StreamingExchangeSource>(
        header,
        "query",
        "stream",
        "127.0.0.1",
        port,
        /*cancellation_=*/ nullptr,
        DistributedExecutionFormatsVersion{},
        /*auth_token_=*/ String{},
        source_hands_packets,
        advisory);

    QueryPipelineBuilder builder;
    builder.init(Pipe(source));
    if (source_hands_packets)
        builder.addSimpleTransform([&](const SharedHeader &)
        {
            return std::make_shared<StreamingExchangeDeserializingTransform>(header, "exchange", DistributedExecutionFormatsVersion{});
        });
    if (limit_rows)
        builder.addTransform(std::make_shared<LimitTransform>(header, *limit_rows, /*offset_=*/ 0));
    builder.setSinks([&](const SharedHeader &, Pipe::StreamType) { return sink; });
    return QueryPipelineBuilder::getPipeline(std::move(builder));
}

/// The value of a global profile event, for deltas around a run.
UInt64 eventCount(ProfileEvents::Event event)
{
    return ProfileEvents::global_counters[event];
}

size_t countRows(const Chunks & chunks)
{
    size_t rows = 0;
    for (const auto & chunk : chunks)
        rows += chunk.getNumRows();
    return rows;
}

/// The checksum is a plain modulo-2^64 sum.
UInt64 NO_SANITIZE_UNSIGNED_OVERFLOW sumOfValues(const Chunks & chunks)
{
    UInt64 sum = 0;
    for (const auto & chunk : chunks)
        if (chunk.getNumRows() != 0)
            for (UInt64 value : assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front()).getData())
                sum += value;
    return sum;
}

}

/// Every packet shape crosses a real socket between a real sink and a real source: data chunks, a
/// data chunk with an aggregation info, a chunk without rows that carries one (an aggregation emits
/// those for empty buckets), and the end-of-stream marker. The bytes on the wire do not depend on
/// which side serializes or deserializes, so all four pairings must interoperate.
TEST(StreamingExchangeTransport, EveryPacketShapeCrossesTheSocket)
{
    MainThreadStatus::getInstance();

    constexpr size_t streams = 3;
    constexpr size_t chunks_per_stream = 4;
    constexpr size_t rows_per_chunk = 1000;
    constexpr size_t total_rows = streams * chunks_per_stream * rows_per_chunk;
    constexpr UInt64 expected_sum = UInt64(total_rows) * (total_rows - 1) / 2;

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        std::vector<Chunks> chunks_per_stream_list(streams);
        for (size_t stream = 0; stream < streams; ++stream)
            for (size_t index = 0; index < chunks_per_stream; ++index)
                chunks_per_stream_list[stream].push_back(makeChunk((stream * chunks_per_stream + index) * rows_per_chunk, rows_per_chunk));
        chunks_per_stream_list[0].front().getChunkInfos().add(makeAggregatedInfo(/*bucket_num=*/ 1, /*chunk_num=*/ 5));
        Chunk rowless(Columns{ColumnUInt64::create()}, 0);
        rowless.getChunkInfos().add(makeAggregatedInfo(/*bucket_num=*/ 7, /*chunk_num=*/ 9));
        chunks_per_stream_list[1].push_back(std::move(rowless));

        auto header = makeHeader();
        LoopbackExchange exchange;
        auto sending = makeSendingPipeline(header, std::move(chunks_per_stream_list), exchange);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        const UInt64 sent_bytes_before = eventCount(ProfileEvents::StreamingExchangeSendBytes);
        const UInt64 received_bytes_before = eventCount(ProfileEvents::StreamingExchangeReceiveBytes);
        const UInt64 packets_sent_before = eventCount(ProfileEvents::StreamingExchangePacketsSent);
        const UInt64 packets_received_before = eventCount(ProfileEvents::StreamingExchangePacketsReceived);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, streams); });
        const auto receiving_code = run(receiving, 2);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);

        /// The events see the same bytes and packets on both ends: 14 data chunks and the marker.
        const UInt64 sent_bytes = eventCount(ProfileEvents::StreamingExchangeSendBytes) - sent_bytes_before;
        EXPECT_GT(sent_bytes, 0u);
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangeReceiveBytes) - received_bytes_before, sent_bytes);
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangePacketsSent) - packets_sent_before, streams * chunks_per_stream + 2);
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangePacketsReceived) - packets_received_before, streams * chunks_per_stream + 2);

        size_t rows = 0;
        size_t rowless_with_info = 0;
        size_t data_chunks_with_info = 0;
        for (const auto & chunk : sink->chunks)
        {
            rows += chunk.getNumRows();
            auto info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
            if (!info)
                continue;
            if (chunk.getNumRows() == 0)
            {
                ++rowless_with_info;
                EXPECT_EQ(info->bucket_num, 7);
                EXPECT_EQ(info->chunk_num, 9u);
            }
            else
            {
                ++data_chunks_with_info;
                EXPECT_EQ(info->bucket_num, 1);
                EXPECT_EQ(info->chunk_num, 5u);
                EXPECT_EQ(chunk.getNumRows(), rows_per_chunk);
            }
        }
        EXPECT_EQ(rows, total_rows);
        EXPECT_EQ(sumOfValues(sink->chunks), expected_sum);
        EXPECT_EQ(rowless_with_info, 1u);
        EXPECT_EQ(data_chunks_with_info, 1u);
    }
}

/// The sender and the receiver keep the types of the columns for the later packets. The stream has two
/// `UInt64` columns with one type object, and a column of `uniq` states. Both source modes must give the
/// values that were sent.
TEST(StreamingExchangeTransport, ColumnsWithASharedTypeAndStatesCrossTheSocket)
{
    MainThreadStatus::getInstance();
    tryRegisterAggregateFunctions();

    constexpr size_t packets = 4;
    constexpr size_t rows_per_chunk = 100;

    const DataTypePtr number_type = make_intrusive<DataTypeUInt64>();
    const DataTypePtr state_type = DataTypeFactory::instance().get("AggregateFunction(uniq, UInt64)");
    const auto & state_function = assert_cast<const DataTypeAggregateFunction &>(*state_type).getFunction();
    auto header = std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(number_type->createColumn(), number_type, "a"),
        ColumnWithTypeAndName(number_type->createColumn(), number_type, "b"),
        ColumnWithTypeAndName(state_type->createColumn(), state_type, "s")});

    /// Each row of `s` holds the state of `uniq` over the one value of `a` in that row.
    auto make_chunk = [&](size_t first_value)
    {
        auto numbers = makeChunk(first_value, rows_per_chunk).detachColumns().front();
        auto states = state_type->createColumn();
        auto & state_column = assert_cast<ColumnAggregateFunction &>(*states);
        const IColumn * arguments[] = {numbers.get()};
        for (size_t row = 0; row < rows_per_chunk; ++row)
        {
            state_column.insertDefault();
            state_function->add(state_column.getData().back(), arguments, row, &state_column.createOrGetArena());
        }
        return Chunk(Columns{numbers, numbers, std::move(states)}, rows_per_chunk);
    };

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        Chunks chunks;
        for (size_t index = 0; index < packets; ++index)
            chunks.push_back(make_chunk(index * rows_per_chunk));

        LoopbackExchange exchange;
        std::vector<Chunks> chunks_per_stream;
        chunks_per_stream.push_back(std::move(chunks));
        auto sending = makeSendingPipeline(header, std::move(chunks_per_stream), exchange);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, 1); });
        const auto receiving_code = run(receiving, 1);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);

        size_t rows = 0;
        UInt64 sum_a = 0;
        UInt64 sum_b = 0;
        UInt64 sum_uniq = 0;
        for (const auto & chunk : sink->chunks)
        {
            if (chunk.getNumRows() == 0)
                continue;
            rows += chunk.getNumRows();
            const auto & columns = chunk.getColumns();
            for (UInt64 value : assert_cast<const ColumnUInt64 &>(*columns[0]).getData())
                sum_a += value;
            for (UInt64 value : assert_cast<const ColumnUInt64 &>(*columns[1]).getData())
                sum_b += value;
            auto values = ColumnAggregateFunction::convertToValues(IColumn::mutate(columns[2]));
            for (UInt64 value : assert_cast<const ColumnUInt64 &>(*values).getData())
                sum_uniq += value;
        }
        const size_t total_rows = packets * rows_per_chunk;
        EXPECT_EQ(rows, total_rows);
        EXPECT_EQ(sum_a, UInt64(total_rows) * (total_rows - 1) / 2);
        EXPECT_EQ(sum_b, sum_a);
        /// Each state saw one value.
        EXPECT_EQ(sum_uniq, total_rows);
    }
}

/// A stream without columns, for example the input of a `count()`, carries only row counts: its
/// packets have rows and no block, and the end-of-stream marker has neither. Both source modes must
/// carry the rows over the socket and still tell the marker apart by its flag.
TEST(StreamingExchangeTransport, RowsWithoutColumnsCrossTheSocket)
{
    MainThreadStatus::getInstance();

    constexpr size_t streams = 2;
    constexpr size_t chunks_per_stream = 3;
    constexpr size_t rows_per_chunk = 1000;
    auto header = std::make_shared<const Block>();

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        std::vector<Chunks> chunks_per_stream_list(streams);
        for (auto & chunks : chunks_per_stream_list)
            for (size_t index = 0; index < chunks_per_stream; ++index)
                chunks.emplace_back(Columns{}, rows_per_chunk);

        LoopbackExchange exchange;
        auto sending = makeSendingPipeline(header, std::move(chunks_per_stream_list), exchange);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        const UInt64 packets_sent_before = eventCount(ProfileEvents::StreamingExchangePacketsSent);
        const UInt64 packets_received_before = eventCount(ProfileEvents::StreamingExchangePacketsReceived);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, streams); });
        const auto receiving_code = run(receiving, 2);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);
        /// One packet per chunk and the marker.
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangePacketsSent) - packets_sent_before, streams * chunks_per_stream + 1);
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangePacketsReceived) - packets_received_before, streams * chunks_per_stream + 1);

        size_t rows = 0;
        for (const auto & chunk : sink->chunks)
        {
            EXPECT_EQ(chunk.getNumColumns(), 0u);
            rows += chunk.getNumRows();
        }
        EXPECT_EQ(rows, streams * chunks_per_stream * rows_per_chunk);
    }
}

/// A chunk with no rows and no columns is data too. On a stream without columns a transform can
/// emit such chunks, and the serializer must not write them as the end-of-stream marker, or the rows
/// after them would never arrive.
TEST(StreamingExchangeTransport, EmptyChunkIsDataOnAColumnlessStream)
{
    MainThreadStatus::getInstance();

    /// Turns every one-row chunk into a chunk with no rows; a source cannot emit those itself.
    class EmptyOneRowChunks : public ISimpleTransform
    {
    public:
        explicit EmptyOneRowChunks(SharedHeader header_) : ISimpleTransform(header_, header_, /*skip_empty_chunks_=*/ false) { }
        String getName() const override { return "EmptyOneRowChunks"; }

    protected:
        void transform(Chunk & chunk) override
        {
            if (chunk.getNumRows() == 1)
                chunk = Chunk(Columns{}, 0);
        }
    };

    constexpr size_t rows_per_chunk = 1000;
    auto header = std::make_shared<const Block>();

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        Chunks chunks;
        chunks.emplace_back(Columns{}, rows_per_chunk);
        chunks.emplace_back(Columns{}, 1);
        chunks.emplace_back(Columns{}, rows_per_chunk);

        LoopbackExchange exchange;
        const UInt64 packets_received_before = eventCount(ProfileEvents::StreamingExchangePacketsReceived);
        QueryPipelineBuilder builder;
        builder.init(Pipe(std::make_shared<SourceFromChunks>(header, std::move(chunks))));
        builder.addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<EmptyOneRowChunks>(stream_header); });
        builder.addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<StreamingExchangeSerializingTransform>(stream_header, CompressionCodecFactory::instance().getDefaultCodec(), DistributedExecutionFormatsVersion{}, /*max_held_state_packet_bytes_=*/ 0); });
        auto future_connection = exchange.connections->getConnection("query", "stream");
        builder.setSinks([&](const SharedHeader & stream_header, Pipe::StreamType)
        {
            return std::make_shared<StreamingExchangeSink>(stream_header, future_connection, "stream", DistributedExecutionFormatsVersion{}, /*advisory*/ false);
        });
        auto sending = QueryPipelineBuilder::getPipeline(std::move(builder));

        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, 1); });
        const auto receiving_code = run(receiving, 2);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);
        /// The empty chunk crosses the socket as a data packet: three data packets and the marker.
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangePacketsReceived) - packets_received_before, 4u);
        EXPECT_EQ(countRows(sink->chunks), 2 * rows_per_chunk);
    }
}

/// A receiver that does not drain stalls the sender at its pending-bytes cap through the socket.
/// The receiver is held back until the sender has certainly hit the cap; then everything must
/// still arrive, with nothing lost and nobody stuck.
TEST(StreamingExchangeTransport, SenderStallsAtThePendingCapAndResumes)
{
    MainThreadStatus::getInstance();

    /// Values that do not compress, so the cap of the sink is reached by packet bytes: 96 chunks of
    /// 512 KiB are far more than the cap plus what the loopback socket buffers can hold.
    constexpr size_t chunks = 96;
    constexpr size_t rows_per_chunk = 64 * 1024;
    Chunks input;
    UInt64 state = 1;
    for (size_t index = 0; index < chunks; ++index)
        input.push_back(makeIncompressibleChunk(rows_per_chunk, state));
    const UInt64 expected_sum = sumOfValues(input);

    auto header = makeHeader();
    LoopbackExchange exchange;

    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromChunks>(header, std::move(input))));
    builder.addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<StreamingExchangeSerializingTransform>(stream_header, CompressionCodecFactory::instance().getDefaultCodec(), DistributedExecutionFormatsVersion{}, /*max_held_state_packet_bytes_=*/ 0); });
    auto future_connection = exchange.connections->getConnection("query", "stream");
    builder.setSinks([&](const SharedHeader & stream_header, Pipe::StreamType)
    {
        return std::make_shared<StreamingExchangeSink>(stream_header, future_connection, "stream", DistributedExecutionFormatsVersion{}, /*advisory*/ false);
    });
    auto sending = QueryPipelineBuilder::getPipeline(std::move(builder));

    auto sink = std::make_shared<CollectingSink>(header, /*hold_chunks=*/ true);
    auto receiving = makeReceivingPipeline(header, exchange.server.port(), /*source_hands_packets=*/ true, sink);

    const UInt64 stall_time_before = eventCount(ProfileEvents::StreamingExchangeSendQueueFullMicroseconds);

    std::optional<int> sending_code;
    std::optional<int> receiving_code;
    std::thread sender([&] { sending_code = run(sending, 2); });
    std::thread receiver([&] { receiving_code = run(receiving, 2); });

    /// Release the receiver only after the sink has hit the cap, so the stall does not depend on
    /// timing. The deadline turns a sink that never stalls into a failed test, not a hung one.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(1);
    while (CurrentMetrics::get(CurrentMetrics::StreamingExchangeSinksWithFullSendQueue) == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    const bool stalled_before_release = CurrentMetrics::get(CurrentMetrics::StreamingExchangeSinksWithFullSendQueue) > 0;
    sink->release();

    sender.join();
    receiver.join();

    EXPECT_EQ(sending_code, std::nullopt);
    EXPECT_EQ(receiving_code, std::nullopt);
    EXPECT_TRUE(stalled_before_release);
    EXPECT_GT(eventCount(ProfileEvents::StreamingExchangeSendQueueFullMicroseconds) - stall_time_before, 0u);
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::StreamingExchangeSinksWithFullSendQueue), 0);
    EXPECT_EQ(countRows(sink->chunks), chunks * rows_per_chunk);
    EXPECT_EQ(sumOfValues(sink->chunks), expected_sum);
}

/// A receiver that stops after its first rows tells the sender that no more data is needed; the
/// source counts that as an early close and both sides finish without an error. The test checks
/// the close and the counts, not how much the sender still had to send.
TEST(StreamingExchangeTransport, ReceiverThatStopsEarlyClosesTheStream)
{
    MainThreadStatus::getInstance();

    constexpr size_t chunks = 4;
    constexpr size_t rows_per_chunk = 1000;

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        std::vector<Chunks> chunks_per_stream_list(1);
        for (size_t index = 0; index < chunks; ++index)
            chunks_per_stream_list[0].push_back(makeChunk(index * rows_per_chunk, rows_per_chunk));

        auto header = makeHeader();
        LoopbackExchange exchange;
        auto sending = makeSendingPipeline(header, std::move(chunks_per_stream_list), exchange);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink, /*limit_rows=*/ 1);

        const UInt64 early_closes_before = eventCount(ProfileEvents::StreamingExchangeEarlyCloses);

        std::optional<int> sending_code;
        std::optional<int> receiving_code;
        std::thread sender([&] { sending_code = run(sending, 2); });
        std::thread receiver([&] { receiving_code = run(receiving, 2); });
        sender.join();
        receiver.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);
        EXPECT_EQ(eventCount(ProfileEvents::StreamingExchangeEarlyCloses) - early_closes_before, 1u);
        EXPECT_EQ(countRows(sink->chunks), 1u);
    }
}

/// A runtime filter receiver may disconnect at any moment, for example when its task ended before
/// the filter was built. For the advisory sink of the filter that only means this destination gets
/// nothing. For a data stream the same disconnect fails the task: a lost data destination would
/// give a wrong result.
TEST(StreamingExchangeTransport, SinkSurvivesALostPeerOnlyWhenAdvisory)
{
    MainThreadStatus::getInstance();
    /// Otherwise a send to a peer that already reset the connection raises SIGPIPE.
    (void)std::signal(SIGPIPE, SIG_IGN);

    for (bool advisory : {true, false})
    {
        SCOPED_TRACE(fmt::format("advisory={}", advisory));

        Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
        Poco::Net::StreamSocket peer_socket;
        peer_socket.connect(listener.address());
        auto connection = std::make_shared<FutureConnection>();
        connection->setSocket(listener.acceptConnection(), DistributedExecutionFormatsVersion{}.exchangeProtocolVersion());

        /// The peer reads a little and disconnects without `NoMoreDataNeeded`, as a task torn down
        /// in the middle of the delivery does.
        std::thread peer([&peer_socket]
        {
            char buffer[1024];
            peer_socket.receiveBytes(buffer, sizeof(buffer));
            peer_socket.shutdown();
            peer_socket.close();
        });

        /// Far more than the socket buffers hold, so the sink still has unsent bytes when the peer leaves.
        std::vector<Chunks> chunks_per_stream_list(1);
        UInt64 state = 1;
        for (size_t index = 0; index < 4; ++index)
            chunks_per_stream_list[0].push_back(makeIncompressibleChunk(1024 * 1024, state));
        auto sending = makeSendingPipeline(makeHeader(), std::move(chunks_per_stream_list), connection, advisory);
        const auto code = run(sending, 1);
        peer.join();

        if (advisory)
            EXPECT_EQ(code, std::nullopt);
        else
            EXPECT_NE(code, std::nullopt);
    }
}

/// A receiver closes its stream before anything arrives, as a probe task does when its scan ends
/// before the runtime filter is sent. For an advisory stream this is not an error.
TEST(StreamingExchangeTransport, AdvisorySinkCountsNoErrorWhenThePeerClosesFirst)
{
    MainThreadStatus::getInstance();
    (void)std::signal(SIGPIPE, SIG_IGN);

    for (bool advisory : {true, false})
    {
        SCOPED_TRACE(fmt::format("advisory={}", advisory));

        Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
        Poco::Net::StreamSocket peer_socket;
        peer_socket.connect(listener.address());
        auto connection = std::make_shared<FutureConnection>();
        connection->setSocket(listener.acceptConnection(), DistributedExecutionFormatsVersion{}.exchangeProtocolVersion());
        peer_socket.shutdown();
        peer_socket.close();

        const auto errors_before = ErrorCodes::values[ErrorCodes::EXCHANGE_PEER_DISCONNECTED].get().local.count;
        std::vector<Chunks> chunks_per_stream_list(1);
        UInt64 state = 1;
        chunks_per_stream_list[0].push_back(makeIncompressibleChunk(1024, state));
        auto sending = makeSendingPipeline(makeHeader(), std::move(chunks_per_stream_list), connection, advisory);
        const auto code = run(sending, 1);
        const auto errors_after = ErrorCodes::values[ErrorCodes::EXCHANGE_PEER_DISCONNECTED].get().local.count;

        if (advisory)
        {
            EXPECT_EQ(code, std::nullopt);
            EXPECT_EQ(errors_after, errors_before);
        }
        else
        {
            EXPECT_EQ(code, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
        }
    }
}

namespace
{

/// The bytes of a Data packet whose body is the given varints, optionally followed by raw bytes.
std::string dataPacket(std::initializer_list<UInt64> fields, const std::string & trailing = {})
{
    WriteBufferFromOwnString body;
    for (UInt64 field : fields)
        writeVarUInt(field, body);
    body.write(trailing.data(), trailing.size());
    body.finalize();
    StreamingExchangeProtocol::PacketHeader header{.packet_type = StreamingExchangeProtocol::PacketType::Data, .bytes_size = body.str().size()};
    return std::string(reinterpret_cast<const char *>(&header), sizeof(header)) + body.str();
}

std::string rawHeader(UInt64 packet_type, UInt64 bytes_size)
{
    StreamingExchangeProtocol::PacketHeader header{.packet_type = packet_type, .bytes_size = bytes_size};
    return std::string(reinterpret_cast<const char *>(&header), sizeof(header));
}

/// What the peer of `sendAfterHandshake` does with the connection after it sent its bytes.
enum class ThenPeer
{
    KeepsOpen, /// Until the test ends.
    Closes,
    Resets,
};

/// A peer that completes the handshake and then sends `bytes`.
std::function<void(Poco::Net::StreamSocket &)> sendAfterHandshake(std::string bytes, ThenPeer then = ThenPeer::KeepsOpen)
{
    return [packet_bytes = std::move(bytes), then](Poco::Net::StreamSocket & socket)
    {
        ExchangeTest::completeSinkHandshake(socket);
        StreamingExchangeProtocol::sendAll(socket, packet_bytes.data(), packet_bytes.size(), "test packet");
        if (then == ThenPeer::Resets)
            ExchangeTest::resetAfterDelivery(socket);
        else if (then == ThenPeer::Closes)
            socket.close();
    };
}

/// Runs a real source in the given mode against `peer`; returns the code the pipeline threw with,
/// and the rows that arrived.
std::pair<std::optional<int>, size_t> receiveFrom(const ExchangeTest::FakePeer & peer, bool source_hands_packets, bool advisory = false)
{
    auto header = makeHeader();
    auto sink = std::make_shared<CollectingSink>(header);
    auto receiving = makeReceivingPipeline(header, peer.port(), source_hands_packets, sink, /*limit_rows=*/ {}, advisory);
    auto code = run(receiving, 2);
    return {code, countRows(sink->chunks)};
}

ExchangeLookupPtr makeLookup(ExchangeConnectionsPtr connections, const ExchangeStreamSources & sources)
{
    return createStreamingExchangeLookup(
        "query",
        std::move(connections),
        sources,
        /*cancellation=*/ nullptr,
        /*auth_token=*/ String{},
        CompressionCodecFactory::instance().getDefaultCodec(),
        DistributedExecutionFormatsVersion{},
        StreamingExchangeProtocol::DEFAULT_MAX_DATA_PACKET_BODY_BYTES,
        /*max_held_state_packet_bytes=*/ 0);
}

/// Like `receiveFrom`, with the source built as a receive step builds it: by `receiveExchangeStreams`
/// through the streaming lookup, with a source that hands packets to a deserializer.
std::pair<std::optional<int>, size_t> receiveThroughLookup(const ExchangeTest::FakePeer & peer, bool advisory)
{
    const ExchangeStreamId stream_id("exchange", 0, 0);
    ExchangeStreamSources sources;
    sources.stream_hosts[stream_id.toString()] = StreamSourceAddress{.host = "127.0.0.1", .port = peer.port()};
    BuildQueryPipelineSettings settings(getContext().context);
    settings.exchange_lookup = makeLookup(std::make_shared<ExchangeConnections>(), sources);

    const auto header = makeHeader();
    const VectorWithMemoryTracking<ExchangeStreamId> stream_ids{stream_id};
    auto builder = receiveExchangeStreams(
        header, stream_id.exchange_id, stream_ids, settings, /*spread_over_max_threads=*/ false, advisory);
    auto sink = std::make_shared<CollectingSink>(header);
    builder.setSinks([&](const SharedHeader &, Pipe::StreamType) { return sink; });
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    auto code = run(pipeline, 2);
    return {code, countRows(sink->chunks)};
}

}

/// What a real source does with packets a well-behaved sink never sends, in both of its modes: the
/// end-of-stream marker with rows, with an aggregation chunk number or truncated, a packet of an
/// unknown type, an oversized body, and a connection cut in the middle of a packet. A proper packet
/// followed by the marker ends cleanly.
TEST(StreamingExchangeTransport, SourceRejectsMalformedPackets)
{
    MainThreadStatus::getInstance();

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        {
            /// flags, rows, columns: flag 1 is the end of stream.
            ExchangeTest::FakePeer peer(sendAfterHandshake(dataPacket({1, 5, 0})));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT) << "a marker with rows";
        }
        {
            /// Flag 2 says an aggregation chunk number follows; the marker must not carry one.
            ExchangeTest::FakePeer peer(sendAfterHandshake(dataPacket({1 | 2, 0, 0, /*chunk_num*/ 7})));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT) << "a marker with an aggregation chunk number";
        }
        {
            ExchangeTest::FakePeer peer(sendAfterHandshake(dataPacket({1, 0})));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF) << "a marker without the column count";
        }
        {
            ExchangeTest::FakePeer peer(sendAfterHandshake(rawHeader(/*packet_type=*/ 0xbad, /*bytes_size=*/ 0)));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT) << "an unknown packet type";
        }
        {
            ExchangeTest::FakePeer peer(sendAfterHandshake(rawHeader(StreamingExchangeProtocol::PacketType::Data, StreamingExchangeProtocol::DEFAULT_MAX_DATA_PACKET_BODY_BYTES + 1)));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT) << "an oversized body";
        }
        {
            ExchangeTest::FakePeer peer(
                sendAfterHandshake(rawHeader(StreamingExchangeProtocol::PacketType::Data, 100) + std::string(10, 'x'), ThenPeer::Resets));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets).first, ErrorCodes::EXCHANGE_PEER_DISCONNECTED) << "a connection cut in the middle of a packet";
        }
        {
            WriteBufferFromOwnString packets;
            const auto header = makeHeader();
            const size_t first = StreamingExchangeProtocol::writeDataPacket(
                makeChunk(0, 3), header, packets, CompressionCodecFactory::instance().getDefaultCodec(), DistributedExecutionFormatsVersion{});
            const size_t marker = StreamingExchangeProtocol::writeEndOfStreamPacket(packets, DistributedExecutionFormatsVersion{});
            packets.finalize();
            std::string bytes = packets.str();
            StreamingExchangeProtocol::finishDataPacket(bytes.data() + first, marker - first);

            ExchangeTest::FakePeer peer(sendAfterHandshake(bytes));
            const auto [code, rows] = receiveFrom(peer, source_hands_packets);
            EXPECT_EQ(code, std::nullopt) << "a proper packet and the marker";
            EXPECT_EQ(rows, 3u);
        }
    }
}

namespace
{

constexpr size_t limit_never_reached = 1ULL << 30;
constexpr size_t rows_in_states_chunk = 10;

/// A stream with a column of aggregation states, as a partial aggregation gives.
SharedHeader makeStatesHeader()
{
    tryRegisterAggregateFunctions();
    const DataTypePtr number_type = make_intrusive<DataTypeUInt64>();
    const DataTypePtr state_type = DataTypeFactory::instance().get("AggregateFunction(uniq, UInt64)");
    return std::make_shared<const Block>(Block{
        ColumnWithTypeAndName(number_type->createColumn(), number_type, "k"),
        ColumnWithTypeAndName(state_type->createColumn(), state_type, "s")});
}

/// A chunk of the stream of `makeStatesHeader` with the given keys and an empty state for each key.
Chunk makeStatesChunkWithKeys(const SharedHeader & header, Int32 bucket_num, ColumnPtr keys)
{
    const size_t rows = keys->size();
    auto states = header->getByPosition(1).type->createColumn();
    for (size_t row = 0; row < rows; ++row)
        states->insertDefault();
    Chunk chunk(Columns{std::move(keys), std::move(states)}, rows);
    chunk.getChunkInfos().add(makeAggregatedInfo(bucket_num, /*chunk_num=*/ 0));
    return chunk;
}

/// A small chunk of the stream of `makeStatesHeader`. With the same `first_key`, the packets of all
/// bucket numbers have the same size.
Chunk makeStatesChunk(const SharedHeader & header, Int32 bucket_num, size_t first_key = 0)
{
    return makeStatesChunkWithKeys(header, bucket_num, makeChunk(first_key, rows_in_states_chunk).detachColumns().front());
}

Chunks makeStatesChunks(const SharedHeader & header, std::initializer_list<Int32> bucket_nums)
{
    Chunks chunks;
    for (Int32 bucket_num : bucket_nums)
        chunks.push_back(makeStatesChunk(header, bucket_num));
    return chunks;
}

/// The packets of one output chunk of a serializer.
std::vector<std::string> packetsOf(const Chunk & chunk)
{
    std::vector<std::string> packets;
    const auto & column = assert_cast<const ColumnString &>(*chunk.getColumns().front());
    for (size_t row = 0; row < column.size(); ++row)
        packets.emplace_back(column.getDataAt(row));
    return packets;
}

/// What a serializer gives for its input: the number of packets in each output chunk, and all the
/// packets in the order of the output.
struct SerializedOutput
{
    std::vector<size_t> packets_in_chunks;
    std::vector<std::string> packets;
};

SerializedOutput serializeChunks(const SharedHeader & header, Chunks chunks, size_t max_held_state_packet_bytes)
{
    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromChunks>(header, std::move(chunks))));
    builder.addSimpleTransform([&](const SharedHeader & stream_header)
    {
        return std::make_shared<StreamingExchangeSerializingTransform>(
            stream_header, CompressionCodecFactory::instance().getDefaultCodec(), DistributedExecutionFormatsVersion{},
            max_held_state_packet_bytes);
    });
    std::shared_ptr<CollectingSink> sink;
    builder.setSinks([&](const SharedHeader & stream_header, Pipe::StreamType)
    {
        sink = std::make_shared<CollectingSink>(stream_header);
        return sink;
    });
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    EXPECT_EQ(run(pipeline, 1), std::nullopt);

    SerializedOutput output;
    for (const auto & chunk : sink->chunks)
    {
        output.packets_in_chunks.push_back(chunk.getNumRows());
        for (auto & packet : packetsOf(chunk))
            output.packets.push_back(std::move(packet));
    }
    return output;
}

}

/// The serializer keeps the packets of the chunks that have a bucket number only when the stream has a
/// column of aggregation states. Kept packets leave together when they reach the size limit, when a
/// packet that does not wait follows them, or when the input ends. A packet that does not wait leaves
/// in a chunk of its own. The packets and their order are the same as without the limit.
TEST(StreamingExchangeTransport, SerializerKeepsOnlyThePacketsOfStateBuckets)
{
    MainThreadStatus::getInstance();

    const auto rows_header = makeHeader();
    const auto states_header = makeStatesHeader();

    {
        Chunks rows;
        for (Int32 bucket_num : {0, 1, 2})
        {
            rows.push_back(makeChunk(0, rows_in_states_chunk));
            rows.back().getChunkInfos().add(makeAggregatedInfo(bucket_num, /*chunk_num=*/ 0));
        }
        const auto output = serializeChunks(rows_header, std::move(rows), limit_never_reached);
        EXPECT_EQ(output.packets_in_chunks, Sizes({1, 1, 1})) << "rows with a bucket number, no column of states";
    }

    const auto states_at_once = serializeChunks(states_header, makeStatesChunks(states_header, {0, 1, -1, 2}), /*max_held_state_packet_bytes=*/ 0);
    ASSERT_EQ(states_at_once.packets_in_chunks, Sizes({1, 1, 1, 1})) << "states, nothing is kept with the limit 0";

    {
        const auto output = serializeChunks(states_header, makeStatesChunks(states_header, {0, 1, 2}), limit_never_reached);
        EXPECT_EQ(output.packets_in_chunks, Sizes({3})) << "states with bucket numbers leave at the end of the input";
    }

    {
        const auto output = serializeChunks(states_header, makeStatesChunks(states_header, {0, 1, -1, 2}), limit_never_reached);
        EXPECT_EQ(output.packets_in_chunks, Sizes({2, 1, 1})) << "the kept packets leave ahead of a chunk of states without a bucket number";
        EXPECT_EQ(output.packets, states_at_once.packets);
    }

    {
        const size_t packet_bytes = states_at_once.packets.front().size();
        for (const auto & packet : states_at_once.packets)
            ASSERT_EQ(packet.size(), packet_bytes);

        const auto output = serializeChunks(states_header, makeStatesChunks(states_header, {0, 1, 2, 3, 4}), /*max_held_state_packet_bytes=*/ 2 * packet_bytes);
        EXPECT_EQ(output.packets_in_chunks, Sizes({2, 2, 1})) << "the kept packets leave when they reach the limit";

        /// The third chunk has more rows, so its packet alone is above the limit.
        const auto make_chunks = [&]
        {
            auto chunks = makeStatesChunks(states_header, {0, 1});
            chunks.push_back(makeStatesChunkWithKeys(states_header, 2, makeChunk(0, 100 * rows_in_states_chunk).detachColumns().front()));
            chunks.push_back(makeStatesChunk(states_header, 3));
            return chunks;
        };
        const auto at_once = serializeChunks(states_header, make_chunks(), /*max_held_state_packet_bytes=*/ 0);
        ASSERT_EQ(at_once.packets.size(), 4u);
        ASSERT_GE(at_once.packets[2].size(), 3 * packet_bytes);
        const auto with_large_packet = serializeChunks(states_header, make_chunks(), /*max_held_state_packet_bytes=*/ 3 * packet_bytes);
        EXPECT_EQ(with_large_packet.packets_in_chunks, Sizes({2, 1, 1})) << "a packet that alone reaches the limit is not kept";
        EXPECT_EQ(with_large_packet.packets, at_once.packets);
    }
}

/// The packets that the serializer keeps cross the socket through the real sink: the receiver gets
/// every chunk, in the order of the sender, with its bucket number, and the sink writes far fewer
/// times than there are packets.
TEST(StreamingExchangeTransport, KeptStatePacketsCrossTheSocketInOrder)
{
    MainThreadStatus::getInstance();

    constexpr size_t buckets = 40;
    const auto header = makeStatesHeader();

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        Chunks chunks;
        for (size_t bucket = 0; bucket < buckets; ++bucket)
            chunks.push_back(makeStatesChunk(header, static_cast<Int32>(bucket), bucket * rows_in_states_chunk));

        LoopbackExchange exchange;
        std::vector<Chunks> chunks_per_stream;
        chunks_per_stream.push_back(std::move(chunks));
        auto sending = makeSendingPipeline(
            header, std::move(chunks_per_stream), exchange.connections->getConnection("query", "stream"),
            /*advisory=*/ false, limit_never_reached);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        const UInt64 send_calls_before = eventCount(ProfileEvents::StreamingExchangeSendCalls);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, 1); });
        const auto receiving_code = run(receiving, 1);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);
        const UInt64 send_calls = eventCount(ProfileEvents::StreamingExchangeSendCalls) - send_calls_before;
        EXPECT_GT(send_calls, 0u);
        EXPECT_LT(send_calls, buckets / 4);

        ASSERT_EQ(sink->chunks.size(), buckets);
        for (size_t bucket = 0; bucket < buckets; ++bucket)
        {
            const auto & chunk = sink->chunks[bucket];
            ASSERT_EQ(chunk.getNumRows(), rows_in_states_chunk);
            EXPECT_EQ(assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front()).getData()[0], bucket * rows_in_states_chunk);
            const auto info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
            ASSERT_TRUE(info);
            EXPECT_EQ(info->bucket_num, static_cast<Int32>(bucket));
        }
    }
}

/// When the peer is lost after the handshake, an advisory source ends the stream without data and
/// never emits a partial packet. The peer closes or resets the connection, between packets or
/// inside one. A source that is not advisory fails on the same peer. The receive step builds its
/// source through `receiveExchangeStreams`, which must hand `advisory` on to it.
TEST(StreamingExchangeTransport, AdvisorySourceEndsWhenThePeerIsLostAfterTheHandshake)
{
    MainThreadStatus::getInstance();

    struct Loss
    {
        std::string bytes;
        ThenPeer then;
        const char * what;
    };
    const std::vector<Loss> losses = {
        {"", ThenPeer::Closes, "a close between packets"},
        {"", ThenPeer::Resets, "a reset between packets"},
        {rawHeader(StreamingExchangeProtocol::PacketType::Data, 100) + std::string(10, 'x'),
         ThenPeer::Closes,
         "a close in the middle of a packet"},
        {rawHeader(StreamingExchangeProtocol::PacketType::Data, 100) + std::string(10, 'x'),
         ThenPeer::Resets,
         "a reset in the middle of a packet"},
    };

    using Receive = std::function<std::pair<std::optional<int>, size_t>(const ExchangeTest::FakePeer &, bool advisory)>;
    const std::vector<std::pair<const char *, Receive>> receivers = {
        {"a source that deserializes", [](const ExchangeTest::FakePeer & peer, bool advisory)
            { return receiveFrom(peer, /*source_hands_packets=*/ false, advisory); }},
        {"a receive step", receiveThroughLookup},
    };

    for (const auto & [receiver, receive] : receivers)
    {
        SCOPED_TRACE(receiver);
        for (const auto & loss : losses)
        {
            SCOPED_TRACE(loss.what);
            {
                const UInt64 abandoned_before = eventCount(ProfileEvents::RuntimeFilterReceivesAbandoned);
                ExchangeTest::FakePeer peer(sendAfterHandshake(loss.bytes, loss.then));
                const auto [code, rows] = receive(peer, /*advisory=*/ true);
                EXPECT_EQ(code, std::nullopt);
                EXPECT_EQ(rows, 0u);
                EXPECT_EQ(eventCount(ProfileEvents::RuntimeFilterReceivesAbandoned) - abandoned_before, 1u);
            }
            {
                ExchangeTest::FakePeer peer(sendAfterHandshake(loss.bytes, loss.then));
                EXPECT_EQ(receive(peer, /*advisory=*/ false).first, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
            }
        }
    }
}

/// An advisory source still throws when the peer hangs up during the handshake or sends a packet
/// of an unknown type; only a peer lost after the handshake ends the stream quietly.
TEST(StreamingExchangeTransport, AdvisorySourceStillFailsOnHandshakeAndProtocolErrors)
{
    MainThreadStatus::getInstance();

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));
        const UInt64 abandoned_before = eventCount(ProfileEvents::RuntimeFilterReceivesAbandoned);
        {
            /// Only the sending direction is shut down: the peer still takes in the SourceHello.
            ExchangeTest::FakePeer peer([](Poco::Net::StreamSocket & socket) { socket.shutdownSend(); });
            EXPECT_EQ(receiveFrom(peer, source_hands_packets, /*advisory=*/ true).first, ErrorCodes::EXCHANGE_PEER_DISCONNECTED)
                << "a peer that hangs up before the SinkHello";
        }
        {
            ExchangeTest::FakePeer peer(sendAfterHandshake(rawHeader(/*packet_type=*/ 0xbad, /*bytes_size=*/ 0), ThenPeer::Closes));
            EXPECT_EQ(receiveFrom(peer, source_hands_packets, /*advisory=*/ true).first, ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT)
                << "an unknown packet type";
        }
        EXPECT_EQ(eventCount(ProfileEvents::RuntimeFilterReceivesAbandoned), abandoned_before);
    }
}

/// Both readers of a Data packet must prove that a final packet is the empty end-of-stream marker:
/// the end-of-stream flag alone, no rows, no columns and nothing after the fields. A source that
/// hands packets on drops the marker after reading only its fields; the deserializer and a source
/// that deserializes itself read the whole body. Rows, columns or a chunk number in a marker would be
/// lost, and a truncated or overlong marker is a protocol violation.
TEST(StreamingExchangeTransport, OnlyTheEmptyEndOfStreamMarkerIsAccepted)
{
    auto body_of = [](std::initializer_list<UInt64> fields, const String & trailing = {})
    {
        WriteBufferFromOwnString body;
        for (UInt64 field : fields)
            writeVarUInt(field, body);
        body.write(trailing.data(), trailing.size());
        body.finalize();
        return body.str();
    };
    auto prefix_of = [](const String & body)
    {
        return StreamingExchangeProtocol::readDataPacketPrefix(body.data(), body.size(), "test stream", DistributedExecutionFormatsVersion{});
    };
    auto packet_of = [](const String & body)
    {
        ReadBufferFromMemory in(body.data(), body.size());
        return StreamingExchangeProtocol::readDataPacketBody(in, Block{}, "test stream", DistributedExecutionFormatsVersion{});
    };
    auto expect_rejected = [](auto && read, const char * what, const char * reader)
    {
        try
        {
            read();
            FAIL() << what << " was accepted by " << reader;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.code() == ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT || e.code() == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)
                << reader << ", " << what << ": " << e.message();
        }
    };

    /// flags, rows, columns; flag 1 = end of stream, flag 2 = an aggregation chunk number follows.
    EXPECT_TRUE(prefix_of(body_of({1, 0, 0})).end_of_stream);
    EXPECT_TRUE(packet_of(body_of({1, 0, 0})).end_of_stream);
    const auto data_prefix = prefix_of(body_of({0, 5, 1}, "block bytes"));
    EXPECT_FALSE(data_prefix.end_of_stream);
    EXPECT_EQ(data_prefix.num_rows, 5u);
    /// Rows without columns are data, as on the input of a `count()`.
    const auto rows_only = packet_of(body_of({0, 5, 0}));
    EXPECT_FALSE(rows_only.end_of_stream);
    EXPECT_EQ(rows_only.chunk.getNumRows(), 5u);

    const std::vector<std::pair<String, const char *>> bad_markers = {
        {body_of({1, 5, 0}), "a marker with rows"},
        {body_of({1, 0, 1}), "a marker with columns"},
        {body_of({1 | 2, 0, 0, /*chunk_num*/ 7}), "a marker with an aggregation chunk number"},
        {body_of({1, 0}), "a marker without the column count"},
        {body_of({1, 0, 0}, "x"), "a marker with bytes after its fields"},
    };
    for (const auto & [body, what] : bad_markers)
    {
        expect_rejected([&] { prefix_of(body); }, what, "the prefix reader");
        expect_rejected([&] { packet_of(body); }, what, "the body reader");
    }
}

namespace
{

/// Runs `pipeline`, cancels it the way `KILL QUERY` does once `should_cancel` returns true, and returns how long
/// the executor took to return after the cancel.
std::chrono::milliseconds waitAfterCancel(QueryPipeline & pipeline, const std::function<bool()> & should_cancel)
{
    pipeline.setNumThreads(2);
    std::optional<std::chrono::steady_clock::time_point> cancelled_at;
    CompletedPipelineExecutor executor(pipeline);
    executor.setCancelCallback([&]
    {
        if (!cancelled_at && should_cancel())
            cancelled_at = std::chrono::steady_clock::now();
        return cancelled_at.has_value();
    }, /*interactive_timeout_ms_=*/ 10);
    EXPECT_NO_THROW(executor.execute());
    if (!cancelled_at)
    {
        ADD_FAILURE() << "the pipeline ended before the cancel";
        return {};
    }
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - *cancelled_at);
}

constexpr Int64 well_before_the_handshake_timeout_ms = StreamingExchangeProtocol::HELLO_TIMEOUT_SECONDS * 1000 / 2;

/// `SO_SNDBUF` / `SO_RCVBUF` as the kernel reports them. Linux doubles the size passed to
/// setsockopt and clamps it to `wmem_max` / `rmem_max` first; other kernels adjust differently.
struct SocketBufferOptions
{
    int sndbuf = 0;
    int rcvbuf = 0;
};

SocketBufferOptions optionsOf(const Poco::Net::StreamSocket & socket)
{
    return SocketBufferOptions{socket.getSendBufferSize(), socket.getReceiveBufferSize()};
}

/// The options a connected socket keeps after the same setsockopt calls `applySocketBufferSizes`
/// makes. A zero size is not set, which is what leaves that direction on kernel TCP autotuning.
SocketBufferOptions buffersTheKernelKeeps(UInt64 sndbuf, UInt64 rcvbuf)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    Poco::Net::StreamSocket client(listener.address());
    Poco::Net::StreamSocket server_side = listener.acceptConnection();
    listener.close();

    auto apply = [&](Poco::Net::StreamSocket & socket)
    {
        if (sndbuf > 0)
            socket.setSendBufferSize(static_cast<int>(sndbuf));
        if (rcvbuf > 0)
            socket.setReceiveBufferSize(static_cast<int>(rcvbuf));
    };
    apply(client);
    apply(server_side);

    const auto client_options = optionsOf(client);
    const auto server_options = optionsOf(server_side);
    EXPECT_EQ(client_options.sndbuf, server_options.sndbuf);
    EXPECT_EQ(client_options.rcvbuf, server_options.rcvbuf);
    return client_options;
}

/// The options of both ends of `accepted`'s connection: `accepted` itself and the socket of this process whose local and
/// peer addresses are `accepted`'s peer and local addresses.
std::vector<SocketBufferOptions> connectionSocketBuffers(const Poco::Net::Socket & accepted)
{
    const Poco::Net::SocketAddress accepted_local = accepted.address();
    const Poco::Net::SocketAddress accepted_peer = accepted.peerAddress();
    std::vector<SocketBufferOptions> found;

    const std::string fd_dir = std::filesystem::exists("/proc/self/fd") ? "/proc/self/fd" : "/dev/fd";
    std::error_code error;
    for (auto it = std::filesystem::directory_iterator(fd_dir, error); !error && it != std::filesystem::directory_iterator(); it.increment(error))
    {
        const std::string name = it->path().filename().string();
        int fd = -1;
        const auto [parse_end, parse_error] = std::from_chars(name.data(), name.data() + name.size(), fd);
        if (parse_error != std::errc() || parse_end != name.data() + name.size())
            continue;
        /// The names are kernel descriptors.
        fd = DB::fromKernelFileDescriptor(fd);

        sockaddr_storage local{};
        socklen_t local_len = sizeof(local);
        if (getsockname(fd, reinterpret_cast<sockaddr *>(&local), &local_len) != 0 || local.ss_family != AF_INET)
            continue;

        sockaddr_storage peer{};
        socklen_t peer_len = sizeof(peer);
        if (getpeername(fd, reinterpret_cast<sockaddr *>(&peer), &peer_len) != 0 || peer.ss_family != AF_INET)
            continue;

        const Poco::Net::SocketAddress local_address(reinterpret_cast<const sockaddr *>(&local), local_len);
        const Poco::Net::SocketAddress peer_address(reinterpret_cast<const sockaddr *>(&peer), peer_len);
        if (fd != accepted.sockfd() && (local_address != accepted_peer || peer_address != accepted_local))
            continue;

        SocketBufferOptions options;
        socklen_t opt_len = sizeof(options.sndbuf);
        if (getsockopt(fd, SOL_SOCKET, SO_SNDBUF, &options.sndbuf, &opt_len) != 0)
            continue;
        opt_len = sizeof(options.rcvbuf);
        if (getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &options.rcvbuf, &opt_len) != 0)
            continue;
        found.push_back(options);
    }
    return found;
}

/// Passes the first chunk and holds the second, so both exchange sockets stay open with the
/// buffer sizes already applied: the sink applies them before it sends, and the source applies
/// them before the hello that lets the sink send.
class HoldSecondChunk : public ISimpleTransform
{
public:
    explicit HoldSecondChunk(SharedHeader header_)
        : ISimpleTransform(header_, header_, /*skip_empty_chunks_=*/ false)
    {
    }

    String getName() const override { return "HoldSecondChunk"; }

    void release()
    {
        std::lock_guard lock(mutex);
        released = true;
        gate.notify_all();
    }

protected:
    void transform(Chunk &) override
    {
        std::unique_lock lock(mutex);
        const size_t chunks_seen_before = chunks_seen;
        ++chunks_seen;
        if (chunks_seen_before == 0)
            return;
        gate.wait(lock, [&] { return released; });
    }

private:
    std::mutex mutex;
    std::condition_variable gate;
    bool released = false;
    size_t chunks_seen = 0;
};

/// One real sink and one real source on a loopback exchange. Returns the buffer options of the
/// two connected sockets once the sink has sent, which is after both sides have applied the
/// current `streaming_exchange_sndbuf` / `streaming_exchange_rcvbuf` values.
std::vector<SocketBufferOptions> exchangeSocketBuffers()
{
    auto header = makeHeader();
    LoopbackExchange exchange;

    Chunks chunks;
    chunks.push_back(makeChunk(0, 32));
    chunks.push_back(makeChunk(32, 32));

    std::shared_ptr<HoldSecondChunk> hold;
    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromChunks>(header, std::move(chunks))));
    builder.addSimpleTransform([&](const SharedHeader & stream_header)
    {
        hold = std::make_shared<HoldSecondChunk>(stream_header);
        return hold;
    });
    builder.addSimpleTransform([](const SharedHeader & stream_header)
    {
        return std::make_shared<StreamingExchangeSerializingTransform>(
            stream_header, CompressionCodecFactory::instance().getDefaultCodec(), DistributedExecutionFormatsVersion{}, /*max_held_state_packet_bytes_=*/ 0);
    });
    if (!hold)
    {
        ADD_FAILURE() << "HoldSecondChunk was not inserted";
        return {};
    }

    auto future_connection = exchange.connections->getConnection("query", "stream");
    builder.setSinks([&](const SharedHeader & stream_header, Pipe::StreamType)
    {
        return std::make_shared<StreamingExchangeSink>(stream_header, future_connection, "stream", DistributedExecutionFormatsVersion{}, /*advisory*/ false);
    });
    auto sending = QueryPipelineBuilder::getPipeline(std::move(builder));
    auto receiving = makeReceivingPipeline(
        header, exchange.server.port(), /*source_hands_packets=*/ false, std::make_shared<CollectingSink>(header));

    const UInt64 sent_before = eventCount(ProfileEvents::StreamingExchangeSendBytes);

    std::optional<int> sending_code;
    std::optional<int> receiving_code;
    std::atomic<bool> sender_finished{false};
    std::atomic<bool> receiver_finished{false};
    std::thread sender([&]
    {
        sending_code = run(sending, 2);
        sender_finished.store(true);
    });
    std::thread receiver([&]
    {
        receiving_code = run(receiving, 2);
        receiver_finished.store(true);
    });

    std::vector<SocketBufferOptions> open_sockets;
    {
        /// On any exit path, releases the held chunk so both pipelines finish, then joins them.
        struct FinishExchange
        {
            std::shared_ptr<HoldSecondChunk> hold;
            std::thread & sender;
            std::thread & receiver;

            ~FinishExchange()
            {
                hold->release();
                sender.join();
                receiver.join();
            }
        } finish{hold, sender, receiver};

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (future_connection->isReady() && eventCount(ProfileEvents::StreamingExchangeSendBytes) > sent_before)
            {
                open_sockets = connectionSocketBuffers(future_connection->getSocket());
                if (open_sockets.size() >= 2)
                    break;
            }
            if (sender_finished.load() && receiver_finished.load())
                break;
            std::this_thread::yield();
        }
    }

    EXPECT_EQ(sending_code, std::nullopt);
    EXPECT_EQ(receiving_code, std::nullopt);
    return open_sockets;
}

/// Restores the published socket buffer sizes when the test exits.
struct RestoreBufferSizes
{
    const StreamingExchangeProtocol::SocketBufferSizes saved = StreamingExchangeProtocol::getSocketBufferSizes();

    ~RestoreBufferSizes()
    {
        StreamingExchangeProtocol::setSocketBufferSizes(saved.sndbuf, saved.rcvbuf);
    }
};

}

/// A cancel stops a source that waits for the `SinkHello` of a peer that never answers, instead of the query
/// waiting for the handshake timeout.
TEST(StreamingExchangeTransport, CancelStopsTheWaitForTheSinkHello)
{
    MainThreadStatus::getInstance();

    std::atomic<bool> hello_received = false;
    ExchangeTest::FakePeer peer([&](Poco::Net::StreamSocket & socket)
    {
        ExchangeTest::receiveSourceHello(socket);
        hello_received = true;
        /// Keeps the connection open until the source closes it.
        socket.poll(Poco::Timespan(60, 0), Poco::Net::Socket::SELECT_READ);
    });

    auto header = makeHeader();
    auto receiving = makeReceivingPipeline(header, peer.port(), /*source_hands_packets=*/ false, std::make_shared<CollectingSink>(header));
    EXPECT_LT(waitAfterCancel(receiving, [&] { return hello_received.load(); }).count(), well_before_the_handshake_timeout_ms);
}

#if defined(OS_LINUX)
/// The same for a connect that gets no answer: Linux drops a SYN to a listener whose accept queue is full.
TEST(StreamingExchangeTransport, CancelStopsTheWaitForTheConnect)
{
    MainThreadStatus::getInstance();

    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0), /*backlog=*/ 1);
    /// Connections that are never accepted, until one gets no answer.
    std::vector<Poco::Net::StreamSocket> queued;
    bool queue_full = false;
    while (!queue_full && queued.size() < 16)
    {
        auto & socket = queued.emplace_back();
        socket.connectNB(listener.address());
        queue_full = !socket.poll(Poco::Timespan(0, 200'000), Poco::Net::Socket::SELECT_WRITE | Poco::Net::Socket::SELECT_ERROR);
    }
    if (!queue_full)
        GTEST_SKIP() << "the kernel answered every connect to a listener that accepts none";

    auto header = makeHeader();
    auto receiving = makeReceivingPipeline(header, listener.address().port(), /*source_hands_packets=*/ false, std::make_shared<CollectingSink>(header));
    const auto started = std::chrono::steady_clock::now();
    /// Half a second is long enough for the source to be waiting in its connect.
    EXPECT_LT(waitAfterCancel(receiving, [&] { return std::chrono::steady_clock::now() - started > std::chrono::milliseconds(500); }).count(),
        well_before_the_handshake_timeout_ms);
}
#endif

/// Explicit `streaming_exchange_sndbuf` / `streaming_exchange_rcvbuf` values reach both sockets of a
/// new exchange, and publishing 0 again leaves the next connection on the kernel defaults. The
/// expected options come from a socket this test configured the same way, so kernel doubling and
/// clamping are part of the comparison rather than hard-coded.
TEST(StreamingExchangeTransport, ConfiguredBuffersReachNewConnections)
{
    MainThreadStatus::getInstance();

    const RestoreBufferSizes restore;

    const SocketBufferOptions kernel_defaults = buffersTheKernelKeeps(0, 0);
    UInt64 sndbuf = 65536;
    UInt64 rcvbuf = 32768;
    SocketBufferOptions configured = buffersTheKernelKeeps(sndbuf, rcvbuf);
    if (configured.sndbuf == kernel_defaults.sndbuf || configured.rcvbuf == kernel_defaults.rcvbuf)
    {
        sndbuf = 16384;
        rcvbuf = 8192;
        configured = buffersTheKernelKeeps(sndbuf, rcvbuf);
    }
    ASSERT_NE(configured.sndbuf, kernel_defaults.sndbuf);
    ASSERT_NE(configured.rcvbuf, kernel_defaults.rcvbuf);

    StreamingExchangeProtocol::setSocketBufferSizes(sndbuf, rcvbuf);
    const auto explicit_sockets = exchangeSocketBuffers();
    ASSERT_EQ(explicit_sockets.size(), 2u);
    for (const auto & socket : explicit_sockets)
    {
        EXPECT_EQ(socket.sndbuf, configured.sndbuf);
        EXPECT_EQ(socket.rcvbuf, configured.rcvbuf);
    }

    StreamingExchangeProtocol::setSocketBufferSizes(0, 0);
    const auto default_sockets = exchangeSocketBuffers();
    ASSERT_EQ(default_sockets.size(), 2u);
    for (const auto & socket : default_sockets)
    {
        EXPECT_EQ(socket.sndbuf, kernel_defaults.sndbuf);
        EXPECT_EQ(socket.rcvbuf, kernel_defaults.rcvbuf);
    }
}

namespace
{

/// How long a test waits for a task to end, so that a task that never ends fails the test instead
/// of hanging it.
constexpr auto task_failsafe = std::chrono::minutes(1);

/// The parameters of one task: `MergeRuntimeFiltersStep` reads only its `bucket_id`.
class BucketParameter : public IParameterLookup
{
public:
    explicit BucketParameter(String bucket_)
        : bucket(std::move(bucket_))
    {
    }
    [[nodiscard]] Field getParameter(const String &) const override { return Field(bucket); }

private:
    const String bucket;
};

RuntimeFilterGeometry partialGeometry()
{
    return RuntimeFilterGeometry{
        .exact_values_limit = 64,
        .exact_bytes_limit = 4096,
        .bloom_filter_bytes = 4096,
        .bloom_filter_hash_functions = 3,
        .pass_ratio_threshold_for_disabling = 1.0,
        .blocks_to_skip_before_reenabling = 0,
        .max_ratio_of_set_bits_in_bloom_filter = 1.0,
    };
}

/// The serialized partial state of the keys `0 .. keys - 1`, as a build task sends it.
Chunk makePartialChunk(size_t keys)
{
    AdaptiveSetRuntimeFilter filter(
        make_intrusive<DataTypeUInt64>(),
        partialGeometry(),
        /*distinct_keys_hint_=*/ std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/ false);
    filter.boundExactSetByKeyBytes();
    filter.insert(makeChunk(0, keys).getColumns().front());
    WriteBufferFromOwnString out;
    filter.serialize(out, DistributedExecutionFormatsVersion{}.nativeRevision());
    auto column = ColumnString::create();
    column->insertData(out.str().data(), out.str().size());
    return Chunk(Columns{std::move(column)}, 1);
}

/// Runs a pipeline on its own thread, like a worker task, until it ends or `cancel` stops it.
class TaskThread
{
public:
    explicit TaskThread(QueryPipeline pipeline_)
        : pipeline(std::move(pipeline_))
    {
    }

    ~TaskThread() { cancel(); }

    void start()
    {
        thread = std::thread(
            [this]
            {
                std::optional<int> code;
                try
                {
                    CompletedPipelineExecutor executor(pipeline);
                    executor.setCancelCallback([this] { return cancelled.load(); }, /*interactive_timeout_ms_=*/ 10);
                    executor.execute();
                }
                catch (const Exception & e)
                {
                    code = e.code();
                }
                done.set_value(code);
            });
    }

    /// False if the pipeline still runs after `task_failsafe`.
    bool endsInTime() { return result.wait_for(task_failsafe) == std::future_status::ready; }

    /// Stops the pipeline if it still runs; returns the code it threw with, if any.
    std::optional<int> cancel()
    {
        cancelled = true;
        if (!thread.joinable())
            return std::nullopt;
        thread.join();
        return result.get();
    }

private:
    QueryPipeline pipeline;
    std::atomic<bool> cancelled = false;
    std::promise<std::optional<int>> done;
    std::future<std::optional<int>> result = done.get_future();
    std::thread thread;
};

/// A build task's side of a runtime filter: its partial goes to the advisory sink of `stream`.
QueryPipeline makeBuildTaskPipeline(LoopbackExchange & exchange, const ExchangeStreamId & stream)
{
    auto lookup = makeLookup(exchange.connections, ExchangeStreamSources{});
    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromSingleChunk>(runtimeFilterPartialsHeader(), makePartialChunk(10))));
    builder.addSimpleTransform([&](const SharedHeader & header) { return lookup->createSerializer(header, stream.exchange_id, /*advisory=*/ true); });
    builder.setSinks([&](const SharedHeader & header, Pipe::StreamType) { return lookup->createSink(header, stream, /*advisory=*/ true); });
    return QueryPipelineBuilder::getPipeline(std::move(builder));
}

/// A runtime filter merge task as a worker builds it: its source reads `child` from the build task
/// behind `child_exchange`, and its sinks wait for their receivers on `connections`.
QueryPipeline makeMergeTaskPipeline(
    ExchangeConnectionsPtr connections,
    LoopbackExchange & child_exchange,
    const ExchangeStreamId & child,
    VectorWithMemoryTracking<MergeRuntimeFiltersStep::Output> outputs)
{
    ExchangeStreamSources sources;
    sources.stream_hosts[child.toString()] = StreamSourceAddress{.host = "127.0.0.1", .port = child_exchange.server.port()};
    BuildQueryPipelineSettings settings(getContext().context);
    settings.exchange_lookup = makeLookup(std::move(connections), sources);
    settings.parameter_lookup = std::make_shared<BucketParameter>("0");
    MergeRuntimeFiltersStep step(
        "filter",
        make_intrusive<DataTypeUInt64>(),
        partialGeometry(),
        child.exchange_id,
        {child.source_bucket},
        /*fan_in_=*/ 8,
        std::move(outputs));
    return QueryPipelineBuilder::getPipeline(std::move(*step.updatePipeline({}, settings)));
}

}

/// A runtime filter merge task takes the partials of its children whether or not any of its
/// receivers connects. A build task ends only once its partial is taken, so a merge task that waited
/// for a receiver would hold up the whole query when every receive branch fails before connecting.
TEST(RuntimeFilterMergeTask, TakesThePartialWhileNoReceiverConnects)
{
    MainThreadStatus::getInstance();

    const std::vector<std::pair<const char *, VectorWithMemoryTracking<MergeRuntimeFiltersStep::Output>>> shapes = {
        {"a root with one receiver", {{"exchange_2", {"0"}}}},
        {"a root with two receivers", {{"exchange_2", {"0", "1"}}}},
    };
    for (const auto & [what, outputs] : shapes)
    {
        SCOPED_TRACE(what);
        LoopbackExchange build_exchange;
        const ExchangeStreamId partial_stream("exchange_1", "0", "0");
        TaskThread merge(makeMergeTaskPipeline(std::make_shared<ExchangeConnections>(), build_exchange, partial_stream, outputs));
        TaskThread build(makeBuildTaskPipeline(build_exchange, partial_stream));
        merge.start();
        build.start();

        EXPECT_TRUE(build.endsInTime()) << "the build task waited for a receiver of the merge task";
        EXPECT_EQ(build.cancel(), std::nullopt);
        EXPECT_EQ(merge.cancel(), std::nullopt);
    }
}

/// A receiver that never connects does not hold back the others: the one that connects gets the
/// union and the end of its stream, so its receive branch can register the filter.
TEST(RuntimeFilterMergeTask, AReceiverThatNeverConnectsDoesNotHoldBackTheOthers)
{
    MainThreadStatus::getInstance();

    LoopbackExchange build_exchange;
    LoopbackExchange root_exchange;
    const ExchangeStreamId partial_stream("exchange_1", "0", "0");
    const ExchangeStreamId connected_stream("exchange_2", "0", "0");
    TaskThread merge(makeMergeTaskPipeline(root_exchange.connections, build_exchange, partial_stream, {{"exchange_2", {"0", "1"}}}));
    TaskThread build(makeBuildTaskPipeline(build_exchange, partial_stream));

    /// The sources of the receive branch for destination bucket 0. A `CollectingSink` replaces the
    /// merge, so the test can count the union row. Destination bucket 1 never connects.
    ExchangeStreamSources sources;
    sources.stream_hosts[connected_stream.toString()] = StreamSourceAddress{.host = "127.0.0.1", .port = root_exchange.server.port()};
    BuildQueryPipelineSettings settings(getContext().context);
    settings.exchange_lookup = makeLookup(std::make_shared<ExchangeConnections>(), sources);
    const VectorWithMemoryTracking<ExchangeStreamId> streams{connected_stream};
    auto receive = receiveExchangeStreams(
        runtimeFilterPartialsHeader(),
        connected_stream.exchange_id,
        streams,
        settings,
        /*spread_over_max_threads=*/ false,
        /*advisory=*/ true);
    auto sink = std::make_shared<CollectingSink>(runtimeFilterPartialsHeader());
    receive.setSinks([&](const SharedHeader &, Pipe::StreamType) { return sink; });
    TaskThread receiver(QueryPipelineBuilder::getPipeline(std::move(receive)));

    receiver.start();
    merge.start();
    build.start();

    EXPECT_TRUE(receiver.endsInTime()) << "the connected receiver did not get the end of its stream";
    EXPECT_TRUE(build.endsInTime());
    EXPECT_EQ(receiver.cancel(), std::nullopt);
    EXPECT_EQ(build.cancel(), std::nullopt);
    EXPECT_EQ(countRows(sink->chunks), 1u);
    EXPECT_EQ(merge.cancel(), std::nullopt);
}

/// A chunk much larger than one packet should be is sent as several packets, each with a part of its rows,
/// so that neither end holds the whole chunk serialized. The values arrive complete and in order.
TEST(StreamingExchangeTransport, LargeChunkIsSentAsSeveralPackets)
{
    MainThreadStatus::getInstance();

    /// 40 MiB of values that do not compress.
    constexpr size_t rows = 5 * 1024 * 1024;

    for (bool source_hands_packets : {false, true})
    {
        SCOPED_TRACE(fmt::format("source_hands_packets={}", source_hands_packets));

        UInt64 state = 42;
        Chunk chunk = makeIncompressibleChunk(rows, state);
        const auto expected = chunk.getColumns().front();

        std::vector<Chunks> chunks_per_stream_list(1);
        chunks_per_stream_list[0].push_back(std::move(chunk));

        auto header = makeHeader();
        LoopbackExchange exchange;
        auto sending = makeSendingPipeline(header, std::move(chunks_per_stream_list), exchange);
        auto sink = std::make_shared<CollectingSink>(header);
        auto receiving = makeReceivingPipeline(header, exchange.server.port(), source_hands_packets, sink);

        std::optional<int> sending_code;
        std::thread sender([&] { sending_code = run(sending, 1); });
        const auto receiving_code = run(receiving, 1);
        sender.join();

        EXPECT_EQ(sending_code, std::nullopt);
        EXPECT_EQ(receiving_code, std::nullopt);

        size_t data_chunks = 0;
        size_t received_rows = 0;
        bool same_values = true;
        const auto & expected_values = assert_cast<const ColumnUInt64 &>(*expected).getData();
        for (const auto & received : sink->chunks)
        {
            if (received.getNumRows() == 0)
                continue;
            ++data_chunks;
            const auto & values = assert_cast<const ColumnUInt64 &>(*received.getColumns().front()).getData();
            for (size_t row = 0; row < values.size() && same_values; ++row)
                same_values = received_rows + row < expected_values.size() && values[row] == expected_values[received_rows + row];
            received_rows += values.size();
        }

        EXPECT_GE(data_chunks, 2u);
        EXPECT_EQ(received_rows, rows);
        EXPECT_TRUE(same_values);
    }
}

/// A column compressed in memory reports its compressed size, so the chunk looks small enough for one
/// packet. When the packet turns out too large, the chunk is decompressed before it is cut into pieces.
TEST(StreamingExchangeTransport, CompressedColumnThatIsLargerThanItsSizeIsSplit)
{
    MainThreadStatus::getInstance();

    constexpr size_t rows = 4;
    constexpr size_t value_bytes = 1024 * 1024;
    constexpr size_t packet_target_bytes = value_bytes;

    auto type = make_intrusive<DataTypeString>();
    auto header = std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, "s")});

    auto strings = ColumnString::create();
    for (size_t row = 0; row < rows; ++row)
        strings->insert(Field(std::string(value_bytes, static_cast<char>('a' + row))));
    const ColumnPtr expected = std::move(strings);
    const ColumnPtr compressed = expected->compress(/*force_compression=*/ true);
    ASSERT_TRUE(typeid_cast<const ColumnCompressed *>(compressed.get()));
    ASSERT_LT(compressed->byteSize(), packet_target_bytes);

    std::vector<Chunks> chunks_per_stream_list(1);
    chunks_per_stream_list[0].push_back(Chunk(Columns{compressed}, rows));

    LoopbackExchange exchange;
    auto sending = makeSendingPipeline(
        header,
        std::move(chunks_per_stream_list),
        exchange.connections->getConnection("query", "stream"),
        /*advisory=*/ false,
        /*max_held_state_packet_bytes=*/ 0,
        CompressionCodecFactory::instance().get("NONE", {}),
        packet_target_bytes);
    auto sink = std::make_shared<CollectingSink>(header);
    auto receiving = makeReceivingPipeline(header, exchange.server.port(), /*source_hands_packets=*/ false, sink);

    /// Without the cancel, the receiver would wait for the rest of the stream after the sender fails.
    std::optional<int> sending_code;
    std::atomic<bool> sending_failed = false;
    std::thread sender([&]
    {
        sending_code = run(sending, 1);
        sending_failed = sending_code.has_value();
    });
    const auto receiving_code = run(receiving, 1, [&] { return sending_failed.load(); });
    sender.join();

    EXPECT_EQ(sending_code, std::nullopt);
    EXPECT_EQ(receiving_code, std::nullopt);

    size_t data_chunks = 0;
    size_t received_rows = 0;
    bool same_values = true;
    for (const auto & received : sink->chunks)
    {
        if (received.getNumRows() == 0)
            continue;
        ++data_chunks;
        const auto & values = *received.getColumns().front();
        for (size_t row = 0; row < values.size() && same_values; ++row)
            same_values = received_rows + row < rows && values.getDataAt(row) == expected->getDataAt(received_rows + row);
        received_rows += values.size();
    }

    EXPECT_GE(data_chunks, 2u);
    EXPECT_EQ(received_rows, rows);
    EXPECT_TRUE(same_values);
}

/// The packets of a stream are written in the protocol version of its task's formats, so a consumer that asked for another
/// version in `SourceHello` is refused before anything is sent. The same consumer at the stream's version is the control.
TEST(StreamingExchangeTransport, SinkRefusesAConsumerOfAnotherProtocolVersion)
{
    MainThreadStatus::getInstance();
    (void)std::signal(SIGPIPE, SIG_IGN);

    for (const UInt64 consumer_version : {DistributedExecutionFormatsVersion{}.exchangeProtocolVersion() - 1, DistributedExecutionFormatsVersion{}.exchangeProtocolVersion()})
    {
        SCOPED_TRACE(fmt::format("consumer_version={}", consumer_version));

        Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
        Poco::Net::StreamSocket peer_socket;
        peer_socket.connect(listener.address());
        auto connection = std::make_shared<FutureConnection>();
        connection->setSocket(listener.acceptConnection(), consumer_version);

        std::vector<Chunks> chunks_per_stream_list(1);
        chunks_per_stream_list[0].push_back(makeChunk(0, 3));
        auto sending = makeSendingPipeline(makeHeader(), std::move(chunks_per_stream_list), connection);
        const auto code = run(sending, 1);

        if (consumer_version == DistributedExecutionFormatsVersion{}.exchangeProtocolVersion())
            EXPECT_EQ(code, std::nullopt);
        else
            EXPECT_EQ(code, ErrorCodes::PROTOCOL_VERSION_MISMATCH);
    }
}

#endif
