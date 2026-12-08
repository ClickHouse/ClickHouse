#if defined(OS_LINUX) || defined(OS_DARWIN)

#include <chrono>
#include <functional>
#include <optional>
#include <thread>

#include <gtest/gtest.h>
#include <poll.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <Common/Epoll.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Core/Block.h>
#include <Core/DistributedPlanFormats.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/Port.h>
#include <Processors/Sinks/EmptySink.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Server/DistributedQuery/StreamingExchangeSource.h>
#include <Server/DistributedQuery/tests/FakeExchangePeer.h>
#include <base/types.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int EXCHANGE_PEER_DISCONNECTED;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}
}

namespace ProfileEvents
{
    extern const Event StreamingExchangeEarlyCloses;
}

using namespace DB;

namespace
{
    void recordFailure(DistributedQueryCancellation & cancellation, int code)
    {
        cancellation.recordException(std::make_exception_ptr(Exception(code, "failure")));
    }

    std::optional<int> recordedCode(const DistributedQueryCancellation & cancellation)
    {
        auto failure = cancellation.getFailure();
        if (!failure)
            return std::nullopt;
        return getExceptionErrorCode(failure);
    }

    /// The error code the callable throws with, or nothing if it returns.
    template <typename F>
    std::optional<int> thrownCode(F && callable)
    {
        try
        {
            callable();
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return std::nullopt;
    }
}

/// A consequence yields to an unclassified failure, which yields to a root cause; among failures of
/// one rank the first stays.
TEST(DistributedQueryCancellation, FailureRanking)
{
    DistributedQueryCancellation cancellation;
    EXPECT_FALSE(cancellation.isCancelled());

    recordFailure(cancellation, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
    EXPECT_TRUE(cancellation.isCancelled());
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::EXCHANGE_PEER_DISCONNECTED);

    recordFailure(cancellation, ErrorCodes::QUERY_WAS_CANCELLED);
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::EXCHANGE_PEER_DISCONNECTED);

    recordFailure(cancellation, ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER);
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER);

    recordFailure(cancellation, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    recordFailure(cancellation, ErrorCodes::QUERY_WAS_CANCELLED);
    recordFailure(cancellation, ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER);
    recordFailure(cancellation, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_EQ(thrownCode([&] { cancellation.throwIfCancelled(); }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
}

/// Once the pipeline cancelled the query, only a root cause is recorded, so the client gets the
/// cancellation it asked for and not a closed exchange socket. A consequence recorded before stays.
TEST(DistributedQueryCancellation, PipelineCancel)
{
    DistributedQueryCancellation cancellation;
    cancellation.cancel();
    EXPECT_TRUE(cancellation.isCancelled());
    EXPECT_TRUE(cancellation.isCancelledByPipeline());
    EXPECT_EQ(thrownCode([&] { cancellation.throwIfCancelled(); }), ErrorCodes::QUERY_WAS_CANCELLED);

    recordFailure(cancellation, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
    recordFailure(cancellation, ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER);
    EXPECT_EQ(recordedCode(cancellation), std::nullopt);

    recordFailure(cancellation, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_EQ(recordedCode(cancellation), ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    DistributedQueryCancellation failing_first;
    recordFailure(failing_first, ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
    failing_first.cancel();
    EXPECT_EQ(recordedCode(failing_first), ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
}

namespace
{
    using Peer = ExchangeTest::FakePeer;

    /// Half-closes at once, so the source's handshake read hits EOF. Only the sending direction is
    /// shut down: the peer still absorbs the source's SourceHello, so the read is what fails.
    void halfCloseAtOnce(Poco::Net::StreamSocket & socket)
    {
        socket.shutdownSend();
    }

    /// Completes the handshake, then resets the connection: closing with a zero linger sends RST, so
    /// the source's next write fails instead of being buffered.
    void handshakeThenReset(Poco::Net::StreamSocket & socket)
    {
        ExchangeTest::completeSinkHandshake(socket);
        ExchangeTest::resetAfterDelivery(socket);
    }

    std::shared_ptr<StreamingExchangeSource> makeSource(const Peer & peer, DistributedQueryCancellationPtr cancellation)
    {
        return std::make_shared<StreamingExchangeSource>(
            std::make_shared<const Block>(), "query", "final_result__0_0", "127.0.0.1", peer.port(), std::move(cancellation),
            DBMS_DISTRIBUTED_PLAN_FORMATS.native_revision);
    }

    /// Runs the source until it ends or throws; returns the code it threw with, if any.
    std::optional<int> runToEnd(StreamingExchangeSource & source, InputPort & downstream)
    {
        return thrownCode([&]
        {
            for (size_t step = 0; step < 100; ++step)
            {
                auto status = source.prepare();
                if (status == IProcessor::Status::Finished)
                    return;
                if (status == IProcessor::Status::PortFull)
                    downstream.pull();
                else
                    source.work();
            }
            FAIL() << "the source did not end";
        });
    }
}

/// On the initiator the source records the lost peer as a consequence and ends its stream without
/// failing the pipeline: the driving source reports the outcome, once it knows the task statuses.
TEST(StreamingExchangeSourceFailureReport, RecordsLostPeerAndEndsWhileTheDrivingSourceRuns)
{
    Peer peer(halfCloseAtOnce);
    auto cancellation = std::make_shared<DistributedQueryCancellation>();
    auto source = makeSource(peer, cancellation);
    InputPort downstream(source->getPort().getHeader());
    connect(source->getPort(), downstream);
    downstream.setNeeded();

    EXPECT_EQ(runToEnd(*source, downstream), std::nullopt);
    EXPECT_TRUE(cancellation->isCancelled());
    EXPECT_EQ(recordedCode(*cancellation), ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
}

/// When the driving source is done already, nobody else reports, so the source throws the recorded
/// root cause if there is one, else the lost peer. After a pipeline cancel it ends quietly instead.
TEST(StreamingExchangeSourceFailureReport, ReportsLostPeerWhenTheDrivingSourceIsDone)
{
    {
        Peer peer(halfCloseAtOnce);
        auto cancellation = std::make_shared<DistributedQueryCancellation>();
        cancellation->markExecutionFinished();
        auto source = makeSource(peer, cancellation);
        InputPort downstream(source->getPort().getHeader());
        connect(source->getPort(), downstream);
        downstream.setNeeded();

        EXPECT_EQ(runToEnd(*source, downstream), ErrorCodes::EXCHANGE_PEER_DISCONNECTED);
    }
    {
        Peer peer(halfCloseAtOnce);
        auto cancellation = std::make_shared<DistributedQueryCancellation>();
        recordFailure(*cancellation, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
        cancellation->markExecutionFinished();
        auto source = makeSource(peer, cancellation);
        InputPort downstream(source->getPort().getHeader());
        connect(source->getPort(), downstream);
        downstream.setNeeded();

        EXPECT_EQ(runToEnd(*source, downstream), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }
    {
        Peer peer(halfCloseAtOnce);
        auto cancellation = std::make_shared<DistributedQueryCancellation>();
        cancellation->cancel();
        cancellation->markExecutionFinished();
        auto source = makeSource(peer, cancellation);
        InputPort downstream(source->getPort().getHeader());
        connect(source->getPort(), downstream);
        downstream.setNeeded();

        EXPECT_EQ(runToEnd(*source, downstream), std::nullopt);
        EXPECT_EQ(recordedCode(*cancellation), std::nullopt);
    }
}

/// A source whose output is closed (a `LIMIT` downstream is satisfied) needs nothing more from its
/// peer, so a peer that is gone when it sends `NoMoreDataNeeded` is not a failure.
TEST(StreamingExchangeSourceFailureReport, NoMoreDataNeededToGonePeerIsNotAFailure)
{
    Peer peer(handshakeThenReset);
    auto cancellation = std::make_shared<DistributedQueryCancellation>();
    auto source = makeSource(peer, cancellation);
    const auto early_closes_before = ProfileEvents::global_counters[ProfileEvents::StreamingExchangeEarlyCloses];

    /// Connects and completes the handshake.
    ASSERT_NO_THROW(source->work());
    peer.join();
    /// Wait until the reset arrived, so the send fails instead of being buffered.
    pollfd descriptor{.fd = source->schedule(), .events = POLLIN, .revents = 0};
    ASSERT_EQ(poll(&descriptor, 1, 5000), 1) << "the peer's reset did not arrive";

    InputPort downstream(source->getPort().getHeader());
    connect(source->getPort(), downstream);
    downstream.close();

    ASSERT_EQ(source->prepare(), IProcessor::Status::Ready);
    EXPECT_NO_THROW(source->work());
    EXPECT_EQ(source->prepare(), IProcessor::Status::Finished);
    EXPECT_FALSE(cancellation->isCancelled());
    /// The peer never got the packet, so this is not an early close.
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::StreamingExchangeEarlyCloses], early_closes_before);
}

namespace
{
    /// Stands in for `ReadFromDistributedPlanSource`: waits in the executor's async queue on the query's
    /// wakeup and reports the recorded failure once the query is cancelled.
    class DrivingSource final : public ISource
    {
    public:
        explicit DrivingSource(DistributedQueryCancellationPtr cancellation_)
            : ISource(std::make_shared<const Block>()), cancellation(std::move(cancellation_))
        {
        }

        String getName() const override { return "DrivingSource"; }

        Status prepare() override
        {
            const auto status = ISource::prepare();
            return status == Status::Ready && waiting ? Status::Async : status;
        }

        std::tuple<int, uint32_t, Int64> scheduleForEvent() override
        {
            return {cancellation->getWakeup()->fd(), EPOLLIN | EPOLLERR, -1};
        }

        void onAsyncJobReady() override
        {
            cancellation->getWakeup()->drain();
            waiting = false;
        }

    private:
        std::optional<Chunk> tryGenerate() override
        {
            if (!cancellation->isCancelled())
            {
                waiting = true;
                return Chunk();
            }
            cancellation->markExecutionFinished();
            cancellation->rethrowIfFailed();
            return std::nullopt;
        }

        const DistributedQueryCancellationPtr cancellation;
        bool waiting = false;
    };
}

/// With one execution thread, a source waiting for a `SinkHello` holds the thread the driving source
/// needs, so a failure recorded elsewhere in the query has to end the handshake.
TEST(StreamingExchangeSourceFailureReport, FailureRecordedDuringTheHandshakeIsReportedPromptly)
{
    MainThreadStatus::getInstance();

    auto cancellation = std::make_shared<DistributedQueryCancellation>();
    Peer peer([&](Poco::Net::StreamSocket & socket)
    {
        ExchangeTest::receiveSourceHello(socket);
        /// Lets the source start waiting for the `SinkHello`, which never comes.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        recordFailure(*cancellation, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
        socket.poll(Poco::Timespan(60, 0), Poco::Net::Socket::SELECT_READ);
    });

    Pipes pipes;
    pipes.emplace_back(makeSource(peer, cancellation));
    pipes.emplace_back(std::make_shared<DrivingSource>(cancellation));
    QueryPipelineBuilder builder;
    builder.init(Pipe::unitePipes(std::move(pipes)));
    builder.setSinks([](const SharedHeader & header, Pipe::StreamType) { return std::make_shared<EmptySink>(header); });
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    pipeline.setNumThreads(1);

    const auto started = std::chrono::steady_clock::now();
    CompletedPipelineExecutor executor(pipeline);
    EXPECT_EQ(thrownCode([&] { executor.execute(); }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_LT(std::chrono::steady_clock::now() - started, std::chrono::seconds(StreamingExchangeProtocol::HELLO_TIMEOUT_SECONDS / 2));
}

#endif
