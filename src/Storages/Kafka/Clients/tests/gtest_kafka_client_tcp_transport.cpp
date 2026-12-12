#include <Storages/Kafka/Clients/Net/TCPTransport.h>

#include <gtest/gtest.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <thread>

using namespace DB::Kafka;
using namespace DB::Kafka::Net;
using namespace std::chrono_literals;

namespace
{

/// Listening socket on an ephemeral loopback port.
Poco::Net::ServerSocket makeServer()
{
    return Poco::Net::ServerSocket(Poco::Net::SocketAddress("127.0.0.1", 0));
}

/// A transport that gets the addresses of its endpoint from the test instead of the name resolution.
class TransportWithAddresses : public TCPTransport
{
public:
    using TCPTransport::TCPTransport;
    using TCPTransport::connectToAny;
};

/// A listening socket that does not answer a new connection: nobody accepts, and its queue of the connections
/// to accept is full, so the kernel drops what the next client sends, and the connect of the client waits.
struct SilentServer
{
    Poco::Net::ServerSocket server;
    std::vector<Poco::Net::StreamSocket> fillers;
    bool silent = false;

    SilentServer() : server(Poco::Net::SocketAddress("127.0.0.1", 0), /* backlog = */ 1)
    {
        /// How many connections the queue takes for a backlog depends on the kernel: connect until one gets no answer.
        for (size_t i = 0; i < 16 && !silent; ++i)
        {
            Poco::Net::StreamSocket filler;
            try
            {
                filler.connect(server.address(), Poco::Timespan(0, 300'000));
                fillers.push_back(filler);
            }
            catch (const Poco::TimeoutException &)
            {
                silent = true;
            }
            catch (const Poco::Exception &)
            {
                /// The kernel refuses the connections over the queue instead of dropping them.
                break;
            }
        }
    }
};

/// Accepts everything that has connected to the server, and tells how many connections it was.
size_t acceptAll(Poco::Net::ServerSocket & server)
{
    size_t count = 0;
    while (server.poll(Poco::Timespan(0, 100'000), Poco::Net::Socket::SELECT_READ))
    {
        server.acceptConnection();
        ++count;
    }
    return count;
}

}

TEST(KafkaClientTCPTransport, ConnectWriteReadRoundTrip)
{
    auto server = makeServer();
    std::thread echo(
        [&server]
        {
            Poco::Net::StreamSocket peer = server.acceptConnection();
            char buf[5];
            int got = 0;
            while (got < 5)
                got += peer.receiveBytes(buf + got, 5 - got);
            peer.sendBytes(buf, 5);
        });

    TCPTransport transport(nullptr);
    transport.connect("127.0.0.1", server.address().port(), Deadline::after(5s));
    EXPECT_TRUE(transport.isOpen());

    transport.writeAll("hello", Deadline::after(5s));
    char buf[5];
    size_t got = 0;
    while (got < 5)
        got += transport.readSome(buf + got, 5 - got, Deadline::after(5s));
    EXPECT_EQ(String(buf, 5), "hello");

    echo.join();
}

TEST(KafkaClientTCPTransport, ReadHonorsDeadline)
{
    auto server = makeServer();
    std::thread silent(
        [&server]
        {
            Poco::Net::StreamSocket peer = server.acceptConnection();
            /// Send nothing; wait for the client to hang up.
            char byte = 0;
            try
            {
                peer.receiveBytes(&byte, 1);
            }
            catch (...) /// NOLINT(bugprone-empty-catch)
            {
                /// Ok: the client may abort the exchange at any point; the test server thread just exits.
            }
        });

    TCPTransport transport(nullptr);
    transport.connect("127.0.0.1", server.address().port(), Deadline::after(5s));

    char byte = 0;
    try
    {
        transport.readSome(&byte, 1, Deadline::after(100ms));
        FAIL() << "expected a timeout";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
    }

    transport.close();
    silent.join();
}

TEST(KafkaClientTCPTransport, WakeupInterruptsBlockedRead)
{
    auto server = makeServer();
    std::thread silent(
        [&server]
        {
            Poco::Net::StreamSocket peer = server.acceptConnection();
            char byte = 0;
            try
            {
                peer.receiveBytes(&byte, 1);
            }
            catch (...) /// NOLINT(bugprone-empty-catch)
            {
                /// Ok: the client may abort the exchange at any point; the test server thread just exits.
            }
        });

    auto wakeup = std::make_shared<WakeupSource>();
    TCPTransport transport(wakeup);
    transport.connect("127.0.0.1", server.address().port(), Deadline::after(5s));

    std::thread interrupter(
        [&wakeup]
        {
            std::this_thread::sleep_for(50ms);
            wakeup->wakeup();
        });

    char byte = 0;
    try
    {
        transport.readSome(&byte, 1, Deadline::after(30s));
        FAIL() << "expected a wakeup";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Wakeup);
    }

    interrupter.join();
    transport.close();
    silent.join();
}

TEST(KafkaClientTCPTransport, TheFlagOfAnInterruptionScopeEndsTheWaitsOfTheThread)
{
    auto server = makeServer();
    std::thread silent(
        [&server]
        {
            Poco::Net::StreamSocket peer = server.acceptConnection();
            char byte = 0;
            try
            {
                peer.receiveBytes(&byte, 1);
            }
            catch (...) /// NOLINT(bugprone-empty-catch)
            {
                /// Ok: the client may abort the exchange at any point; the test server thread just exits.
            }
        });

    auto wakeup = std::make_shared<WakeupSource>();
    TCPTransport transport(wakeup);
    transport.connect("127.0.0.1", server.address().port(), Deadline::after(5s));

    /// How a read from the peer that sends nothing ends.
    auto read_ends_with = [&](std::chrono::milliseconds timeout)
    {
        char byte = 0;
        try
        {
            transport.readSome(&byte, 1, Deadline::after(timeout));
        }
        catch (const DB::Kafka::Exception & e)
        {
            return e.getKind();
        }
        ADD_FAILURE() << "expected throw";
        return ErrorKind::Protocol;
    };

    std::atomic<bool> stopped{false};
    {
        const InterruptionScope scope(stopped);

        /// A notification without the flag interrupts nothing.
        {
            std::thread notifier(
                [&wakeup]
                {
                    std::this_thread::sleep_for(20ms);
                    wakeup->notify();
                });
            EXPECT_EQ(read_ends_with(200ms), ErrorKind::Timeout);
            notifier.join();
        }

        /// The flag that is set while the read waits ends it, long before its deadline.
        {
            std::thread stopper(
                [&]
                {
                    std::this_thread::sleep_for(50ms);
                    stopped = true;
                    wakeup->notify();
                });
            const auto started = std::chrono::steady_clock::now();
            EXPECT_EQ(read_ends_with(60s), ErrorKind::Wakeup);
            EXPECT_LT(std::chrono::steady_clock::now() - started, 30s);
            stopper.join();
        }

        /// Unlike a wakeup, the flag is not for the wait that is in progress only: a wait that starts after
        /// it was set, with no notification at all, ends at once as well. A connect is not started either.
        const auto started = std::chrono::steady_clock::now();
        EXPECT_EQ(read_ends_with(60s), ErrorKind::Wakeup);
        TCPTransport another(wakeup);
        try
        {
            another.connect("127.0.0.1", server.address().port(), Deadline::after(60s));
            ADD_FAILURE() << "expected throw";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Wakeup) << e.message();
        }
        EXPECT_LT(std::chrono::steady_clock::now() - started, 30s);
    }

    /// The flag stops only what is done inside of the scope.
    EXPECT_EQ(read_ends_with(50ms), ErrorKind::Timeout);

    transport.close();
    silent.join();
}

TEST(KafkaClientTCPTransport, ConnectToClosedPortFails)
{
    /// Grab an ephemeral port and close the listener so the connect is refused.
    UInt16 port = 0;
    {
        auto server = makeServer();
        port = server.address().port();
    }

    TCPTransport transport(nullptr);
    try
    {
        transport.connect("127.0.0.1", port, Deadline::after(5s));
        FAIL() << "expected a connection failure";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
    }
    EXPECT_FALSE(transport.isOpen());
}

TEST(KafkaClientTCPTransport, ReadableReflectsBufferedData)
{
    auto server = makeServer();
    std::thread responder(
        [&server]
        {
            Poco::Net::StreamSocket peer = server.acceptConnection();
            /// Respond only after the client's trigger byte, so the client can
            /// assert readable() == false before it.
            char trigger = 0;
            int got = 0;
            while (got < 1)
                got += peer.receiveBytes(&trigger, 1);
            peer.sendBytes("!", 1);
        });

    TCPTransport transport(nullptr);
    transport.connect("127.0.0.1", server.address().port(), Deadline::after(5s));
    EXPECT_FALSE(transport.readable());

    transport.writeAll("x", Deadline::after(5s));
    const auto deadline = Deadline::after(5s);
    while (!transport.readable() && !deadline.expired())
        std::this_thread::sleep_for(1ms);
    EXPECT_TRUE(transport.readable());

    char byte = 0;
    ASSERT_EQ(transport.readSome(&byte, 1, Deadline::after(5s)), 1u);
    EXPECT_EQ(byte, '!');

    responder.join();
}

TEST(KafkaClientTCPTransport, AnAttemptAfterAnAddressThatDoesNotAnswerStartsWithTheNextAddress)
{
    SilentServer silent;
    if (!silent.silent)
        GTEST_SKIP() << "Cannot make a listening socket that does not answer";
    auto working = makeServer();
    /// The addresses of one host name, in the order of the name resolution.
    const std::vector<Poco::Net::SocketAddress> addresses{silent.server.address(), working.address()};
    const String endpoint = "broker:9092";
    auto rotation = std::make_shared<AddressRotation>();

    {
        /// The first address takes the whole time of the first attempt.
        TransportWithAddresses transport(nullptr, rotation);
        try
        {
            transport.connectToAny(addresses, endpoint, Deadline::after(300ms));
            FAIL() << "expected a timeout";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
        }
        EXPECT_FALSE(transport.isOpen());
    }
    {
        /// The second attempt, a new connection of the same client, starts with the next address.
        TransportWithAddresses transport(nullptr, rotation);
        transport.connectToAny(addresses, endpoint, Deadline::after(5s));
        EXPECT_TRUE(transport.isOpen());
        transport.confirmPeer();
    }
    {
        /// The address that worked is the first one to try from now on: an attempt that started with
        /// the other one would wait for it until the deadline.
        TransportWithAddresses transport(nullptr, rotation);
        transport.connectToAny(addresses, endpoint, Deadline::after(5s));
        EXPECT_TRUE(transport.isOpen());
    }
    EXPECT_EQ(acceptAll(working), 2u);

    /// Without the shared rotation every attempt starts with the first address again.
    TransportWithAddresses transport(nullptr);
    EXPECT_THROW(transport.connectToAny(addresses, endpoint, Deadline::after(300ms)), DB::Kafka::Exception);
}

TEST(KafkaClientTCPTransport, AnAddressThatAcceptsTheConnectionIsKeptOnlyWhenThePeerIsConfirmed)
{
    auto first = makeServer();
    auto second = makeServer();
    const std::vector<Poco::Net::SocketAddress> addresses{first.address(), second.address()};
    const String endpoint = "broker:9092";
    auto rotation = std::make_shared<AddressRotation>();

    auto connect = [&](bool confirm)
    {
        TransportWithAddresses transport(nullptr, rotation);
        transport.connectToAny(addresses, endpoint, Deadline::after(5s));
        EXPECT_TRUE(transport.isOpen());
        if (confirm)
            transport.confirmPeer();
    };

    /// The first address accepts the connection, but the peer does not prove to be a broker (it can be hung):
    /// the next attempt goes to the second address.
    connect(/* confirm = */ false);
    EXPECT_EQ(acceptAll(first), 1u);
    EXPECT_EQ(acceptAll(second), 0u);

    connect(/* confirm = */ true);
    EXPECT_EQ(acceptAll(first), 0u);
    EXPECT_EQ(acceptAll(second), 1u);

    /// The second address is confirmed, so the attempts stay with it.
    connect(/* confirm = */ true);
    connect(/* confirm = */ false);
    EXPECT_EQ(acceptAll(first), 0u);
    EXPECT_EQ(acceptAll(second), 2u);

    /// ... until it is not confirmed.
    connect(/* confirm = */ false);
    EXPECT_EQ(acceptAll(first), 1u);
    EXPECT_EQ(acceptAll(second), 0u);

    /// Another endpoint has its own order.
    {
        TransportWithAddresses transport(nullptr, rotation);
        transport.connectToAny(addresses, "another:9092", Deadline::after(5s));
    }
    EXPECT_EQ(acceptAll(first), 1u);
    EXPECT_EQ(acceptAll(second), 0u);
}

namespace
{

/// A transport whose name resolution is in the hands of the test.
class TransportWithResolution : public TCPTransport
{
public:
    using TCPTransport::TCPTransport;

    std::function<std::vector<Poco::Net::SocketAddress>()> resolution;
    size_t resolutions = 0;

protected:
    std::vector<Poco::Net::SocketAddress> resolve(const String &, UInt16) override
    {
        ++resolutions;
        return resolution();
    }
};

}

TEST(KafkaClientTCPTransport, AWakeupDuringTheResolutionOfTheNameInterruptsTheConnect)
{
    /// The address accepts connections, so without the wakeup the connect succeeds.
    auto server = makeServer();
    const auto address = server.address();

    auto wakeup = std::make_shared<WakeupSource>();
    TransportWithResolution transport(wakeup);
    transport.resolution = [&]
    {
        /// What `Client::wakeup` does from another thread while the resolver waits for a name server.
        wakeup->wakeup();
        return std::vector<Poco::Net::SocketAddress>{address};
    };

    try
    {
        transport.connect("broker", address.port(), Deadline::after(5s));
        FAIL() << "expected throw";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Wakeup) << e.message();
    }
    EXPECT_FALSE(transport.isOpen());

    /// The wakeup is one-shot: the next connect is not interrupted by it.
    transport.resolution = [&] { return std::vector<Poco::Net::SocketAddress>{address}; };
    transport.connect("broker", address.port(), Deadline::after(5s));
    EXPECT_TRUE(transport.isOpen());
    EXPECT_EQ(transport.resolutions, 2u);
}

TEST(KafkaClientTCPTransport, TheNameIsNotResolvedAfterTheDeadline)
{
    /// A caller that goes through the brokers of its list after the deadline must not wait for the
    /// resolver once more for every one of them.
    TransportWithResolution transport(nullptr);
    transport.resolution = [] { return std::vector<Poco::Net::SocketAddress>{}; };

    try
    {
        transport.connect("broker", 9092, Deadline::after(0ms));
        FAIL() << "expected throw";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
    }
    EXPECT_EQ(transport.resolutions, 0u);
}

TEST(KafkaClientTCPTransport, AnAddressThatRefusesTheConnectionIsSkippedAtOnce)
{
    /// Grab an ephemeral port and close the listener so the connect is refused.
    Poco::Net::SocketAddress refusing;
    {
        auto server = makeServer();
        refusing = server.address();
    }
    auto working = makeServer();
    const std::vector<Poco::Net::SocketAddress> addresses{refusing, working.address()};
    auto rotation = std::make_shared<AddressRotation>();

    TransportWithAddresses transport(nullptr, rotation);
    transport.connectToAny(addresses, "broker:9092", Deadline::after(5s));
    EXPECT_TRUE(transport.isOpen());
    EXPECT_EQ(acceptAll(working), 1u);
}
