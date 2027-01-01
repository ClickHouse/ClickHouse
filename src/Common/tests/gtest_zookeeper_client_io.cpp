#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/ZooKeeperImpl.h>
#include <Common/tests/gtest_ephemeral_certificate.h>
#include <base/scope_guard.h>

#include <Poco/ByteOrder.h>
#include <Poco/Event.h>
#include <Poco/Exception.h>
#include <Poco/Net/AcceptCertificateHandler.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/Net/SecureServerSocket.h>
#include <Poco/Net/ServerSocket.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <exception>
#include <future>
#include <stdexcept>
#include <string>
#include <thread>

#include <sys/ioctl.h>

namespace
{

using namespace std::chrono_literals;

constexpr int32_t TIMEOUT_MS = 15000;
constexpr auto MAX_DURATION = 120s;

/// The size of the request and of the response. By default, a send buffer grows to at most 4 MiB on Linux, and cannot hold the
/// request. With a larger limit, the test may pass also without what it checks.
constexpr size_t LARGE = 8 << 20;

/// For the accepted socket.
constexpr int SERVER_BUFFER_SIZE = 65536;

std::string toWire(auto value)
{
    value = Poco::ByteOrder::toBigEndian(value);
    return {reinterpret_cast<const char *>(&value), sizeof(value)};
}

enum class AuthReply
{
    Accept,
    Close,
    Reject,
};

/// Does not read while it writes, like Keeper.
class FakeKeeper
{
public:
    explicit FakeKeeper(Poco::Net::ServerSocket & listener_, AuthReply auth_reply_ = AuthReply::Accept)
        : listener(listener_), auth_reply(auth_reply_), thread([this] { run(); })
    {
    }

    ~FakeKeeper()
    {
        stop = true;
        thread.join();
    }

    /// ends the pause started by a read of /stall
    void resume() { stalled = false; }

    bool closeReceived() const { return close_received; }
    size_t getsOfX() const { return gets_of_x; }

private:
    void run()
    {
        while (!stop)
        {
            try
            {
                if (listener.poll(Poco::Timespan(0, 100'000), Poco::Net::Socket::SELECT_READ))
                    serve();
            }
            catch (const Poco::IOException &) /// Ok: the client went away. It can come again. NOLINT(bugprone-empty-catch)
            {
            }
            catch (const std::exception & e)
            {
                ADD_FAILURE() << "FakeKeeper: " << e.what();
            }
        }
    }

    void serve()
    {
        socket = listener.acceptConnection();
        socket.setReceiveTimeout({MAX_DURATION.count(), 0});
        socket.setSendTimeout({MAX_DURATION.count(), 0});

        receive(receiveSize());
        send(toWire(Coordination::SERVER_HANDSHAKE_LENGTH) + toWire(Coordination::ZOOKEEPER_PROTOCOL_VERSION) + toWire(TIMEOUT_MS)
            + toWire(Poco::Int64{1}) + toWire(int32_t{Coordination::PASSWORD_LENGTH}) + std::string(Coordination::PASSWORD_LENGTH, '\0'));

        while (true)
        {
            const size_t size = receiveSize();
            const auto xid = receiveInt();
            const auto op = static_cast<Coordination::OpNum>(receiveInt());
            const std::string request = receive(size - 8);

            auto error = Coordination::Error::ZOK;
            std::string body;
            if (op == Coordination::OpNum::Close)
            {
                close_received = true;
                throw Poco::IOException("session closed");
            }
            if (op == Coordination::OpNum::Auth)
            {
                if (auth_reply == AuthReply::Close)
                {
                    socket.close();
                    throw Poco::IOException("connection closed");
                }
                if (auth_reply == AuthReply::Reject)
                    error = Coordination::Error::ZAUTHFAILED;
            }
            else if (op == Coordination::OpNum::Create)
                body = toWire(int32_t{2}) + "/x";
            else if (op == Coordination::OpNum::Get && request.contains("/large"))
            {
                waitUntilNothingArrives();
                body = toWire(static_cast<int32_t>(LARGE)) + std::string(LARGE, 'v') + std::string(68 /* stat */, '\0');
            }
            else if (op == Coordination::OpNum::Get && request.contains(DB::keeper_api_feature_flags_path))
            {
                DB::KeeperFeatureFlags flags;
                flags.enableFeatureFlag(DB::KeeperFeatureFlag::MULTI_READ);
                flags.enableFeatureFlag(DB::KeeperFeatureFlag::MULTI_WATCHES);
                const auto & value = flags.getFeatureFlags();
                body = toWire(static_cast<int32_t>(value.size())) + value + std::string(68 /* stat */, '\0');
            }
            else if (op == Coordination::OpNum::Get)
            {
                while (request.contains("/stall") && stalled && !stop)
                    std::this_thread::sleep_for(1ms);
                if (request.contains("/x"))
                    ++gets_of_x;
                error = Coordination::Error::ZNONODE;
            }
            send(toWire(static_cast<int32_t>(16 + body.size())) + toWire(xid) + toWire(Poco::Int64{1})
                + toWire(static_cast<int32_t>(error)) + body);
        }
    }

    /// Waits until the client, which is sending its next request, cannot send more of it. What it has in its send buffer cannot
    /// be seen from here, and there is no event to wait for, so this looks until there is much in the receive buffer, and it has
    /// not changed for a while. If that is too early, the test is weaker, but it does not fail.
    void waitUntilNothingArrives() const
    {
        const auto deadline = std::chrono::steady_clock::now() + MAX_DURATION / 2;
        int last_available = 0;
        for (int unchanged = 0; unchanged < 10; ++unchanged)
        {
            if (std::chrono::steady_clock::now() > deadline)
                throw std::runtime_error("the client does not send its next request, or does not stop");
            std::this_thread::sleep_for(20ms);
            int available = 0;
            socket.impl()->ioctl(FIONREAD, available);
            if (available != last_available || available < socket.impl()->getReceiveBufferSize() / 4)
                unchanged = 0;
            last_available = available;
        }
    }

    void send(const std::string & data) { socket.sendBytes(data.data(), static_cast<int>(data.size())); }

    std::string receive(size_t size)
    {
        std::string data(size, '\0');
        for (size_t received = 0; received < size;)
        {
            const int rc = socket.receiveBytes(data.data() + received, static_cast<int>(size - received));
            if (rc <= 0)
                throw Poco::IOException("connection closed");
            received += static_cast<size_t>(rc);
        }
        return data;
    }

    size_t receiveSize()
    {
        const int32_t size = receiveInt();
        if (size < 8 || static_cast<size_t>(size) > 2 * LARGE)
            throw std::runtime_error("unexpected size " + std::to_string(size));
        return static_cast<size_t>(size);
    }

    int32_t receiveInt()
    {
        int32_t value = 0;
        memcpy(&value, receive(sizeof(value)).data(), sizeof(value));
        return Poco::ByteOrder::fromBigEndian(value);
    }

    Poco::Net::ServerSocket & listener;
    const AuthReply auth_reply;
    Poco::Net::StreamSocket socket;
    std::atomic<bool> stop{false};
    std::atomic<bool> stalled{true};
    std::atomic<bool> close_received{false};
    std::atomic<size_t> gets_of_x{0};
    std::thread thread;
};

class ZooKeeperClientIO : public testing::TestWithParam<bool /* tls13 */>
{
};

}

/// The client has to read a response while its request does not go out, because the server reads the rest of the request
/// only after it has got rid of the response.
TEST_P(ZooKeeperClientIO, LargeRequestDuringLargeResponse)
{
    EphemeralCert cert;
    auto server_context = cert.makeContext(Poco::Net::Context::SERVER_USE);
    if (!GetParam())
        server_context->disableProtocols(Poco::Net::Context::PROTO_TLSV1_3);
    Poco::Net::SecureServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0), 4, server_context);
    listener.setReceiveBufferSize(SERVER_BUFFER_SIZE);
    listener.setSendBufferSize(SERVER_BUFFER_SIZE);

    /// The client uses the default context. Until the end of the test, this overrules the handler that comes with it.
    Poco::Net::SSLManager::instance().defaultClientContext();
    Poco::Net::AcceptCertificateHandler accept_certificate(/* handleErrorsOnServerSide = */ false);

    FakeKeeper keeper(listener);

    std::promise<std::string> value_promise;
    std::promise<Coordination::Error> create_promise;
    auto value = value_promise.get_future();
    auto create_result = create_promise.get_future();

    zkutil::ShuffleHost host;
    host.host = "127.0.0.1:" + std::to_string(listener.address().port());
    host.secure = true;
    zkutil::ZooKeeperArgs args;
    args.connection_timeout_ms = TIMEOUT_MS;
    args.operation_timeout_ms = TIMEOUT_MS;
    Coordination::ZooKeeper zookeeper({host}, args, nullptr, nullptr);
    zookeeper.get("/large", [&](const Coordination::GetResponse & response) { value_promise.set_value(response.data); }, {});
    zookeeper.create("/x", std::string(LARGE, 'c'), false, false, {},
        [&](const Coordination::CreateResponse & response) { create_promise.set_value(response.error); });

    const auto deadline = std::chrono::steady_clock::now() + MAX_DURATION;
    while (create_result.wait_for(10ms) != std::future_status::ready && !zookeeper.isExpired())
        if (std::chrono::steady_clock::now() > deadline)
            break;
    ASSERT_FALSE(zookeeper.isExpired());
    ASSERT_EQ(create_result.wait_for(0s), std::future_status::ready);
    EXPECT_EQ(create_result.get(), Coordination::Error::ZOK);
    ASSERT_EQ(value.wait_for(0s), std::future_status::ready);
    EXPECT_TRUE(value.get() == std::string(LARGE, 'v'));
}

INSTANTIATE_TEST_SUITE_P(TLS, ZooKeeperClientIO, testing::Bool(), [](const auto & param) { return param.param ? "TLS13" : "TLS12"; });

/// Callers retry only Keeper hardware errors, so a client whose threads cannot start must fail with a lost connection.
TEST(ZooKeeperClient, ThreadStartFailureIsConnectionLoss)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    FakeKeeper keeper(listener);

    zkutil::ShuffleHost host;
    host.host = "127.0.0.1:" + std::to_string(listener.address().port());
    zkutil::ZooKeeperArgs args;
    args.connection_timeout_ms = TIMEOUT_MS;
    args.operation_timeout_ms = TIMEOUT_MS;

    CannotAllocateThreadFaultInjector::setFaultProbability(1.0);
    SCOPE_EXIT({ CannotAllocateThreadFaultInjector::setFaultProbability(0.0); });

    try
    {
        Coordination::ZooKeeper zookeeper({host}, args, nullptr, nullptr);
        FAIL() << "The client was created although its threads could not start";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZCONNECTIONLOSS);
        EXPECT_TRUE(e.message().contains("Cannot schedule a task")) << e.message();
    }
}

/// Callers retry only Keeper hardware errors, so a connection closed while the client authenticates must be a lost connection.
TEST(ZooKeeperClient, AuthConnectionClosedIsConnectionLoss)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    FakeKeeper keeper(listener, AuthReply::Close);

    zkutil::ShuffleHost host;
    host.host = "127.0.0.1:" + std::to_string(listener.address().port());
    zkutil::ZooKeeperArgs args;
    args.connection_timeout_ms = TIMEOUT_MS;
    args.operation_timeout_ms = TIMEOUT_MS;
    args.auth_scheme = "digest";
    args.identity = "user:password";

    try
    {
        Coordination::ZooKeeper zookeeper({host}, args, nullptr, nullptr);
        FAIL() << "The client was created although its connection was closed during authentication";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZCONNECTIONLOSS);
        EXPECT_TRUE(e.message().contains("Cannot authenticate")) << e.message();
    }
}

/// a late remove from a closing session can hit the node that the next session created
TEST(ZooKeeperClient, ExpiredWhenFinalizationStarts)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    listener.setReceiveBufferSize(SERVER_BUFFER_SIZE);
    FakeKeeper keeper(listener);

    zkutil::ShuffleHost host;
    host.host = "127.0.0.1:" + std::to_string(listener.address().port());
    zkutil::ZooKeeperArgs args;
    args.connection_timeout_ms = TIMEOUT_MS;
    args.operation_timeout_ms = TIMEOUT_MS;
    Coordination::ZooKeeper zookeeper({host}, args, nullptr, nullptr);

    /// the send thread is stuck in create and the queue is full, so close has to wait
    auto sent_watch = std::make_shared<Poco::Event>();
    auto multi_watch = std::make_shared<Poco::Event>();
    auto queued_watch = std::make_shared<Poco::Event>();
    zookeeper.get("/stall", [](const auto &) {}, sent_watch);
    zookeeper.create("/x", std::string(LARGE, 'c'), false, false, {}, [](const auto &) {});
    zookeeper.multi(Coordination::Requests{zkutil::makeGetRequest("/x", multi_watch)}, [](const auto &) {});
    for (size_t i = 0; i < 1023; ++i)
        zookeeper.get("/x", [](const auto &) {}, queued_watch);

    std::thread finalizer([&] { zookeeper.finalize("test"); });
    SCOPE_EXIT({
        keeper.resume();
        if (finalizer.joinable())
            finalizer.join();
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(TIMEOUT_MS / 2);
    while (!zookeeper.isExpired() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(1ms);
    ASSERT_TRUE(zookeeper.isExpired());

    try
    {
        zookeeper.remove("/x", -1, [](const auto &) {});
        FAIL() << "The session accepted a request during finalization";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZSESSIONEXPIRED);
    }
    EXPECT_LT(std::chrono::steady_clock::now(), deadline) << "The request waited for a place in the queue";

    keeper.resume();
    finalizer.join();
    while (!keeper.closeReceived() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(1ms);
    EXPECT_TRUE(keeper.closeReceived());
    EXPECT_EQ(keeper.getsOfX(), 0);
    EXPECT_TRUE(sent_watch->tryWait(0));
    EXPECT_TRUE(multi_watch->tryWait(0));
    EXPECT_TRUE(queued_watch->tryWait(0));
}

/// An authentication error reply from Keeper is not a network error, so it keeps its own exception.
TEST(ZooKeeperClient, AuthRejectionKeepsItsError)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    FakeKeeper keeper(listener, AuthReply::Reject);

    zkutil::ShuffleHost host;
    host.host = "127.0.0.1:" + std::to_string(listener.address().port());
    zkutil::ZooKeeperArgs args;
    args.connection_timeout_ms = TIMEOUT_MS;
    args.operation_timeout_ms = TIMEOUT_MS;
    args.auth_scheme = "digest";
    args.identity = "user:password";

    try
    {
        Coordination::ZooKeeper zookeeper({host}, args, nullptr, nullptr);
        FAIL() << "The client was created although Keeper rejected its authentication";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZMARSHALLINGERROR);
        EXPECT_TRUE(e.message().contains("Error received in reply to auth request")) << e.message();
    }
}

#endif
