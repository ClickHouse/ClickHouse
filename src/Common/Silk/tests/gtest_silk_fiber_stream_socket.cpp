#include "config.h"

#include <gtest/gtest.h>

#if USE_SILK && USE_SSL

#include <Common/Silk/FiberStreamSocketImpl.h>
#include <Common/Silk/SecureFiberStreamSocketImpl.h>
#include <IO/HTTP/HTTPClientIO.h>
#include <IO/ReadHelpers.h>
#include <IO/SocketPeerClosed.h>
#include <IO/WriteHelpers.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/Throttler.h>
#include <Common/tests/gtest_ephemeral_certificate.h>
#include <Common/Silk/tests/gtest_silk_scheduler.h>

#include <base/errnoToString.h>
#include <base/scope_guard.h>

#include <silk/fibers/future.h>

#include <Poco/Exception.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/SecureServerSocket.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/Socket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/SocketImpl.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <linux/sockios.h>
#include <sys/ioctl.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <latch>
#include <string>
#include <tuple>
#include <vector>

#include <poll.h>


namespace DB::FailPoints
{
    extern const char silk_fiber_socket_send_timeout_expires_after_write[];
}

namespace
{

struct PlainPolicy
{
    using Listener = Poco::Net::ServerSocket;

    [[nodiscard]] Listener makeListener() const { return Listener(Poco::Net::SocketAddress("127.0.0.1", 0), 1); }

    [[nodiscard]] Poco::Net::StreamSocketImpl * makeClient() const { return new Silk::FiberStreamSocketImpl; }

    /// The error of a send after the server closed the connection with `SO_LINGER` 0: a reset.
    static constexpr int reset_error = ECONNRESET;
};

struct SecurePolicy
{
    using Listener = Poco::Net::SecureServerSocket;

    EphemeralCert cert;
    Poco::Net::Context::Ptr server_ctx{cert.makeContext(Poco::Net::Context::SERVER_USE)};
    Poco::Net::Context::Ptr client_ctx{cert.makeContext(Poco::Net::Context::CLIENT_USE)};

    [[nodiscard]] Listener makeListener() const { return Listener(Poco::Net::SocketAddress("127.0.0.1", 0), 1, server_ctx); }

    [[nodiscard]] Poco::Net::StreamSocketImpl * makeClient() const { return new Silk::SecureFiberStreamSocketImpl(client_ctx); }

    /// A TLS socket sends `close_notify` and shuts the TCP connection down before the reset, so
    /// the reset arrives after the end of the stream.
    static constexpr int reset_error = EPIPE;
};

struct RetryOnceWriteBIOState
{
    int write_calls = 0;
};

int retryOnceWrite(BIO * bio, const char * data, int length)
{
    auto * state = static_cast<RetryOnceWriteBIOState *>(BIO_get_data(bio));
    ++state->write_calls;

    BIO_clear_retry_flags(bio);
    if (state->write_calls == 1)
    {
        errno = EAGAIN;
        BIO_set_retry_write(bio);
        return -1;
    }

    const int result = BIO_write(BIO_next(bio), data, length);
    BIO_copy_next_retry(bio);
    return result;
}

long retryOnceWriteCtrl(BIO * bio, int command, long argument, void * data) // NOLINT(google-runtime-int)
{
    return BIO_ctrl(BIO_next(bio), command, argument, data);
}

int retryOnceWriteCreate(BIO * bio)
{
    BIO_set_init(bio, 1);
    BIO_set_data(bio, nullptr);
    return 1;
}

int retryOnceWriteDestroy(BIO *)
{
    return 1;
}

const BIO_METHOD * retryOnceWriteBIOMethod()
{
    static const BIO_METHOD * method = []
    {
        BIO_METHOD * result = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_FILTER, "retry-once-write");
        BIO_meth_set_write(result, retryOnceWrite);
        BIO_meth_set_ctrl(result, retryOnceWriteCtrl);
        BIO_meth_set_create(result, retryOnceWriteCreate);
        BIO_meth_set_destroy(result, retryOnceWriteDestroy);
        return result;
    }();
    return method;
}

bool installRetryOnceWriteBIO(SSL * ssl, RetryOnceWriteBIOState & state)
{
    BIO * original_write_bio = SSL_get_wbio(ssl);
    if (!original_write_bio || BIO_up_ref(original_write_bio) != 1)
        return false;

    BIO * retry_write_bio = BIO_new(retryOnceWriteBIOMethod());
    if (!retry_write_bio)
    {
        BIO_free(original_write_bio);
        return false;
    }

    BIO_set_data(retry_write_bio, &state);
    BIO_push(retry_write_bio, original_write_bio);
    SSL_set0_wbio(ssl, retry_write_bio);
    return true;
}

}


template <typename Policy>
class SilkFiberSocketTest : public ::testing::Test
{
protected:
    static void SetUpTestSuite()
    {
        initializeFiberSchedulerForTests();
    }

    Policy policy;
};

using Policies = ::testing::Types<PlainPolicy, SecurePolicy>;
TYPED_TEST_SUITE(SilkFiberSocketTest, Policies);


TYPED_TEST(SilkFiberSocketTest, RequestResponse)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = this->policy.makeClient()]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            const auto throttler = std::make_shared<DB::Throttler>(/*max_speed_*/ 1'000'000);
            socket.setSendThrottler(throttler);
            socket.setReceiveThrottler(throttler);
            socket.bind(Poco::Net::SocketAddress("127.0.0.1", 0), /*reuseAddress*/ true);
            const uint16_t bound_port = socket.address().port();
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));
            EXPECT_EQ(socket.address().port(), bound_port);

            socket.sendBytes("Hello ", 6);
            socket.sendBytes("world", 5);
            socket.sendBytes("!", 1);

            std::string response;
            char buf[16] = {};
            while (response.size() < 3)
            {
                int n = socket.receiveBytes(buf, sizeof(buf));
                EXPECT_GT(n, 0);
                if (n <= 0)
                    return 1;
                response.append(buf, n);
            }
            EXPECT_EQ(response, "ACK");
            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    std::string request;
    char buf[16] = {};
    while (request.size() < 12)
    {
        int n = peer.receiveBytes(buf, sizeof(buf));
        ASSERT_GT(n, 0);
        request.append(buf, n);
    }
    EXPECT_EQ(request, "Hello world!");
    peer.sendBytes("ACK", 3);

    client_future.wait();
    peer.close();
}


/// An HTTP request body sent through `sendHTTPRequest` on a fiber socket, as the connection pool
/// creates them for `HTTPConnectionGroupType::AMBER`.
TYPED_TEST(SilkFiberSocketTest, HTTPRequestBody)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();
    const std::string body(1'000'000, 'x');

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, body, impl = this->policy.makeClient()]() -> int
        {
            try
            {
                Poco::Net::HTTPClientSession session{Poco::Net::StreamSocket(impl)};
                session.setHost("127.0.0.1");
                session.setPort(port);
                session.setTimeout(Poco::Timespan(10, 0), Poco::Timespan(10, 0), Poco::Timespan(10, 0));

                Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", Poco::Net::HTTPMessage::HTTP_1_1);
                request.setContentLength(body.size());
                auto request_body = DB::sendHTTPRequest(session, request);
                DB::writeString(body, *request_body);
                request_body->finalize();

                Poco::Net::HTTPResponse response;
                auto response_body = DB::receiveHTTPResponse(session, response);
                EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
                std::string result;
                DB::readStringUntilEOF(result, *response_body);
                EXPECT_EQ(result, "OK");
                return 0;
            }
            catch (...)
            {
                ADD_FAILURE() << DB::getCurrentExceptionMessage(/*with_stacktrace*/ false);
                return 1;
            }
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    peer.setReceiveTimeout(Poco::Timespan(10, 0));
    std::string request;
    char buf[4096];
    size_t header_end = std::string::npos;
    while (header_end == std::string::npos || request.size() < header_end + 4 + body.size())
    {
        int n = peer.receiveBytes(buf, sizeof(buf));
        ASSERT_GT(n, 0);
        request.append(buf, n);
        if (header_end == std::string::npos)
            header_end = request.find("\r\n\r\n");
    }
    EXPECT_EQ(request.substr(header_end + 4), body);

    const std::string reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";
    peer.sendBytes(reply.data(), static_cast<int>(reply.size()));

    client_future.wait();
    peer.close();
}


TYPED_TEST(SilkFiberSocketTest, PollAndReceiveTimeout)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();

    std::latch negative_poll_done{1};

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = this->policy.makeClient(), &negative_poll_done]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            socket.sendBytes("ping", 4);
            char prime[4] = {};
            int received = 0;
            while (received < 4)
            {
                int n = socket.receiveBytes(prime + received, 4 - received);
                EXPECT_GT(n, 0);
                if (n <= 0)
                    return 1;
                received += n;
            }

            EXPECT_FALSE(socket.poll(Poco::Timespan(0, 50'000), Poco::Net::Socket::SELECT_READ));
            negative_poll_done.count_down();
            EXPECT_TRUE(socket.poll(Poco::Timespan(0, 500'000), Poco::Net::Socket::SELECT_READ));

            char data[1] = {};
            EXPECT_EQ(socket.receiveBytes(data, 1), 1);

            socket.setReceiveTimeout(Poco::Timespan(0, 100'000));
            EXPECT_THROW(socket.receiveBytes(data, sizeof(data)), Poco::TimeoutException);
            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char prime[4] = {};
    int received = 0;
    while (received < 4)
    {
        int n = peer.receiveBytes(prime + received, 4 - received);
        ASSERT_GT(n, 0);
        received += n;
    }
    peer.sendBytes("pong", 4);

    negative_poll_done.wait();
    peer.sendBytes("x", 1);

    client_future.wait();
    peer.close();
}


/// `waitForSendOrReceive` on a fiber socket reports the ready directions, and spends its timeout.
TYPED_TEST(SilkFiberSocketTest, WaitForSendOrReceive)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();

    std::latch nothing_arrived{1};

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = this->policy.makeClient(), &nothing_arrived]() -> int
        {
            constexpr int select_read = Poco::Net::SocketImpl::SELECT_READ;
            constexpr int select_write = Poco::Net::SocketImpl::SELECT_WRITE;

            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            /// Also finishes the TLS handshake on both sides.
            socket.sendBytes("ping", 4);
            char prime[4] = {};
            int received = 0;
            while (received < 4)
            {
                int n = socket.receiveBytes(prime + received, 4 - received);
                EXPECT_GT(n, 0);
                if (n <= 0)
                    return 1;
                received += n;
            }

            Poco::Timespan check(0);
            EXPECT_EQ(socket.impl()->waitForSendOrReceive(check, select_read | select_write), select_write);

            Poco::Timespan timeout(0, 50'000);
            EXPECT_EQ(socket.impl()->waitForSendOrReceive(timeout, select_read), 0);
            EXPECT_EQ(timeout.totalMicroseconds(), 0);
            nothing_arrived.count_down();

            timeout = Poco::Timespan(5, 0);
            EXPECT_EQ(socket.impl()->waitForSendOrReceive(timeout, select_read), select_read);
            char data[1] = {};
            EXPECT_EQ(socket.impl()->receiveNow(data, 1), 1);
            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char prime[4] = {};
    int received = 0;
    while (received < 4)
    {
        int n = peer.receiveBytes(prime + received, 4 - received);
        ASSERT_GT(n, 0);
        received += n;
    }
    peer.sendBytes("pong", 4);

    nothing_arrived.wait();
    peer.sendBytes("x", 1);

    client_future.wait();
    peer.close();
}


/// The server answers and resets the connection. The send fails, but the answer is still read,
/// and the error is held until then.
TYPED_TEST(SilkFiberSocketTest, AnswerIsReadableAfterTheResetThatFailsTheSend)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();
    const std::string answer = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";

    std::latch reset_sent{1};

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, answer, impl = this->policy.makeClient(), reset_error = TypeParam::reset_error, &reset_sent]() -> int
        {
            constexpr int select_read = Poco::Net::SocketImpl::SELECT_READ;

            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));
            socket.sendBytes("ping", 4);
            reset_sent.wait();

            /// Only an error or a hang-up wakes a `poll` with no events: the answer alone does not.
            pollfd fd{.fd = socket.impl()->sockfd(), .events = 0, .revents = 0};
            EXPECT_EQ(::poll(&fd, 1, 5000), 1);

            const std::string body(1024, 'x');
            EXPECT_EQ(socket.impl()->sendNow(body.data(), static_cast<int>(body.size())), -1);

            std::string received;
            char buffer[256];
            while (true)
            {
                Poco::Timespan timeout(5, 0);
                if (socket.impl()->waitForSendOrReceive(timeout, select_read) == 0)
                {
                    ADD_FAILURE() << "The end of the stream did not arrive";
                    return 1;
                }
                const int n = socket.impl()->receiveNow(buffer, static_cast<int>(sizeof(buffer)));
                if (n < 0)
                    break;
                received.append(buffer, static_cast<size_t>(n));
            }
            EXPECT_EQ(received, answer);

            try
            {
                /// `[[noreturn]]`: no held error is `IllegalStateException`, which fails the test.
                socket.impl()->throwHeldSendError();
            }
            catch (const Poco::IOException & e)
            {
                EXPECT_EQ(e.code(), reset_error) << e.displayText();
            }
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char ping[4] = {};
    int received = 0;
    while (received < 4)
    {
        int n = peer.receiveBytes(ping + received, 4 - received);
        ASSERT_GT(n, 0);
        received += n;
    }
    peer.sendBytes(answer.data(), static_cast<int>(answer.size()));
    peer.setLinger(true, 0);
    peer.close();
    reset_sent.count_down();

    client_future.wait();
}


TYPED_TEST(SilkFiberSocketTest, ConnectRefused)
{
    /// Plain bound socket suffices for both variants.
    /// TCP-layer refusal happens before any TLS handshake would start.
    Poco::Net::ServerSocket bound_socket;
    bound_socket.bind(Poco::Net::SocketAddress("127.0.0.1", 0), true);
    const uint16_t closed_port = bound_socket.address().port();

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [closed_port, impl = this->policy.makeClient()]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            EXPECT_THROW(
                socket.connect(Poco::Net::SocketAddress("127.0.0.1", closed_port)),
                Poco::Net::ConnectionRefusedException);
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    client_future.wait();
}


/// Plain-only: a TLS socket reports a reset through OpenSSL, not through this receive path.
using SilkFiberPlainSocketTest = SilkFiberSocketTest<PlainPolicy>;


TEST_F(SilkFiberPlainSocketTest, ResetOnReceiveKeepsPocoMessage)
{
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient()]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));
            socket.setReceiveTimeout(Poco::Timespan(10, 0));

            /// Poco prints a reset's argument as the peer, so the failed call must not appear there.
            char buf[1] = {};
            try
            {
                socket.receiveBytes(buf, sizeof(buf));
                ADD_FAILURE() << "receiveBytes did not throw on a reset connection";
            }
            catch (const Poco::Exception & e)
            {
                EXPECT_EQ(e.displayText(), "Connection reset by peer");
            }
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    /// A zero linger makes close() send RST instead of FIN.
    peer.setLinger(true, 0);
    peer.close();

    client_future.wait();
}


TYPED_TEST(SilkFiberSocketTest, ThrottlerLimitEnforced)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = this->policy.makeClient()]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            /// An unthrottled exchange first: it drives the TLS handshake for the secure
            /// variant and keeps the connection open until the server is done with it.
            socket.sendBytes("x", 1);
            char pong[1] = {};
            EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);

            socket.setSendThrottler(std::make_shared<DB::Throttler>(/*max_speed_*/ 1, /*limit_*/ 1, "Send limit exceeded"));
            EXPECT_THROW(socket.sendBytes("x", 1), DB::Exception);

            socket.setReceiveThrottler(std::make_shared<DB::Throttler>(/*max_speed_*/ 1, /*limit_*/ 1, "Receive limit exceeded"));
            char buf[1] = {};
            EXPECT_THROW(socket.receiveBytes(buf, sizeof(buf)), DB::Exception);

            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char buf[1] = {};
    ASSERT_EQ(peer.receiveBytes(buf, sizeof(buf)), 1);
    peer.sendBytes("y", 1);

    client_future.wait();
    peer.close();
}


/// The throttler of `sendNow` waits outside OpenSSL, so its fiber never suspends inside an OpenSSL
/// call. An error of the throttler leaves the connection usable, and a slow throttler suspends the
/// fiber between the writes.
TYPED_TEST(SilkFiberSocketTest, SendNowWithAThrottler)
{
    auto listener = this->policy.makeListener();
    const uint16_t port = listener.address().port();
    const std::string body(64 * 1024, 'x');

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, body, impl = this->policy.makeClient()]() -> int
        {
            try
            {
                constexpr int select_write = Poco::Net::SocketImpl::SELECT_WRITE;

                Poco::Net::StreamSocket socket(impl);
                socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

                /// Also finishes the TLS handshake on both sides.
                socket.sendBytes("x", 1);
                char pong[1] = {};
                EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);

                socket.setSendThrottler(std::make_shared<DB::Throttler>(/*max_speed_*/ 1, /*limit_*/ 1, "Send limit exceeded"));
                EXPECT_THROW(std::ignore = socket.impl()->sendNow("y", 1), DB::Exception);

                socket.setSendThrottler(std::make_shared<DB::Throttler>(/*max_speed_*/ 32 * 1024));
                size_t sent = 0;
                while (sent < body.size())
                {
                    Poco::Timespan timeout(5, 0);
                    if (socket.impl()->waitForSendOrReceive(timeout, select_write) == 0)
                    {
                        ADD_FAILURE() << "The socket did not become writable";
                        return 1;
                    }
                    const int n = socket.impl()->sendNow(body.data() + sent, static_cast<int>(body.size() - sent));
                    if (n < 0)
                    {
                        ADD_FAILURE() << "The send failed";
                        return 1;
                    }
                    sent += static_cast<size_t>(n);
                }

                /// A blocking receive sends the queued bytes of a TLS connection first.
                char done[1] = {};
                EXPECT_EQ(socket.receiveBytes(done, sizeof(done)), 1);
                socket.close();
                return 0;
            }
            catch (...)
            {
                ADD_FAILURE() << DB::getCurrentExceptionMessage(/*with_stacktrace*/ false);
                return 1;
            }
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    peer.setReceiveTimeout(Poco::Timespan(10, 0));
    char buf[4096];
    ASSERT_EQ(peer.receiveBytes(buf, 1), 1);
    peer.sendBytes("p", 1);

    std::string received;
    while (received.size() < body.size())
    {
        const int n = peer.receiveBytes(buf, sizeof(buf));
        ASSERT_GT(n, 0);
        received.append(buf, static_cast<size_t>(n));
    }
    EXPECT_EQ(received, body);
    peer.sendBytes("d", 1);

    client_future.wait();
    peer.close();
}


using SilkFiberPlainSocketTest = SilkFiberSocketTest<PlainPolicy>;


/// When the send timeout runs out after a partial write, `sendBytes` throws before it submits another write: a write
/// abandoned by the exception would complete into the stack of the finished call. The failpoint spends the timeout
/// after the first write and pauses there, while the peer reads everything that write sent. So every byte the peer
/// receives after the pause comes from a write submitted after the timeout.
TEST_F(SilkFiberPlainSocketTest, SendTimeoutAfterPartialWriteSubmitsNoFurtherWrite)
{
    const char * fail_point = DB::FailPoints::silk_fiber_socket_send_timeout_expires_after_write;
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();
    /// Far more than the socket buffers of both sides hold while the peer does not read, so the first write is partial.
    const std::string data(64 << 20, 'x');
    std::atomic<int> client_fd = -1;

    DB::FailPointInjection::enableFailPoint(fail_point);
    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient(), &data, &client_fd, fail_point]() -> int
        {
            /// Lets the test go on if the fiber ends without reaching the failpoint.
            SCOPE_EXIT({ DB::FailPointInjection::disableFailPoint(fail_point); });

            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));
            socket.setSendTimeout(Poco::Timespan(60, 0));
            client_fd = impl->sockfd();
            EXPECT_THROW(socket.sendBytes(data.data(), static_cast<int>(data.size())), Poco::TimeoutException);
            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);
    /// The fiber uses the locals above, so it finishes before the test returns, also when an assertion fails.
    SCOPE_EXIT({
        DB::FailPointInjection::disableFailPoint(fail_point);
        client_future.wait();
    });

    auto peer = listener.acceptConnection();
    peer.setReceiveTimeout(Poco::Timespan(60, 0));
    std::vector<char> buffer(1 << 20);
    DB::FailPointInjection::waitForPause(fail_point);

    /// The paused client sends nothing new, so its send queue empties once the peer has read everything it holds.
    size_t received_before_resume = 0;
    while (true)
    {
        int unacked = 0;
        ASSERT_EQ(ioctl(client_fd, SIOCOUTQ, &unacked), 0) << errnoToString();
        const int available = peer.available();
        if (unacked == 0 && available == 0)
            break;
        if (available > 0)
            received_before_resume += peer.receiveBytes(buffer.data(), std::min(available, static_cast<int>(buffer.size())));
    }
    EXPECT_GT(received_before_resume, 0);
    EXPECT_LT(received_before_resume, data.size());

    DB::FailPointInjection::disableFailPoint(fail_point);

    /// Until the client closes the connection.
    size_t received_after_resume = 0;
    while (const int received = peer.receiveBytes(buffer.data(), static_cast<int>(buffer.size())))
        received_after_resume += received;
    EXPECT_EQ(received_after_resume, 0);
}


/// Secure-only tests for the TLS BIO and direct OpenSSL operations. Reuses the
/// `SecurePolicy policy` member from the typed fixture rather than redeclaring it.
using SilkFiberSecureSocketTest = SilkFiberSocketTest<SecurePolicy>;


TEST_F(SilkFiberSecureSocketTest, NonBlockingPeekDoesNotBlockOnIdleConnection)
{
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();

    uint64_t elapsed_us = 0;
    DB::SocketState state = DB::SocketState::Closed;

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient(), &elapsed_us, &state]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            /// Drive the TLS handshake to completion and drain the exchange, so that by the time
            /// of the probe below the connection is idle: alive, but with nothing pending.
            socket.sendBytes("x", 1);
            char pong[1] = {};
            EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);

            /// A long receive timeout. The probe must remain non-blocking regardless of it.
            socket.setReceiveTimeout(Poco::Timespan(5, 0));

            /// The actual production sequence (`DB::getSocketState(StreamSocket)`, the core of the
            /// connection pool's staleness check in `HTTPConnectionPool.cpp`) calls `SSL_peek`,
            /// which reaches the always non-blocking Silk TLS BIO.
            Stopwatch watch;
            state = DB::getSocketState(socket);
            elapsed_us = watch.elapsedMicroseconds();

            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char ping[1] = {};
    ASSERT_EQ(peer.receiveBytes(ping, sizeof(ping)), 1);
    peer.sendBytes("y", 1);

    /// Keep `peer` connected and silent until the probe above has run, so the connection is
    /// genuinely idle (alive, no pending data) rather than closed.
    client_future.wait();
    peer.close();

    EXPECT_EQ(state, DB::SocketState::Idle);
    EXPECT_LT(elapsed_us, 500'000U)
        << "getSocketState() took " << elapsed_us
        << "us: the Silk TLS BIO blocked on the receive timeout instead of returning EAGAIN immediately";
}


/// At the raw level, without a ClickHouse helper, a plain `SSL_peek` on an idle TLS connection
/// must return `SSL_ERROR_WANT_READ` immediately. Silk sockets reject `Socket::setBlocking(false)`,
/// so the BIO itself has to be non-blocking.
TEST_F(SilkFiberSecureSocketTest, NonBlockingSslPeekReturnsWantReadImmediately)
{
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();

    uint64_t elapsed_us = 0;
    int ssl_error = 0;

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient(), &elapsed_us, &ssl_error]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            /// Complete the TLS handshake and drain the exchange, so the connection is idle.
            socket.sendBytes("x", 1);
            char pong[1] = {};
            EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);

            socket.setReceiveTimeout(Poco::Timespan(5, 0));

            /// The Silk TLS BIO is always non-blocking. OpenSSL operations return WANT_READ or
            /// WANT_WRITE and `SecureSocketImpl` performs the fiber-aware wait outside OpenSSL.
            auto * secure = dynamic_cast<Silk::SecureFiberStreamSocketImpl *>(socket.impl());
            SSL * ssl = secure->ssl();

            char c = 0;
            ERR_clear_error();
            Stopwatch watch;
            const int res = SSL_peek(ssl, &c, 1);
            ssl_error = SSL_get_error(ssl, res);
            elapsed_us = watch.elapsedMicroseconds();

            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char ping[1] = {};
    ASSERT_EQ(peer.receiveBytes(ping, sizeof(ping)), 1);
    peer.sendBytes("y", 1);

    /// Stay connected and silent until the peek has run: the connection must be idle, not closed.
    client_future.wait();
    peer.close();

    EXPECT_EQ(ssl_error, SSL_ERROR_WANT_READ);
    EXPECT_LT(elapsed_us, 500'000U)
        << "SSL_peek() took " << elapsed_us
        << "us on an idle connection: the Silk TLS BIO blocked on the receive timeout instead "
           "of returning EAGAIN immediately";
}


/// `SSL_read` itself must not suspend a fiber: otherwise the fiber can resume on another OS-thread,
/// and the subsequent `SSL_get_error` would inspect a different thread's OpenSSL error queue.
TEST_F(SilkFiberSecureSocketTest, SslReadReturnsWantReadWithoutSuspending)
{
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();

    uint64_t elapsed_us = 0;
    int ssl_error = 0;

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient(), &elapsed_us, &ssl_error]() -> int
        {
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            socket.sendBytes("x", 1);
            char pong[1] = {};
            EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);
            socket.setReceiveTimeout(Poco::Timespan(2, 0));

            auto * secure = dynamic_cast<Silk::SecureFiberStreamSocketImpl *>(socket.impl());
            SSL * ssl = secure->ssl();
            char c = 0;
            ERR_clear_error();
            Stopwatch watch;
            const int res = SSL_read(ssl, &c, 1);
            ssl_error = SSL_get_error(ssl, res);
            elapsed_us = watch.elapsedMicroseconds();

            socket.close();
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char ping[1] = {};
    ASSERT_EQ(peer.receiveBytes(ping, sizeof(ping)), 1);
    peer.sendBytes("y", 1);

    client_future.wait();
    peer.close();

    EXPECT_EQ(ssl_error, SSL_ERROR_WANT_READ);
    EXPECT_LT(elapsed_us, 500'000U)
        << "SSL_read took " << elapsed_us
        << "us: the Silk TLS BIO suspended inside the OpenSSL operation";
}


TEST_F(SilkFiberSecureSocketTest, BlockingShutdownRetriesWantWrite)
{
    auto listener = policy.makeListener();
    const uint16_t port = listener.address().port();

    int shutdown_write_calls = 0;

    silk::FiberFuture client_future;
    const int run_result = Silk::spawn(
        [port, impl = policy.makeClient(), &shutdown_write_calls]() -> int
        {
            RetryOnceWriteBIOState retry_state;
            Poco::Net::StreamSocket socket(impl);
            socket.connect(Poco::Net::SocketAddress("127.0.0.1", port));

            /// Complete the TLS handshake before injecting the retry into the next TLS write.
            socket.sendBytes("x", 1);
            char pong[1] = {};
            EXPECT_EQ(socket.receiveBytes(pong, sizeof(pong)), 1);

            auto * secure = dynamic_cast<Silk::SecureFiberStreamSocketImpl *>(socket.impl());
            SSL * ssl = secure->ssl();
            if (!installRetryOnceWriteBIO(ssl, retry_state))
            {
                ADD_FAILURE() << "Could not install the retry-once write BIO";
                return 1;
            }

            socket.shutdown();
            shutdown_write_calls = retry_state.write_calls;
            return 0;
        },
        client_future);
    ASSERT_EQ(run_result, 0);

    auto peer = listener.acceptConnection();
    char ping[1] = {};
    ASSERT_EQ(peer.receiveBytes(ping, sizeof(ping)), 1);
    peer.sendBytes("y", 1);

    auto * peer_impl = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(peer.impl());
    SSL * peer_ssl = peer_impl->ssl();
    char data = 0;
    ERR_clear_error();
    const int read_result = SSL_read(peer_ssl, &data, 1);
    const int ssl_error = SSL_get_error(peer_ssl, read_result);

    EXPECT_EQ(client_future.wait(), 0);
    peer.close();

    EXPECT_GE(shutdown_write_calls, 2);
    EXPECT_EQ(read_result, 0);
    EXPECT_EQ(ssl_error, SSL_ERROR_ZERO_RETURN);
}


#endif
