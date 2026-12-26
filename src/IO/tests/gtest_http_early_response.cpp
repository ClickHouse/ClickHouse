#include "config.h"

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <IO/HTTP/HTTPClientIO.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/HTTPResponseParser.h>
#include <Poco/Net/HTTPSession.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Net/Throttler.h>
#include <Poco/Timespan.h>

#if USE_SSL
#include <Common/tests/gtest_ephemeral_certificate.h>

#include <Poco/Net/Context.h>
#include <Poco/Net/SecureServerSocket.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#endif

#include <poll.h>

#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace DB::ErrorCodes
{
    extern const int LIMIT_EXCEEDED;
}

namespace
{

const Poco::Timespan socket_timeout(5, 0);

/// A connected pair of plain TCP sockets on the loopback interface.
struct PlainPolicy
{
    Poco::Net::ServerSocket listener{Poco::Net::SocketAddress("127.0.0.1", 0)};

    void connect(Poco::Net::StreamSocket & client, Poco::Net::StreamSocket & server)
    {
        client.connect(listener.address());
        server = listener.acceptConnection();
    }
};

#if USE_SSL
/// A TLS connection on the loopback interface, with the handshake done on both sides, and with the
/// records that the server sends after the handshake read by the client: an answer then arrives alone.
struct SecurePolicy
{
    EphemeralCert cert;
    Poco::Net::SecureServerSocket listener{Poco::Net::SocketAddress("127.0.0.1", 0), 1, cert.makeContext(Poco::Net::Context::SERVER_USE)};

    void connect(Poco::Net::StreamSocket & client, Poco::Net::StreamSocket & server)
    {
        Poco::Net::SecureStreamSocket secure_client(cert.makeContext(Poco::Net::Context::CLIENT_USE));
        /// The TCP connection needs no `accept`, so a failure of the client cannot leave the
        /// server thread waiting for a connection.
        secure_client.setLazyHandshake(true);
        secure_client.connect(Poco::Net::SocketAddress("127.0.0.1", listener.address().port()));
        secure_client.setSendTimeout(socket_timeout);
        secure_client.setReceiveTimeout(socket_timeout);

        std::exception_ptr server_exception;
        {
            std::jthread server_thread([&]
            {
                try
                {
                    server = listener.acceptConnection();
                    server.setSendTimeout(socket_timeout);
                    server.setReceiveTimeout(socket_timeout);
                    static_cast<Poco::Net::SecureStreamSocketImpl *>(server.impl())->completeHandshake();
                    server.sendBytes("!", 1);
                }
                catch (...)
                {
                    server_exception = std::current_exception();
                }
            });
            static_cast<Poco::Net::SecureStreamSocketImpl *>(secure_client.impl())->completeHandshake();
        }
        if (server_exception)
            std::rethrow_exception(server_exception);

        char ready = 0;
        ASSERT_EQ(secure_client.receiveBytes(&ready, 1), 1);
        client = secure_client;
    }
};
#endif

/// A server that answers a request as soon as it has read the request header, before the body.
/// The client and the server run on one thread: the answer is in the receive buffer of the client
/// before the client writes the body, so the client sees it while it sends the body.
template <typename Policy>
class HTTPEarlyResponseTest : public ::testing::Test
{
protected:
    static constexpr size_t body_size = 1 << 20;

    Policy policy;
    Poco::Net::StreamSocket peer;
    std::unique_ptr<Poco::Net::HTTPClientSession> session;

    void SetUp() override
    {
        Poco::Net::StreamSocket client;
        ASSERT_NO_FATAL_FAILURE(policy.connect(client, peer));
        peer.setReceiveTimeout(socket_timeout);
        /// The session has no host, so it keeps the connected socket.
        session = std::make_unique<Poco::Net::HTTPClientSession>(client);
        session->setTimeout(socket_timeout, socket_timeout, Poco::Timespan(2, 0));
    }

    /// Sends the request header, and reads it on the server.
    std::unique_ptr<DB::HTTPRequestBodyWriteBuffer> send(const Poco::Net::HTTPHeaderLimits & limits = {})
    {
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", Poco::Net::HTTPMessage::HTTP_1_1);
        request.setContentLength(body_size);
        auto body = DB::sendHTTPRequest(*session, request, DB::DBMS_DEFAULT_BUFFER_SIZE, nullptr, nullptr, limits);

        std::string header;
        char ch = 0;
        while (!header.ends_with("\r\n\r\n") && peer.receiveBytes(&ch, 1) == 1)
            header += ch;
        return body;
    }

    /// Sends the request header, and answers it with `answer` before the body.
    std::unique_ptr<DB::HTTPRequestBodyWriteBuffer> sendAndAnswer(const std::string & answer, const Poco::Net::HTTPHeaderLimits & limits = {})
    {
        auto body = send(limits);
        peer.sendBytes(answer.data(), static_cast<int>(answer.size()));
        EXPECT_TRUE(session->socket().poll(socket_timeout, Poco::Net::Socket::SELECT_READ));
        return body;
    }

    /// Reads the whole body on a server thread while `write_body` sends it, then sends `answer`, if any.
    void readBodyThenAnswer(const std::string & answer, const std::function<void()> & write_body)
    {
        std::exception_ptr server_exception;
        {
            std::jthread server([&]
            {
                try
                {
                    std::string buffer(64 * 1024, '\0');
                    size_t received = 0;
                    while (received < body_size)
                    {
                        const int n = peer.receiveBytes(buffer.data(), static_cast<int>(buffer.size()));
                        if (n <= 0)
                            throw Poco::IOException("The request body ended early");
                        received += static_cast<size_t>(n);
                    }
                    if (!answer.empty())
                        peer.sendBytes(answer.data(), static_cast<int>(answer.size()));
                }
                catch (...)
                {
                    server_exception = std::current_exception();
                }
            });
            write_body();
        }
        if (server_exception)
            std::rethrow_exception(server_exception);
    }

    /// Resets the connection from the server. Returns after the reset has arrived at the client.
    void reset()
    {
        peer.setLinger(true, 0);
        peer.close();

        /// Only an error or a hang-up wakes a `poll` with no events: data alone does not.
        pollfd fd{.fd = session->socket().impl()->sockfd(), .events = 0, .revents = 0};
        ASSERT_EQ(::poll(&fd, 1, 5000), 1);
    }
};

/// Runs `answer` once, in the first send after `armed` that asks the throttler for budget. The send
/// throttler runs right before the send, after the wait has found the socket writable.
struct AnswerBeforeSend : public Poco::Net::Throttler
{
    explicit AnswerBeforeSend(std::function<void()> answer_)
        : answer(std::move(answer_))
    {
    }

    bool throttle(size_t /*amount*/, size_t /*max_block_ns*/) override
    {
        if (armed && !answered)
        {
            answered = true;
            answer();
        }
        return false;
    }

    bool armed = false;
    bool answered = false;
    std::function<void()> answer;
};

/// Records the calls of the send data hooks.
struct RecordingHooks : public Poco::Net::IHTTPSessionDataHooks
{
    void atStart(int bytes) override { calls.push_back("start " + std::to_string(bytes)); }
    void atFinish(int bytes) override { calls.push_back("finish " + std::to_string(bytes)); }
    void atFail() override { calls.push_back("fail"); }

    std::vector<std::string> calls;
};

/// One slot for both directions, as `max_io_requests = 1` for a resource of reads and writes. A request
/// for the taken slot throws, where the scheduler would wait forever. The bytes received without a
/// request are counted.
struct SharedSlot
{
    bool taken = false;
    int unrequested = 0;
};

struct SharedSlotHooks : public Poco::Net::IHTTPSessionDataHooks
{
    explicit SharedSlotHooks(SharedSlot & slot_)
        : slot(slot_)
    {
    }

    void atStart(int /*bytes*/) override
    {
        if (slot.taken)
            throw Poco::IllegalStateException("The only slot is taken: the request would wait forever");
        slot.taken = true;
    }
    void atFinish(int /*bytes*/) override { slot.taken = false; }
    void atFail() override { slot.taken = false; }
    void atUnrequested(int bytes) override { slot.unrequested += bytes; }

    SharedSlot & slot;
};

void sendSpaces(Poco::Net::StreamSocket & socket, int count)
{
    const std::string spaces(static_cast<size_t>(count), ' ');
    socket.sendBytes(spaces.data(), count);
}

/// After each read of the client, the peer sends as many spaces as the client read, until `limit`.
/// The spaces waiting for the client stay the same, so the client always has data to read, and the
/// response never completes, because the parser skips the spaces before a status line.
struct SpacesAfterEachRead : public Poco::Net::IHTTPSessionDataHooks
{
    SpacesAfterEachRead(Poco::Net::StreamSocket & peer_, std::chrono::steady_clock::time_point limit_)
        : peer(peer_)
        , limit(limit_)
    {
    }

    void atStart(int /*bytes*/) override {}
    void atFinish(int /*bytes*/) override {}
    void atFail() override {}
    /// `fillBufferNow` reports its reads here, without a request.
    void atUnrequested(int bytes) override
    {
        if (bytes <= 0 || stopped_by_limit)
            return;
        if (std::chrono::steady_clock::now() > limit)
        {
            stopped_by_limit = true;
            return;
        }
        sendSpaces(peer, bytes);
    }

    Poco::Net::StreamSocket & peer;
    const std::chrono::steady_clock::time_point limit;
    bool stopped_by_limit = false;
};

#if USE_SSL
using Policies = ::testing::Types<PlainPolicy, SecurePolicy>;
#else
using Policies = ::testing::Types<PlainPolicy>;
#endif

}

TYPED_TEST_SUITE(HTTPEarlyResponseTest, Policies);


/// An error that arrives before the body stops it: nothing of the body is sent, the error is
/// received, and the request stays incomplete, so the connection is not reused.
TYPED_TEST(HTTPEarlyResponseTest, ErrorStopsTheBody)
{
    auto body = this->sendAndAnswer("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
    DB::writeString(std::string(this->body_size, 'x'), *body);
    body->finalize();

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
    EXPECT_TRUE(body->stoppedByResponse());
    EXPECT_FALSE(this->session->isRequestBodyComplete());
    EXPECT_FALSE(this->peer.poll(Poco::Timespan(0, 100'000), Poco::Net::Socket::SELECT_READ));
}

/// An interim `103` before the error does not stop the body: the error after it does.
TYPED_TEST(HTTPEarlyResponseTest, ErrorAfterAnInterimResponseStopsTheBody)
{
    auto body = this->sendAndAnswer(
        "HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n"
        "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
    DB::writeString(std::string(this->body_size, 'x'), *body);
    body->finalize();

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_FORBIDDEN);
    EXPECT_TRUE(body->stoppedByResponse());
    EXPECT_FALSE(this->peer.poll(Poco::Timespan(0, 100'000), Poco::Net::Socket::SELECT_READ));
}


/// A server can send the status line of an error and then read the whole body before the rest of the
/// header, as the ClickHouse server does to decide on keep-alive. The status line alone does not stop
/// the body: the client sends all of it, and then receives the error.
TYPED_TEST(HTTPEarlyResponseTest, StatusLineAloneDoesNotStopTheBody)
{
    auto body = this->send();
    const std::string status_line = "HTTP/1.1 404 Not Found\r\n";
    this->peer.sendBytes(status_line.data(), static_cast<int>(status_line.size()));
    EXPECT_TRUE(this->session->socket().poll(socket_timeout, Poco::Net::Socket::SELECT_READ));

    this->readBodyThenAnswer("Content-Length: 0\r\n\r\n", [&]
    {
        DB::writeString(std::string(this->body_size, 'x'), *body);
        body->finalize();
    });

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
    EXPECT_FALSE(body->stoppedByResponse());
    EXPECT_TRUE(this->session->isRequestBodyComplete());
}


/// A success that arrives before the body does not stop it: the client sends the whole body, and then
/// reads the response. The bytes of the response body that arrived with the header wait in the session.
TYPED_TEST(HTTPEarlyResponseTest, EarlySuccessIsReadAfterTheBody)
{
    auto body = this->sendAndAnswer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK");
    this->readBodyThenAnswer("", [&]
    {
        DB::writeString(std::string(this->body_size, 'x'), *body);
        body->finalize();
    });
    EXPECT_FALSE(body->stoppedByResponse());
    EXPECT_TRUE(this->session->isRequestBodyComplete());

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
    std::string text;
    DB::readStringUntilEOF(text, *response_body);
    EXPECT_EQ(text, "OK");
}


/// A field longer than the read buffer of the session, but within its limit, is accepted also when
/// it arrives while the body is sent.
TYPED_TEST(HTTPEarlyResponseTest, LongFieldWithinItsLimit)
{
    /// Small buffers, so that the body cannot leave before the client has parsed the whole header in pieces.
    this->session->socket().setSendBufferSize(4096);
    this->peer.setReceiveBufferSize(4096);
    const std::string value(9000, 'v');
    Poco::Net::HTTPHeaderLimits limits;
    limits.value_length = 16384;
    auto body = this->sendAndAnswer("HTTP/1.1 403 Forbidden\r\nX-Long: " + value + "\r\nContent-Length: 0\r\n\r\n", limits);
    DB::writeString(std::string(this->body_size, 'x'), *body);
    body->finalize();
    EXPECT_TRUE(body->stoppedByResponse());

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_FORBIDDEN);
    EXPECT_EQ(response.get("X-Long"), value);
}

/// The field limit holds before the header ends: a peer that keeps sending fields gets `LIMIT_EXCEEDED`
/// at the first field over the limit, as after the body, instead of making the client collect them all.
TYPED_TEST(HTTPEarlyResponseTest, FieldLimitHoldsBeforeTheHeaderEnds)
{
    std::string answer = "HTTP/1.1 404 Not Found\r\n";
    for (size_t i = 0; i < 200; ++i)
        answer += "X-" + std::to_string(i) + ": v\r\n";
    /// Small buffers, so that the body cannot leave while the peer does not read: only the write can throw.
    this->session->socket().setSendBufferSize(4096);
    this->peer.setReceiveBufferSize(4096);
    auto body = this->sendAndAnswer(answer);

    try
    {
        DB::writeString(std::string(this->body_size, 'x'), *body);
        body->finalize();
        FAIL() << "A response header with too many fields was accepted while the body was sent";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::LIMIT_EXCEEDED);
        EXPECT_TRUE(e.message().contains("Too many header fields")) << e.message();
    }
    /// The fields parsed before the limit are freed by the request, not later with the session.
    EXPECT_TRUE(this->session->responseParser().response().empty());
}

/// The server answers and resets the connection after the socket was found writable, while the
/// send waits in the send throttler. The send fails, but the answer that arrived before the reset is
/// the result of the request.
TYPED_TEST(HTTPEarlyResponseTest, AnswerBeforeTheResetThatFailsTheSend)
{
    auto throttler = std::make_shared<AnswerBeforeSend>([this]
    {
        const std::string answer = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
        this->peer.sendBytes(answer.data(), static_cast<int>(answer.size()));
        this->reset();
    });
    this->session->setSendThrottler(throttler);

    auto body = this->send();
    throttler->armed = true;

    DB::writeString(std::string(this->body_size, 'x'), *body);
    body->finalize();
    EXPECT_TRUE(throttler->answered);
    EXPECT_TRUE(body->stoppedByResponse());

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
}


/// Without an answer, the error of the reset is the result of the request, as for a blocking send.
TYPED_TEST(HTTPEarlyResponseTest, ResetWithoutAnswerFailsTheSend)
{
    auto body = this->send();
    ASSERT_NO_FATAL_FAILURE(this->reset());

    EXPECT_THROW(
        {
            DB::writeString(std::string(this->body_size, 'x'), *body);
            body->finalize();
        },
        Poco::IOException);
}

/// Only sent bytes are progress: a peer that reads nothing and keeps sending bytes that never
/// complete a response does not extend the send timeout.
TYPED_TEST(HTTPEarlyResponseTest, ResponseBytesDoNotExtendTheSendTimeout)
{
    /// Small buffers, so that the body does not fit in them and the send stalls.
    this->session->socket().setSendBufferSize(4096);
    this->peer.setReceiveBufferSize(4096);
    this->session->setTimeout(socket_timeout, Poco::Timespan(1, 0), socket_timeout);

    /// If the spaces extended the send timeout, the send would time out only after the peer stops
    /// at the limit.
    auto hooks = std::make_shared<SpacesAfterEachRead>(this->peer, std::chrono::steady_clock::now() + std::chrono::seconds(20));
    this->session->setReceiveDataHooks(hooks);
    auto body = this->send();
    /// A read takes at most the buffer of the session, so spaces are always left for the next check.
    sendSpaces(this->peer, static_cast<int>(2 * Poco::Net::HTTP_DEFAULT_BUFFER_SIZE));

    EXPECT_THROW(
        {
            DB::writeString(std::string(this->body_size, 'x'), *body);
            body->finalize();
        },
        Poco::TimeoutException);
    EXPECT_FALSE(hooks->stopped_by_limit);
}

/// The workload scheduler gets one request for each write of the body, the waits included, as for a
/// blocking write: its limits of requests and bytes in flight then hold for the whole upload.
TYPED_TEST(HTTPEarlyResponseTest, OneSchedulerRequestForEachWriteOfTheBody)
{
    /// A small send buffer, so that the body leaves in many sends. The server reads all the time, so its
    /// receive buffer keeps the default size: a small one would make the sender wait for window probes.
    this->session->socket().setSendBufferSize(4096);
    auto body = this->send();
    auto hooks = std::make_shared<RecordingHooks>();
    this->session->setSendDataHooks(hooks);

    this->readBodyThenAnswer("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", [&]
    {
        DB::writeString(std::string(this->body_size, 'x'), *body);
        body->finalize();
    });

    const std::vector<std::string> expected{"start " + std::to_string(this->body_size), "finish " + std::to_string(this->body_size)};
    EXPECT_EQ(hooks->calls, expected);

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
}

/// A read inside a write never asks the workload scheduler: with one resource for both directions, the
/// write holds the only slot, and a read request would wait for it forever. The bytes are reported
/// without a request.
TYPED_TEST(HTTPEarlyResponseTest, ReadsInsideAWriteDoNotAskTheScheduler)
{
    const std::string answer = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
    auto body = this->sendAndAnswer(answer);
    SharedSlot slot;
    this->session->setSendDataHooks(std::make_shared<SharedSlotHooks>(slot));
    this->session->setReceiveDataHooks(std::make_shared<SharedSlotHooks>(slot));

    DB::writeString(std::string(this->body_size, 'x'), *body);
    body->finalize();
    EXPECT_TRUE(body->stoppedByResponse());
    EXPECT_FALSE(slot.taken);
    EXPECT_EQ(slot.unrequested, static_cast<int>(answer.size()));

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(*this->session, response);
    EXPECT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
}
