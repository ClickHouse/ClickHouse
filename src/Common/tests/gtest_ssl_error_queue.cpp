#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Common/tests/gtest_ephemeral_certificate.h>
#include <IO/SocketPeerClosed.h>

#include <Poco/Net/Context.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SecureServerSocket.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/SSLException.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocketImpl.h>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/sslerr.h>

#include <atomic>
#include <cerrno>
#include <exception>
#include <latch>
#include <memory>
#include <stdexcept>
#include <thread>

#include <sys/socket.h>


namespace
{

void leaveShutdownWhileInInit(Poco::Net::Context::Ptr context)
{
    ERR_clear_error();
    SSL * ssl = SSL_new(context->sslContext());
    ASSERT_NE(ssl, nullptr);
    SSL_set_connect_state(ssl);
    ASSERT_LT(SSL_shutdown(ssl), 0);
    SSL_free(ssl);

    const auto error = ERR_peek_last_error();
    /// Unwrap the error manually because OpenSSL declares `ERR_GET_LIB` and
    /// `ERR_GET_REASON` with `ossl_unused`, which causes compiler warnings when used.
    ASSERT_EQ((error >> ERR_LIB_OFFSET) & ERR_LIB_MASK, ERR_LIB_SSL);
    ASSERT_EQ(error & ERR_REASON_MASK, SSL_R_SHUTDOWN_WHILE_IN_INIT);
}

int failReadWithoutErrno(BIO *, char *, int)
{
    /// Return a fatal `BIO` error without setting either `errno` or the OpenSSL error queue.
    return -1;
}

long failReadCtrl(BIO *, int command, long, void *) // NOLINT(google-runtime-int)
{
    if (command == BIO_CTRL_FLUSH)
        return 1;
    return 0;
}

int failReadCreate(BIO * bio)
{
    BIO_set_init(bio, 1);
    BIO_set_data(bio, nullptr);
    return 1;
}

int failReadDestroy(BIO *)
{
    return 1;
}

const BIO_METHOD * failReadBioMethod()
{
    static const BIO_METHOD * method = []
    {
        BIO_METHOD * result = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK, "fail-read-without-errno");
        BIO_meth_set_read(result, failReadWithoutErrno);
        BIO_meth_set_ctrl(result, failReadCtrl);
        BIO_meth_set_create(result, failReadCreate);
        BIO_meth_set_destroy(result, failReadDestroy);
        return result;
    }();
    return method;
}

int retryRead(BIO * bio, char *, int)
{
    BIO_clear_retry_flags(bio);
    BIO_set_retry_read(bio);
    return -1;
}

int retryWrite(BIO * bio, const char *, int)
{
    BIO_clear_retry_flags(bio);
    BIO_set_retry_write(bio);
    return -1;
}

long retryCtrl(BIO *, int command, long, void *) // NOLINT(google-runtime-int)
{
    if (command == BIO_CTRL_FLUSH)
        return 1;
    return 0;
}

int retryCreate(BIO * bio)
{
    BIO_set_init(bio, 1);
    BIO_set_data(bio, nullptr);
    return 1;
}

int retryDestroy(BIO *)
{
    return 1;
}

const BIO_METHOD * retryBioMethod()
{
    static const BIO_METHOD * method = []
    {
        BIO_METHOD * result = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK, "always-retry");
        BIO_meth_set_read(result, retryRead);
        BIO_meth_set_write(result, retryWrite);
        BIO_meth_set_ctrl(result, retryCtrl);
        BIO_meth_set_create(result, retryCreate);
        BIO_meth_set_destroy(result, retryDestroy);
        return result;
    }();
    return method;
}

class ExhaustTimeoutStreamSocketImpl final : public Poco::Net::StreamSocketImpl
{
public:
    /// Wait out the whole timeout on the connected socket, whose peer never sends anything, and still report
    /// readiness. `SecureSocketImpl` charges the time that has passed, not what `pollImpl` leaves in its argument.
    bool pollImpl(Poco::Timespan & timeout, int) override
    {
        Poco::Timespan wait = timeout;
        Poco::Net::StreamSocketImpl::pollImpl(wait, Poco::Net::Socket::SELECT_READ);
        timeout = 0;
        return true;
    }
};

class LiveTLSPair
{
public:
    LiveTLSPair()
        : server_context(cert.makeContext(Poco::Net::Context::SERVER_USE))
        , client_context(cert.makeContext(Poco::Net::Context::CLIENT_USE))
        , listener(Poco::Net::SocketAddress("127.0.0.1", 0), 1, server_context)
        , server_thread([this]
        {
            runServer();
        })
    {
        try
        {
            client = std::make_unique<Poco::Net::SecureStreamSocket>(
                Poco::Net::SocketAddress("127.0.0.1", listener.address().port()), client_context);
            if (client->sendBytes("x", 1) != 1)
                throw std::runtime_error("TLS client could not send the handshake byte");
            server_ready.wait();
            if (server_exception)
                std::rethrow_exception(server_exception);
        }
        catch (...)
        {
            stop();
            throw;
        }
    }

    ~LiveTLSPair()
    {
        stop();
    }

    void sendMalformedRecord()
    {
        send_malformed_record.store(true, std::memory_order_release);
        action_requested.count_down();
        action_was_requested = true;
        action_done.wait();
        if (server_exception)
            std::rethrow_exception(server_exception);
    }

    Poco::Net::SecureStreamSocket & getClient()
    {
        return *client;
    }

    Poco::Net::Context::Ptr getClientContext() const
    {
        return client_context;
    }

private:
    void runServer()
    {
        try
        {
            Poco::Net::SecureStreamSocket peer(listener.acceptConnection());
            char byte = 0;
            if (peer.receiveBytes(&byte, 1) != 1)
                throw std::runtime_error("TLS server did not receive the handshake byte");

            server_ready.count_down();
            action_requested.wait();

            if (send_malformed_record.load(std::memory_order_acquire))
            {
                /// A syntactically TLS-looking application-data record with an invalid payload.
                /// It bypasses the server's `SSL` object and causes a fatal record-layer error on
                /// the client while leaving the underlying TCP connection open.
                constexpr unsigned char malformed_record[] = {0x17, 0x03, 0x03, 0x00, 0x01, 0xff};
                const ssize_t sent = ::send(
                    peer.impl()->sockfd(), malformed_record, sizeof(malformed_record), MSG_NOSIGNAL);
                if (sent != static_cast<ssize_t>(sizeof(malformed_record)))
                    throw std::runtime_error("TLS server could not send the malformed record");
            }

            action_done.count_down();
            finish.wait();
            peer.abort();
        }
        catch (...)
        {
            server_exception = std::current_exception();
            server_ready.count_down();
            action_done.count_down();
        }
    }

    void stop() noexcept
    {
        if (stopped)
            return;
        stopped = true;

        if (client)
        {
            try
            {
                client->abort();
            }
            catch (...)
            {
                /// Ok: report the failure but continue cleanup so that the server thread is always joined.
                ADD_FAILURE() << "Failed to abort the TLS client during cleanup";
            }
        }

        if (!action_was_requested)
            action_requested.count_down();
        finish.count_down();
        try
        {
            listener.close();
        }
        catch (...)
        {
            /// Ok: report the failure but continue cleanup so that the server thread is always joined.
            ADD_FAILURE() << "Failed to close the TLS listener during cleanup";
        }
        if (server_thread.joinable())
            server_thread.join();
    }

    EphemeralCert cert;
    Poco::Net::Context::Ptr server_context;
    Poco::Net::Context::Ptr client_context;
    Poco::Net::SecureServerSocket listener;
    std::latch server_ready{1};
    std::latch action_requested{1};
    std::latch action_done{1};
    std::latch finish{1};
    std::atomic<bool> send_malformed_record{false};
    std::exception_ptr server_exception;
    std::thread server_thread;
    std::unique_ptr<Poco::Net::SecureStreamSocket> client;
    bool action_was_requested = false;
    bool stopped = false;
};

}


TEST(SSLErrorQueue, StaleErrorDoesNotChangeNonBlockingReadRetry)
{
    LiveTLSPair pair;
    auto & client = pair.getClient();
    client.setBlocking(false);

    char byte = 0;
    leaveShutdownWhileInInit(pair.getClientContext());
    EXPECT_EQ(client.receiveBytes(&byte, 1), Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ);
    EXPECT_EQ(ERR_peek_error(), 0UL);

    /// The external async socket path retries `receiveBytes` after polling. The queue must be
    /// cleared for every attempt, not only for the first operation on the connection.
    leaveShutdownWhileInInit(pair.getClientContext());
    EXPECT_EQ(client.receiveBytes(&byte, 1), Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ);
    EXPECT_EQ(ERR_peek_error(), 0UL);
}


TEST(SSLErrorQueue, StaleErrnoDoesNotRetryFatalBioError)
{
    LiveTLSPair pair;
    auto & client = pair.getClient();
    client.setSendTimeout(Poco::Timespan(0, 10'000));
    client.setReceiveTimeout(Poco::Timespan(0, 10'000));

    auto * client_impl = static_cast<Poco::Net::SecureStreamSocketImpl *>(client.impl());
    SSL * ssl = client_impl->ssl();
    ASSERT_NE(ssl, nullptr);

    /// Replace only the read `BIO`; `SSL_set0_rbio` transfers its ownership to `SSL`.
    BIO * failing_read_bio = BIO_new(failReadBioMethod());
    ASSERT_NE(failing_read_bio, nullptr);
    SSL_set0_rbio(ssl, failing_read_bio);

    /// The failing `BIO` deliberately leaves `errno` unchanged. A stale retriable value must not
    /// make `SecureSocketImpl::mustRetry` repeat the operation or report an unrelated socket error.
    errno = EINTR;
    char byte = 0;
    EXPECT_THROW(client.receiveBytes(&byte, 1), Poco::Net::SSLConnectionUnexpectedlyClosedException);
    EXPECT_EQ(ERR_peek_error(), 0UL);
}


TEST(SSLErrorQueue, BlockingConnectDoesNotAcceptTimedOutHandshake)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    EphemeralCert cert;
    auto client_context = cert.makeContext(Poco::Net::Context::CLIENT_USE);

    Poco::AutoPtr<Poco::Net::SecureStreamSocketImpl> client_impl
        = new Poco::Net::SecureStreamSocketImpl(Poco::AutoPtr<Poco::Net::StreamSocketImpl>(new ExhaustTimeoutStreamSocketImpl), client_context);
    client_impl->setBioMethod(retryBioMethod());

    /// The custom `BIO` keeps returning `WANT_READ` or `WANT_WRITE`. The first poll reports
    /// readiness but consumes the entire timeout, so a blocking handshake must not be accepted.
    /// A short timeout keeps the test fast: without one, the budget of the handshake is about 35 minutes.
    EXPECT_THROW(client_impl->connect(listener.address(), Poco::Timespan(0, 200'000)), Poco::TimeoutException);
}


TEST(SSLErrorQueue, FatalReadSkipsTLSShutdown)
{
    LiveTLSPair pair;
    pair.sendMalformedRecord();

    char byte = 0;
    EXPECT_THROW(pair.getClient().receiveBytes(&byte, 1), Poco::Net::SSLException);

    /// `shutdown` must close the transport directly. Calling `SSL_shutdown` after the fatal read
    /// would raise another SSL exception and could contaminate the thread's error queue.
    EXPECT_NO_THROW(pair.getClient().shutdown());
    EXPECT_EQ(ERR_peek_error(), 0UL);
}


TEST(SSLErrorQueue, FatalPeekSkipsTLSShutdown)
{
    LiveTLSPair pair;
    pair.sendMalformedRecord();

    auto state = DB::SocketState::Idle;
    /// `poll` can first wake for a TLS 1.3 post-handshake message. Repeat while `SSL_peek`
    /// consumes only such control records, with a total timeout of five seconds.
    for (int attempt = 0; attempt < 50 && state == DB::SocketState::Idle; ++attempt)
    {
        if (pair.getClient().poll(Poco::Timespan(0, 100'000), Poco::Net::Socket::SELECT_READ))
            state = DB::getSocketState(pair.getClient());
    }
    EXPECT_EQ(state, DB::SocketState::Closed);
    EXPECT_EQ(ERR_peek_error(), 0UL);

    /// The diagnostic `SSL_peek` saw a fatal TLS error, so `shutdown` must close the transport
    /// directly instead of attempting the forbidden `SSL_shutdown` operation.
    EXPECT_NO_THROW(pair.getClient().shutdown());
    EXPECT_EQ(ERR_peek_error(), 0UL);
}

#endif
