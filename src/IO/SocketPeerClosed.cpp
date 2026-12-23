#include <IO/SocketPeerClosed.h>
#include <IO/ScopedNonBlocking.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Net/SocketImpl.h>

#include <Common/ServerOwnedMemory.h>
#include <Common/Socket.h>

#if USE_SSL
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#endif

namespace DB
{

SocketState getSocketState(Socket socket)
{
    if (!socket.isValid())
        return SocketState::Closed;

    char c = 0;
    const Int64 res = socket.peek(&c, 1);

    if (res > 0)
        return SocketState::DataPending;    /// Bytes are waiting to be read; the peer is alive.
    if (res == 0)
        return SocketState::Closed;         /// Orderly shutdown: the peer sent a FIN, the next read would return EOF.

    /// res < 0
    if (Socket::isWouldBlock(Socket::lastError()))
        return SocketState::Idle;           /// Nothing to read and no FIN: a healthy idle connection.
    return SocketState::Closed;             /// Any other error (e.g. ECONNRESET): treat as closed/broken.
}

#if USE_SSL

namespace
{

struct SSLSocketStateResult
{
    SocketState state;
    bool fatal_error;
};

SSLSocketStateResult getSSLSocketStateImpl(ssl_st * ssl)
{
    /// `SSL_peek` decrypts just enough of the pending records to tell real application data and
    /// harmless post-handshake messages (session tickets, `KeyUpdate`) apart from a `close_notify`.
    /// It does not consume application data. The socket is non-blocking, so this never blocks.
    ///
    /// The error queue must be empty before the call for `SSL_get_error` to be meaningful.
    ERR_clear_error();
    char c = 0;
    int res = 0;
    {
        /// The TLS state that `SSL_peek` reads into belongs to the socket, as in `SecureSocketImpl`.
        ServerOwnedMemoryScope server_owned;
        res = SSL_peek(ssl, &c, 1);
    }
    SSLSocketStateResult result{SocketState::Closed, false};
    if (res > 0)
    {
        result = {SocketState::DataPending, false}; /// Application data is waiting to be read; the peer is alive.
    }
    else
    {
        switch (SSL_get_error(ssl, res))
        {
            case SSL_ERROR_WANT_READ:  [[fallthrough]];
            case SSL_ERROR_WANT_WRITE:
                /// `SSL_peek` found no complete application-data record, but that alone does not prove
                /// the connection is idle: the bytes of a record that has only partially arrived (e.g.
                /// the first fragment of a queued response) are buffered inside the SSL object too, and
                /// look identical from here - both end in `SSL_ERROR_WANT_READ`. `SSL_has_pending`
                /// reports on that internal buffer regardless of whether the record is complete, so a
                /// session ticket / `KeyUpdate` that was fully consumed reads as idle (nothing left
                /// buffered), while a partial record correctly reads as pending.
                result = {SSL_has_pending(ssl) ? SocketState::DataPending : SocketState::Idle, false};
                break;
            case SSL_ERROR_ZERO_RETURN:
                result = {SocketState::Closed, false}; /// The peer sent `close_notify`: an orderly TLS shutdown.
                break;
            case SSL_ERROR_SYSCALL: [[fallthrough]];
            case SSL_ERROR_SSL:
                /// A FIN without `close_notify` or a protocol error is fatal. OpenSSL forbids
                /// `SSL_shutdown` afterwards.
                result = {SocketState::Closed, true};
                break;
            default:
                /// Any other unexpected result is treated as closed/broken, but only
                /// `SSL_ERROR_SYSCALL` and `SSL_ERROR_SSL` make the connection fatal.
                result = {SocketState::Closed, false};
                break;
        }
    }

    /// Do not leak errors from this diagnostic probe into subsequent operations on this thread.
    ERR_clear_error();
    return result;
}

}

SocketState getSSLSocketState(ssl_st * ssl)
{
    return getSSLSocketStateImpl(ssl).state;
}

#endif

SocketState getSocketState(const Poco::Net::StreamSocket & socket)
{
#if USE_SSL
    if (auto * secure = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(socket.impl()))
    {
        /// A connected secure socket has a live `SSL` object; the null case (handshake not yet
        /// performed) has no TLS state to inspect, so fall back to the raw file-descriptor check.
        if (auto * ssl = secure->ssl())
        {
            /// Non-blocking, so that `SSL_peek` on an idle pooled connection can never block.
            ScopedNonBlocking non_blocking(*secure);
            auto result = getSSLSocketStateImpl(ssl);
            if (result.fatal_error)
                secure->markFatalError();
            return result.state;
        }
    }
#endif
    return getSocketState(Socket(socket.impl()->sockfd()));
}

bool isSocketPeerClosed(Socket socket)
{
    return getSocketState(socket) == SocketState::Closed;
}

bool isSocketPeerClosed(const Poco::Net::StreamSocket & socket)
{
    return getSocketState(socket) == SocketState::Closed;
}

#if USE_SSL

bool isSSLPeerClosed(ssl_st * ssl)
{
    return getSSLSocketState(ssl) == SocketState::Closed;
}

#endif

}
