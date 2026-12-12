//
// SecureSocketImpl.h
//
// Library: NetSSL_OpenSSL
// Package: SSLSockets
// Module:  SecureSocketImpl
//
// Definition of the SecureSocketImpl class.
//
// Copyright (c) 2006-2010, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef NetSSL_SecureSocketImpl_INCLUDED
#define NetSSL_SecureSocketImpl_INCLUDED


#include <openssl/bio.h>
#include <openssl/ssl.h>

#include "Poco/Net/Context.h"
#include "Poco/Net/NetSSL.h"
#include "Poco/Net/Session.h"
#include "Poco/Net/SocketImpl.h"

#include <memory>
#include <mutex>
#include <optional>

namespace Poco
{
namespace Net
{


    class NonBlockingFilterBIO;


    class HostEntry;


    class NetSSL_API SecureSocketImpl
    /// The SocketImpl for SecureStreamSocket.
    {
    public:
        SecureSocketImpl(Poco::AutoPtr<SocketImpl> pSocketImpl, Context::Ptr pContext);
        /// Creates the SecureSocketImpl using an already
        /// connected stream socket.

        virtual ~SecureSocketImpl();
        /// Destroys the SecureSocketImpl.

        SocketImpl * acceptConnection(SocketAddress & clientAddr);
        /// Get the next completed connection from the
        /// socket's completed connection queue.
        ///
        /// If the queue is empty, waits until a connection
        /// request completes.
        ///
        /// Returns a new SSL socket for the connection
        /// with the client.
        ///
        /// The client socket's address is returned in clientAddr.

        void connect(const SocketAddress & address, bool performHandshake);
        /// Initializes the socket and establishes a secure connection to
        /// the TCP server at the given address.
        ///
        /// If performHandshake is true, the SSL handshake is performed immediately
        /// after establishing the connection. Otherwise, the handshake is performed
        /// the first time sendBytes(), receiveBytes() or completeHandshake() is called.

        void connect(const SocketAddress & address, const Poco::Timespan & timeout, bool performHandshake);
        /// Initializes the socket, sets the socket timeout and
        /// establishes a secure connection to the TCP server at the given address.
        ///
        /// If performHandshake is true, the SSL handshake is performed immediately
        /// after establishing the connection. Otherwise, the handshake is performed
        /// the first time sendBytes(), receiveBytes() or completeHandshake() is called.

        void connectNB(const SocketAddress & address);
        /// Initializes the socket and establishes a secure connection to
        /// the TCP server at the given address. Prior to opening the
        /// connection the socket is set to nonblocking mode.

        void bind(const SocketAddress & address, bool reuseAddress = false, bool reusePort = false);
        /// Bind a local address to the socket.
        ///
        /// This is usually only done when establishing a server
        /// socket. SSL clients should not bind a socket to a
        /// specific address.
        ///
        /// If reuseAddress is true, sets the SO_REUSEADDR
        /// socket option.

        void listen(int backlog = 64);
        /// Puts the socket into listening state.
        ///
        /// The socket becomes a passive socket that
        /// can accept incoming connection requests.
        ///
        /// The backlog argument specifies the maximum
        /// number of connections that can be queued
        /// for this socket.

        void shutdown();
        /// Shuts down the connection by attempting
        /// an orderly SSL shutdown, then actually
        /// shutting down the TCP connection.

        void close();
        /// Close the socket.

        void abort();
        /// Aborts the connection by closing the
        /// underlying TCP connection. No orderly SSL shutdown
        /// is performed.

        int sendBytes(const void * buffer, int length, int flags = 0);
        /// Sends the contents of the given buffer through
        /// the socket. Any specified flags are ignored.
        ///
        /// Returns the number of bytes sent, which may be
        /// less than the number of bytes specified.

        int receiveBytes(void * buffer, int length, int flags = 0);
        /// Receives data from the socket and stores it
        /// in buffer. Up to length bytes are received.
        ///
        /// Returns the number of bytes received.

        int available() const;
        /// Returns the number of bytes available from the
        /// SSL buffer for immediate reading.

        int completeHandshake();
        /// Completes the SSL handshake.
        ///
        /// If the SSL connection was the result of an accept(),
        /// the server-side handshake is completed, otherwise
        /// a client-side handshake is performed.

        poco_socket_t sockfd();
        /// Returns the underlying socket descriptor.

        SSL * ssl() const;
        /// Returns the underlying OpenSSL SSL object, or null if the SSL handshake
        /// has not been performed yet.
        ///
        /// The object is normally guarded by the socket's mutex; a caller that uses it
        /// directly must ensure the socket is not accessed concurrently.

        void markFatalError();
        /// Records that an external operation on the underlying `SSL` object failed fatally.
        /// An orderly SSL shutdown must not be attempted afterwards.

        X509 * peerCertificate() const;
        /// Returns the peer's certificate.

        Context::Ptr context() const;
        /// Returns the SSL context used for this socket.

        void verifyPeerCertificate();
        /// Performs post-connect (or post-accept) peer certificate validation,
        /// using the peer host name set with setPeerHostName(), or the peer's
        /// IP address string if no peer host name has been set.

        void verifyPeerCertificate(const std::string & hostName);
        /// Performs post-connect (or post-accept) peer certificate validation
        /// using the given peer host name.

        void setPeerHostName(const std::string & hostName);
        /// Sets the peer host name for certificate validation purposes.

        const std::string & getPeerHostName() const;
        /// Returns the peer host name.

        std::string getServerNameIndication() const;
        /// Returns the host name of the Server Name Indication (SNI) extension of this connection.
        ///
        /// On a server-side socket this is the name that the client asked for in its ClientHello,
        /// or an empty string if the client sent none. It is known once the SSL handshake has been
        /// performed; before that an empty string is returned.
        ///
        /// A connection that resumes a session of TLS 1.2 or older reports the name of the handshake
        /// that established the session: OpenSSL does not take the name from a resuming ClientHello.

        Session::Ptr currentSession();
        /// Returns the SSL session of the current connection,
        /// for reuse in a future connection (if session caching
        /// is enabled).
        ///
        /// If no connection is established, returns null.

        void useSession(Session::Ptr pSession);
        /// Sets the SSL session to use for the next
        /// connection. Setting a previously saved Session
        /// object is necessary to enable session caching.
        ///
        /// To remove the currently set session, a null pointer
        /// can be given.
        ///
        /// Must be called before connect() to be effective.

        bool sessionWasReused();
        /// Returns true iff a reused session was negotiated during
        /// the handshake.

        virtual void setBlocking(bool flag);
        /// Sets the socket in blocking mode if flag is true,
        /// disables blocking mode if flag is false.

        virtual bool getBlocking() const;
        /// Returns the blocking mode of the socket.
        /// This method will only work if the blocking modes of
        /// the socket are changed via the setBlocking method!

        bool needHandshake() const { return _needHandshake; }
        /// Returns true while the handshake is still owed, so that a caller
        /// can tell that any I/O it starts would run the handshake first.

        [[nodiscard]] int waitForSendOrReceive(Poco::Timespan & timeout, int mode);
        [[nodiscard]] int sendNow(const void * buffer, int length);
        [[nodiscard]] int receiveNow(void * buffer, int length);
        [[noreturn]] void throwHeldSendError();
        [[nodiscard]] Poco::UInt64 bytesSentNow() const;
        /// The non-blocking calls of `SocketImpl` after the handshake; the first call installs a
        /// `NonBlockingFilterBIO`. `sendNow` writes one record at a time, only into an empty queue.
        /// The wait also reports data that OpenSSL has decrypted (`SSL_pending`). The wait and a
        /// blocking receive send the queued bytes while they wait for data. `bytesSentNow` is the
        /// count of the transport socket, to which the filter sends.


        void setBioMethod(const BIO_METHOD * method);
        /// Optionally inject a custom BIO_METHOD for the SSL transport BIO.
        /// Has no effect once the SSL handshake has been initiated (i.e. once
        /// any I/O has happened). If never called, `BIO_s_socket()` is used.

        struct RecursiveMutex
        {
            virtual ~RecursiveMutex() = default;
            virtual void lock() = 0;
            virtual void unlock() = 0;
        };

        void setMutex(std::unique_ptr<RecursiveMutex> mutex);
        /// Replace the lock guarding SSL operations.

        void setIndependentReadWrite(bool flag);
        /// Let `receiveBytes` and `sendBytes` progress independently when two callers use the
        /// socket concurrently, one reading and one writing, as a full-duplex relay does.
        /// When set, the lock guarding SSL operations is not held while `receiveBytes` or
        /// `sendBytes` waits for the socket to become readable, so a pending read does
        /// not block a write (a wait for writability keeps the lock, as OpenSSL requires), and each operation is bounded by its own timeout (the receive timeout
        /// for reads, the send timeout for writes) instead of the larger of the two. A zero timeout
        /// means no timeout at all for that operation.
        /// The caller must not close the socket while another caller is reading or writing.

        void setPeerIsLocalHost(bool flag);
        /// Tell whether the peer is the local host, as known by the caller from the address it
        /// connected to. When set, the relaxed certificate verification uses it instead of
        /// `isLocalHost`, which resolves the peer host name with a blocking DNS lookup.


    protected:
        int completeHandshakeImpl(bool verifyPeer);
        /// Completes the SSL handshake, and, if verifyPeer is true, validates the
        /// peer certificate as a part of the same handshake, so that a validation
        /// failure is accounted as a handshake failure.

        void acceptSSL();
        /// Assume per-object mutex is locked.
        /// Performs a server-side SSL handshake and certificate verification.

        void connectSSL(bool performHandshake);
        /// Performs a client-side SSL handshake and establishes a secure
        /// connection over an already existing TCP connection.

        long verifyPeerCertificateImpl(const std::string & hostName);
        /// Performs post-connect (or post-accept) peer certificate validation.

        static bool isLocalHost(const std::string & hostName);
        /// Returns true iff the given host name is the local host
        /// (either "localhost" or "127.0.0.1").

        std::unique_lock<RecursiveMutex> * unlockWhileWaitingFor(int sslError, std::unique_lock<RecursiveMutex> & lock) const;
        /// The lock to release while waiting to retry an operation that failed with sslError, if any.

        bool mustRetry(
            int rc, int sslError, int socketError, Poco::Timespan & remaining_time,
            std::unique_lock<RecursiveMutex> * unlockWhileWaiting = nullptr, bool unbounded = false);
        /// Returns true if the last operation should be retried,
        /// otherwise false.
        ///
        /// If unlockWhileWaiting is given, it is unlocked during the wait and locked again after it.
        /// If unbounded is true, the wait never times out.
        ///
        /// In case of an SSL_ERROR_WANT_READ error, and if the socket is
        /// blocking, waits for the underlying socket to become readable.
        ///
        /// In case of an SSL_ERROR_WANT_WRITE error, and if the socket is
        /// blocking, waits for the underlying socket to become writable.
        ///
        /// Can also throw a Poco::TimeoutException if the socket does
        /// not become readable or writable within the sockets
        /// receive or send timeout.

        /// Whether waiting for the peer is this class's job rather than the caller's.
        bool waitHere() const { return _drivingHandshake || _pSocket->getBlocking(); }

        /// Makes the socket non-blocking for one handshake, so that OpenSSL yields instead of
        /// reading in its own loop, and restores the mode afterwards. A socket that does its
        /// own waiting is left alone.
        class HandshakeDriver
        {
        public:
            explicit HandshakeDriver(SecureSocketImpl & impl_);
            ~HandshakeDriver();

        private:
            SecureSocketImpl & impl;
            const bool drives;
        };

        int handleError(int rc, int sslError, int socketError, unsigned long errorCode);
        /// Handles an SSL error by throwing an appropriate exception.

        void reset();
        /// Prepares the socket for re-use.
        ///
        /// After closing and resetting a socket, the socket can
        /// be used for a new connection.
        ///
        /// Note that simply closing a socket is not sufficient
        /// to be able to re-use it again.

    private:
        SecureSocketImpl(const SecureSocketImpl &);
        SecureSocketImpl & operator=(const SecureSocketImpl &);

        const BIO_METHOD * getBioMethod() const;
        /// Returns the BIO_METHOD to use for the SSL transport BIO.
        /// Falls back to `BIO_s_socket()` when no custom method was set via `setBioMethod`.

        struct StdRecursiveMutex final : RecursiveMutex
        {
            void lock() override { _m.lock(); }
            void unlock() override { _m.unlock(); }
            std::recursive_mutex _m;
        };

        using ScopedLock = std::lock_guard<RecursiveMutex>;

        mutable std::unique_ptr<RecursiveMutex> _mutex{std::make_unique<StdRecursiveMutex>()};
        SSL * _pSSL; // GUARDED_BY _mutex
        Poco::AutoPtr<SocketImpl> _pSocket;
        Context::Ptr _pContext;
        bool _needHandshake;
        bool _fatalError;
        bool _pendingWrite = false;
        /// Whether the last `SSL_write` returned `SSL_ERROR_WANT_WRITE`. OpenSSL keeps that record pending
        /// until `SSL_write` is retried, even after other operations change what `SSL_get_error` reports.
        bool _drivingHandshake = false;
        /// Set while completeHandshakeImpl runs the handshake on a socket it made non-blocking, so
        /// that waiting for the peer stays this class's job rather than the caller's.
        bool _independentReadWrite = false;
        /// See `setIndependentReadWrite`.
        std::optional<bool> _peerIsLocalHost;
        /// See `setPeerIsLocalHost`.
        std::string _peerHostName;
        Session::Ptr _pSession;
        const BIO_METHOD * _bioMethod = nullptr;
        /// Contract: when set, store the `SocketImpl *` in the BIO's data.

        friend class SecureStreamSocketImpl;

        Poco::Timespan getMaxTimeoutOrLimit();
        //// Return max(send, receive) if non zero, otherwise maximum timeout

        static Poco::Timespan getTimeoutOrLimit(Poco::Timespan timeout);
        //// Return the timeout if non zero, otherwise maximum timeout

        NonBlockingFilterBIO & nonBlockingFilter();
        /// Installs the filter on the first call.

        bool holdsSendError() const;

        int readNow(NonBlockingFilterBIO & filter, void * buffer, int length);
        /// `SSL_read` through the filter in the non-blocking mode, without the throttler.

        NonBlockingFilterBIO * _nonBlockingFilter = nullptr;
        /// Owned by the BIO of `_pSSL`.
        int _nowWriteLength = 0;
        /// The length of an `SSL_write` of `sendNow` that wants to read: OpenSSL needs it repeated.
        /// Whether the write still needs data is `SSL_in_init`, not this length.
        bool _nowReceiveEnded = false;
    };


    //
    // inlines
    //
    inline poco_socket_t SecureSocketImpl::sockfd()
    {
        return _pSocket->sockfd();
    }


    inline SSL * SecureSocketImpl::ssl() const
    {
        return _pSSL;
    }


    inline Context::Ptr SecureSocketImpl::context() const
    {
        return _pContext;
    }


    inline const std::string & SecureSocketImpl::getPeerHostName() const
    {
        return _peerHostName;
    }


}
} // namespace Poco::Net


#endif // NetSSL_SecureSocketImpl_INCLUDED
