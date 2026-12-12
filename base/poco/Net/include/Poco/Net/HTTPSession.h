//
// HTTPSession.h
//
// Library: Net
// Package: HTTP
// Module:  HTTPSession
//
// Definition of the HTTPSession class.
//
// Copyright (c) 2005-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Net_HTTPSession_INCLUDED
#define Net_HTTPSession_INCLUDED


#include <ios>
#include <memory>
#include <functional>
#include "Poco/Any.h"
#include "Poco/Buffer.h"
#include "Poco/Exception.h"
#include "Poco/Net/Net.h"
#include "Poco/Net/StreamSocket.h"
#include "Poco/Timespan.h"
#include "Poco/Net/Throttler.h"


namespace Poco
{
namespace Net
{


    class IHTTPSessionDataHooks
    /// Interface to control stream of data bytes being sent or received though socket by HTTPSession
    /// It allows to monitor, throttle and schedule data streams with syscall granulatrity
    {
    public:
        virtual ~IHTTPSessionDataHooks() = default;

        virtual void atStart(int bytes) = 0;
        /// Called before sending/receiving data `bytes` to/from socket.

        virtual void atFinish(int bytes) = 0;
        /// Called when sending/receiving of data `bytes` is successfully finished.

        virtual void atFail() = 0;
        /// If an error occurred during send/receive `fail()` is called instead of `finish()`.

        virtual void atUnrequested(int /*bytes*/) { }
        /// Called after `bytes` were received without `atStart`, where the caller must not wait: the hooks
        /// may account them, but must never block.
    };


    using HTTPSessionDataHooksPtr = std::shared_ptr<IHTTPSessionDataHooks>;


    class Net_API HTTPSession
    /// HTTPSession implements basic HTTP session management
    /// for both HTTP clients and HTTP servers.
    ///
    /// HTTPSession implements buffering for HTTP connections, as well
    /// as specific support for the various HTTP stream classes.
    ///
    /// This class can not be instantiated. HTTPClientSession or
    /// HTTPServerSession must be used instead.
    {
    public:
        void setKeepAlive(bool keepAlive);
        /// Sets the keep-alive flag for this session.
        ///
        /// If the keep-alive flag is enabled, persistent
        /// HTTP/1.1 connections are supported.

        bool getKeepAlive() const;
        /// Returns the value of the keep-alive flag for
        /// this session.

        void setTimeout(const Poco::Timespan & timeout);
        /// Sets the timeout for the HTTP session.

        void
        setTimeout(const Poco::Timespan & connectionTimeout, const Poco::Timespan & sendTimeout, const Poco::Timespan & receiveTimeout);
        /// Sets different timeouts for the HTTP session.

        void setReceiveThrottler(const ThrottlerPtr & throttler = {});
        /// Sets the throttler that is used to limit the speed of data received through the socket.

        void setSendThrottler(const ThrottlerPtr & throttler = {});
        /// Sets the throttler that is used to limit the speed of data sent through the socket.

        Poco::Timespan getTimeout() const;
        /// Returns the timeout for the HTTP session.

        Poco::Timespan getConnectionTimeout() const;
        /// Returns connection timeout for the HTTP session.

        Poco::Timespan getSendTimeout() const;
        /// Returns send timeout for the HTTP session.

        Poco::Timespan getReceiveTimeout() const;
        /// Returns receive timeout for the HTTP session.

        void setSendDataHooks(const HTTPSessionDataHooksPtr & sendDataHooks = {});
        /// Sets data hooks that will be called around every blocking write to the socket, and once for every
        /// `SendNowScope`.

        void setReceiveDataHooks(const HTTPSessionDataHooksPtr & receiveDataHooks = {});
        /// Sets data hooks that will be called on every receive from the socket.

        bool connected() const;
        /// Returns true if the underlying socket is connected.

        virtual void abort();
        /// Aborts a session in progress by shutting down
        /// and closing the underlying socket.

        const Poco::Exception * networkException() const;
        /// If sending or receiving data over the underlying
        /// socket connection resulted in an exception, a
        /// pointer to this exception is returned.
        ///
        /// Otherwise, NULL is returned.

        void attachSessionData(const Poco::Any & data);
        /// Allows to attach an application-specific data
        /// item to the session.
        ///
        /// On the server side, this can be used to manage
        /// data that must be maintained over the entire
        /// lifetime of a persistent connection (that is,
        /// multiple requests sent over the same connection).

        const Poco::Any & sessionData() const;
        /// Returns the data attached with attachSessionData(),
        /// or an empty Poco::Any if no user data has been
        /// attached.

        enum
        {
            HTTP_PORT = 80
        };

        StreamSocket detachSocket();
        /// Detaches the socket from the session.
        ///
        /// The socket is returned, and a new, uninitialized socket is
        /// attached to the session.

        StreamSocket & socket();
        /// Returns a reference to the underlying socket.

        void drainBuffer(Poco::Buffer<char> & buffer);
        /// Copies all bytes remaining in the internal buffer to the
        /// given Poco::Buffer, resizing it as necessary.
        ///
        /// This is usually used together with detachSocket() to
        /// obtain any data already read from the socket, but not
        /// yet processed.

        int getCharRaw();
        /// Returns the next byte of the message, or `eof` at the end of the connection.
        ///
        /// Buffered: it refills the internal buffer from the socket when needed, so parsing a
        /// response line, a header block or a chunk header byte by byte costs one system call
        /// per buffer, not one per byte. Bytes past the parsed part stay in the buffer and are
        /// returned by the following `readRaw`.

        int readRaw(char * buffer, std::streamsize length);
        /// Reads up to `length` bytes, bypassing the iostream layer entirely.
        ///
        /// Returns the number of bytes read, which can be less than `length`,
        /// or 0 when the peer has closed the connection. Data left over in the
        /// internal buffer by header parsing is returned first, everything else
        /// is read from the socket straight into `buffer`.
        ///
        /// Intended for clients that do their own buffering (in ClickHouse, the
        /// `ReadBuffer` hierarchy) and want neither the extra copy nor the small
        /// buffer of `HTTPBasicStreamBuf`.

        int writeRaw(const char * buffer, std::streamsize length);
        /// Writes up to `length` bytes to the socket, bypassing the iostream layer.
        ///
        /// Returns the number of bytes written, which can be less than `length`,
        /// so callers have to loop. See `readRaw` for the motivation.

        void writeAllRaw(const char * buffer, std::streamsize length);
        /// Same as `writeRaw`, but loops until all `length` bytes are written.
        /// Throws `MessageException` if the socket stops accepting data.

        class SendNowScope
        /// One request to the send data hooks for data that leaves in several non-blocking sends, the waits
        /// between them included, as for one blocking write: a non-blocking send only copies data into the
        /// kernel, so a request for each of them would not limit the transfer.
        {
        public:
            SendNowScope(HTTPSession & session, int bytes);
            /// Calls `atStart(bytes)` of the send data hooks.

            ~SendNowScope();
            /// Calls `atFail` of the send data hooks, unless `finish` was called.

            SendNowScope(const SendNowScope &) = delete;
            SendNowScope & operator=(const SendNowScope &) = delete;

            [[nodiscard]] int sendNow(const char * buffer, std::streamsize length);
            /// `SocketImpl::sendNow` on the socket of the session; counts the bytes sent.

            void finish();
            /// Calls `atFinish` of the send data hooks with the bytes sent.

        private:
            HTTPSession & _session;
            HTTPSessionDataHooksPtr _hooks;
            int _sent = 0;
            bool _finished = false;
        };

        [[nodiscard]] int waitForSendOrReceive(Poco::Timespan & timeout, int mode);
        /// `SocketImpl::waitForSendOrReceive` on the socket of the session.

        [[nodiscard]] Poco::UInt64 bytesSentNow() const;
        /// `SocketImpl::bytesSentNow` of the socket of the session.

        [[noreturn]] void throwHeldSendError();
        /// Throws the held send error, and stores it in the session as a failed write does.

        int buffered() const;
        /// Returns the number of bytes in the buffer.

        int fillBuffer();
        /// Appends data from the socket to the read buffer, after moving the unread bytes to its
        /// beginning. On a socket that the caller has set to non-blocking mode, takes only what has
        /// already arrived. Returns the number of bytes added, 0 when nothing is available or the
        /// buffer is full, and -1 when the peer has closed the connection.

        [[nodiscard]] int fillBufferNow();
        /// Same as `fillBuffer`, but takes only what has already arrived, in any socket mode. It never asks
        /// the receive data hooks for permission: its caller reads inside a send request, which can hold the
        /// only slot of a resource for both directions. The bytes go to `IHTTPSessionDataHooks::atUnrequested`.

        const char * bufferedData() const { return _pCurrent; }
        /// Returns the unread bytes of the read buffer; `buffered` is their number.

        void consumeBuffered(int length) { _pCurrent += length; }
        /// Marks `length` unread bytes of the read buffer as read.

    protected:
        HTTPSession();
        /// Creates a HTTP session using an
        /// unconnected stream socket.

        HTTPSession(const StreamSocket & socket);
        /// Creates a HTTP session using the
        /// given socket. The session takes ownership
        /// of the socket and closes it when it's no
        /// longer used.

        HTTPSession(const StreamSocket & socket, bool keepAlive);
        /// Creates a HTTP session using the
        /// given socket. The session takes ownership
        /// of the socket and closes it when it's no
        /// longer used.

        virtual ~HTTPSession();
        /// Destroys the HTTPSession and closes the
        /// underlying socket.

        int get();
        /// Returns the next byte in the buffer.
        /// Reads more data from the socket if there are
        /// no bytes left in the buffer.

        int peek();
        /// Peeks at the next character in the buffer.
        /// Reads more data from the socket if there are
        /// no bytes left in the buffer.

        virtual int read(char * buffer, std::streamsize length);
        /// Reads up to length bytes.
        ///
        /// If there is data in the buffer, this data
        /// is returned. Otherwise, data is read from
        /// the socket to avoid unnecessary buffering.

        virtual int write(const char * buffer, std::streamsize length);
        /// Writes data to the socket.

        int receive(char * buffer, int length);
        /// Reads up to length bytes.

        void refill();
        /// Refills the internal buffer.

        virtual void connect(const SocketAddress & address);
        /// Connects the underlying socket to the given address
        /// and sets the socket's receive timeout.

        void attachSocket(const StreamSocket & socket);
        /// Attaches a socket to the session, replacing the
        /// previously attached socket.

        void close();
        /// Closes the underlying socket.

        void setException(const Poco::Exception & exc);
        /// Stores a clone of the exception.

        void clearException();
        /// Clears the stored exception.

    private:
        enum
        {
            HTTP_DEFAULT_TIMEOUT = 60000000,
            HTTP_DEFAULT_CONNECTION_TIMEOUT = 30000000
        };

        HTTPSession(const HTTPSession &);
        HTTPSession & operator=(const HTTPSession &);

        [[nodiscard]] int sendNow(const char * buffer, std::streamsize length);
        /// `SocketImpl::sendNow`, for `SendNowScope`, which calls the send data hooks around the whole transfer.

        int prepareBufferSpace();
        /// Creates the read buffer, or moves its unread bytes to its beginning. Returns its free space.

        StreamSocket _socket;
        std::unique_ptr<char[]> _pBuffer;
        char * _pCurrent;
        char * _pEnd;
        bool _keepAlive;
        Poco::Timespan _connectionTimeout;
        Poco::Timespan _receiveTimeout;
        Poco::Timespan _sendTimeout;
        ThrottlerPtr _receiveThrottler;
        ThrottlerPtr _sendThrottler;
        Poco::Exception * _pException;
        Poco::Any _data;

        // Data hooks
        HTTPSessionDataHooksPtr _sendDataHooks;
        HTTPSessionDataHooksPtr _receiveDataHooks;

        friend class HTTPStreamBuf;
        friend class HTTPHeaderStreamBuf;
        friend class HTTPFixedLengthStreamBuf;
        friend class HTTPChunkedStreamBuf;
    };


    //
    // inlines
    //
    inline bool HTTPSession::getKeepAlive() const
    {
        return _keepAlive;
    }

    inline Poco::Timespan HTTPSession::getTimeout() const
    {
        return _receiveTimeout;
    }

    inline Poco::Timespan HTTPSession::getConnectionTimeout() const
    {
        return _connectionTimeout;
    }

    inline Poco::Timespan HTTPSession::getSendTimeout() const
    {
        return _sendTimeout;
    }

    inline Poco::Timespan HTTPSession::getReceiveTimeout() const
    {
        return _receiveTimeout;
    }

    inline void HTTPSession::setSendDataHooks(const HTTPSessionDataHooksPtr & sendDataHooks)
    {
        _sendDataHooks = sendDataHooks;
    }

    inline void HTTPSession::setReceiveDataHooks(const HTTPSessionDataHooksPtr & receiveDataHooks)
    {
        _receiveDataHooks = receiveDataHooks;
    }

    inline StreamSocket & HTTPSession::socket()
    {
        return _socket;
    }


    inline const Poco::Exception * HTTPSession::networkException() const
    {
        return _pException;
    }


    inline int HTTPSession::buffered() const
    {
        return static_cast<int>(_pEnd - _pCurrent);
    }


    inline const Poco::Any & HTTPSession::sessionData() const
    {
        return _data;
    }


}
} // namespace Poco::Net


#endif // Net_HTTPSession_INCLUDED
