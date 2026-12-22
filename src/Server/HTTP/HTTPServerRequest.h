#pragma once

#include <Interpreters/Context_fwd.h>
#include <IO/ReadBuffer.h>
#include <Server/HTTP/HTTPRequest.h>
#include <Server/HTTP/HTTPContext.h>
#include <Common/StackTrace.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <config.h>

#include <Poco/Net/HTTPServerSession.h>
#include <Poco/Net/StreamSocket.h>

#include <memory>
#include <mutex>

namespace DB
{

class X509Certificate;
class HTTPServerResponse;
class ReadBufferFromPocoSocket;
struct HTTPConnectionRegistration;
struct TLSConnectionParameters;

class HTTPServerRequest : public HTTPRequest
{
public:
    HTTPServerRequest(HTTPContextPtr context, HTTPServerResponse & response, Poco::Net::HTTPServerSession & session, const ProfileEvents::Event & read_event = ProfileEvents::end());

    /// FIXME: it's a little bit inconvenient interface. The rationale is that all other ReadBuffer's wrap each other
    ///        via unique_ptr - but we can't inherit HTTPServerRequest from ReadBuffer and pass it around,
    ///        since we also need it in other places.

    /// Returns the input stream for reading the request body.
    ReadBufferPtr getStream()
    {
        std::lock_guard lock(get_stream_mutex);
        poco_check_ptr(stream);
        LOG_TEST(getLogger("HTTPServerRequest"), "Returning request input stream with ref count {}", stream.use_count());
        return stream;
    }

    bool checkPeerConnected() const;

    bool isSecure() const { return secure; }

    /// Returns the client's address.
    const Poco::Net::SocketAddress & clientAddress() const { return client_address; }

    /// Returns the server's address.
    const Poco::Net::SocketAddress & serverAddress() const { return server_address; }

#if USE_SSL
    bool havePeerCertificate() const;
    X509Certificate peerCertificate() const;
#endif

    /// The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS
    /// handshake of this connection. Empty if the connection is not secure or the client sent no SNI.
    std::string getTLSServerNameIndication() const;

    /// The TLS protocol version, cipher suite and key exchange group negotiated on this connection.
    /// Empty if the connection is not secure.
    TLSConnectionParameters getTLSConnectionParameters() const;

    bool canKeepAlive() const
    {
        std::lock_guard lock(get_stream_mutex);

        if (!stream)
            return true;

        if (!stream_is_bounded)
            return false;

        if (stream.use_count() > 1)
        {
            LOG_ERROR(getLogger("HTTPServerRequest"), "Request stream is shared by multiple threads. HTTP keep alive is not possible. Use count {}", stream.use_count());
            return false;
        }
        else
        {
            LOG_TEST(getLogger("HTTPServerRequest"), "Request stream is not shared, can keep alive connection");
        }

        /// only this instance possesses the stream it is safe to read from it
        return !stream->isCanceled() && stream->eof();
    }

    std::string toStringForLogging() const;

    /// The registration of the connection of this request in `system.connections`.
    /// On a keep-alive connection, the registration stays after this request.
    /// Null if `HTTPServerConnection` does not serve the request.
    HTTPConnectionRegistration * getConnectionRegistration() const { return connection_registration; }
    void setConnectionRegistration(HTTPConnectionRegistration * connection_registration_) { connection_registration = connection_registration_; }

private:
    const size_t max_uri_size;
    const size_t max_fields_number;
    const size_t max_field_name_size;
    const size_t max_field_value_size;
    const size_t max_request_header_size;

    mutable std::mutex get_stream_mutex;
    ReadBufferPtr stream TSA_GUARDED_BY(get_stream_mutex);
    Poco::Net::StreamSocket socket;
    Poco::Net::SocketAddress client_address;
    Poco::Net::SocketAddress server_address;

    bool stream_is_bounded = false;
    bool secure;

    HTTPConnectionRegistration * connection_registration = nullptr;

    void readRequest(ReadBuffer & in);
};

}
