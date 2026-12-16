//
// HTTPClientBody.h
//
// Library: Net
// Package: HTTPClient
// Module:  HTTPClientBody
//
// Definition of the HTTPRequestBodyWriter and HTTPResponseBodyReader classes.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Net_HTTPClientBody_INCLUDED
#define Net_HTTPClientBody_INCLUDED


#include <cstddef>
#include <string>
#include "Poco/Net/HTTPClientSession.h"
#include "Poco/Net/Net.h"
#include "Poco/Types.h"


namespace Poco
{
namespace Net
{


    class Net_API HTTPRequestBodyWriter
    /// Writes the body of a HTTP request to the socket of a session, with the framing
    /// that HTTPClientSession::sendRequestHeaders() chose for it: a fixed length,
    /// chunked transfer encoding, or the end of the connection.
    ///
    /// It is for the code that cannot use the IO of ClickHouse, which has
    /// `HTTPRequestBodyWriteBuffer` for the same purpose.
    {
    public:
        HTTPRequestBodyWriter(HTTPClientSession & session, const HTTPClientSession::BodyInfo & body);
        /// Creates the writer of the body of the request whose headers the session has sent.

        void write(const char * buffer, std::size_t length);
        /// Sends a part of the body, all of it.
        ///
        /// Throws MessageException for a request without a body,
        /// and for a body that gets longer than its Content-Length.

        void finish();
        /// Ends the body: sends the last chunk of a chunked body, and tells the session
        /// whether the request is complete, see HTTPClientSession::isRequestBodyComplete().
        ///
        /// A body shorter than its Content-Length leaves the request incomplete. So does
        /// a body that ends with the connection: its sending side is shut down here,
        /// unless the session is a persistent one.

    private:
        void send(const char * buffer, std::size_t length);

        HTTPClientSession & _session;
        const HTTPClientSession::BodyEncoding _encoding;
        const Poco::UInt64 _length;
        Poco::UInt64 _count = 0;
        std::string _chunk;
    };


    class Net_API HTTPResponseBodyReader
    /// Reads the body of a HTTP response from the socket of a session, with the framing
    /// that HTTPClientSession::receiveResponseHeaders() found in the header: a fixed length,
    /// chunked transfer encoding, or the end of the connection.
    ///
    /// When the body has been read to the end, this is reported to the session,
    /// see HTTPClientSession::isResponseBodyComplete().
    ///
    /// It is for the code that cannot use the IO of ClickHouse, which has
    /// `HTTPResponseReadBuffer` for the same purpose.
    {
    public:
        HTTPResponseBodyReader(HTTPClientSession & session, const HTTPClientSession::BodyInfo & body);
        /// Creates the reader of the body of the response whose headers the session has received.

        std::size_t read(char * buffer, std::size_t length);
        /// Reads up to length bytes of the body with one read from the socket,
        /// or from the data that the session has buffered.
        ///
        /// Returns the number of bytes read, which is 0 only at the end of the body.
        /// Throws MessageException if the connection ends before the body does,
        /// or if the chunked encoding is malformed.

        bool complete() const;
        /// Returns true if the body has been read to the end. For a chunked body this
        /// includes its last chunk, which is read by the read() that returns 0.
        /// A body that ends with the connection is never complete: there is no way
        /// to tell its end from a truncated transfer.

    private:
        std::size_t readChunked(char * buffer, std::size_t length);
        Poco::UInt64 readChunkLength();
        void skipCRLF();
        void setComplete();

        HTTPClientSession & _session;
        const HTTPClientSession::BodyEncoding _encoding;
        const Poco::UInt64 _length;
        Poco::UInt64 _count = 0;
        Poco::UInt64 _chunk = 0;
        bool _lastChunk = false;
        bool _complete = false;
    };


    //
    // inlines
    //
    inline bool HTTPResponseBodyReader::complete() const
    {
        return _complete;
    }


}
} // namespace Poco::Net


#endif // Net_HTTPClientBody_INCLUDED
