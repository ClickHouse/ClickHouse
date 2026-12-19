#include <gtest/gtest.h>

#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>


namespace
{

/// A listening socket that never accepts. The kernel's listen backlog
/// completes the TCP handshake, so a client can connect and write small
/// amounts of data (absorbed by the kernel send buffer) without a server
/// thread.
class PassiveListener
{
public:
    PassiveListener() : server_socket(Poco::Net::SocketAddress("127.0.0.1", 0), 1) {}

    Poco::Net::StreamSocket connect()
    {
        Poco::Net::StreamSocket sock;
        sock.connect(Poco::Net::SocketAddress("127.0.0.1", server_socket.address().port()));
        return sock;
    }

private:
    Poco::Net::ServerSocket server_socket;
};

Poco::Net::HTTPClientSession::BodyInfo bodyOfLength(Poco::UInt64 length)
{
    return {.encoding = Poco::Net::HTTPClientSession::BodyEncoding::ContentLength, .content_length = length};
}

}


/// Writing exactly Content-Length bytes should succeed.
TEST(HTTPRequestBodyWriter, WriteExactLength)
{
    PassiveListener listener;
    Poco::Net::HTTPClientSession session(listener.connect());

    Poco::Net::HTTPRequestBodyWriter writer(session, bodyOfLength(10));

    writer.write("0123456789", 10);
    writer.finish();

    ASSERT_TRUE(session.isRequestBodyComplete()) << "The request should be complete after writing exactly Content-Length bytes";
}


/// Writing more than Content-Length should throw MessageException.
TEST(HTTPRequestBodyWriter, WriteOverLengthThrows)
{
    PassiveListener listener;
    Poco::Net::HTTPClientSession session(listener.connect());

    /// Content-Length is 5, but we will try to write 10 bytes.
    Poco::Net::HTTPRequestBodyWriter writer(session, bodyOfLength(5));

    ASSERT_THROW(writer.write("0123456789", 10), Poco::Net::MessageException)
        << "Expected MessageException when writing past Content-Length";
}


/// Writing exactly Content-Length and then one more byte should throw.
TEST(HTTPRequestBodyWriter, WriteBoundaryPlusOneThrows)
{
    PassiveListener listener;
    Poco::Net::HTTPClientSession session(listener.connect());

    Poco::Net::HTTPRequestBodyWriter writer(session, bodyOfLength(5));

    writer.write("01234", 5);

    ASSERT_THROW(writer.write("5", 1), Poco::Net::MessageException)
        << "Expected MessageException when writing Content-Length + 1";
}

