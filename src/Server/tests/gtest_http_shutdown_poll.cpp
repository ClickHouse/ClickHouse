#include <gtest/gtest.h>

#include <Poco/Net/HTTPServerSession.h>
#include <Poco/Net/StreamSocketImpl.h>

#include <sys/socket.h>

TEST(HTTPServerSession, ShutdownPollInterval)
{
    int sockets[2];
    const int rc = ::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets);
    ASSERT_EQ(rc, 0);
    Poco::Net::StreamSocket client(new Poco::Net::StreamSocketImpl(sockets[0]));
    Poco::Net::StreamSocket server(new Poco::Net::StreamSocketImpl(sockets[1]));

    Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
    params->setTimeout(Poco::Timespan(0, 100000));
    params->setShutdownPollInterval(Poco::Timespan(0, 20000));
    Poco::Net::HTTPServerSession session(server, params);

    /// Stop on the second check, after a single poll interval.
    size_t checks = 0;
    session.setStopCallback([&]
    {
        ++checks;
        return checks == 2;
    });
    EXPECT_FALSE(session.hasMoreRequests());
    EXPECT_EQ(checks, 2u);

    /// Preserve the nonblocking poll for a zero keep-alive timeout.
    session.setKeepAliveTimeout(Poco::Timespan(0));
    ASSERT_EQ(client.sendBytes("x", 1), 1);
    EXPECT_TRUE(session.hasMoreRequests());
}

TEST(HTTPServerSession, ZeroShutdownPollIntervalDisablesChecks)
{
    int sockets[2];
    const int rc = ::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets);
    ASSERT_EQ(rc, 0);
    Poco::Net::StreamSocket client(new Poco::Net::StreamSocketImpl(sockets[0]));
    Poco::Net::StreamSocket server(new Poco::Net::StreamSocketImpl(sockets[1]));

    Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
    params->setShutdownPollInterval(Poco::Timespan(0));
    Poco::Net::HTTPServerSession session(server, params);
    session.setStopCallback([]
    {
        ADD_FAILURE() << "Periodic checks are disabled";
        return true;
    });

    ASSERT_EQ(client.sendBytes("x", 1), 1);
    ASSERT_TRUE(session.hasMoreRequests());
    char byte{};
    ASSERT_EQ(server.receiveBytes(&byte, 1), 1);
    ASSERT_EQ(client.sendBytes("y", 1), 1);
    EXPECT_TRUE(session.hasMoreRequests());
}
