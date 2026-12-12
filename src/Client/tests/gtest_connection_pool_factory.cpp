#include <gtest/gtest.h>

#include <Client/ConnectionPool.h>

using namespace DB;

namespace
{

/// A pool connects lazily, so no server is needed.
ConnectionPoolPtr getPool(bool send_client_certificate)
{
    return ConnectionPoolFactory::instance().get(
        /* max_connections= */ 1,
        "gtest-connection-pool-factory",
        9440,
        "default",
        "user",
        /* password= */ "",
        "notchunked",
        "notchunked",
        /* quota_key= */ "",
        /* cluster= */ "",
        /* cluster_secret= */ "",
        "client",
        Protocol::Compression::Enable,
        Protocol::Secure::Enable,
        /* bind_host= */ "",
        Priority{1},
        send_client_certificate);
}

ConnectionPoolFactory::Key makeKey(bool send_client_certificate)
{
    return ConnectionPoolFactory::Key{
        1, "host", 9440, "default", "user", SecretString(), "notchunked", "notchunked", "", "", SecretString(), "client",
        Protocol::Compression::Enable, Protocol::Secure::Enable, "", Priority{1}, send_client_certificate};
}

}

TEST(ConnectionPoolFactory, PoolsDifferingOnlyInClientCertificateAreNotShared)
{
    auto with_certificate = getPool(/* send_client_certificate= */ true);
    auto without_certificate = getPool(/* send_client_certificate= */ false);

    EXPECT_NE(with_certificate.get(), without_certificate.get());
    EXPECT_EQ(with_certificate.get(), getPool(/* send_client_certificate= */ true).get());
    EXPECT_EQ(without_certificate.get(), getPool(/* send_client_certificate= */ false).get());
}

TEST(ConnectionPoolFactory, KeysDifferingOnlyInClientCertificateAreNotEqual)
{
    EXPECT_FALSE(makeKey(true) == makeKey(false));
    EXPECT_TRUE(makeKey(false) == makeKey(false));
    EXPECT_NE(ConnectionPoolFactory::KeyHash{}(makeKey(true)), ConnectionPoolFactory::KeyHash{}(makeKey(false)));
}
