#include <gtest/gtest.h>

#include "config.h"

#if USE_MYSQL

#include <mysqlxx/SSLParams.h>
#include <Poco/Exception.h>

/// The SQL surfaces validate that a credential has exactly one source where the arguments are
/// parsed, but the raw configuration of a dictionary source reaches the connection pool unvalidated,
/// so `SSLParams::validate` rejects both forms of the same credential itself.
TEST(MySQLSSLParams, PathAndContentsTogetherAreRejected)
{
    {
        mysqlxx::SSLParams params;
        params.ca_path = "/etc/ssl/certs/ca.crt";
        params.ca_pem = "not a certificate";
        EXPECT_THROW(params.validate(), Poco::Exception);
    }
    {
        mysqlxx::SSLParams params;
        params.cert_path = "/etc/ssl/certs/client.crt";
        params.cert_pem = "not a certificate";
        EXPECT_THROW(params.validate(), Poco::Exception);
    }
    {
        mysqlxx::SSLParams params;
        params.key_path = "/etc/ssl/private/client.key";
        params.key_pem = "not a key";
        EXPECT_THROW(params.validate(), Poco::Exception);
    }
}

/// A conflict of one credential is not excused by the other credentials being fine.
TEST(MySQLSSLParams, ConflictAmongValidCredentialsIsRejected)
{
    mysqlxx::SSLParams params;
    params.ca_path = "/etc/ssl/certs/ca.crt";
    params.cert_pem = "not a certificate";
    params.key_path = "/etc/ssl/private/client.key";
    params.key_pem = "not a key";
    EXPECT_THROW(params.validate(), Poco::Exception);
}

TEST(MySQLSSLParams, EachCredentialHasItsOwnSource)
{
    mysqlxx::SSLParams params;
    params.ca_path = "/etc/ssl/certs/ca.crt";
    params.cert_pem = "not a certificate";
    params.key_path = "/etc/ssl/private/client.key";
    EXPECT_NO_THROW(params.validate());
    EXPECT_FALSE(params.empty());
}

/// The passphrase is not a form of the key: it must not be treated as a second source of the same credential,
/// and on its own it does not make the parameters ask for TLS.
TEST(MySQLSSLParams, PassphraseIsNotAKey)
{
    mysqlxx::SSLParams params;
    params.key_passphrase = "testpass-a";
    EXPECT_TRUE(params.empty());

    params.key_path = "/etc/ssl/private/client.key";
    EXPECT_NO_THROW(params.validate());
    EXPECT_FALSE(params.empty());
}

#endif
