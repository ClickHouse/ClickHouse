#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Types.h>

using namespace DB;
using namespace DB::Kerberos;

TEST(KerberosTypes, PrincipalNameParse)
{
    const auto simple = PrincipalName::parse("alice@EXAMPLE.COM");
    ASSERT_EQ(simple.components.size(), 1);
    EXPECT_EQ(simple.components[0], "alice");
    EXPECT_EQ(simple.realm, "EXAMPLE.COM");
    EXPECT_EQ(simple.type, NameType::PRINCIPAL);
    EXPECT_EQ(simple.toString(), "alice@EXAMPLE.COM");

    const auto service = PrincipalName::parse("HTTP/host.example.com", "EXAMPLE.COM");
    ASSERT_EQ(service.components.size(), 2);
    EXPECT_EQ(service.components[1], "host.example.com");
    EXPECT_EQ(service.realm, "EXAMPLE.COM");
    EXPECT_EQ(service.toString(), "HTTP/host.example.com@EXAMPLE.COM");
    EXPECT_EQ(service.toStringWithoutRealm(), "HTTP/host.example.com");

    const auto quoted = PrincipalName::parse("a\\/b\\@c\\\\d\\te/x@R");
    ASSERT_EQ(quoted.components.size(), 2);
    EXPECT_EQ(quoted.components[0], "a/b@c\\d\te");
    EXPECT_EQ(quoted.toString(), "a\\/b\\@c\\\\d\\te/x@R");

    EXPECT_THROW(PrincipalName::parse("a@b@c"), Exception);
    EXPECT_THROW(PrincipalName::parse("a@b/c"), Exception);
    EXPECT_THROW(PrincipalName::parse("a\\"), Exception);

    EXPECT_TRUE(PrincipalName::ticketGrantingService("B", "A").isTicketGrantingService());
    EXPECT_EQ(PrincipalName::ticketGrantingService("B", "A").toString(), "krbtgt/B@A");
    EXPECT_EQ(PrincipalName::parse("alice@R"), PrincipalName::parse("alice", "R"));
}

TEST(KerberosTypes, EncryptionTypeNames)
{
    EXPECT_TRUE(isSupportedEncryptionType(18));
    EXPECT_FALSE(isSupportedEncryptionType(23));
    EXPECT_EQ(encryptionTypeName(18), "aes256-cts-hmac-sha1-96");
    EXPECT_EQ(encryptionTypeName(23), "arcfour-hmac");
    EXPECT_EQ(encryptionTypeName(99), "etype 99");
    EXPECT_EQ(encryptionTypeFromName("AES256-CTS"), 18);
    EXPECT_EQ(encryptionTypeFromName("rc4-hmac"), 23);
    EXPECT_EQ(encryptionTypeFromName("nonsense"), 0);
}

TEST(KerberosTypes, TimeSource)
{
    setTimeSourceForTests([] { return Time{1000, 5}; });
    EXPECT_EQ(currentTime().seconds, 1000);
    setTimeSourceForTests({});
    EXPECT_GT(currentTime().seconds, 1700000000);
}
