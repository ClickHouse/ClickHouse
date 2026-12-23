#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/SASLAuthentication.h>

#include "config.h"

#include <gtest/gtest.h>

#include <base/clickhouseGetEnv.h>
#include <base/types.h>

#include <memory>
#include <optional>
#include <utility>
#include <vector>

using DB::Kafka::Bytes;
using DB::Kafka::createSASLMechanism;
using DB::Kafka::createSCRAMMechanism;
using DB::Kafka::ErrorKind;
using DB::Kafka::Exception;
using DB::Kafka::OAuthToken;
using DB::Kafka::SASLConfig;
using DB::Kafka::SASLOAuthBearerConfig;
using DB::Kafka::SASLPlainConfig;
using DB::Kafka::SASLSCRAMConfig;

TEST(KafkaClientSASL, PlainFirstMessageLayout)
{
    auto mechanism = createSASLMechanism(SASLConfig{SASLPlainConfig{.username = "user", .password = "pass", .authorization_id = {}}}, "broker.test");
    EXPECT_STREQ(mechanism->name(), "PLAIN");
    EXPECT_EQ(mechanism->firstMessage(), Bytes("\0user\0pass", 10));
    /// PLAIN is one round: the server's response carries no data.
    EXPECT_EQ(mechanism->nextMessage({}), std::nullopt);
}

TEST(KafkaClientSASL, PlainFirstMessageLayoutWithAuthorizationID)
{
    auto mechanism
        = createSASLMechanism(SASLConfig{SASLPlainConfig{.username = "user", .password = "pass", .authorization_id = "admin"}}, "broker.test");
    EXPECT_EQ(mechanism->firstMessage(), Bytes("admin\0user\0pass", 15));
    EXPECT_EQ(mechanism->nextMessage({}), std::nullopt);
}

TEST(KafkaClientSASL, OAuthBearerFirstMessageLayout)
{
    SASLOAuthBearerConfig config;
    config.token_provider = [] { return OAuthToken{.value = "tok123", .expiry = {}}; };
    auto mechanism = createSASLMechanism(SASLConfig{config}, "broker.test");
    EXPECT_STREQ(mechanism->name(), "OAUTHBEARER");
    EXPECT_EQ(mechanism->firstMessage(), Bytes("n,,\x01" "auth=Bearer tok123" "\x01\x01"));
    /// An empty server response means success.
    EXPECT_EQ(mechanism->nextMessage({}), std::nullopt);
}

TEST(KafkaClientSASL, OAuthBearerSendsTheExtensions)
{
    SASLOAuthBearerConfig config;
    config.token_provider = [] { return OAuthToken{.value = "tok123", .expiry = {}}; };
    config.extensions = {{"logicalCluster", "lkc-1"}, {"identityPoolId", "pool 2"}};
    auto mechanism = createSASLMechanism(SASLConfig{config}, "broker.test");
    EXPECT_EQ(
        mechanism->firstMessage(),
        Bytes("n,,\x01" "auth=Bearer tok123" "\x01" "logicalCluster=lkc-1" "\x01" "identityPoolId=pool 2" "\x01\x01"));
}

TEST(KafkaClientSASL, OAuthBearerRejectsAnExtensionThatBreaksTheMessage)
{
    const std::vector<std::pair<String, String>> invalid_extensions = {
        {"auth", "x"},
        {"", "x"},
        {"a=b", "x"},
        {"key1", "x"},
        {"key", "a\x01" "auth=Bearer other"},
        {"key", "caf\xC3\xA9"},
    };
    for (const auto & extension : invalid_extensions)
    {
        SASLOAuthBearerConfig config;
        config.token_provider = [] { return OAuthToken{.value = "tok123", .expiry = {}}; };
        config.extensions = {extension};
        try
        {
            createSASLMechanism(SASLConfig{config}, "broker.test");
            FAIL() << "expected throw for the extension " << extension.first;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Config);
        }
    }
}

TEST(KafkaClientSASL, OAuthBearerAnswersTheErrorChallengeWithADummyByte)
{
    SASLOAuthBearerConfig config;
    config.token_provider = [] { return OAuthToken{.value = "tok123", .expiry = {}}; };
    auto mechanism = createSASLMechanism(SASLConfig{config}, "broker.test");
    mechanism->firstMessage();

    /// A non-empty response is the RFC 7628 JSON error challenge; the client
    /// must answer with a single 0x01 byte.
    const auto dummy = mechanism->nextMessage(R"({"status":"invalid_token"})");
    ASSERT_TRUE(dummy.has_value());
    EXPECT_EQ(*dummy, Bytes(1, '\x01'));

    /// The server must fail the exchange after the dummy byte, not keep talking.
    try
    {
        mechanism->nextMessage({});
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("invalid_token"));
    }
}

TEST(KafkaClientSASL, OAuthBearerRequiresATokenProviderAndANonEmptyToken)
{
    auto without_provider = createSASLMechanism(SASLConfig{SASLOAuthBearerConfig{}}, "broker.test");
    try
    {
        without_provider->firstMessage();
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }

    SASLOAuthBearerConfig empty_token;
    empty_token.token_provider = [] { return OAuthToken{}; };
    auto with_empty_token = createSASLMechanism(SASLConfig{empty_token}, "broker.test");
    try
    {
        with_empty_token->firstMessage();
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }
}

#if USE_SSL

namespace
{

constexpr auto rfc7677_server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";

/// The SCRAM-SHA-256 example exchange of RFC 7677 section 3.
std::unique_ptr<DB::Kafka::SASLMechanism> makeRFC7677Mechanism()
{
    return createSCRAMMechanism(
        SASLSCRAMConfig{.algorithm = SASLSCRAMConfig::Algorithm::SHA256, .username = "user", .password = "pencil"},
        "rOprNGfwEbeRWgbNEkqO");
}

}

TEST(KafkaClientSASL, SCRAMSHA256MatchesTheRFC7677Example)
{
    auto mechanism = makeRFC7677Mechanism();
    EXPECT_STREQ(mechanism->name(), "SCRAM-SHA-256");
    EXPECT_EQ(mechanism->firstMessage(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");

    const auto client_final = mechanism->nextMessage(rfc7677_server_first);
    ASSERT_TRUE(client_final.has_value());
    EXPECT_EQ(
        *client_final,
        "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");

    EXPECT_EQ(mechanism->nextMessage("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="), std::nullopt);

    /// The exchange is over; more server messages are a protocol violation.
    try
    {
        mechanism->nextMessage({});
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
    }
}

TEST(KafkaClientSASL, SCRAMSHA256RejectsAWrongServerSignature)
{
    auto mechanism = makeRFC7677Mechanism();
    mechanism->firstMessage();
    mechanism->nextMessage(rfc7677_server_first);
    try
    {
        mechanism->nextMessage("v=aaaaTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("signature mismatch"));
    }
}

TEST(KafkaClientSASL, SCRAMSHA256RejectsAServerNonceThatDoesNotExtendTheClientNonce)
{
    auto mechanism = makeRFC7677Mechanism();
    mechanism->firstMessage();
    try
    {
        mechanism->nextMessage("r=someoneElsesNonce,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("nonce"));
    }
}

TEST(KafkaClientSASL, SCRAMSHA256RejectsAMalformedServerFirstMessage)
{
    /// Attributes out of order.
    auto out_of_order = makeRFC7677Mechanism();
    out_of_order->firstMessage();
    try
    {
        out_of_order->nextMessage("s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqOx,i=4096");
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
    }

    /// Non-numeric iteration count.
    auto bad_iterations = makeRFC7677Mechanism();
    bad_iterations->firstMessage();
    try
    {
        bad_iterations->nextMessage("r=rOprNGfwEbeRWgbNEkqOx,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=many");
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
    }
}

TEST(KafkaClientSASL, SCRAMUsernameEscaping)
{
    auto mechanism = createSCRAMMechanism(
        SASLSCRAMConfig{.algorithm = SASLSCRAMConfig::Algorithm::SHA256, .username = "a,b=c", .password = "secret"}, "xyz");
    EXPECT_EQ(mechanism->firstMessage(), "n,,n=a=2Cb=3Dc,r=xyz");
}

TEST(KafkaClientSASL, SCRAMSHA512Name)
{
    auto mechanism = createSCRAMMechanism(
        SASLSCRAMConfig{.algorithm = SASLSCRAMConfig::Algorithm::SHA512, .username = "user", .password = "secret"}, "nonce");
    EXPECT_STREQ(mechanism->name(), "SCRAM-SHA-512");
}

#endif

TEST(KafkaClientSASL, GSSAPISupportMatchesTheBuild)
{
#if USE_SSL
    auto mechanism = createSASLMechanism(SASLConfig{DB::Kafka::SASLGSSAPIConfig{}}, "broker.test");
    EXPECT_STREQ(mechanism->name(), "GSSAPI");
    DB::Kafka::checkSASLMechanismSupported(SASLConfig{DB::Kafka::SASLGSSAPIConfig{}});
    /// There is no KDC and no ticket in this credential cache, so the first
    /// handshake step must fail with a Kafka exception.
    const char * saved = clickhouseGetEnv("KRB5CCNAME");
    const String saved_value = saved ? saved : "";
    ::setenv("KRB5CCNAME", "MEMORY:gtest_kafka_client_sasl_nothing", 1); // NOLINT(concurrency-mt-unsafe)
    EXPECT_THROW(mechanism->firstMessage(), Exception);
    ::setenv("KRB5CCNAME", saved_value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
#else
    EXPECT_THROW(createSASLMechanism(SASLConfig{DB::Kafka::SASLGSSAPIConfig{}}, "broker.test"), Exception);
    EXPECT_THROW(DB::Kafka::checkSASLMechanismSupported(SASLConfig{DB::Kafka::SASLGSSAPIConfig{}}), Exception);
#endif
}

TEST(KafkaClientSASL, CheckSASLMechanismSupportedValidatesCredentials)
{
    /// PLAIN is available in every build.
    DB::Kafka::checkSASLMechanismSupported(SASLConfig{SASLPlainConfig{.username = "u", .password = "p", .authorization_id = {}}});

    /// OAUTHBEARER without a token provider fails closed at validation time.
    try
    {
        DB::Kafka::checkSASLMechanismSupported(SASLConfig{SASLOAuthBearerConfig{}});
        FAIL() << "expected a configuration error";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }

    /// GSSAPI with an empty service name is invalid in SSL builds and
    /// unsupported otherwise; either way it must throw.
    EXPECT_THROW(
        DB::Kafka::checkSASLMechanismSupported(SASLConfig{DB::Kafka::SASLGSSAPIConfig{.service_name = "", .principal = {}}}), Exception);
}
