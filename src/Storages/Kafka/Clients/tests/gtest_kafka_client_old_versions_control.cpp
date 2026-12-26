/// Byte-exact tests of the non-flexible versions of the control-plane messages
/// (`FindCoordinator` v1-v2, `SASLAuthenticate` v0-v1): what the brokers
/// older than Apache Kafka 2.4 speak. The old versions of `APIVersions` and
/// `Metadata` are covered next to their other tests.

#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include <gtest/gtest.h>

#include <base/types.h>

using namespace DB::Kafka::Protocol;

namespace
{

String bytes(std::initializer_list<UInt8> list)
{
    String out;
    for (UInt8 b : list)
        out.push_back(static_cast<char>(b));
    return out;
}

}

TEST(KafkaClientOldVersionsControl, FindCoordinatorRequestEncodesByteExactAtV1AndV2)
{
    FindCoordinatorRequest req;
    req.key_type = coordinator_type_group;
    req.coordinator_keys = {"grp"};

    for (Int16 version : {Int16{1}, Int16{2}})
    {
        EXPECT_FALSE(FindCoordinatorRequest::flexible(version));
        EXPECT_FALSE(FindCoordinatorRequest::responseHeaderFlexible(version));

        Writer w;
        req.encode(w, version);
        const String wire = bytes({
            0x00, 0x03, 'g', 'r', 'p',  // key
            0x00,                       // key_type: group
        });
        EXPECT_EQ(w.view(), wire);

        Reader r(wire);
        EXPECT_EQ(FindCoordinatorRequest::decode(r, version), req);
        EXPECT_TRUE(r.empty());
    }

    /// The flexible layout of the same fields (v3) differs only in the encoding.
    EXPECT_TRUE(FindCoordinatorRequest::flexible(3));
    Writer w;
    req.encode(w, 3);
    EXPECT_EQ(w.view(), bytes({0x04, 'g', 'r', 'p', 0x00, 0x00}));
}

TEST(KafkaClientOldVersionsControl, FindCoordinatorRequestBelowV4CarriesExactlyOneKey)
{
    FindCoordinatorRequest req;
    req.coordinator_keys = {"a", "b"};
    Writer w;
    EXPECT_THROW(req.encode(w, 1), DB::Kafka::Exception);
    EXPECT_THROW(req.encode(w, 3), DB::Kafka::Exception);
    /// v0 has no key type and no error message: not supported.
    req.coordinator_keys = {"a"};
    EXPECT_THROW(req.encode(w, 0), DB::Kafka::Exception);
}

TEST(KafkaClientOldVersionsControl, FindCoordinatorResponseDecodesByteExactAtV1AndV2)
{
    const String wire = bytes({
        0x00, 0x00, 0x00, 0x05,              // throttle_time_ms
        0x00, 0x00,                          // error_code
        0xFF, 0xFF,                          // error_message: null
        0x00, 0x00, 0x00, 0x02,              // node_id
        0x00, 0x04, 'h', 'o', 's', 't',      // host
        0x00, 0x00, 0x23, 0x84,              // port 9092
    });

    for (Int16 version : {Int16{1}, Int16{2}})
    {
        Reader r(wire);
        const auto got = FindCoordinatorResponse::decode(r, version);
        EXPECT_TRUE(r.empty());
        EXPECT_EQ(got.throttle_time_ms, 5);
        /// The same struct as for v4: one coordinator; the key is not echoed below v4.
        ASSERT_EQ(got.coordinators.size(), 1);
        EXPECT_TRUE(got.coordinators[0].key.empty());
        EXPECT_EQ(got.coordinators[0].error_code, 0);
        EXPECT_EQ(got.coordinators[0].error_message, std::nullopt);
        EXPECT_EQ(got.coordinators[0].node_id, 2);
        EXPECT_EQ(got.coordinators[0].host, "host");
        EXPECT_EQ(got.coordinators[0].port, 9092);

        Writer w;
        got.encode(w, version);
        EXPECT_EQ(w.view(), wire);
    }
}

TEST(KafkaClientOldVersionsControl, FindCoordinatorErrorResponseDecodesAtV1)
{
    /// COORDINATOR_NOT_AVAILABLE with a message: what a fresh cluster answers
    /// while the offsets topic is being created.
    const String wire = bytes({
        0x00, 0x00, 0x00, 0x00,              // throttle_time_ms
        0x00, 0x0F,                          // error_code 15
        0x00, 0x03, 'n', '/', 'a',           // error_message
        0xFF, 0xFF, 0xFF, 0xFF,              // node_id -1
        0x00, 0x00,                          // host: empty
        0xFF, 0xFF, 0xFF, 0xFF,              // port -1
    });
    Reader r(wire);
    const auto got = FindCoordinatorResponse::decode(r, 1);
    EXPECT_TRUE(r.empty());
    ASSERT_EQ(got.coordinators.size(), 1);
    EXPECT_EQ(got.coordinators[0].error_code, 15);
    EXPECT_EQ(got.coordinators[0].error_message, std::optional<String>{"n/a"});
    EXPECT_EQ(got.coordinators[0].node_id, -1);
    EXPECT_EQ(got.coordinators[0].port, -1);
}

TEST(KafkaClientOldVersionsControl, FindCoordinatorRoundTripsAtEverySupportedVersion)
{
    for (Int16 version = FindCoordinatorRequest::min_version; version <= FindCoordinatorRequest::max_version; ++version)
    {
        FindCoordinatorRequest req;
        req.coordinator_keys = {"group-a"};
        {
            Writer w;
            req.encode(w, version);
            Reader r(w.view());
            EXPECT_EQ(FindCoordinatorRequest::decode(r, version), req);
            EXPECT_TRUE(r.empty());
        }

        FindCoordinatorResponse resp;
        resp.throttle_time_ms = 1;
        Coordinator coordinator;
        /// Echoed from v4 only.
        coordinator.key = version >= 4 ? "group-a" : "";
        coordinator.node_id = 3;
        coordinator.host = "broker-3";
        coordinator.port = 9093;
        coordinator.error_message = "msg";
        resp.coordinators = {coordinator};
        {
            Writer w;
            resp.encode(w, version);
            Reader r(w.view());
            EXPECT_EQ(FindCoordinatorResponse::decode(r, version), resp);
            EXPECT_TRUE(r.empty());
        }
    }
}

TEST(KafkaClientOldVersionsControl, SASLAuthenticateRequestEncodesByteExactAtV0AndV1)
{
    SASLAuthenticateRequest req;
    req.auth_bytes = String("\0u\0p", 4);

    for (Int16 version : {Int16{0}, Int16{1}})
    {
        EXPECT_FALSE(SASLAuthenticateRequest::flexible(version));
        EXPECT_FALSE(SASLAuthenticateRequest::responseHeaderFlexible(version));

        Writer w;
        req.encode(w, version);
        const String wire = bytes({
            0x00, 0x00, 0x00, 0x04,  // auth_bytes length
            0x00, 'u', 0x00, 'p',
        });
        EXPECT_EQ(w.view(), wire);

        Reader r(wire);
        EXPECT_EQ(SASLAuthenticateRequest::decode(r, version), req);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientOldVersionsControl, SASLAuthenticateResponseDecodesByteExactAtV0)
{
    /// Kafka 1.0 - 2.1: no session lifetime.
    const String wire = bytes({
        0x00, 0x00,                          // error_code
        0xFF, 0xFF,                          // error_message: null
        0x00, 0x00, 0x00, 0x02, 'o', 'k',    // auth_bytes
    });
    Reader r(wire);
    const auto got = SASLAuthenticateResponse::decode(r, 0);
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(got.error_code, 0);
    EXPECT_EQ(got.error_message, std::nullopt);
    EXPECT_EQ(got.auth_bytes, "ok");
    EXPECT_EQ(got.session_lifetime_ms, 0);

    Writer w;
    got.encode(w, 0);
    EXPECT_EQ(w.view(), wire);
}

TEST(KafkaClientOldVersionsControl, SASLAuthenticateResponseDecodesByteExactAtV1)
{
    /// Kafka 2.2 - 2.4: the session lifetime of KIP-368 at the end.
    const String wire = bytes({
        0x00, 0x3A,                                      // error_code 58: SASL_AUTHENTICATION_FAILED
        0x00, 0x03, 'b', 'a', 'd',                       // error_message
        0x00, 0x00, 0x00, 0x00,                          // auth_bytes: empty
        0x00, 0x00, 0x00, 0x00, 0x00, 0x36, 0xEE, 0x80,  // session_lifetime_ms 3600000
    });
    Reader r(wire);
    const auto got = SASLAuthenticateResponse::decode(r, 1);
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(got.error_code, 58);
    EXPECT_EQ(got.error_message, std::optional<String>{"bad"});
    EXPECT_TRUE(got.auth_bytes.empty());
    EXPECT_EQ(got.session_lifetime_ms, 3'600'000);

    Writer w;
    got.encode(w, 1);
    EXPECT_EQ(w.view(), wire);
}

TEST(KafkaClientOldVersionsControl, SASLAuthenticateRoundTripsAtEverySupportedVersion)
{
    for (Int16 version = SASLAuthenticateRequest::min_version; version <= SASLAuthenticateRequest::max_version; ++version)
    {
        SASLAuthenticateResponse resp;
        resp.error_message = "m";
        resp.auth_bytes = "token";
        /// On the wire from v1.
        resp.session_lifetime_ms = version >= 1 ? 42 : 0;

        const String frame = buildFrame([&](Writer & w)
        {
            ResponseHeader{9}.encode(w, SASLAuthenticateRequest::responseHeaderFlexible(version));
            resp.encode(w, version);
        });
        Reader r(frame);
        const auto size = r.readInt32();
        EXPECT_EQ(static_cast<size_t>(size), r.remaining());
        EXPECT_EQ(ResponseHeader::decode(r, SASLAuthenticateRequest::responseHeaderFlexible(version)).correlation_id, 9);
        EXPECT_EQ(SASLAuthenticateResponse::decode(r, version), resp);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientOldVersionsControl, SASLHandshakeStaysAtV1)
{
    /// v0 would mean raw SASL tokens after the handshake: not supported.
    SASLHandshakeRequest req;
    req.mechanism = "PLAIN";
    Writer w;
    EXPECT_THROW(req.encode(w, 0), DB::Kafka::Exception);
    req.encode(w, 1);
    EXPECT_EQ(w.view(), bytes({0x00, 0x05, 'P', 'L', 'A', 'I', 'N'}));
}
