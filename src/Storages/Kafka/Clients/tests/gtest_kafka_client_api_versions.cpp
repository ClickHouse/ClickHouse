#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>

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

TEST(KafkaClientAPIVersions, APIVersionsRequestEncodesByteExactAtV3)
{
    APIVersionsRequest req;
    req.client_software_name = "libafka";
    req.client_software_version = "0.1";

    Writer w;
    req.encode(w, 3);
    EXPECT_EQ(
        w.view(),
        bytes({
            0x08, 'l', 'i', 'b', 'a', 'f', 'k', 'a',  // compact string len 7 -> 8
            0x04, '0', '.', '1',                      // compact string len 3 -> 4
            0x00,                                     // tagged fields
        }));
}

TEST(KafkaClientAPIVersions, APIVersionsRequestRoundTripsThroughAFullFrame)
{
    APIVersionsRequest req;
    req.client_software_name = "libafka";
    req.client_software_version = "0.0.1";

    RequestHeader header;
    header.api_key = toWire(APIVersionsRequest::api_key);
    header.api_version = 3;
    header.correlation_id = 1;
    header.client_id = "test-client";
    header.flexible = APIVersionsRequest::flexible(3);

    const String frame = buildFrame([&](Writer & w)
    {
        header.encode(w);
        req.encode(w, 3);
    });

    Reader r(frame);
    const auto size = r.readInt32();
    EXPECT_EQ(static_cast<size_t>(size), r.remaining());
    const auto got_header = RequestHeader::decode(r, true);
    EXPECT_EQ(got_header.api_key, 18);
    EXPECT_EQ(got_header.api_version, 3);
    EXPECT_EQ(got_header.client_id, std::optional<String>{"test-client"});
    const auto got = APIVersionsRequest::decode(r, 3);
    EXPECT_EQ(got, req);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientAPIVersions, APIVersionsResponseUsesResponseHeaderV0)
{
    EXPECT_FALSE(APIVersionsRequest::responseHeaderFlexible(3));

    APIVersionsResponse resp;
    resp.error_code = 0;
    resp.api_keys = {{18, 0, 3}};
    resp.throttle_time_ms = 5;

    const String frame = buildFrame([&](Writer & w)
    {
        ResponseHeader{7}.encode(w, APIVersionsRequest::responseHeaderFlexible(3));
        resp.encode(w, 3);
    });

    Reader r(frame);
    const auto size = r.readInt32();
    EXPECT_EQ(static_cast<size_t>(size), r.remaining());
    const auto header = ResponseHeader::decode(r, false);
    EXPECT_EQ(header.correlation_id, 7);
    const auto got = APIVersionsResponse::decode(r, 3);
    EXPECT_EQ(got, resp);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientAPIVersions, APIVersionsResponseDecodeSurvivesUnknownTaggedFields)
{
    // Simulate a broker that appends a tagged field at the response top level.
    Writer w;
    w.writeInt16(0);
    w.writeUnsignedVarint(1);  // one api key entry... encoded below
    // Element: api_key 1, min 0, max 17, no tags — but count above is (len+1),
    // so 1 means empty array. Rebuild properly:
    Writer proper;
    proper.writeInt16(0);                        // error_code
    proper.writeUnsignedVarint(2);               // 1 element
    proper.writeInt16(1);                        // api_key
    proper.writeInt16(4);                        // min
    proper.writeInt16(17);                       // max
    proper.writeEmptyTaggedFields();             // element tags
    proper.writeInt32(0);                        // throttle
    proper.writeUnsignedVarint(1);               // ONE top-level tagged field
    proper.writeUnsignedVarint(0);               // tag id 0
    proper.writeUnsignedVarint(3);               // size 3
    proper.writeRaw(bytes({0x01, 0x02, 0x03}));  // opaque tag payload

    Reader r(proper.view());
    const auto got = APIVersionsResponse::decode(r, 3);
    EXPECT_EQ(got.api_keys.size(), 1);
    EXPECT_EQ(got.api_keys[0].api_key, 1);
    EXPECT_EQ(got.api_keys[0].min_version, 4);
    EXPECT_EQ(got.api_keys[0].max_version, 17);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientAPIVersions, APIVersionsRequestHasAnEmptyBodyBelowV3)
{
    APIVersionsRequest req;
    req.client_software_name = "libafka";
    req.client_software_version = "0.1";

    for (Int16 version : {Int16{0}, Int16{1}, Int16{2}})
    {
        EXPECT_FALSE(APIVersionsRequest::flexible(version));
        EXPECT_FALSE(APIVersionsRequest::responseHeaderFlexible(version));

        Writer w;
        req.encode(w, version);
        EXPECT_TRUE(w.view().empty());

        /// The whole frame is the request header v1 (no tagged fields) and nothing else.
        RequestHeader header;
        header.api_key = toWire(APIVersionsRequest::api_key);
        header.api_version = version;
        header.correlation_id = 5;
        header.client_id = "c";
        header.flexible = APIVersionsRequest::flexible(version);
        const String frame = buildFrame([&](Writer & wr)
        {
            header.encode(wr);
            req.encode(wr, version);
        });
        EXPECT_EQ(
            frame,
            bytes({
                0x00, 0x00, 0x00, 0x0B,                                   // frame size
                0x00, 0x12,                                               // api_key 18
                0x00, static_cast<UInt8>(version),                        // api_version
                0x00, 0x00, 0x00, 0x05,                                   // correlation_id
                0x00, 0x01, 'c',                                          // client_id
            }));

        Reader r(w.view());
        const auto got = APIVersionsRequest::decode(r, version);
        EXPECT_TRUE(got.client_software_name.empty());
        EXPECT_TRUE(r.empty());
    }
    EXPECT_TRUE(APIVersionsRequest::flexible(3));
}

TEST(KafkaClientAPIVersions, APIVersionsResponseEncodesByteExactAtV0AndV1)
{
    APIVersionsResponse resp;
    resp.error_code = 0;
    resp.api_keys = {{0, 0, 7}, {18, 0, 2}};
    resp.throttle_time_ms = 9;

    /// v0: no throttle time.
    {
        Writer w;
        resp.encode(w, 0);
        const String wire = bytes({
            0x00, 0x00,                          // error_code
            0x00, 0x00, 0x00, 0x02,              // api_keys: 2 elements
            0x00, 0x00, 0x00, 0x00, 0x00, 0x07,  // Produce [0, 7]
            0x00, 0x12, 0x00, 0x00, 0x00, 0x02,  // APIVersions [0, 2]
        });
        EXPECT_EQ(w.view(), wire);

        Reader r(wire);
        auto expected = resp;
        expected.throttle_time_ms = 0;
        EXPECT_EQ(APIVersionsResponse::decode(r, 0), expected);
        EXPECT_TRUE(r.empty());
    }

    /// v1 and v2: the same plus the throttle time at the end.
    for (Int16 version : {Int16{1}, Int16{2}})
    {
        Writer w;
        resp.encode(w, version);
        const String wire = bytes({
            0x00, 0x00,                          // error_code
            0x00, 0x00, 0x00, 0x02,              // api_keys: 2 elements
            0x00, 0x00, 0x00, 0x00, 0x00, 0x07,  // Produce [0, 7]
            0x00, 0x12, 0x00, 0x00, 0x00, 0x02,  // APIVersions [0, 2]
            0x00, 0x00, 0x00, 0x09,              // throttle_time_ms
        });
        EXPECT_EQ(w.view(), wire);

        Reader r(wire);
        EXPECT_EQ(APIVersionsResponse::decode(r, version), resp);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientAPIVersions, UnsupportedVersionAnswerIsDecodedInTheV0Layout)
{
    /// Kafka 0.10 - 2.3: the error code and an empty list.
    {
        const String wire = bytes({0x00, 0x23, 0x00, 0x00, 0x00, 0x00});
        EXPECT_EQ(APIVersionsResponse::peekErrorCode(wire), 35);
        Reader r(wire);
        const auto got = APIVersionsResponse::decodeUnsupportedVersion(r);
        EXPECT_EQ(got.error_code, 35);
        EXPECT_TRUE(got.api_keys.empty());
        EXPECT_TRUE(r.empty());
    }

    /// Kafka 2.4+ (KIP-511): the range of the `APIVersions` key itself.
    {
        const String wire = bytes({
            0x00, 0x23,                          // error_code: UNSUPPORTED_VERSION
            0x00, 0x00, 0x00, 0x01,              // api_keys: 1 element
            0x00, 0x12, 0x00, 0x00, 0x00, 0x03,  // APIVersions [0, 3]
        });
        Reader r(wire);
        const auto got = APIVersionsResponse::decodeUnsupportedVersion(r);
        EXPECT_EQ(got.error_code, 35);
        ASSERT_EQ(got.api_keys.size(), 1);
        EXPECT_EQ(got.api_keys[0], (APIVersionRange{18, 0, 3}));
        EXPECT_TRUE(r.empty());
    }

    /// The same bytes are not a valid v3 body: this is why the handshake has
    /// to look at the error code before it picks the layout.
    {
        const String wire = bytes({0x00, 0x23, 0x00, 0x00, 0x00, 0x00});
        Reader r(wire);
        EXPECT_THROW(APIVersionsResponse::decode(r, 3), DB::Kafka::Exception);
    }
}

TEST(KafkaClientAPIVersions, APIVersionsCodecRejectsUnsupportedVersions)
{
    APIVersionsRequest req;
    Writer w;
    EXPECT_THROW(req.encode(w, 4), DB::Kafka::Exception);
    EXPECT_THROW(req.encode(w, -1), DB::Kafka::Exception);
}
