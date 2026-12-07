#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/BrokerConnection.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>

#include <Common/config_version.h>
#include <base/scope_guard.h>

#include "MemoryPeak.h"
#include "ScriptedTransport.h"

#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <unistd.h>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::Kafka::Tests::ScriptedTransport;
using DB::VectorWithMemoryTracking;

namespace
{

const auto forever = Net::Deadline::never();

String frameResponse(Int32 correlation_id, bool flexible_header, const std::function<void(Writer &)> & body)
{
    return buildFrame([&](Writer & w)
    {
        ResponseHeader{correlation_id}.encode(w, flexible_header);
        body(w);
    });
}

APIVersionsResponse defaultAPIVersions()
{
    APIVersionsResponse response;
    response.error_code = 0;
    response.api_keys = {
        {toWire(APIKey::APIVersions), 0, 4},
        {toWire(APIKey::Metadata), 0, 13},
        {toWire(APIKey::Fetch), 4, 17},
        {toWire(APIKey::SASLHandshake), 0, 1},
        {toWire(APIKey::SASLAuthenticate), 0, 2},
    };
    return response;
}

/// correlation_id 1 is always the APIVersions handshake (response header v0).
String apiVersionsFrame(const APIVersionsResponse & response = defaultAPIVersions())
{
    return frameResponse(1, false, [&](Writer & w) { response.encode(w, 3); });
}

/// What Apache Kafka 2.2 (`cp-kafka:5.2.0`) advertises for the APIs the client uses.
APIVersionsResponse kafka22APIVersions()
{
    APIVersionsResponse response;
    response.error_code = 0;
    response.api_keys = {
        {toWire(APIKey::Produce), 0, 7},
        {toWire(APIKey::Fetch), 0, 10},
        {toWire(APIKey::ListOffsets), 0, 5},
        {toWire(APIKey::Metadata), 0, 7},
        {toWire(APIKey::OffsetCommit), 0, 6},
        {toWire(APIKey::OffsetFetch), 0, 5},
        {toWire(APIKey::FindCoordinator), 0, 2},
        {toWire(APIKey::SASLHandshake), 0, 1},
        {toWire(APIKey::APIVersions), 0, 2},
        {toWire(APIKey::SASLAuthenticate), 0, 1},
    };
    return response;
}

/// The answer of a broker to an APIVersions request of a version it does not
/// know: UNSUPPORTED_VERSION in the v0 layout, whatever version was asked.
String unsupportedAPIVersionsFrame(Int32 correlation_id, VectorWithMemoryTracking<APIVersionRange> listed)
{
    APIVersionsResponse response;
    response.error_code = BrokerError::UNSUPPORTED_VERSION;
    response.api_keys = std::move(listed);
    return frameResponse(correlation_id, false, [&](Writer & w) { response.encode(w, 0); });
}

/// The connection logs through options.log unconditionally; the default
/// ConnectionOptions carries no logger, so the test rig supplies one.
ConnectionOptions withTestLogger(ConnectionOptions options)
{
    if (!options.log)
        options.log = getLogger("KafkaClientTest");
    return options;
}

struct Rig
{
    ScriptedTransport * transport;
    BrokerConnection connection;

    explicit Rig(ConnectionOptions options = {})
        : transport(new ScriptedTransport())
        , connection(std::unique_ptr<Net::Transport>(transport), withTestLogger(std::move(options)))
    {
    }
};

}

TEST(KafkaClientConnection, OpenPerformsAPIVersionsHandshakeAndFillsNegotiationMap)
{
    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker", 9092, forever);

    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::Metadata, 12, 12), 12);
    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::Fetch, 13, 13), 13);

    /// The handshake request on the wire is a well-formed v3 APIVersions
    /// request with a non-compact client_id.
    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 1);
    Reader r(frames[0]);
    const auto header = RequestHeader::decode(r, true);
    EXPECT_EQ(header.api_key, toWire(APIKey::APIVersions));
    EXPECT_EQ(header.api_version, 3);
    EXPECT_EQ(header.correlation_id, 1);
    EXPECT_EQ(header.client_id, std::optional<String>{"ClickHouse"});
    const auto request = APIVersionsRequest::decode(r, 3);
    EXPECT_EQ(request.client_software_name, VERSION_NAME);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientConnection, CallClampsTheVersionAndRoundTripsAMetadataRequest)
{
    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker", 9092, forever);

    MetadataResponse scripted;
    scripted.throttle_time_ms = 0;
    scripted.brokers = {{1, "broker", 9092, std::nullopt}};
    scripted.cluster_id = "cid";
    scripted.controller_id = 1;
    rig.transport->script(frameResponse(2, true, [&](Writer & w) { scripted.encode(w, 12); }));

    MetadataRequest request;
    request.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t"}}};
    const auto response = rig.connection.call(request, forever);
    EXPECT_EQ(response, scripted);

    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    const auto header = RequestHeader::decode(r, true);
    EXPECT_EQ(header.api_key, toWire(APIKey::Metadata));
    EXPECT_EQ(header.api_version, 12); // clamped: we [12,12], broker [0,13]
    EXPECT_EQ(header.correlation_id, 2);
    const auto got = MetadataRequest::decode(r, 12);
    EXPECT_EQ(got, request);
}

/// A response that is not one of the protocol is refused, and the error tells which request the response
/// answers and which broker has sent it: the text of the refusal alone does not tell where to look.
TEST(KafkaClientConnection, AProtocolErrorOfAResponseNamesTheRequestAndTheBroker)
{
    /// The brokers of the response are null, and the field is not nullable.
    const auto refused = [](Int32 correlation_id)
    {
        return frameResponse(correlation_id, true, [](Writer & w)
        {
            w.writeInt32(0);
            w.writeUnsignedVarint(0);
        });
    };
    const String expected
        = "Unexpected null COMPACT_ARRAY: while reading the response to Metadata v12 of the broker broker-7:9093";
    const auto message_of = [](const std::function<void()> & read) -> String
    {
        try
        {
            read();
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
            return e.message();
        }
        ADD_FAILURE() << "expected throw";
        return {};
    };

    /// A request that waits for its response,
    {
        Rig rig;
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker-7", 9093, forever);
        rig.transport->script(refused(2));
        EXPECT_EQ(
            message_of([&] { [[maybe_unused]] const auto response = rig.connection.call(MetadataRequest{}, forever); }),
            expected);
    }
    /// and a response that is read apart from its request.
    {
        Rig rig;
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker-7", 9093, forever);
        const auto pending = rig.connection.sendRequest(MetadataRequest{}, forever);
        rig.transport->script(refused(2));
        EXPECT_EQ(
            message_of([&]
            {
                [[maybe_unused]] const auto response = rig.connection.receiveResponse<MetadataRequest>(pending, forever);
            }),
            expected);
    }
}

/// The same when it is the limit of memory that refuses a response. The error is not one of the client then, and
/// without the request and the broker nothing in it would say that it is about what a broker has answered.
TEST(KafkaClientConnection, AResponseRefusedByTheMemoryLimitNamesTheRequestAndTheBroker)
{
    /// The brokers take several times as much in the array as in the response, and more than the limit.
    constexpr Int64 limit = 4 << 20;
    MetadataResponse dense;
    dense.brokers.resize(100'000);
    ASSERT_GT(dense.brokers.size() * sizeof(MetadataBroker), static_cast<size_t>(limit));
    const auto refused = [&](Int32 correlation_id)
    {
        return frameResponse(correlation_id, true, [&](Writer & w) { dense.encode(w, 12); });
    };
    const String expected = ": while reading the response to Metadata v12 of the broker broker-7:9093";
    const auto message_of = [](const std::function<void()> & read) -> String
    {
        String message;
        const bool is_refused = Tests::memoryLimitRefuses(limit, [&]
        {
            try
            {
                read();
            }
            catch (const DB::Exception & e)
            {
                message = e.message();
                throw;
            }
        });
        EXPECT_TRUE(is_refused);
        return message;
    };

    /// A request that waits for its response,
    {
        Rig rig;
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker-7", 9093, forever);
        rig.transport->script(refused(2));
        const String message
            = message_of([&] { [[maybe_unused]] const auto response = rig.connection.call(MetadataRequest{}, forever); });
        EXPECT_TRUE(message.ends_with(expected)) << message;
    }
    /// and a response that is read apart from its request.
    {
        Rig rig;
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker-7", 9093, forever);
        const auto pending = rig.connection.sendRequest(MetadataRequest{}, forever);
        rig.transport->script(refused(2));
        const String message = message_of([&]
        {
            [[maybe_unused]] const auto response = rig.connection.receiveResponse<MetadataRequest>(pending, forever);
        });
        EXPECT_TRUE(message.ends_with(expected)) << message;
    }
}

namespace
{

/// A response to a Metadata request with a name of the cluster of `size` bytes, and nothing else.
String metadataFrameWithLongName(Int32 correlation_id, size_t size)
{
    MetadataResponse response;
    response.cluster_id = String(size, 'x');
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 12); });
}

/// What the limit of the memory does to a Metadata request, and the text of the error.
/// `taken_by_something_else` is the memory that is taken before the request, in the way that the limit
/// does not refuse.
std::pair<Tests::LimitedRun, String>
callMetadataUnderMemoryLimit(BrokerConnection & connection, Int64 limit, size_t taken_by_something_else = 0)
{
    String message;
    /// Declared outside of what runs under the limit, so that the memory is taken for sure: an allocation
    /// that nothing can see could be optimized away.
    String something_else;
    const auto run = Tests::runUnderMemoryLimit(limit, [&]
    {
        something_else.assign(taken_by_something_else, 'x');
        SCOPE_EXIT({ String().swap(something_else); });
        try
        {
            [[maybe_unused]] const auto response = connection.call(MetadataRequest{}, forever);
        }
        catch (const DB::Exception & e)
        {
            message = e.message();
            throw;
        }
    });
    return {run, message};
}

}

/// A frame is as large as the broker made it. The limit of the memory of the one who reads refuses it as it
/// arrives: the buffer of the connection does not grow over the limit, so the frame is not read and then found
/// too large when something else is allocated.
TEST(KafkaClientConnection, AFrameThatDoesNotFitIntoTheMemoryLimitIsRefused)
{
    constexpr Int64 limit = 4 << 20;
    constexpr size_t name_size = 8 << 20;

    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker-7", 9093, forever);
    rig.transport->script(metadataFrameWithLongName(2, name_size));

    const auto [run, message] = callMetadataUnderMemoryLimit(rig.connection, limit);
    EXPECT_TRUE(run.is_refused);
    EXPECT_LE(run.peak, limit);
    EXPECT_TRUE(message.contains(": while reading a response of ")) << message;
    EXPECT_TRUE(message.ends_with(" bytes from the broker broker-7:9093")) << message;
    /// The rest of the frame was not read, so the connection is not at the boundary of a frame.
    EXPECT_TRUE(rig.connection.isPoisoned());
}

/// The names and the other strings of a response are plain strings, which the limit of the memory does not
/// refuse as they are allocated, and a broker can make them as long as the frame. A large response that
/// took the memory over the limit with them is refused when it has been read.
TEST(KafkaClientConnection, ALargeResponseIsRefusedWhenTheMemoryIsOverTheLimit)
{
    constexpr Int64 limit = 1 << 20;
    constexpr size_t name_size = 3 << 20;

    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker-7", 9093, forever);

    /// The buffer of the connection is kept between the responses: after a response of this size, the next
    /// one takes no memory for its frame, and only what is read out of it is under the limit.
    rig.transport->script(metadataFrameWithLongName(2, name_size));
    const auto first = rig.connection.call(MetadataRequest{}, forever);
    ASSERT_TRUE(first.cluster_id);
    EXPECT_EQ(first.cluster_id->size(), name_size);

    rig.transport->script(metadataFrameWithLongName(3, name_size));
    const auto [run, message] = callMetadataUnderMemoryLimit(rig.connection, limit);
    EXPECT_TRUE(run.is_refused);
    EXPECT_TRUE(message.ends_with(": while reading the response to Metadata v12 of the broker broker-7:9093")) << message;
    /// The whole frame was read: the connection is at the boundary of a frame and serves the next request.
    EXPECT_FALSE(rig.connection.isPoisoned());
    rig.transport->script(metadataFrameWithLongName(4, 10));
    EXPECT_EQ(rig.connection.call(MetadataRequest{}, forever).cluster_id, String(10, 'x'));
}

/// The limit is not asked after a small response. The memory can be over the limit because of something
/// else (a server over its limit refuses everyone), and the answer to a commit of offsets, to a heartbeat
/// or to a produce request would be lost then, while the broker has done what was asked.
TEST(KafkaClientConnection, ASmallResponseIsReadWhenTheMemoryIsOverTheLimit)
{
    constexpr Int64 limit = 1 << 20;

    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker-7", 9093, forever);

    /// The buffer of the connection is kept between the responses, so the next one takes no memory for its frame.
    rig.transport->script(metadataFrameWithLongName(2, 64 << 10));
    ASSERT_TRUE(rig.connection.call(MetadataRequest{}, forever).cluster_id);

    rig.transport->script(metadataFrameWithLongName(3, 10));
    const auto [run, message] = callMetadataUnderMemoryLimit(rig.connection, limit, /*taken_by_something_else=*/ 3 << 20);
    EXPECT_FALSE(run.is_refused) << message;
    EXPECT_GT(run.peak, limit);
    EXPECT_FALSE(rig.connection.isPoisoned());
}

TEST(KafkaClientConnection, ResponsesFragmentedIntoSingleBytesStillParse)
{
    Rig rig;
    rig.transport->script(apiVersionsFrame(), 1);
    rig.connection.open("broker", 9092, forever);
    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::Metadata, 12, 12), 12);
}

TEST(KafkaClientConnection, VersionNegotiationFailuresAreLoudDisjointRanges)
{
    Rig rig;
    auto response = defaultAPIVersions();
    response.api_keys[1] = {toWire(APIKey::Metadata), 0, 11}; // below our min 12
    rig.transport->script(apiVersionsFrame(response));
    rig.connection.open("broker", 9092, forever);

    try
    {
        rig.connection.negotiateVersion(APIKey::Metadata, 12, 12);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_TRUE(String(e.message()).contains("Metadata"));
        EXPECT_TRUE(String(e.message()).contains("[v0, v11]"));
    }
}

TEST(KafkaClientConnection, VersionNegotiationFailuresAreLoudAPINotAdvertisedAtAll)
{
    Rig rig;
    auto response = defaultAPIVersions();
    response.api_keys[1] = {toWire(APIKey::Metadata), 0, 11}; // below our min 12
    rig.transport->script(apiVersionsFrame(response));
    rig.connection.open("broker", 9092, forever);

    EXPECT_THROW(rig.connection.negotiateVersion(APIKey::Produce, 9, 9), Exception);
}

TEST(KafkaClientConnection, CorrelationIDMismatchPoisonsTheConnection)
{
    Rig rig;
    rig.transport->script(frameResponse(99, false, [](Writer & w) { defaultAPIVersions().encode(w, 3); }));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("Correlation"));
    }
    EXPECT_TRUE(rig.connection.isPoisoned());
    EXPECT_FALSE(rig.connection.isOpen());
}

TEST(KafkaClientConnection, EofMidFrameIsAConnectionError)
{
    Rig rig;
    const String frame = apiVersionsFrame();
    rig.transport->script(frame.substr(0, frame.size() / 2));
    rig.transport->scriptEof();
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
        EXPECT_TRUE(e.isRetriable());
    }
}

TEST(KafkaClientConnection, ThePeerIsConfirmedOnlyWhenItAnswersTheHandshake)
{
    /// A transport that chooses among several addresses of a host name keeps the address after the confirmation,
    /// and goes to the next one without it: a peer that accepts the connection and is silent is not a broker to keep.
    {
        Rig rig;
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker", 9092, forever);
        EXPECT_EQ(rig.transport->confirmations, 1u);
    }
    {
        /// The scripted transport without an answer is a timeout of the read.
        Rig rig;
        try
        {
            rig.connection.open("broker", 9092, forever);
            FAIL() << "expected throw";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
        }
        EXPECT_EQ(rig.transport->confirmations, 0u);
    }
}

TEST(KafkaClientConnection, GarbageSizePrefixPointsAtANonPlaintextListener)
{
    Rig rig;
    rig.transport->script(String("\x7F\x7F\x7F\x7F more-garbage\0", 18));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("PLAINTEXT"));
    }
}

TEST(KafkaClientConnection, ASizePrefixWithTheHighBitSetIsANegativeSize)
{
    /// The size is an `INT32`: a prefix with the high bit set is a negative size, and it is refused as one.
    for (const auto & [prefix, size] : std::vector<std::pair<String, String>>{
             {String("\x80\x00\x00\x00", 4), "-2147483648"},
             {String("\x80\x00\x00\x01", 4), "-2147483647"},
             {String("\xFF\xFF\xFF\xFF", 4), "-1"}})
    {
        Rig rig;
        rig.transport->script(prefix + "the rest does not matter");
        try
        {
            rig.connection.open("broker", 9092, forever);
            FAIL() << "expected throw";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
            EXPECT_TRUE(String(e.message()).contains("Invalid frame size " + size + " ")) << e.message();
        }
    }
}

TEST(KafkaClientConnection, ASizePrefixDoesNotSizeTheBufferBeforeTheFrameArrives)
{
    /// What a TLS listener answers a plaintext client with: an alert (`protocol_version`), and the end of
    /// the connection. Its first four bytes read as a frame of 336 MiB. The second prefix is a frame of
    /// 600 MB. Both are under the limit of a connection whose client fetches as much as the protocol allows.
    for (const auto & answer : {String("\x15\x03\x03\x00\x02\x02\x46", 7), String("\x23\xC3\x46\x00 and nothing else", 21)})
    {
        const Int64 peak = DB::Kafka::Tests::peakMemoryOf([&]
        {
            ConnectionOptions options;
            options.receive_message_max_bytes = std::numeric_limits<Int32>::max();
            Rig rig(options);
            rig.transport->script(answer);
            rig.transport->scriptEof();
            try
            {
                rig.connection.open("broker", 9092, forever);
                FAIL() << "expected throw";
            }
            catch (const Exception & e)
            {
                /// The size is taken, and the frame does not arrive.
                EXPECT_EQ(e.getKind(), ErrorKind::Connection) << e.message();
            }
        });
        EXPECT_LE(peak, Int64{1} << 20);
    }
}

TEST(KafkaClientConnection, TheAnswerOfATLSListenerIsAboveTheDefaultLimitOfAResponse)
{
    /// With the default limit the client does not wait for the 336 MiB that the alert of a TLS listener
    /// reads as: it says at once what is wrong.
    Rig rig;
    rig.transport->script(String("\x15\x03\x03\x00\x02\x02\x46", 7));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("Invalid frame size 352518912 ")) << e.message();
        EXPECT_TRUE(String(e.message()).contains("PLAINTEXT")) << e.message();
    }
}

TEST(KafkaClientConnection, TheLimitOfAResponseIsTheOneOfTheConnection)
{
    MetadataResponse scripted;
    scripted.throttle_time_ms = 0;
    for (Int32 i = 0; i < 100; ++i)
        scripted.brokers.push_back({i, fmt::format("broker-{:05}.example.com", i), 9092, std::nullopt});
    scripted.cluster_id = "cid";
    scripted.controller_id = 1;
    const String frame = frameResponse(2, true, [&](Writer & w) { scripted.encode(w, 12); });
    const Int32 size = static_cast<Int32>(frame.size() - 4);
    ASSERT_LT(apiVersionsFrame().size(), frame.size());

    MetadataRequest request;
    request.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t"}}};

    {
        /// A response of the size of the limit is read.
        ConnectionOptions options;
        options.receive_message_max_bytes = size;
        Rig rig(options);
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker", 9092, forever);
        rig.transport->script(frame);
        EXPECT_EQ(rig.connection.call(request, forever), scripted);
    }

    {
        /// A response that is one byte larger is not, and the message names the property to change.
        ConnectionOptions options;
        options.receive_message_max_bytes = size - 1;
        Rig rig(options);
        rig.transport->script(apiVersionsFrame());
        rig.connection.open("broker", 9092, forever);
        rig.transport->script(frame);
        try
        {
            rig.connection.call(request, forever);
            FAIL() << "expected throw";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
            EXPECT_TRUE(String(e.message()).contains(fmt::format("Invalid frame size {} ", size))) << e.message();
            EXPECT_TRUE(String(e.message()).contains(fmt::format("at most {} bytes", size - 1))) << e.message();
            EXPECT_TRUE(String(e.message()).contains("receive.message.max.bytes")) << e.message();
        }
    }
}

TEST(KafkaClientConnection, AFrameLargerThanTheBufferIsAssembledAsItArrives)
{
    Rig rig;
    rig.transport->script(apiVersionsFrame());
    rig.connection.open("broker", 9092, forever);

    /// A response of about 600 KiB, which arrives in pieces of 1000 bytes: the buffer grows several times
    /// while the frame is being read, and what has been read stays in its place.
    MetadataResponse scripted;
    scripted.throttle_time_ms = 0;
    for (Int32 i = 0; i < 20000; ++i)
        scripted.brokers.push_back({i, fmt::format("broker-{:05}.example.com", i), 9092, std::nullopt});
    scripted.cluster_id = "cid";
    scripted.controller_id = 1;
    const String frame = frameResponse(2, true, [&](Writer & w) { scripted.encode(w, 12); });
    ASSERT_GT(frame.size(), 512u * 1024);
    rig.transport->script(frame, 1000);

    MetadataRequest request;
    request.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t"}}};
    EXPECT_EQ(rig.connection.call(request, forever), scripted);

    /// The buffer is kept: a small frame after the large one is read into it.
    MetadataResponse small;
    small.throttle_time_ms = 0;
    small.brokers = {{1, "broker", 9092, std::nullopt}};
    small.cluster_id = "cid";
    small.controller_id = 1;
    rig.transport->script(frameResponse(3, true, [&](Writer & w) { small.encode(w, 12); }), 7);
    EXPECT_EQ(rig.connection.call(request, forever), small);
}

TEST(KafkaClientConnection, OldBrokerFallsBackFromAPIVersionsV3ToV0)
{
    /// Kafka 0.10 - 2.3 do not know APIVersions v3: they answer in the v0
    /// layout with UNSUPPORTED_VERSION and an empty list, and keep the
    /// connection open. The client retries with v0 on the same connection.
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
    const auto kafka_2_2 = kafka22APIVersions();
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { kafka_2_2.encode(w, 0); }));
    rig.connection.open("broker", 9092, forever);

    EXPECT_TRUE(rig.connection.isOpen());
    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::Metadata, MetadataRequest::min_version, MetadataRequest::max_version), 7);
    EXPECT_EQ(
        rig.connection.negotiateVersion(
            APIKey::SASLAuthenticate, SASLAuthenticateRequest::min_version, SASLAuthenticateRequest::max_version),
        1);

    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    /// The first attempt is the flexible v3 request.
    {
        Reader r(frames[0]);
        const auto header = RequestHeader::decode(r, true);
        EXPECT_EQ(header.api_version, 3);
        EXPECT_EQ(header.correlation_id, 1);
    }
    /// The fallback is a v0 request: request header v1 and an empty body.
    {
        Reader r(frames[1]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::APIVersions));
        EXPECT_EQ(header.api_version, 0);
        EXPECT_EQ(header.correlation_id, 2);
        EXPECT_EQ(header.client_id, std::optional<String>{"ClickHouse"});
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientConnection, BrokerListingItsAPIVersionsRangeGetsTheHighestCommonVersion)
{
    /// KIP-511: the rejection lists the range the broker supports for the
    /// APIVersions key; the retry uses the highest version both sides have.
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {{toWire(APIKey::APIVersions), 0, 2}}));
    auto response = kafka22APIVersions();
    response.throttle_time_ms = 3;
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { response.encode(w, 2); }));
    rig.connection.open("broker", 9092, forever);

    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::Metadata, MetadataRequest::min_version, MetadataRequest::max_version), 7);

    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    const auto header = RequestHeader::decode(r, false);
    EXPECT_EQ(header.api_version, 2);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientConnection, FallbackAnswerFragmentedIntoSingleBytesStillParses)
{
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {}), 1);
    const auto kafka_2_2 = kafka22APIVersions();
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { kafka_2_2.encode(w, 0); }), 1);
    rig.connection.open("broker", 9092, forever);
    EXPECT_EQ(rig.connection.negotiateVersion(APIKey::FindCoordinator, 1, 4), 2);
}

TEST(KafkaClientConnection, BrokerRejectingTheFallbackTooYieldsAClearNotSupported)
{
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
    rig.transport->script(unsupportedAPIVersionsFrame(2, {}));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_TRUE(String(e.message()).contains("rejected both"));
        EXPECT_TRUE(String(e.message()).contains("broker:9092"));
    }
}

TEST(KafkaClientConnection, BrokerWithADisjointAPIVersionsRangeYieldsAClearNotSupported)
{
    /// A (hypothetical) broker that dropped every APIVersions version we speak.
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {{toWire(APIKey::APIVersions), 4, 5}}));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_TRUE(String(e.message()).contains("[v4, v5]"));
    }
    /// Nothing was sent after the rejected v3 request.
    EXPECT_EQ(rig.transport->writtenFrames().size(), 1);
}

TEST(KafkaClientConnection, OtherAPIVersionsErrorsSurfaceAsBrokerErrors)
{
    Rig rig;
    APIVersionsResponse response;
    response.error_code = 42; /// INVALID_REQUEST, in the v3 layout: the broker knows v3.
    rig.transport->script(apiVersionsFrame(response));
    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker);
        EXPECT_EQ(e.getBrokerCode(), 42);
    }
}

TEST(KafkaClientConnection, CallAgainstAnOldBrokerUsesNonFlexibleHeaders)
{
    Rig rig;
    rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
    const auto kafka_2_2 = kafka22APIVersions();
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { kafka_2_2.encode(w, 0); }));
    rig.connection.open("broker", 9092, forever);

    MetadataPartition partition;
    partition.partition_index = 0;
    partition.leader_id = 1;
    partition.leader_epoch = 4;
    partition.replica_nodes = {1};
    partition.isr_nodes = {1};
    MetadataTopic topic;
    topic.name = "t";
    topic.partitions = {partition};
    MetadataResponse scripted;
    scripted.brokers = {{1, "broker", 9092, std::nullopt}};
    scripted.cluster_id = "cid";
    scripted.controller_id = 1;
    scripted.topics = {topic};
    /// Metadata v7 is non-flexible: response header v0.
    rig.transport->script(frameResponse(3, false, [&](Writer & w) { scripted.encode(w, 7); }));

    MetadataRequest request;
    request.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t"}}};
    const auto response = rig.connection.call(request, forever);
    EXPECT_EQ(response, scripted);

    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 3);
    Reader r(frames[2]);
    /// Request header v1: no tagged fields after the client id.
    const auto header = RequestHeader::decode(r, false);
    EXPECT_EQ(header.api_key, toWire(APIKey::Metadata));
    EXPECT_EQ(header.api_version, 7); // clamped: we [4,12], broker [0,7]
    EXPECT_EQ(header.correlation_id, 3);
    const auto got = MetadataRequest::decode(r, 7);
    EXPECT_EQ(got, request);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientConnection, SASLPlainAuthenticatesAfterTheHandshake)
{
    ConnectionOptions options;
    options.client_id = "c";
    options.sasl = SASLPlainConfig{.username = "user", .password = "secret", .authorization_id = ""};
    Rig rig(std::move(options));

    rig.transport->script(apiVersionsFrame());
    /// SASLHandshake v1 is non-flexible: response header v0.
    SASLHandshakeResponse handshake;
    handshake.error_code = 0;
    handshake.mechanisms = {"PLAIN"};
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { handshake.encode(w, 1); }));
    SASLAuthenticateResponse authenticate;
    authenticate.error_code = 0;
    rig.transport->script(frameResponse(3, true, [&](Writer & w) { authenticate.encode(w, 2); }));

    rig.connection.open("broker", 9092, forever);

    const auto frames = rig.transport->writtenFrames();
    ASSERT_EQ(frames.size(), 3);
    /// Frame 2: handshake with header v1 (non-flexible).
    {
        Reader r(frames[1]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::SASLHandshake));
        const auto request = SASLHandshakeRequest::decode(r, 1);
        EXPECT_EQ(request.mechanism, "PLAIN");
        EXPECT_TRUE(r.empty());
    }
    /// Frame 3: authenticate carries authzid \0 user \0 password.
    {
        Reader r(frames[2]);
        RequestHeader::decode(r, true);
        const auto request = SASLAuthenticateRequest::decode(r, 2);
        EXPECT_EQ(request.auth_bytes, String("\0user\0secret", 12));
    }
}

TEST(KafkaClientConnection, SASLMechanismRejectionNamesTheBrokersOffer)
{
    ConnectionOptions options;
    options.sasl = SASLPlainConfig{.username = "u", .password = "p", .authorization_id = ""};
    Rig rig(std::move(options));

    rig.transport->script(apiVersionsFrame());
    SASLHandshakeResponse handshake;
    handshake.error_code = BrokerError::UNSUPPORTED_SASL_MECHANISM;
    handshake.mechanisms = {"SCRAM-SHA-256"};
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { handshake.encode(w, 1); }));

    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker);
        EXPECT_EQ(e.getBrokerCode(), BrokerError::UNSUPPORTED_SASL_MECHANISM);
        EXPECT_TRUE(String(e.message()).contains("SCRAM-SHA-256"));
    }
}

TEST(KafkaClientConnection, SASLPlainAuthenticatesWithTheOldSASLAuthenticateVersions)
{
    /// Kafka 1.0 - 2.1 have SASLAuthenticate v0 only (no session lifetime),
    /// Kafka 2.2 - 2.4 have v1; both are non-flexible.
    for (Int16 authenticate_version : {Int16{0}, Int16{1}})
    {
        ConnectionOptions options;
        options.sasl = SASLPlainConfig{.username = "user", .password = "secret", .authorization_id = ""};
        Rig rig(std::move(options));

        rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
        auto versions = kafka22APIVersions();
        for (auto & range : versions.api_keys)
            if (range.api_key == toWire(APIKey::SASLAuthenticate))
                range.max_version = authenticate_version;
        rig.transport->script(frameResponse(2, false, [&](Writer & w) { versions.encode(w, 0); }));

        SASLHandshakeResponse handshake;
        handshake.mechanisms = {"PLAIN"};
        rig.transport->script(frameResponse(3, false, [&](Writer & w) { handshake.encode(w, 1); }));
        SASLAuthenticateResponse authenticate;
        authenticate.session_lifetime_ms = authenticate_version >= 1 ? 3'600'000 : 0;
        rig.transport->script(frameResponse(4, false, [&](Writer & w) { authenticate.encode(w, authenticate_version); }));

        rig.connection.open("broker", 9092, forever);
        EXPECT_TRUE(rig.connection.isOpen());
        EXPECT_FALSE(rig.connection.isAuthSessionExpiring());

        const auto frames = rig.transport->writtenFrames();
        ASSERT_EQ(frames.size(), 4);
        Reader r(frames[3]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::SASLAuthenticate));
        EXPECT_EQ(header.api_version, authenticate_version);
        const auto request = SASLAuthenticateRequest::decode(r, authenticate_version);
        EXPECT_EQ(request.auth_bytes, String("\0user\0secret", 12));
        EXPECT_TRUE(r.empty());
    }
}

/// The lifetime of a session is a number of the broker that nothing limits, and the clock of the connection
/// counts nanoseconds in 64 bits. A session that lasts beyond the last moment of the clock does not expire.
/// Its lifetime must not overflow into a moment in the past: every connection would be expiring as soon as
/// it is authenticated, and would be replaced after every use.
TEST(KafkaClientConnection, ASessionLifetimeBeyondTheClockDoesNotExpire)
{
    for (const Int64 lifetime_ms : {std::numeric_limits<Int64>::max(), Int64{10'000'000'000'000}})
    {
        ConnectionOptions options;
        options.sasl = SASLPlainConfig{.username = "user", .password = "secret", .authorization_id = ""};
        Rig rig(std::move(options));

        rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
        auto versions = kafka22APIVersions();
        for (auto & range : versions.api_keys)
            if (range.api_key == toWire(APIKey::SASLAuthenticate))
                range.max_version = 1;
        rig.transport->script(frameResponse(2, false, [&](Writer & w) { versions.encode(w, 0); }));

        SASLHandshakeResponse handshake;
        handshake.mechanisms = {"PLAIN"};
        rig.transport->script(frameResponse(3, false, [&](Writer & w) { handshake.encode(w, 1); }));
        SASLAuthenticateResponse authenticate;
        authenticate.session_lifetime_ms = lifetime_ms;
        rig.transport->script(frameResponse(4, false, [&](Writer & w) { authenticate.encode(w, 1); }));

        rig.connection.open("broker", 9092, forever);
        EXPECT_TRUE(rig.connection.isOpen());
        EXPECT_FALSE(rig.connection.isAuthSessionExpiring()) << lifetime_ms;
    }
}

TEST(KafkaClientConnection, SASLAgainstABrokerOlderThanKafka10IsAClearNotSupported)
{
    /// Kafka 0.10 - 0.11: SASLHandshake v0 only (raw SASL tokens afterwards)
    /// and no SASLAuthenticate API.
    ConnectionOptions options;
    options.sasl = SASLPlainConfig{.username = "u", .password = "p", .authorization_id = ""};
    Rig rig(std::move(options));

    rig.transport->script(unsupportedAPIVersionsFrame(1, {}));
    APIVersionsResponse versions;
    versions.api_keys = {
        {toWire(APIKey::Metadata), 0, 4},
        {toWire(APIKey::SASLHandshake), 0, 0},
        {toWire(APIKey::APIVersions), 0, 1},
    };
    rig.transport->script(frameResponse(2, false, [&](Writer & w) { versions.encode(w, 0); }));

    try
    {
        rig.connection.open("broker", 9092, forever);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_TRUE(String(e.message()).contains("Kafka 1.0"));
        EXPECT_TRUE(String(e.message()).contains("SASLHandshake"));
    }
    /// Nothing SASL-related went to the wire.
    EXPECT_EQ(rig.transport->writtenFrames().size(), 2);
}

TEST(KafkaClientConnection, WakeupSourceBasics)
{
    Net::WakeupSource wakeup;
    EXPECT_EQ(wakeup.getGeneration(), 0);
    wakeup.wakeup();
    EXPECT_EQ(wakeup.getGeneration(), 1);
    /// Pipe is readable until drained.
    char buf[8];
    wakeup.drain();
    EXPECT_LT(::read(wakeup.getFd(), buf, sizeof(buf)), 0); // empty after drain (EAGAIN)
}
