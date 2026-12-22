#if !defined(OS_WINDOWS)
#include <Server/KafkaBroker.h>

#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <limits>
#include <optional>

namespace DB
{
using namespace Kafka::Protocol;
namespace BrokerError = Kafka::BrokerError;

namespace
{
constexpr Int32 broker_id = 1;
constexpr size_t max_topics = 64;
constexpr size_t max_partitions = 256;
constexpr size_t max_fetch_bytes = 64 * 1024 * 1024;

LoggerPtr logger()
{
    static LoggerPtr log = getLogger("KafkaBroker");
    return log;
}

constexpr APIVersionRange supported_apis[] = {
    {toWire(APIKey::Produce), 3, 7},
    {toWire(APIKey::Fetch), 4, 6},
    {toWire(APIKey::ListOffsets), 1, 4},
    {toWire(APIKey::Metadata), 4, 8},
    {toWire(APIKey::APIVersions), 0, APIVersionsRequest::max_version},
};

template <typename Response>
String encodeResponse(const RequestHeader & header, const Response & response)
{
    return buildFrame(
        [&](Writer & writer)
        {
            /// All negotiated versions use response header v0, including flexible `ApiVersions`.
            ResponseHeader{header.correlation_id}.encode(writer, false);
            response.encode(writer, header.api_version);
        });
}

template <typename Req>
Req decodeRequest(Reader & r, Int16 version)
{
    auto request = Req::decode(r, version);
    if (!r.empty())
        throwProtocol("Trailing bytes in request");
    return request;
}

bool validTopic(const KafkaBroker & broker, std::string_view topic)
{
    return std::ranges::contains(broker.endpoint.topics, topic);
}

bool validPartition(const KafkaBroker & broker, Int32 partition)
{
    return partition >= 0 && partition < broker.endpoint.partitions;
}

template <typename Topics, typename CountFn>
size_t checkFanout(const Topics & topics, CountFn && count_fn)
{
    if (topics.size() > max_topics)
        throwProtocol(fmt::format("Too many topics: {} (max {})", topics.size(), max_topics));
    size_t total = 0;
    for (const auto & t : topics)
    {
        const size_t n = count_fn(t);
        if (n > max_partitions - total)
            throwProtocol(fmt::format("Too many partitions (max {})", max_partitions));
        total += n;
    }
    return total;
}

Int16 appendBatch(KafkaBroker & broker, const String & topic, const ProducePartitionData & part, Int64 & base_offset)
{
    if (!part.records || part.records->size() < record_batch_header_size)
        return BrokerError::CORRUPT_MESSAGE;
    if (part.records->size() > KafkaBroker::max_batch_bytes)
        return BrokerError::MESSAGE_TOO_LARGE;

    /// Reject compressed input before the client codec decompresses it. The
    /// attributes follow the base offset, length, leader epoch, magic and CRC.
    Reader attributes(*part.records);
    attributes.skip(8 + 4 + 4 + 1 + 4);
    if (attributes.readInt16() & 7)
        return BrokerError::UNSUPPORTED_COMPRESSION_TYPE;

    RecordBatch batch;
    try
    {
        Reader reader(*part.records);
        batch = RecordBatch::decode(reader);
        if (!reader.empty() || batch.records.empty() || batch.last_offset_delta != static_cast<Int32>(batch.records.size() - 1))
            return BrokerError::CORRUPT_MESSAGE;
        if (batch.attributes != 0 || batch.producer_id != -1 || batch.producer_epoch != -1 || batch.base_sequence != -1)
            return BrokerError::INVALID_CONFIG;
    }
    catch (const Kafka::Exception &)
    {
        return BrokerError::CORRUPT_MESSAGE;
    }

    try
    {
        base_offset = broker.append(topic, part.index, batch);
        return BrokerError::NONE;
    }
    catch (...)
    {
        tryLogCurrentException(logger(), "Kafka produce failed");
        return BrokerError::KAFKA_STORAGE_ERROR;
    }
}

MetadataTopic makeMetadataTopic(const KafkaBroker & broker, const String & name)
{
    MetadataTopic topic;
    topic.name = name;
    topic.topic_authorized_operations = std::numeric_limits<Int32>::min();
    if (!validTopic(broker, name))
    {
        topic.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
        return topic;
    }
    for (Int32 p = 0; p < broker.endpoint.partitions; ++p)
        topic.partitions.push_back({BrokerError::NONE, p, broker_id, 0, {broker_id}, {broker_id}, {}});
    return topic;
}

String handleMetadata(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<MetadataRequest>(r, header.api_version);
    MetadataResponse response;
    response.brokers.push_back({broker_id, broker.host, static_cast<Int32>(broker.port), std::nullopt});
    response.cluster_id = "kafkahouse";
    response.controller_id = broker_id;
    if (!request.topics)
    {
        for (const auto & name : broker.endpoint.topics)
            response.topics.push_back(makeMetadataTopic(broker, name));
    }
    else
    {
        if (request.topics->size() > max_topics)
            throwProtocol(fmt::format("Too many topics in Metadata: {}", request.topics->size()));
        for (const auto & t : *request.topics)
            response.topics.push_back(makeMetadataTopic(broker, t.name.value_or("")));
    }
    return encodeResponse(header, response);
}

String handleProduce(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<ProduceRequest>(r, header.api_version);
    checkFanout(request.topic_data, [](const ProduceTopicData & t) { return t.partition_data.size(); });
    ProduceResponse response;
    for (const auto & topic : request.topic_data)
    {
        auto & topic_response = response.responses.emplace_back();
        topic_response.name = topic.name;
        const bool known_topic = validTopic(broker, topic.name);
        for (const auto & part : topic.partition_data)
        {
            auto & partition_response = topic_response.partition_responses.emplace_back();
            partition_response.index = part.index;
            if (request.acks != 1 && request.acks != 0)
                partition_response.error_code = BrokerError::INVALID_REQUIRED_ACKS;
            else if (request.transactional_id.has_value())
                partition_response.error_code = BrokerError::INVALID_CONFIG;
            else if (!known_topic || !validPartition(broker, part.index))
                partition_response.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            else
                partition_response.error_code = appendBatch(broker, topic.name, part, partition_response.base_offset);
            if (request.acks == 0 && partition_response.error_code)
                throwProtocol("Unacknowledged Kafka produce failed");
        }
    }
    if (request.acks == 0)
        return {};
    return encodeResponse(header, response);
}

String handleFetch(KafkaBroker & broker, Reader & r, const RequestHeader & header, Int32 & wait_ms)
{
    const auto request = decodeRequest<FetchRequest>(r, header.api_version);
    const size_t total_parts = checkFanout(request.topics, [](const FetchTopic & t) { return t.partitions.size(); });
    size_t remaining = request.max_bytes > 0 ? std::min(static_cast<size_t>(request.max_bytes), max_fetch_bytes) : 0;
    bool has_error = false;
    VectorWithMemoryTracking<String> payloads;
    payloads.reserve(total_parts); /// Keep the views in `FetchPartitionResponse` valid until encoding.
    FetchResponse response;
    for (const auto & topic : request.topics)
    {
        auto & topic_response = response.responses.emplace_back();
        topic_response.name = topic.name;
        const bool known_topic = validTopic(broker, topic.name);
        for (const auto & part : topic.partitions)
        {
            auto & partition_response = topic_response.partitions.emplace_back();
            partition_response.partition_index = part.partition;
            partition_response.records = std::string_view{};
            auto set_error = [&](Int16 code)
            {
                partition_response.error_code = code;
                has_error = true;
            };
            if (!known_topic || !validPartition(broker, part.partition))
                set_error(BrokerError::UNKNOWN_TOPIC_OR_PARTITION);
            else if (part.partition_max_bytes < 0)
                set_error(BrokerError::INVALID_FETCH_SIZE);
            else
            {
                try
                {
                    const auto [earliest, latest] = broker.offsets(topic.name, part.partition);
                    partition_response.high_watermark = partition_response.last_stable_offset = latest;
                    partition_response.log_start_offset = earliest;
                    /// With no retention, a cursor issued for an empty partition
                    /// stays valid even if the first batch starts above zero.
                    if (part.fetch_offset < 0)
                        set_error(BrokerError::OFFSET_OUT_OF_RANGE);
                    else if (part.fetch_offset < latest && remaining && part.partition_max_bytes > 0)
                    {
                        const size_t budget = std::min(remaining, static_cast<size_t>(part.partition_max_bytes));
                        String blob = broker.fetch(topic.name, part.partition, part.fetch_offset, latest, budget, payloads.empty());
                        if (!blob.empty())
                        {
                            remaining -= std::min(remaining, blob.size());
                            payloads.push_back(std::move(blob));
                            partition_response.records = payloads.back();
                        }
                    }
                }
                catch (...)
                {
                    tryLogCurrentException(logger(), fmt::format("Fetch failed for {}[{}]", topic.name, part.partition));
                    set_error(BrokerError::KAFKA_STORAGE_ERROR);
                }
            }
        }
    }
    if (payloads.empty() && !has_error && request.min_bytes > 0 && request.max_wait_ms > 0)
        wait_ms = std::min(request.max_wait_ms, 100);
    return encodeResponse(header, response);
}

String handleListOffsets(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<ListOffsetsRequest>(r, header.api_version);
    checkFanout(request.topics, [](const ListOffsetsTopic & t) { return t.partitions.size(); });
    ListOffsetsResponse response;
    for (const auto & topic : request.topics)
    {
        auto & topic_response = response.topics.emplace_back();
        topic_response.name = topic.name;
        const bool known_topic = validTopic(broker, topic.name);
        for (const auto & part : topic.partitions)
        {
            auto & partition_response = topic_response.partitions.emplace_back();
            partition_response.partition_index = part.partition_index;
            if (!known_topic || !validPartition(broker, part.partition_index))
                partition_response.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            else if (part.timestamp != list_offsets_earliest && part.timestamp != list_offsets_latest)
                partition_response.error_code = BrokerError::INVALID_TIMESTAMP;
            else
            {
                try
                {
                    const auto [earliest, latest] = broker.offsets(topic.name, part.partition_index);
                    partition_response.offset = part.timestamp == list_offsets_latest ? latest : earliest;
                }
                catch (...)
                {
                    tryLogCurrentException(logger(), fmt::format("ListOffsets failed for {}[{}]", topic.name, part.partition_index));
                    partition_response.error_code = BrokerError::KAFKA_STORAGE_ERROR;
                }
            }
        }
    }
    return encodeResponse(header, response);
}
}

String KafkaBroker::handle(std::string_view frame, Int32 & wait_ms)
{
    Reader peek(frame);
    const auto key = peek.readInt16();
    const auto version = peek.readInt16();
    Reader reader(frame);
    auto header = RequestHeader::decode(reader, key == toWire(APIKey::APIVersions) && APIVersionsRequest::flexible(version));
    if (key == toWire(APIKey::APIVersions))
    {
        APIVersionsResponse response;
        response.api_keys.assign(std::begin(supported_apis), std::end(supported_apis));
        if (version > APIVersionsRequest::max_version)
        {
            response.error_code = BrokerError::UNSUPPORTED_VERSION;
            header.api_version = 0;
        }
        else
            decodeRequest<APIVersionsRequest>(reader, version);
        return encodeResponse(header, response);
    }

    const auto * api = std::ranges::find(supported_apis, key, &APIVersionRange::api_key);
    if (api == std::end(supported_apis))
        throwProtocol(fmt::format("Unsupported Kafka API {}", key));
    checkVersionSupported(version, api->min_version, api->max_version, "Kafka broker");
    switch (static_cast<APIKey>(key))
    {
        case APIKey::Metadata: return handleMetadata(*this, reader, header);
        case APIKey::Produce: return handleProduce(*this, reader, header);
        case APIKey::Fetch: return handleFetch(*this, reader, header, wait_ms);
        case APIKey::ListOffsets: return handleListOffsets(*this, reader, header);
        default: throwProtocol(fmt::format("Unsupported Kafka API {}", key));
    }
}
}
#endif
