#if !defined(OS_WINDOWS)
#include <Server/KafkaBroker.h>

#include <Core/UUID.h>

#include <Interpreters/Session.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Compression.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <base/arithmeticOverflow.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <optional>

namespace DB
{
using namespace Kafka::Protocol;
namespace BrokerError = Kafka::BrokerError;

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int TOO_FEW_LIVE_REPLICAS;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int UNKNOWN_STATUS_OF_INSERT;
    extern const int VIOLATED_CONSTRAINT;
}

namespace
{
/// Of a response, also if others use up the memory.
constexpr size_t min_fetch_bytes = 256 << 10;
constexpr size_t max_fetch_bytes = 64 * 1024 * 1024;
constexpr Int32 max_fetch_wait_ms = 5000;
/// Older clients cannot read it (KIP-110).
constexpr Int16 fetch_zstd_min_version = 10;

LoggerPtr logger()
{
    static LoggerPtr log = getLogger("KafkaBroker");
    return log;
}

constexpr APIVersionRange supported_apis[] = {
    {toWire(APIKey::Produce), 3, 7},
    {toWire(APIKey::Fetch), 4, 10},
    {toWire(APIKey::ListOffsets), 1, 4},
    {toWire(APIKey::Metadata), 4, 8},
    {toWire(APIKey::APIVersions), 0, APIVersionsRequest::max_version},
    {toWire(APIKey::InitProducerId), 0, 1},
};

VectorWithMemoryTracking<APIVersionRange> supportedAPIs(const KafkaBroker & broker)
{
    VectorWithMemoryTracking<APIVersionRange> result(std::begin(supported_apis), std::end(supported_apis));
    if (broker.groups)
        result.insert(result.end(), KafkaGroups::supportedAPIs().begin(), KafkaGroups::supportedAPIs().end());
    return result;
}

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

/// A client can ask for everything that `Metadata` shows in one request, but not for more. A topic can be there several times: the Java
/// consumer keeps its partitions in turns, and begins a new entry whenever the topic changes.
template <typename Topics, typename CountFn>
size_t checkFanout(const KafkaBroker & broker, const Topics & topics, CountFn && count_fn)
{
    const size_t max_partitions = broker.endpoint.topics.size() * broker.endpoint.partitions;
    if (topics.size() > max_partitions)
        throwProtocol(fmt::format("Too many topics: {} (max {})", topics.size(), max_partitions));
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

Int16 decodeBatch(
    KafkaBroker & broker, const ProducePartitionData & part, Int16 version, RecordBatch & batch, std::optional<KafkaMemory::Lease> & memory)
{
    if (!part.records || part.records->size() < record_batch_header_size)
        return BrokerError::CORRUPT_MESSAGE;
    if (part.records->size() > KafkaBroker::max_batch_bytes)
        return BrokerError::MESSAGE_TOO_LARGE;

    /// The attributes follow the base offset, length, leader epoch, magic and CRC. The number of records is the end of the header.
    Reader fields(*part.records);
    fields.skip(8 + 4 + 4 + 1 + 4);
    const auto compression = static_cast<CompressionType>(fields.readInt16() & 7);
    fields.skip(record_batch_header_size - 8 - 4 - 4 - 1 - 4 - 2 - 4);
    const Int32 count = fields.readInt32();
    if (count > kafka_offsets_per_block)
        return BrokerError::MESSAGE_TOO_LARGE;
    if (!compressionSupported(compression) || (compression == CompressionType::Zstd && version < produce_zstd_min_version))
        return BrokerError::UNSUPPORTED_COMPRESSION_TYPE;

    /// Without waiting, because the connection can hold the memory of earlier requests. The client repeats the batch.
    const auto reserve = [&](size_t bytes)
    {
        auto lease = broker.request_memory.tryReserve(bytes + std::max(count, 0) * sizeof(BatchRecord));
        if (!lease)
            throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES, "Not enough memory to decompress a batch from a Kafka client");
        memory.emplace(std::move(*lease));
    };

    try
    {
        Reader reader(*part.records);
        batch = RecordBatch::decode(reader, KafkaBroker::max_decompressed_batch_bytes, reserve);
        if (!reader.empty() || batch.records.empty() || batch.last_offset_delta != static_cast<Int32>(batch.records.size() - 1))
            return BrokerError::CORRUPT_MESSAGE;
        const bool is_plain = batch.producer_id == -1 && batch.producer_epoch == -1 && batch.base_sequence == -1;
        const bool is_idempotent = batch.producer_id >= 0 && batch.producer_epoch >= 0 && batch.base_sequence >= 0;
        if ((batch.attributes & ~7) != 0 || !(is_plain || is_idempotent))
            return BrokerError::INVALID_CONFIG;
        Int32 ordinal = 0;
        for (const auto & record : batch.records)
        {
            Int64 timestamp;
            if (record.offset_delta != ordinal++ || common::addOverflow(batch.first_timestamp, record.timestamp_delta, timestamp))
                return BrokerError::INVALID_RECORD;
        }
    }
    catch (const DecompressedSizeException &)
    {
        /// The Java client splits the batch then.
        return BrokerError::MESSAGE_TOO_LARGE;
    }
    catch (const Kafka::Exception &)
    {
        return BrokerError::CORRUPT_MESSAGE;
    }

    return BrokerError::NONE;
}

/// Clients repeat a request after `KAFKA_STORAGE_ERROR`. Do not make them repeat what cannot succeed.
Int16 currentErrorCode()
{
    const int code = getCurrentExceptionCode();
    if (code == ErrorCodes::ACCESS_DENIED)
        return BrokerError::TOPIC_AUTHORIZATION_FAILED;
    if (code == ErrorCodes::VIOLATED_CONSTRAINT)
        return BrokerError::INVALID_RECORD;
    if (code == ErrorCodes::TOO_FEW_LIVE_REPLICAS)
        return BrokerError::NOT_ENOUGH_REPLICAS;
    if (code == ErrorCodes::UNKNOWN_STATUS_OF_INSERT)
        return BrokerError::NOT_ENOUGH_REPLICAS_AFTER_APPEND;
    return BrokerError::KAFKA_STORAGE_ERROR;
}

/// Every replica can do everything, so each one calls itself the leader. Clients go to another one when it does not answer.
/// One that answers but cannot write names the next one, or its clients would always come back.
Int32 chooseLeader(const KafkaBroker & broker)
{
    const auto & [id, brokers] = std::tie(broker.endpoint.broker_id, broker.endpoint.brokers);
    const auto self = std::ranges::find(brokers, id, &KafkaBrokerAddress::id);
    if (self == brokers.end() || isKafkaTableWritable(broker.session.makeQueryContext(), broker.endpoint))
        return id;
    return std::next(self) == brokers.end() ? brokers.front().id : std::next(self)->id;
}

MetadataTopic makeMetadataTopic(const KafkaBroker & broker, const String & name, Int32 leader)
{
    MetadataTopic topic;
    topic.name = name;
    topic.topic_authorized_operations = std::numeric_limits<Int32>::min();
    if (!validTopic(broker, name))
    {
        topic.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
        return topic;
    }
    decltype(MetadataPartition::replica_nodes) replicas;
    for (const auto & address : broker.endpoint.brokers)
        replicas.push_back(address.id);
    if (replicas.empty())
        replicas.push_back(leader);
    for (Int32 p = 0; p < broker.endpoint.partitions; ++p)
        topic.partitions.push_back({BrokerError::NONE, p, leader, 0, replicas, replicas, {}});
    return topic;
}

void checkSupported(const KafkaBroker & broker, const RequestHeader & header)
{
    const auto apis = supportedAPIs(broker);
    const auto api = std::ranges::find(apis, header.api_key, &APIVersionRange::api_key);
    if (api == apis.end())
        throwProtocol(fmt::format("Unsupported Kafka API {}", header.api_key));
    checkVersionSupported(header.api_version, api->min_version, api->max_version, "Kafka broker");
}

RequestHeader decodeHeader(const KafkaBroker & broker, Reader & reader)
{
    auto header = RequestHeader::decode(reader, /*flexible=*/false);
    checkSupported(broker, header);
    return header;
}

String handleMetadata(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<MetadataRequest>(r, header.api_version);
    MetadataResponse response;
    for (const auto & [id, host, port] : broker.endpoint.brokers)
        response.brokers.push_back({id, host, port, std::nullopt});
    if (response.brokers.empty())
        response.brokers.push_back({broker.endpoint.broker_id, broker.host, static_cast<Int32>(broker.port), std::nullopt});
    response.cluster_id = "kafkahouse";
    response.controller_id = broker.endpoint.broker_id;
    const Int32 leader = chooseLeader(broker);
    if (!request.topics)
    {
        for (const auto & name : broker.endpoint.topics)
            response.topics.push_back(makeMetadataTopic(broker, name, leader));
    }
    else
    {
        /// Clients ask for topics that do not exist too, to learn about it.
        constexpr size_t max_metadata_topics = 1024;
        if (request.topics->size() > max_metadata_topics)
            throwProtocol(fmt::format("Too many topics in Metadata: {}", request.topics->size()));
        for (const auto & t : *request.topics)
            response.topics.push_back(makeMetadataTopic(broker, t.name.value_or(""), leader));
    }
    return encodeResponse(header, response);
}

struct InitProducerIdResponse
{
    Int16 error_code = BrokerError::NONE;
    Int64 producer_id = -1;
    Int16 producer_epoch = -1;

    void encode(Writer & writer, Int16) const
    {
        writer.writeInt32(0); /// Throttle time.
        writer.writeInt16(error_code);
        writer.writeInt64(producer_id);
        writer.writeInt16(producer_epoch);
    }
};

String handleInitProducerId(Reader & r, const RequestHeader & header)
{
    const auto transactional_id = r.readNullableString();
    r.readInt32(); /// Transaction timeout.
    if (!r.empty())
        throwProtocol("Trailing bytes in request");
    InitProducerIdResponse response;
    if (transactional_id)
        response.error_code = BrokerError::INVALID_CONFIG;
    else
    {
        /// Random, so that replicas do not need to coordinate. Every client start gets a new one.
        response.producer_id = static_cast<Int64>(UUIDHelpers::getHighBytes(UUIDHelpers::generateV4()) >> 1);
        response.producer_epoch = 0;
    }
    return encodeResponse(header, response);
}

String handleFetch(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<FetchRequest>(r, header.api_version);
    const size_t total_parts = checkFanout(broker, request.topics, [](const FetchTopic & t) { return t.partitions.size(); });
    if (request.session_id != 0)
    {
        /// Every response says that there is no session, so that all requests have all partitions.
        FetchResponse response;
        response.error_code = BrokerError::FETCH_SESSION_ID_NOT_FOUND;
        return encodeResponse(header, response);
    }
    const bool can_read = broker.endpoint.compression != CompressionType::Zstd || header.api_version >= fetch_zstd_min_version;
    const auto wait = std::chrono::milliseconds(request.min_bytes > 0 ? std::clamp(request.max_wait_ms, 0, max_fetch_wait_ms) : 0);
    const auto deadline = KafkaLog::Clock::now() + wait;

    std::optional<KafkaLog::Waiter> waiter;
    while (true)
    {
        const auto pass_start = KafkaLog::Clock::now();
        broker.response_memory.emplace(broker.memory.reserveUpTo(
            request.max_bytes > 0 ? std::min(static_cast<size_t>(request.max_bytes), max_fetch_bytes) : 0, min_fetch_bytes));
        size_t remaining = request.max_bytes > 0 ? std::min(static_cast<size_t>(request.max_bytes), broker.response_memory->size()) : 0;
        bool has_error = false;
        VectorWithMemoryTracking<StringWithMemoryTracking> payloads;
        payloads.reserve(total_parts); /// Keep the views in `FetchPartitionResponse` valid until encoding.
        std::shared_ptr<KafkaLog::History> history;
        std::optional<Int16> history_error;
        if (total_parts > 1 && remaining && can_read)
        {
            VectorWithMemoryTracking<KafkaLog::Position> positions;
            for (const auto & topic : request.topics)
                for (const auto & part : topic.partitions)
                    if (validTopic(broker, topic.name) && validPartition(broker, part.partition) && part.fetch_offset >= 0 && part.partition_max_bytes > 0)
                        positions.push_back({{topic.name, part.partition}, part.fetch_offset, static_cast<size_t>(part.partition_max_bytes)});
            try
            {
                history = broker.log.readHistory(broker.session, positions, remaining);
            }
            catch (...)
            {
                tryLogCurrentException(logger(), "Fetch failed");
                history_error = currentErrorCode();
            }
        }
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
                else if (!can_read)
                    set_error(BrokerError::UNSUPPORTED_COMPRESSION_TYPE);
                else if (part.partition_max_bytes < 0)
                    set_error(BrokerError::INVALID_FETCH_SIZE);
                else if (part.fetch_offset < 0)
                    set_error(BrokerError::OFFSET_OUT_OF_RANGE);
                else if (history_error)
                    set_error(*history_error);
                else
                {
                    try
                    {
                        const size_t budget = std::min(remaining, static_cast<size_t>(part.partition_max_bytes));
                        auto slice = broker.log.read(
                            broker.session, {topic.name, part.partition}, part.fetch_offset, budget, payloads.empty() && budget > 0, pass_start, history.get());
                        if (slice.out_of_range)
                        {
                            set_error(BrokerError::OFFSET_OUT_OF_RANGE);
                            continue;
                        }
                        partition_response.high_watermark = partition_response.last_stable_offset = slice.bounds.end;
                        partition_response.log_start_offset = slice.bounds.first;
                        if (!slice.records.empty())
                        {
                            remaining -= std::min(remaining, slice.records.size());
                            payloads.push_back(std::move(slice.records));
                            partition_response.records = payloads.back();
                        }
                    }
                    catch (...)
                    {
                        tryLogCurrentException(logger(), fmt::format("Fetch failed for {}[{}]", topic.name, part.partition));
                        set_error(currentErrorCode());
                    }
                }
            }
        }
        if (!payloads.empty() || has_error || KafkaLog::Clock::now() >= deadline)
        {
            auto result = encodeResponse(header, response);
            broker.response_memory->shrink(result.size());
            return result;
        }
        broker.response_memory.reset();
        if (waiter)
        {
            waiter->wait(deadline);
            continue;
        }
        /// Read once more after the registration to not miss anything.
        VectorWithMemoryTracking<KafkaKey> keys;
        for (const auto & topic : request.topics)
            for (const auto & part : topic.partitions)
                keys.emplace_back(topic.name, part.partition);
        waiter.emplace(broker.log, std::move(keys));
    }
}

String handleListOffsets(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<ListOffsetsRequest>(r, header.api_version);
    checkFanout(broker, request.topics, [](const ListOffsetsTopic & t) { return t.partitions.size(); });
    ListOffsetsResponse response;
    const auto start = KafkaLog::Clock::now();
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
                    /// A client that reads up to the end must not miss a record that another server has confirmed.
                    if (part.timestamp == list_offsets_latest)
                        broker.log.waitForConfirmed(broker.session, {topic.name, part.partition_index}, start);
                    const auto [earliest, latest] = broker.log.bounds(broker.session, {topic.name, part.partition_index}, start);
                    partition_response.offset = part.timestamp == list_offsets_latest ? latest : earliest;
                }
                catch (...)
                {
                    tryLogCurrentException(logger(), fmt::format("ListOffsets failed for {}[{}]", topic.name, part.partition_index));
                    partition_response.error_code = currentErrorCode();
                }
            }
        }
    }
    return encodeResponse(header, response);
}
}

bool KafkaBroker::isProduce(std::string_view frame)
{
    return Reader(frame).readInt16() == toWire(APIKey::Produce);
}

KafkaProduce::KafkaProduce(KafkaBroker & broker, StringWithMemoryTracking frame_, std::optional<KafkaMemory::Lease> memory_)
    : frame(std::move(frame_))
    , memory(std::move(memory_))
{
    Reader reader(frame);
    header = decodeHeader(broker, reader);
    const auto request = decodeRequest<ProduceRequest>(reader, header.api_version);
    acks = request.acks;
    checkFanout(broker, request.topic_data, [](const ProduceTopicData & t) { return t.partition_data.size(); });

    for (const auto & topic : request.topic_data)
    {
        auto & topic_response = response.responses.emplace_back();
        topic_response.name = topic.name;
        const bool known_topic = validTopic(broker, topic.name);
        for (const auto & part : topic.partition_data)
        {
            auto & partition_response = topic_response.partition_responses.emplace_back();
            partition_response.index = part.index;
            if (request.acks < -1 || request.acks > 1)
                partition_response.error_code = BrokerError::INVALID_REQUIRED_ACKS;
            else if (request.transactional_id.has_value())
                partition_response.error_code = BrokerError::INVALID_CONFIG;
            else if (!known_topic || !validPartition(broker, part.index))
                partition_response.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            else
            {
                auto & item = pending.emplace_back(
                    Pending{response.responses.size() - 1, topic_response.partition_responses.size() - 1, {}, {}, {}});
                try
                {
                    partition_response.error_code = decodeBatch(broker, part, header.api_version, item.batch, item.memory);
                    if (partition_response.error_code)
                        continue;
                    item.result = broker.writer.append(
                        broker.session, {topic.name, part.index}, item.batch, /*quorum=*/request.acks == -1, request.timeout_ms);
                }
                catch (...)
                {
                    tryLogCurrentException(logger(), "Kafka produce failed");
                    partition_response.error_code = currentErrorCode();
                }
            }
        }
    }
}

KafkaProduce::~KafkaProduce()
{
    for (auto & item : pending)
        if (item.result.valid())
            item.result.wait();
}

bool KafkaProduce::isReady() const
{
    return std::ranges::all_of(pending, [](const auto & item)
    {
        return !item.result.valid() || item.result.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
    });
}

String KafkaProduce::finish()
{
    for (auto & item : pending)
    {
        if (!item.result.valid())
            continue;
        auto & partition_response = response.responses[item.topic].partition_responses[item.partition];
        try
        {
            const auto result = item.result.get();
            partition_response.error_code = result.error;
            partition_response.base_offset = result.offset;
            /// Without it the Java client repeats the request instead of starting over with new sequence numbers.
            if (result.error == BrokerError::UNKNOWN_PRODUCER_ID)
                partition_response.log_start_offset = 0;
        }
        catch (...)
        {
            tryLogCurrentException(logger(), "Kafka produce failed");
            partition_response.error_code = currentErrorCode();
        }
    }
    if (acks == 0)
    {
        for (const auto & topic_response : response.responses)
            for (const auto & partition_response : topic_response.partition_responses)
                if (partition_response.error_code)
                    throwProtocol("Unacknowledged Kafka produce failed");
        return {};
    }
    return encodeResponse(header, response);
}

String KafkaBroker::handle(std::string_view frame)
{
    Reader peek(frame);
    const auto key = peek.readInt16();
    const auto version = peek.readInt16();
    Reader reader(frame);
    auto header = RequestHeader::decode(reader, key == toWire(APIKey::APIVersions) && APIVersionsRequest::flexible(version));
    if (key == toWire(APIKey::APIVersions))
    {
        APIVersionsResponse response;
        response.api_keys = supportedAPIs(*this);
        if (version > APIVersionsRequest::max_version)
        {
            response.error_code = BrokerError::UNSUPPORTED_VERSION;
            header.api_version = 0;
        }
        else
            decodeRequest<APIVersionsRequest>(reader, version);
        return encodeResponse(header, response);
    }

    checkSupported(*this, header);
    switch (static_cast<APIKey>(key))
    {
        case APIKey::Metadata: return handleMetadata(*this, reader, header);
        case APIKey::Fetch: return handleFetch(*this, reader, header);
        case APIKey::ListOffsets: return handleListOffsets(*this, reader, header);
        case APIKey::InitProducerId: return handleInitProducerId(reader, header);
        default:
            return buildFrame([&](Writer & body)
            {
                ResponseHeader{header.correlation_id}.encode(body, false);
                groups->handle(session, endpoint, header, reader, body);
            });
    }
}
}
#endif
