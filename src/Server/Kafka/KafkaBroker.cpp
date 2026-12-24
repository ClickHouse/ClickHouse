#include <Server/Kafka/KafkaBroker.h>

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
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <base/arithmeticOverflow.h>
#include <Common/ProfileEvents.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <optional>

namespace ProfileEvents
{
    extern const Event KafkaProtocolFailures;
}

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
/// The exact bounds of a partition can take a query. For more partitions than this, a position before or after them has to do.
constexpr size_t max_exact_bounds = 100;
/// Of a fetch session, or of a response to `Metadata`.
constexpr size_t max_partitions_together = 1 << 20;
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

VectorWithMemoryTracking<APIVersionRange> supportedAPIs(const KafkaGroups * groups)
{
    VectorWithMemoryTracking<APIVersionRange> result(std::begin(supported_apis), std::end(supported_apis));
    if (groups)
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
    return broker.endpoint.hasTopic(topic);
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
    const bool has_pattern = std::ranges::any_of(broker.endpoint.topics, [](const String & name) { return name.ends_with('*'); });
    const size_t max_partitions = has_pattern ? max_partitions_together : broker.endpoint.topics.size() * broker.endpoint.partitions;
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
    size_t reserved = 0;
    const auto reserve = [&](size_t bytes)
    {
        memory.reset();
        reserved = bytes;
        auto lease = broker.request_memory.tryReserve(bytes + std::max(count, 0) * sizeof(BatchRecord));
        if (!lease)
            throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES, "Not enough memory for a batch from a Kafka client");
        memory.emplace(std::move(*lease));
    };

    /// A small record takes many times its size. `decode` rejects a larger count than the bytes can have.
    constexpr size_t min_record_size = 7;
    if (compression == CompressionType::None && count > 0 && static_cast<size_t>(count) <= part.records->size() / min_record_size)
        reserve(0);

    try
    {
        Reader reader(*part.records);
        batch = RecordBatch::decode(reader, {KafkaBroker::max_decompressed_batch_bytes, KafkaBroker::max_batch_headers, reserve});
        if (!reader.empty() || batch.records.empty() || batch.last_offset_delta != static_cast<Int32>(batch.records.size() - 1))
            return BrokerError::CORRUPT_MESSAGE;
        const bool is_plain = batch.producer_id == -1 && batch.producer_epoch == -1 && batch.base_sequence == -1;
        const bool is_idempotent = batch.producer_id >= 0 && batch.producer_epoch >= 0 && batch.base_sequence >= 0;
        if ((batch.attributes & ~7) != 0 || !(is_plain || is_idempotent))
            return BrokerError::INVALID_CONFIG;
        size_t headers = 0;
        for (const auto & record : batch.records)
            headers += record.headers.capacity();
        if (headers)
            reserve(reserved + headers * sizeof(Kafka::RecordHeader));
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
    catch (const TooManyHeadersException &)
    {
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
    ProfileEvents::increment(ProfileEvents::KafkaProtocolFailures);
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
    const auto apis = supportedAPIs(broker.groups);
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
    response.controller_id = broker.endpoint.broker_id;
    const Int32 leader = chooseLeader(broker);
    if (!request.topics)
    {
        for (const auto & name : broker.endpoint.topics)
            if (!name.ends_with('*'))
                response.topics.push_back(makeMetadataTopic(broker, name, leader));
    }
    else
    {
        /// Clients ask for topics that do not exist too, to learn about it.
        constexpr size_t max_metadata_topics = 1024;
        if (request.topics->size() > max_metadata_topics)
            throwProtocol(fmt::format("Too many topics in Metadata: {}", request.topics->size()));
        SetWithMemoryTracking<String> names;
        size_t partitions = 0;
        for (const auto & t : *request.topics)
        {
            if (!names.insert(t.name.value_or("")).second)
                continue;
            response.topics.push_back(makeMetadataTopic(broker, t.name.value_or(""), leader));
            partitions += response.topics.back().partitions.size();
            if (partitions > max_partitions_together)
                throwProtocol(fmt::format("Too many partitions in Metadata (max {}), ask for fewer topics", max_partitions_together));
        }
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

struct FetchItem
{
    KafkaKey key;
    Int64 offset;
    Int32 max_bytes;
};

/// Applies the request to the session of the connection. Returns an error for the whole request.
Int16 updateFetchSession(KafkaBroker & broker, const FetchRequest & request, const VectorWithMemoryTracking<FetchItem> & items)
{
    auto & session = broker.fetch_session;
    if (request.session_epoch <= 0)
    {
        /// Of the previous session, if there is one.
        session.reset();
        if (request.session_epoch < 0)
            return BrokerError::NONE;
        static std::atomic<UInt32> counter = 0;
        session = std::make_unique<KafkaFetchSession>(broker.log, static_cast<Int32>((counter++ & 0x3fffffff) + 1));
    }
    else if (!session || session->id != request.session_id)
        return BrokerError::FETCH_SESSION_ID_NOT_FOUND;
    else if (session->next_epoch != request.session_epoch)
        return BrokerError::INVALID_FETCH_SESSION_EPOCH;
    else
        session->next_epoch = session->next_epoch == std::numeric_limits<Int32>::max() ? 1 : session->next_epoch + 1;

    VectorWithMemoryTracking<KafkaKey> added;
    for (const auto & item : items)
    {
        if (session->positions.insert_or_assign(item.key, KafkaFetchSession::Position{item.offset, item.max_bytes}).second
            && validTopic(broker, item.key.first) && validPartition(broker, item.key.second))
            added.push_back(item.key);
        session->active.insert(item.key);
    }
    if (session->positions.size() > max_partitions_together)
        throwProtocol(fmt::format("Too many partitions in a fetch session (max {})", max_partitions_together));
    /// Before the first read, to not miss anything.
    session->waiter.add(added);

    /// Last, like Apache Kafka: a partition that is also in the request is forgotten.
    for (const auto & topic : request.forgotten_topics_data)
        for (const auto partition : topic.partitions)
        {
            const KafkaKey key{topic.name, partition};
            session->waiter.remove(key);
            session->positions.erase(key);
            session->active.erase(key);
        }
    return BrokerError::NONE;
}

/// What the session has to read now.
VectorWithMemoryTracking<FetchItem> activeItems(KafkaFetchSession & session)
{
    if (const auto changed = session.waiter.takeChanged())
    {
        for (const auto & key : *changed)
            if (session.positions.contains(key))
                session.active.insert(key);
    }
    else
        for (const auto & [key, _] : session.positions)
            session.active.insert(key);

    VectorWithMemoryTracking<FetchItem> result;
    result.reserve(session.active.size());
    const auto add = [&](auto begin, auto end)
    {
        for (auto it = begin; it != end; ++it)
        {
            const auto & position = session.positions.at(*it);
            result.push_back({*it, position.offset, position.max_bytes});
        }
    };
    const auto middle = session.active.upper_bound(session.last_key);
    add(middle, session.active.end());
    add(session.active.begin(), middle);
    return result;
}

String handleFetch(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<FetchRequest>(r, header.api_version);
    checkFanout(broker, request.topics, [](const FetchTopic & t) { return t.partitions.size(); });
    VectorWithMemoryTracking<FetchItem> items;
    for (const auto & topic : request.topics)
        for (const auto & part : topic.partitions)
            items.push_back({{topic.name, part.partition}, part.fetch_offset, part.partition_max_bytes});
    if (const auto error = updateFetchSession(broker, request, items); error != BrokerError::NONE)
    {
        FetchResponse response;
        response.error_code = error;
        return encodeResponse(header, response);
    }
    auto * session = broker.fetch_session.get();
    /// The first response of a session has all partitions.
    const bool is_full = !session || request.session_epoch == 0;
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
        if (session)
            items = activeItems(*session);
        bool has_error = false;
        bool has_logged = false;
        VectorWithMemoryTracking<StringWithMemoryTracking> payloads;
        payloads.reserve(items.size()); /// Keep the views in `FetchPartitionResponse` valid until encoding.
        std::shared_ptr<KafkaLog::History> history;
        std::optional<Int16> history_error;
        if (items.size() > 1 && remaining && can_read)
        {
            VectorWithMemoryTracking<KafkaLog::Position> positions;
            for (const auto & [key, offset, max_bytes] : items)
                if (validTopic(broker, key.first) && validPartition(broker, key.second) && offset >= 0 && max_bytes > 0)
                    positions.push_back({key, offset, static_cast<size_t>(max_bytes)});
            try
            {
                history = broker.log.readHistory(broker.session, positions, remaining, pass_start);
            }
            catch (...)
            {
                tryLogCurrentException(logger(), "Fetch failed");
                history_error = currentErrorCode();
            }
        }
        FetchResponse response;
        response.session_id = session ? session->id : 0;
        for (const auto & [key, offset, max_bytes] : items)
        {
            FetchPartitionResponse partition_response;
            partition_response.partition_index = key.second;
            partition_response.records = std::string_view{};
            bool at_end = false;
            if (!validTopic(broker, key.first) || !validPartition(broker, key.second))
                partition_response.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            else if (!can_read)
                partition_response.error_code = BrokerError::UNSUPPORTED_COMPRESSION_TYPE;
            else if (max_bytes < 0)
                partition_response.error_code = BrokerError::INVALID_FETCH_SIZE;
            else if (offset < 0)
                partition_response.error_code = BrokerError::OFFSET_OUT_OF_RANGE;
            else if (history_error)
                partition_response.error_code = *history_error;
            else
            {
                try
                {
                    const size_t budget = std::min(remaining, static_cast<size_t>(max_bytes));
                    auto slice = broker.log.read(broker.session, key, offset, budget, payloads.empty() && budget > 0, pass_start, history.get());
                    if (slice.out_of_range)
                        partition_response.error_code = BrokerError::OFFSET_OUT_OF_RANGE;
                    else
                    {
                        at_end = slice.at_end;
                        partition_response.high_watermark = partition_response.last_stable_offset = slice.bounds.end;
                        partition_response.log_start_offset = slice.bounds.first;
                        if (!slice.records.empty())
                        {
                            remaining -= std::min(remaining, slice.records.size());
                            payloads.push_back(std::move(slice.records));
                            partition_response.records = payloads.back();
                            if (session)
                                session->last_key = key;
                        }
                    }
                }
                catch (...)
                {
                    /// Often all partitions have the same reason.
                    if (!std::exchange(has_logged, true))
                        tryLogCurrentException(logger(), fmt::format("Fetch failed for {}[{}]", key.first, key.second));
                    partition_response.error_code = currentErrorCode();
                }
            }
            has_error |= partition_response.error_code != BrokerError::NONE;
            if (session && at_end)
                session->active.erase(key);
            if (!is_full && partition_response.error_code == BrokerError::NONE && partition_response.records->empty())
                continue;
            if (response.responses.empty() || response.responses.back().name != key.first)
                response.responses.emplace_back().name = key.first;
            response.responses.back().partitions.push_back(std::move(partition_response));
        }
        /// A client learns at once that it has a session.
        if (!payloads.empty() || has_error || (session && is_full) || KafkaLog::Clock::now() >= deadline)
        {
            auto result = encodeResponse(header, response);
            broker.response_memory->shrink(result.size());
            return result;
        }
        broker.response_memory.reset();
        if (session)
            session->waiter.wait(deadline);
        else if (waiter)
            waiter->wait(deadline);
        else
        {
            /// Read once more after the registration to not miss anything.
            VectorWithMemoryTracking<KafkaKey> keys;
            for (const auto & item : items)
                keys.push_back(item.key);
            waiter.emplace(broker.log).add(keys);
        }
    }
}

String handleListOffsets(KafkaBroker & broker, Reader & r, const RequestHeader & header)
{
    const auto request = decodeRequest<ListOffsetsRequest>(r, header.api_version);
    const size_t total_parts = checkFanout(broker, request.topics, [](const ListOffsetsTopic & t) { return t.partitions.size(); });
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
                    if (total_parts > max_exact_bounds)
                    {
                        const KafkaKey key{topic.name, part.partition_index};
                        partition_response.offset = part.timestamp == list_offsets_latest ? broker.log.currentEnd(broker.session, key, start)
                                                                                          : broker.log.currentStart(broker.session, key, start);
                        continue;
                    }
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
                auto & item = pending.emplace_back(response.responses.size() - 1, topic_response.partition_responses.size() - 1);
                try
                {
                    checkKafkaAccess(broker.session.sessionContext(), broker.endpoint, AccessType::INSERT);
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

KafkaProduce::Pending::~Pending()
{
    if (result.valid())
        result.wait();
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

String handleKafkaAPIVersions(std::string_view frame, const KafkaGroups * groups)
{
    const auto version = Reader(frame.substr(sizeof(Int16))).readInt16();
    Reader reader(frame);
    auto header = RequestHeader::decode(reader, APIVersionsRequest::flexible(version));
    APIVersionsResponse response;
    response.api_keys = supportedAPIs(groups);
    /// Nobody needs version 0 if there is `SaslAuthenticate`, but older versions of librdkafka only look for it.
    response.api_keys.push_back({toWire(APIKey::SASLHandshake), 0, SASLHandshakeRequest::max_version});
    response.api_keys.push_back({toWire(APIKey::SASLAuthenticate), SASLAuthenticateRequest::min_version, SASLAuthenticateRequest::max_version});
    if (version > APIVersionsRequest::max_version)
    {
        response.error_code = BrokerError::UNSUPPORTED_VERSION;
        header.api_version = 0;
    }
    else
        decodeRequest<APIVersionsRequest>(reader, version);
    return encodeResponse(header, response);
}

String KafkaBroker::handle(std::string_view frame)
{
    const auto key = Reader(frame).readInt16();
    if (key == toWire(APIKey::APIVersions))
        return handleKafkaAPIVersions(frame, groups);

    Reader reader(frame);
    const auto header = RequestHeader::decode(reader, false);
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
