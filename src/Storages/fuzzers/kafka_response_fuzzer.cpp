#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/ConsumerProtocol.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetFetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <base/unit.h>


/// The body of a response of a Kafka broker, as the client decodes it after the size and the response header.
/// The first byte is the API key (as on the wire, or 100 and 101 for the subscription and the assignment of
/// the consumer protocol, which come from other members of a group), the second byte is the version of
/// the response (taken modulo the range of versions that the client speaks when it is outside of it),
/// and the rest is the body. The records of a `Fetch` response are also decoded, as a consumer does.

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    DB::MainThreadStatus::getInstance();
    return 0;
}

namespace
{

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;

template <typename Request>
Int16 chooseVersion(UInt8 selector)
{
    if (selector >= Request::min_version && selector <= Request::max_version)
        return selector;
    const int range = Request::max_version - Request::min_version + 1;
    return static_cast<Int16>(Request::min_version + selector % range);
}

template <typename Request>
typename Request::Response decodeResponse(std::string_view body, UInt8 selector)
{
    Reader reader(body);
    return Request::Response::decode(reader, chooseVersion<Request>(selector));
}

void assembleFetch(const FetchResponse & response)
{
    for (const auto & topic : response.responses)
    {
        for (const auto & partition : topic.partitions)
        {
            if (!partition.records)
                continue;
            DB::VectorWithMemoryTracking<AbortedTransactionRange> aborted;
            if (partition.aborted_transactions)
                for (const auto & transaction : *partition.aborted_transactions)
                    aborted.push_back({transaction.producer_id, transaction.first_offset});
            auto assembled = assembleFetchedRecords(*partition.records, partition.log_start_offset, true, std::move(aborted));
            (void)assembled;
        }
    }
}

void decodeAPIVersions(std::string_view body, UInt8 selector)
{
    /// As the client does: the answer to a version that the broker does not know has the layout of v0.
    if (APIVersionsResponse::peekErrorCode(body) == BrokerError::UNSUPPORTED_VERSION)
    {
        Reader reader(body);
        auto response = APIVersionsResponse::decodeUnsupportedVersion(reader);
        (void)response;
        return;
    }
    auto response = decodeResponse<APIVersionsRequest>(body, selector);
    (void)response;
}

void decode(UInt8 kind, UInt8 selector, std::string_view body)
{
    switch (kind)
    {
        case toWire(APIKey::Produce): (void)decodeResponse<ProduceRequest>(body, selector); break;
        case toWire(APIKey::Fetch): assembleFetch(decodeResponse<FetchRequest>(body, selector)); break;
        case toWire(APIKey::ListOffsets): (void)decodeResponse<ListOffsetsRequest>(body, selector); break;
        case toWire(APIKey::Metadata): (void)decodeResponse<MetadataRequest>(body, selector); break;
        case toWire(APIKey::OffsetCommit): (void)decodeResponse<OffsetCommitRequest>(body, selector); break;
        case toWire(APIKey::OffsetFetch): (void)decodeResponse<OffsetFetchRequest>(body, selector); break;
        case toWire(APIKey::FindCoordinator): (void)decodeResponse<FindCoordinatorRequest>(body, selector); break;
        case toWire(APIKey::JoinGroup): (void)decodeResponse<JoinGroupRequest>(body, selector); break;
        case toWire(APIKey::Heartbeat): (void)decodeResponse<HeartbeatRequest>(body, selector); break;
        case toWire(APIKey::LeaveGroup): (void)decodeResponse<LeaveGroupRequest>(body, selector); break;
        case toWire(APIKey::SyncGroup): (void)decodeResponse<SyncGroupRequest>(body, selector); break;
        case toWire(APIKey::SASLHandshake): (void)decodeResponse<SASLHandshakeRequest>(body, selector); break;
        case toWire(APIKey::APIVersions): decodeAPIVersions(body, selector); break;
        case toWire(APIKey::SASLAuthenticate): (void)decodeResponse<SASLAuthenticateRequest>(body, selector); break;
        case 100: (void)ConsumerSubscription::decode(body); break;
        case 101: (void)ConsumerAssignment::decode(body); break;
        default: break;
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 2)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    DB::CurrentThread::get().memory_tracker.resetCounters();
    DB::CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const UInt8 kind = data[0];
    const UInt8 selector = data[1];
    const std::string_view body(reinterpret_cast<const char *>(data) + 2, size - 2);
    try
    {
        decode(kind, selector, body);
    }
    catch (...)
    {
        /// A malformed response is rejected with an exception. A logical error is a bug of the client.
        if (DB::getCurrentExceptionCode() == DB::ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
