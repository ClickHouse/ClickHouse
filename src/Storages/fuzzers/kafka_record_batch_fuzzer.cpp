#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <base/unit.h>


/// The `records` field of a `Fetch` response: a sequence of record batches, compressed or not, which a consumer
/// decodes and turns into records. The first byte chooses how: bit 0 is `read_committed`, and bits 1 to 3 are
/// the number of aborted transactions, each of 16 bytes (the producer id and the first offset) after the byte.
/// The rest is the blob.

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

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    using namespace DB::Kafka::Protocol;

    if (size < 1)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    DB::CurrentThread::get().memory_tracker.resetCounters();
    DB::CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const UInt8 flags = data[0];
    const bool read_committed = (flags & 1) != 0;
    const size_t aborted_count = (flags >> 1) & 7;
    std::string_view input(reinterpret_cast<const char *>(data) + 1, size - 1);

    try
    {
        DB::VectorWithMemoryTracking<AbortedTransactionRange> aborted;
        if (input.size() < aborted_count * 16)
            return 0;
        Reader header(input.substr(0, aborted_count * 16));
        for (size_t i = 0; i < aborted_count; ++i)
        {
            const Int64 producer_id = header.readInt64();
            const Int64 first_offset = header.readInt64();
            aborted.push_back({producer_id, first_offset});
        }
        input.remove_prefix(aborted_count * 16);

        auto decoded = decodeBatches(input);
        (void)decoded;

        auto assembled = assembleFetchedRecords(input, 0, read_committed, std::move(aborted));
        (void)assembled;
    }
    catch (...)
    {
        /// A malformed batch is rejected with an exception. A logical error is a bug of the client.
        if (DB::getCurrentExceptionCode() == DB::ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
