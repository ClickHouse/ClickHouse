#include <Core/MongoDB/Connection.h>
#include <Core/fuzzers/walkBSON.h>

#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>
#include <base/unit.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The input is the operation code of a message of a MongoDB server, selected by the first byte,
/// followed by the rest of the message after its header of 16 bytes, as `Connection::receiveReply` reads it.
extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    DB::MainThreadStatus::getInstance();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    using namespace DB;

    if (size < 1)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    /// `OP_MSG`, `OP_COMPRESSED`, the legacy `OP_REPLY`, and an unknown operation.
    static constexpr Int32 operations[] = {2013, 2012, 1, 2004};
    const Int32 operation = operations[data[0] % std::size(operations)];

    /// The default limit of a message, which servers advertise in the handshake.
    static constexpr Int32 max_message_size = 48'000'000;
    static const MongoDB::HostAndPort address{"fuzzer", MongoDB::default_port};

    try
    {
        StringWithMemoryTracking payload(reinterpret_cast<const char *>(data) + 1, size - 1);
        const BSON::Document reply = MongoDB::decodeReply(std::move(payload), operation, max_message_size, address);
        BSON::checkBSON(reply.view());
    }
    catch (const Exception & e)
    {
        /// Malformed replies are rejected with exceptions, but an exception about a broken invariant is a finding.
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
