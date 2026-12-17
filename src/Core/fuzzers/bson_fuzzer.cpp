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

/// The input is one BSON document, as it is found in the body of a reply of a MongoDB server.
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

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    try
    {
        const BSON::Document document{StringWithMemoryTracking(reinterpret_cast<const char *>(data), size)};
        BSON::checkBSON(document.view());
    }
    catch (const Exception & e)
    {
        /// Malformed documents are rejected with exceptions, but an exception about a broken invariant is a finding.
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
