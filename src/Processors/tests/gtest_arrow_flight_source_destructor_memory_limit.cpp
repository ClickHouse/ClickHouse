#include "config.h"

#if USE_ARROWFLIGHT

#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sources/ArrowFlightSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/ArrowFlight/ArrowFlightConnection.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cstdlib>
#include <iostream>
#include <optional>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ARROWFLIGHT_CONNECTION_FAILURE;
}

/// Destroying the stream of an `ArrowFlightSource` allocates (resetting its pipeline builds an empty one). With
/// `min_allocation_size_to_throw_on_memory_limit` set, such an allocation can throw `MEMORY_LIMIT_EXCEEDED`,
/// and an exception leaving the destructor calls `std::terminate`. Without the fix this test aborts.
TEST(ArrowFlightSource, DestructorDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    Block header{ColumnWithTypeAndName(ColumnInt64::create(), std::make_shared<DataTypeInt64>(), "x")};
    auto source = std::make_shared<ArrowFlightSource>([](ArrowIPC::IPCMessage &) { return false; }, header, nullptr);

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    auto disarm = [&]
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    };
    SCOPE_EXIT_SAFE({ disarm(); });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    total_memory_tracker.resetCounters();
    thread_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1);
    thread_tracker.setHardLimit(1);

    source.reset();

    disarm();
    EXPECT_EQ(source, nullptr);
}

namespace
{

/// A failed gtest assertion in the child would not reach the parent, which sees only the exit code.
void require(bool condition, const char * what)
{
    if (!condition)
    {
        std::cerr << "failed: " << what << '\n';
        std::_Exit(1);
    }
}

/// After a failed call no stream exists, and the source holds the last reference to the context of the call, whose
/// release allocates.
[[noreturn]] void releaseSourceAfterFailedCall()
{
    MainThreadStatus::getInstance();

    /// A bound socket that does not listen: connections to its port are refused.
    int socket_fd = socket(AF_INET, SOCK_STREAM, 0);
    require(socket_fd >= 0, "socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    require(bind(socket_fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0, "bind");
    socklen_t address_size = sizeof(address);
    require(getsockname(socket_fd, reinterpret_cast<sockaddr *>(&address), &address_size) == 0, "getsockname");

    StorageArrowFlight::Configuration config;
    config.host = "127.0.0.1";
    config.port = ntohs(address.sin_port);
    auto connection = std::make_shared<ArrowFlightConnection>(config);

    Block header{ColumnWithTypeAndName(ColumnInt64::create(), std::make_shared<DataTypeInt64>(), "x")};
    auto source = std::make_shared<ArrowFlightSource>(connection, VectorWithMemoryTracking<String>{"t"}, header, nullptr);

    std::optional<QueryPipeline> pipeline;
    pipeline.emplace(Pipe(source));
    std::optional<PullingPipelineExecutor> executor;
    executor.emplace(*pipeline);

    Block block;
    int error_code = 0;
    try
    {
        executor->pull(block);
    }
    catch (const Exception & e)
    {
        error_code = e.code();
    }
    require(error_code == ErrorCodes::ARROWFLIGHT_CONNECTION_FAILURE, "the call fails with ARROWFLIGHT_CONNECTION_FAILURE");

    executor.reset();
    pipeline.reset();

    /// Only this thread is limited, as gRPC's threads must not be refused memory. Its counters are not reset: the
    /// teardown frees memory before it allocates, and the thread's usage must stay above the limit.
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    CurrentThread::get().memory_tracker.setHardLimit(1);

    source.reset();

    std::_Exit(0);
}

}

/// Runs in a child process: the threads that gRPC starts must not survive into the rest of the test binary, where a
/// test that limits the global memory tracker would refuse their allocations. Without the fix the child aborts.
TEST(ArrowFlightSourceDeathTest, DestructorDoesNotThrowOnMemoryLimitAfterFailedCall)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(releaseSourceAfterFailedCall(), ::testing::ExitedWithCode(0), ".*");
}

#endif
