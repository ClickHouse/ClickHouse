#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ReadOnlyAfterInit.h>
#include <Common/SignalHandlers.h>
#include <Common/ThreadStatus.h>

#include <base/defines.h>
#include <base/sleep.h>

#include <gtest/gtest.h>

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

#include <sys/mman.h>
#include <unistd.h>

/// The tests make pages of their own read-only, not the global variables, and run in child processes:
/// `ReadOnlyAfterInitMonitor` keeps its state for the lifetime of the process, and one of the tests ends
/// with a segmentation fault. The handler of the signals is the one of the server.

#if defined(OS_LINUX)

namespace
{

using DB::ReadOnlyAfterInitMode;
using DB::ReadOnlyAfterInitMonitor;

/// A failed gtest assertion in the child would not reach the parent, which sees only the exit code.
void require(bool condition, const std::string & what)
{
    if (!condition)
    {
        std::cerr << "failed: " << what << '\n';
        std::_Exit(1);
    }
}

size_t pageSize()
{
    return static_cast<size_t>(sysconf(_SC_PAGESIZE));
}

char * mapPage()
{
    void * page = mmap(nullptr, pageSize(), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    require(page != MAP_FAILED, "mapping a page");
    return static_cast<char *>(page);
}

[[gnu::noinline]] void write(char * address, char value)
{
    *static_cast<volatile char *>(address) = value;
}

/// While the write is handled, the caller's saved frame pointer points at `unmapped`, so the handler's
/// walk faults when it unwinds the caller.
[[gnu::noinline]] void writeWithCorruptFrameChain(char * address, char value, void * unmapped)
{
    auto * frame = static_cast<void * volatile *>(__builtin_frame_address(0));
    void * saved = frame[0];
    frame[0] = unmapped;
    *static_cast<volatile char *>(address) = value;
    frame[0] = saved;
}

/// Taking the frame address makes the CFA of this frame frame-pointer based in every build mode.
[[gnu::noinline, clang::disable_tail_calls]] void writeThroughFramePointerFrame(char * address, char value, void * unmapped)
{
    void * volatile frame = __builtin_frame_address(0);
    writeWithCorruptFrameChain(address, value, unmapped);
    (void)frame;
}

[[noreturn]] void checkReportMode()
{
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    char * page = mapPage();

    {
        ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Report, {{page, pageSize()}});
        require(monitor.getVariablesBytes() == pageSize(), "the page is taken");

        write(page, 1);
        require(page[0] == 1, "the write is done");
        require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 1, "the write was a fault that the handler allowed");

        /// The write left the page writable, so a write to another place of the page is usually not a fault.
        /// It is reported as well: with the stack trace if it was a fault, by the changed value otherwise.
        write(page + 1024, 2);
        require(page[1024] == 2, "the second write is done");
        for (size_t i = 0; i < 600 && ReadOnlyAfterInitMonitor::getNumReports() < 2; ++i)
            sleepForMilliseconds(100);
        require(ReadOnlyAfterInitMonitor::getNumReports() >= 2, "both writes are reported");

        /// The monitor makes the page read-only again, and then a write is a fault again.
        const size_t writes_before = ReadOnlyAfterInitMonitor::getNumAllowedWrites();
        for (size_t i = 0; i < 600 && ReadOnlyAfterInitMonitor::getNumAllowedWrites() == writes_before; ++i)
        {
            sleepForMilliseconds(100);
            write(page + 2048, 3);
        }
        require(page[2048] == 3, "the third write is done");
        require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == writes_before + 1, "the page became read-only again");
    }

    const size_t writes_before = ReadOnlyAfterInitMonitor::getNumAllowedWrites();
    write(page + 3072, 4);
    require(page[3072] == 4, "the write after the monitor is destroyed is done");
    require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == writes_before, "the destroyed monitor left the page writable");

    std::_Exit(0);
}

[[noreturn]] void checkCheckMode()
{
    char * page = mapPage();

    {
        ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Check, {{page, pageSize()}});
        require(monitor.getVariablesBytes() == pageSize(), "the page is taken");

        /// The page stays writable: there is no handler of signals in this process, a fault would terminate it.
        write(page, 1);
        require(page[0] == 1, "the write is done");
        for (size_t i = 0; i < 600 && ReadOnlyAfterInitMonitor::getNumReports() < 1; ++i)
            sleepForMilliseconds(100);
        require(ReadOnlyAfterInitMonitor::getNumReports() == 1, "the change is reported");

        write(page + 1024, 2);
    }
    require(ReadOnlyAfterInitMonitor::getNumReports() == 2, "the change before the monitor is destroyed is reported");
    require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 0, "no write was a fault");

    std::_Exit(0);
}

[[noreturn]] void checkUnwindFaultInReportMode()
{
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    char * page = mapPage();

    constexpr size_t region_size = 1 << 20;
    void * region = mmap(nullptr, region_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    require(region != MAP_FAILED, "mapping the inaccessible region");

    ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Report, {{page, pageSize()}});

    writeThroughFramePointerFrame(page, 1, static_cast<char *>(region) + region_size / 2);
    require(page[0] == 1, "the write is done");
    require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 1, "the write was a fault that the handler allowed");

    std::_Exit(0);
}

[[noreturn]] void checkFailedStart()
{
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    char * page = mapPage();

    /// The second range is never mapped in a process, so it cannot be made read-only, after the first one was.
    char * never_mapped = reinterpret_cast<char *>(~uintptr_t{0} - 2 * pageSize() + 1);

    bool failed = false;
    try
    {
        ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Report, {{page, pageSize()}, {never_mapped, pageSize()}});
    }
    catch (const DB::Exception &)
    {
        failed = true;
    }
    require(failed, "the monitor does not start");

    write(page, 1);
    require(page[0] == 1, "the write is done");
    require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 0, "the failed start left the page writable");

    std::_Exit(0);
}

[[noreturn]] void checkFailedReportAtShutdown()
{
    DB::MainThreadStatus::getInstance();
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    char * first = mapPage();
    char * second = mapPage();

    {
        ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Report, {{first, pageSize()}, {second, pageSize()}});

        /// The record of this write waits for the report, and the destructor of the monitor is the one to do it.
        write(first, 1);
        require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 1, "the write was a fault that the handler allowed");

        /// From now on every allocation of this thread fails, so the report in the destructor fails.
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        DB::CurrentThread::get().untracked_memory_limit = 0;
        DB::CurrentThread::flushUntrackedMemory();
        DB::CurrentThread::get().memory_tracker.resetCounters();
        DB::CurrentThread::get().memory_tracker.setHardLimit(1);
    }
    DB::CurrentThread::get().memory_tracker.setHardLimit(0);

    /// The second page was not written, so only the destructor could make it writable.
    write(second, 2);
    require(second[0] == 2, "the write after the monitor is destroyed is done");
    require(ReadOnlyAfterInitMonitor::getNumAllowedWrites() == 1, "the destroyed monitor left the pages writable");

    std::_Exit(0);
}

[[noreturn]] void checkEnforceMode()
{
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    /// The handler of a fatal signal waits for the thread that logs the fault, and there is no such thread here.
    HandledSignals::instance().fatal_error_printed.test_and_set();
    char * page = mapPage();

    ReadOnlyAfterInitMonitor monitor(ReadOnlyAfterInitMode::Enforce, {{page, pageSize()}});
    write(page, 1);

    std::_Exit(0);
}

}

/// The page stays writable, and the changes of its contents are reported.
TEST(ReadOnlyAfterInitDeathTest, CheckMode)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkCheckMode(), ::testing::ExitedWithCode(0), ".*");
}

/// A write is allowed and reported, also when it is not a fault because of an earlier write to the page.
/// The page becomes read-only again, and the destroyed monitor leaves it writable.
TEST(ReadOnlyAfterInitDeathTest, ReportMode)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkReportMode(), ::testing::ExitedWithCode(0), ".*");
}

/// The handler of the write blocks the fault signals. A fault in the walk of the stack of the writer
/// must be recovered and the write resumed, instead of killing the process.
TEST(ReadOnlyAfterInitDeathTest, UnwindFaultInReportMode)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkUnwindFaultInReportMode(), ::testing::ExitedWithCode(0), ".*");
}

/// A monitor that failed to start leaves nothing read-only.
TEST(ReadOnlyAfterInitDeathTest, FailedStart)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkFailedStart(), ::testing::ExitedWithCode(0), ".*");
}

/// The variables become writable when the monitor is destroyed, also if its last report fails.
TEST(ReadOnlyAfterInitDeathTest, FailedReportAtShutdown)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkFailedReportAtShutdown(), ::testing::ExitedWithCode(0), ".*");
}

/// A write terminates the process.
TEST(ReadOnlyAfterInitDeathTest, EnforceMode)
{
    if (!ReadOnlyAfterInitMonitor::isSupported())
        GTEST_SKIP() << "This build does not make memory read-only after startup";
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkEnforceMode(), ::testing::KilledBySignal(SIGSEGV), ".*");
}

#endif
