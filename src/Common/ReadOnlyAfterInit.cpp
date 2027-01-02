#include <Common/ReadOnlyAfterInit.h>

#include <Common/ErrnoException.h>
#include <Common/FramePointers.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SignalHandlers.h>
#include <Common/StackTrace.h>
#include <Common/SymbolIndex.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <base/demangle.h>
#include <base/getThreadId.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <mutex>
#include <optional>

#if defined(CLICKHOUSE_READ_ONLY_AFTER_INIT)
#include <sys/mman.h>
#include <unistd.h>

/// The linker places the variables of `programs/ro_after_init_variables.txt` at the start of `.data` and
/// of `.bss`, in the order of the file. The file starts with the `begin` markers and ends with the `end`
/// markers, so in each of the two sections the variables are between its markers. The markers are aligned
/// to the largest page size of the platform, and a `begin` marker occupies a whole page of that size.
/// So the variables are on whole pages, from the end of the `begin` marker to the `end` marker, and
/// in a binary that is linked without the list there is nothing between the two.
#if defined(__aarch64__)
static constexpr size_t ro_after_init_alignment = 65536;
#else
static constexpr size_t ro_after_init_alignment = 4096;
#endif

extern "C"
{
/// A nonzero initializer puts a variable into `.data`.
alignas(ro_after_init_alignment) char clickhouse_ro_after_init_data_begin[ro_after_init_alignment] = {1};
alignas(ro_after_init_alignment) char clickhouse_ro_after_init_data_end[1] = {1};
alignas(ro_after_init_alignment) char clickhouse_ro_after_init_bss_begin[ro_after_init_alignment];
alignas(ro_after_init_alignment) char clickhouse_ro_after_init_bss_end[1];
}
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_MPROTECT;
    extern const int LOGICAL_ERROR;
}

#if defined(CLICKHOUSE_READ_ONLY_AFTER_INIT)

namespace
{

/// A write that the signal handler let through. The handler fills a record and publishes it with `ready`.
struct Event
{
    std::atomic<bool> ready{false};
    uintptr_t address = 0;
    UInt64 thread_id = 0;
    /// The frames of the writer are `frames[first_frame, num_frames)`, the frames before are of the handler.
    size_t first_frame = 0;
    size_t num_frames = 0;
    FramePointers frames{};
};

/// The handler cannot allocate, so the records are in a fixed array. A variable is reported once,
/// and a write to an address that is already recorded is only counted.
constexpr size_t max_events = 256;
Event events[max_events];
std::atomic<size_t> num_events{0};
std::atomic<size_t> num_writes{0};

/// The number of the reported findings, for the tests.
std::atomic<size_t> num_reports{0};

/// The two ranges of the variables, in `.data` and in `.bss`; zeros until the variables become read-only
/// for the first time. The handler reads only these. They are never reset: a write can fault right before
/// the pages become writable again, and its handler, which runs later, still has to recognize the address.
struct Range
{
    const char * begin_marker_name;
    char * begin_marker;
    char * end_marker;
    std::atomic<uintptr_t> begin{0};
    std::atomic<uintptr_t> end{0};
};
Range ranges[2] = {
    {"clickhouse_ro_after_init_data_begin", clickhouse_ro_after_init_data_begin, clickhouse_ro_after_init_data_end},
    {"clickhouse_ro_after_init_bss_begin", clickhouse_ro_after_init_bss_begin, clickhouse_ro_after_init_bss_end},
};
std::atomic<uintptr_t> page_size{4096};

/// Whether the handler allows and records the writes (`ReadOnlyAfterInitMode::Report`).
std::atomic<bool> report_writes{false};

/// Finds the ranges between the markers and stores them for the handler. Returns their total size.
size_t findRanges()
{
    size_t bytes = 0;
    for (Range & range : ranges)
    {
        /// The writes through `volatile` keep the compiler from deciding that a marker never changes
        /// and from moving it to the read-only data. The markers are outside of the ranges.
        *static_cast<volatile char *>(range.begin_marker) = 1;
        *static_cast<volatile char *>(range.end_marker) = 1;

        char * begin = range.begin_marker + ro_after_init_alignment;
        if (range.end_marker <= begin)
            continue;
        range.begin.store(reinterpret_cast<uintptr_t>(begin));
        range.end.store(reinterpret_cast<uintptr_t>(range.end_marker));
        bytes += range.end_marker - begin;
    }
    return bytes;
}

void protect(int protection)
{
    for (const Range & range : ranges)
    {
        const uintptr_t begin = range.begin.load();
        const uintptr_t end = range.end.load();
        if (begin != end && 0 != mprotect(reinterpret_cast<void *>(begin), end - begin, protection))
            throw ErrnoException(ErrorCodes::CANNOT_MPROTECT, "Cannot change the protection of the global variables that are read-only after startup");
    }
}

/// A description of an address that is not inside a symbol. Not the address itself: the log must not
/// tell where the binary is loaded.
String describeUnknownAddress(uintptr_t address)
{
    for (const Range & range : ranges)
        if (address >= range.begin.load() && address < range.end.load())
            return fmt::format("<unknown, at offset {} from `{}`>", address - reinterpret_cast<uintptr_t>(range.begin_marker), range.begin_marker_name);
    return "<unknown>";
}

/// The name of the variable that the address is inside of.
std::optional<String> findVariable(uintptr_t address)
{
    const auto & symbol_index = SymbolIndex::instance();
    if (const auto * symbol = symbol_index.findSymbolByAddress(reinterpret_cast<const void *>(address)))
        return demangle(symbol_index.getSymbolNameCString(*symbol));
    return {};
}

}

bool handleWriteToReadOnlyAfterInit(int sig, const siginfo_t & info, const ucontext_t & context)
{
    if (sig != SIGSEGV || info.si_code != SEGV_ACCERR)
        return false;

    const uintptr_t address = reinterpret_cast<uintptr_t>(info.si_addr);
    bool found = false;
    for (const Range & range : ranges)
    {
        if (address >= range.begin.load(std::memory_order_relaxed) && address < range.end.load(std::memory_order_relaxed))
            found = true;
    }
    if (!found || !report_writes.load(std::memory_order_relaxed))
        return false;

    /// Only a write can be restarted: after an attempt to execute the page the fault would repeat forever.
    if (getFaultMemoryAccessType(sig, info, context) != "write")
        return false;

    const uintptr_t page_bytes = page_size.load(std::memory_order_relaxed);
    if (0 != mprotect(reinterpret_cast<void *>(address & ~(page_bytes - 1)), page_bytes, PROT_READ | PROT_WRITE))
        return false;

    num_writes.fetch_add(1, std::memory_order_relaxed);

    const size_t recorded = std::min(num_events.load(std::memory_order_relaxed), max_events);
    for (size_t i = 0; i < recorded; ++i)
        if (events[i].ready.load(std::memory_order_acquire) && events[i].address == address)
            return true;

    const size_t index = num_events.fetch_add(1, std::memory_order_relaxed);
    if (index >= max_events)
        return true;

    Event & event = events[index];
    event.address = address;
    event.thread_id = getThreadId();
    const StackTrace stack_trace = captureStackTraceInSignalHandler(context);
    event.first_frame = stack_trace.getOffset();
    event.num_frames = stack_trace.getSize();
    event.frames = stack_trace.getFramePointers();
    event.ready.store(true, std::memory_order_release);
    return true;
}

String describeReadOnlyAfterInitVariable(const void * address_)
{
    const uintptr_t address = reinterpret_cast<uintptr_t>(address_);
    for (const Range & range : ranges)
    {
        if (address >= range.begin.load() && address < range.end.load())
        {
            if (auto name = findVariable(address))
                return *name;
            return describeUnknownAddress(address);
        }
    }
    return {};
}

struct ReadOnlyAfterInitMonitor::Impl
{
    explicit Impl(ReadOnlyAfterInitMode mode_)
        : mode(mode_)
    {
        /// In the `Report` mode the variables are read-only already: a write from now on is a fault,
        /// which the handler records.
        for (size_t i = 0; i < std::size(ranges); ++i)
        {
            const char * begin = reinterpret_cast<const char *>(ranges[i].begin.load());
            const char * end = reinterpret_cast<const char *>(ranges[i].end.load());
            snapshots[i].assign(begin, end);
        }
        thread = ThreadFromGlobalPool([this] { run(); });
    }

    ~Impl()
    {
        stopThread();
    }

    void stopThread()
    {
        if (!thread.joinable())
            return;
        {
            std::lock_guard lock(mutex);
            stop = true;
        }
        stop_event.notify_all();
        thread.join();
    }

    void run()
    {
        setThreadName(ThreadName::READ_ONLY_AFTER_INIT);

        /// In the `Report` mode, a page that was written stays writable until the next iteration, so a variable
        /// that is written all the time costs one fault per page and one comparison of the ranges per interval.
        /// In the `Check` mode, every iteration compares the ranges.
        constexpr auto interval = std::chrono::seconds(1);

        std::unique_lock lock(mutex);
        while (!stop_event.wait_for(lock, interval, [this] { return stop; }))
        {
            try
            {
                if (mode == ReadOnlyAfterInitMode::Check)
                {
                    reportChanges();
                    continue;
                }

                const size_t writes = num_writes.load(std::memory_order_relaxed);
                const bool had_writable_pages = writes != num_handled_writes;
                if (had_writable_pages)
                {
                    num_handled_writes = writes;
                    protect(PROT_READ);
                }

                /// Also when there are no new writes: the handler publishes a record after it has counted
                /// the write, so the record of the last write can appear later than its count.
                report();

                if (had_writable_pages)
                    reportChanges();
            }
            catch (...)
            {
                tryLogCurrentException("ReadOnlyAfterInit");
            }
        }
    }

    void report()
    {
        const size_t recorded = std::min(num_events.load(std::memory_order_relaxed), max_events);

        for (; num_reported_events < recorded; ++num_reported_events)
        {
            const Event & event = events[num_reported_events];
            if (!event.ready.load(std::memory_order_acquire))
                break;

            String variable;
            if (auto name = findVariable(event.address))
            {
                variable = std::move(*name);

                /// Writes to different addresses of one variable are one finding.
                if (!reported_variables.insert(variable).second)
                    continue;
            }
            else
            {
                /// For example, the padding between two variables.
                variable = describeUnknownAddress(event.address);
                reported_variables.insert(variable);
            }

            /// The `Fatal` level makes the tests in CI fail, although the server continues to work.
            num_reports.fetch_add(1, std::memory_order_relaxed);
            LOG_FATAL(
                log,
                "A write to the global variable `{}` that is expected to be read-only after startup, from thread {}. "
                "It is either a memory corruption or a variable to be removed from "
                "`programs/ro_after_init_variables.txt`. The write was allowed. Stack trace of the writer:\n{}",
                variable,
                event.thread_id,
                event.num_frames ? StackTrace::toString(event.frames.data(), event.first_frame, event.num_frames) : "<not available>");
        }

        if (!overflow_reported && num_events.load(std::memory_order_relaxed) > max_events)
        {
            overflow_reported = true;
            LOG_WARNING(
                log,
                "More than {} addresses of global variables that are expected to be read-only after startup were written, "
                "the rest is not reported",
                max_events);
        }
    }

    /// Reports the variables whose values have changed since the previous call. In the `Check` mode all
    /// the writes are found this way. In the `Report` mode, these are the writes that are not faults: a write
    /// makes its page writable until the thread makes it read-only again. There, call it when the pages are
    /// read-only again, or when the thread is stopped.
    void reportChanges()
    {
        const size_t page_bytes = page_size.load(std::memory_order_relaxed);
        for (size_t i = 0; i < std::size(ranges); ++i)
        {
            const char * begin = reinterpret_cast<const char *>(ranges[i].begin.load());
            auto & snapshot = snapshots[i];

            for (size_t page = 0; page < snapshot.size(); page += page_bytes)
            {
                const size_t page_end = std::min(page + page_bytes, snapshot.size());
                if (0 == memcmp(begin + page, snapshot.data() + page, page_end - page))
                    continue;

                const SymbolIndex::Symbol * previous_symbol = nullptr;
                for (size_t offset = page; offset < page_end; ++offset)
                {
                    const char value = begin[offset];
                    if (value == snapshot[offset])
                        continue;
                    snapshot[offset] = value;

                    const void * address = begin + offset;
                    const auto * symbol = SymbolIndex::instance().findSymbolByAddress(address);
                    if (symbol && symbol == previous_symbol)
                        continue;
                    previous_symbol = symbol;
                    reportChange(reinterpret_cast<uintptr_t>(address));
                }
            }
        }
    }

    void reportChange(uintptr_t address)
    {
        String variable;
        if (auto name = findVariable(address))
            variable = std::move(*name);
        else
            variable = describeUnknownAddress(address);

        /// The write that made the page writable changes the variable too, and it is reported with its stack trace.
        if (reported_variables.contains(variable) || !changed_variables.insert(variable).second)
            return;

        num_reports.fetch_add(1, std::memory_order_relaxed);
        LOG_FATAL(
            log,
            "The global variable `{}` that is expected to be read-only after startup has changed. "
            "It is either a memory corruption or a variable to be removed from "
            "`programs/ro_after_init_variables.txt`. {}",
            variable,
            mode == ReadOnlyAfterInitMode::Check
                ? "There is no stack trace of the writer: the server setting `global_variables_read_only_after_startup` "
                  "is `check`, the value `report` gives the stack trace"
                : "It was written while its page was writable after a write to another variable, "
                  "so there is no stack trace of the writer");
    }

    const ReadOnlyAfterInitMode mode;

    LoggerPtr log = getLogger("ReadOnlyAfterInit");
    size_t num_reported_events = 0;
    size_t num_handled_writes = 0;
    /// The variables that are reported with a stack trace, and the ones that are reported without it.
    SetWithMemoryTracking<String> reported_variables;
    SetWithMemoryTracking<String> changed_variables;
    /// The contents of the ranges at the previous check.
    VectorWithMemoryTracking<char> snapshots[std::size(ranges)];
    bool overflow_reported = false;

    std::mutex mutex;
    std::condition_variable stop_event;
    bool stop = false;
    ThreadFromGlobalPool thread;
};

ReadOnlyAfterInitMonitor::ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode mode)
{
    if (mode == ReadOnlyAfterInitMode::Off)
        return;

    variables_bytes = findRanges();
    start(mode);
}

ReadOnlyAfterInitMonitor::ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode mode, const std::vector<std::span<char>> & ranges_for_test)
{
    if (mode == ReadOnlyAfterInitMode::Off)
        return;

    if (ranges_for_test.size() > std::size(ranges))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many ranges for `ReadOnlyAfterInitMonitor`");

    for (size_t i = 0; i < ranges_for_test.size(); ++i)
    {
        Range & range = ranges[i];
        range.begin_marker_name = "the test range";
        range.begin_marker = ranges_for_test[i].data();
        range.begin.store(reinterpret_cast<uintptr_t>(ranges_for_test[i].data()));
        range.end.store(reinterpret_cast<uintptr_t>(ranges_for_test[i].data()) + ranges_for_test[i].size());
        variables_bytes += ranges_for_test[i].size();
    }
    start(mode);
}

/// The handler knows the ranges at this point, which is before the first fault is possible.
void ReadOnlyAfterInitMonitor::start(ReadOnlyAfterInitMode mode)
{
    if (!variables_bytes)
        return;

    page_size.store(static_cast<uintptr_t>(sysconf(_SC_PAGESIZE)), std::memory_order_relaxed);

    if (mode == ReadOnlyAfterInitMode::Check)
    {
        impl = std::make_unique<Impl>(mode);
        return;
    }

    try
    {
        report_writes.store(mode == ReadOnlyAfterInitMode::Report);
        protect(PROT_READ);
        if (mode == ReadOnlyAfterInitMode::Report)
            impl = std::make_unique<Impl>(mode);
    }
    catch (...)
    {
        /// The destructor does not run after a failed constructor, and a part of the variables can be read-only
        /// already. They must not stay so: nothing would handle the writes to them when the server shuts down.
        try
        {
            protect(PROT_READ | PROT_WRITE);
        }
        catch (...)
        {
            tryLogCurrentException("ReadOnlyAfterInit");
        }
        throw;
    }
}

bool ReadOnlyAfterInitMonitor::isSupported()
{
    return true;
}

size_t ReadOnlyAfterInitMonitor::getNumAllowedWrites()
{
    return num_writes.load(std::memory_order_relaxed);
}

size_t ReadOnlyAfterInitMonitor::getNumReports()
{
    return num_reports.load(std::memory_order_relaxed);
}

ReadOnlyAfterInitMonitor::~ReadOnlyAfterInitMonitor()
{
    if (!variables_bytes)
        return;

    /// A report allocates memory, so it can fail. The variables have to become writable anyway: the handler
    /// of the signals is reset when the server shuts down, and then nothing allows the writes to them.
    auto try_report = [&](bool with_changes)
    {
        if (!impl)
            return;
        try
        {
            impl->report();
            if (with_changes)
                impl->reportChanges();
        }
        catch (...)
        {
            tryLogCurrentException("ReadOnlyAfterInit");
        }
    };

    try
    {
        /// Stop the thread first: it would make the variables read-only again.
        if (impl)
            impl->stopThread();
    }
    catch (...)
    {
        tryLogCurrentException("ReadOnlyAfterInit");
    }

    try_report(/*with_changes=*/ true);

    /// In the `Check` mode the variables were never read-only.
    if (impl && impl->mode == ReadOnlyAfterInitMode::Check)
        return;

    try
    {
        protect(PROT_READ | PROT_WRITE);
    }
    catch (...)
    {
        tryLogCurrentException("ReadOnlyAfterInit");
    }

    /// The record of a write that the handler has not finished before.
    try_report(/*with_changes=*/ false);
}

#else

struct ReadOnlyAfterInitMonitor::Impl
{
};

ReadOnlyAfterInitMonitor::ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode)
{
}

ReadOnlyAfterInitMonitor::ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode, const std::vector<std::span<char>> &)
{
}

ReadOnlyAfterInitMonitor::~ReadOnlyAfterInitMonitor() = default;

void ReadOnlyAfterInitMonitor::start(ReadOnlyAfterInitMode)
{
}

bool ReadOnlyAfterInitMonitor::isSupported()
{
    return false;
}

size_t ReadOnlyAfterInitMonitor::getNumAllowedWrites()
{
    return 0;
}

size_t ReadOnlyAfterInitMonitor::getNumReports()
{
    return 0;
}

#if defined(OS_LINUX)
bool handleWriteToReadOnlyAfterInit(int, const siginfo_t &, const ucontext_t &)
{
    return false;
}
#endif

String describeReadOnlyAfterInitVariable(const void *)
{
    return {};
}

#endif

}
