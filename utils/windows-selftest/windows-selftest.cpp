/// Runtime checks for the parts of the Windows port that `clickhouse.exe local --query "SELECT 1"`
/// does not reach. See the comment in CMakeLists.txt next to this file for why they live in a
/// separate executable rather than in a unit test.
///
/// Every check must be self-contained and finish in milliseconds: this runs inside a build job.
/// A check that regresses has to *fail*, not hang, so the socket checks bound their own waiting
/// with a socket timeout - see `dontWaitOnIdleSocketReportsWouldBlock`.

#include <Poco/Net/DatagramSocket.h>
#include <Poco/Net/Net.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Net/WaitUntilDeadline.h>
#include <Poco/Timespan.h>

#include <Poco/Process.h>

#include <base/alignedAlloc.h>
#include <base/getMemoryAmount.h>
#include <base/lgamma_r.h>
#include <base/sleep.h>

#include <IO/PlatformFileIO.h>

#include <readpassphrase.h>
#include <readpassphrase_win32.h>

#include <Poco/UnWindows.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <fcntl.h>
#include <io.h>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <thread>
#include <vector>


namespace
{

int failures = 0;

void check(bool condition, const std::string & what)
{
    std::cout << (condition ? "PASS " : "FAIL ") << what << "\n";
    if (!condition)
        ++failures;
}

/// A connected loopback pair, both ends left in the blocking mode Winsock gives them, which is
/// the mode the checks below are about.
struct SocketPair
{
    Poco::Net::ServerSocket server{Poco::Net::SocketAddress("127.0.0.1", 0)};
    Poco::Net::StreamSocket client{server.address()};
    Poco::Net::StreamSocket accepted{server.acceptConnection()};
};


/// The client's port probe waits for writability with `Socket::select`. Converting the timeout
/// through a signed 32-bit count of seconds would give Winsock a negative `tv_sec`.
void largeSocketTimeouts()
{
    SocketPair pair;
    const Poco::Timespan timeout(3'000'000'000 * Poco::Timespan::SECONDS + 500'000);
    /// Wine can return a ready socket even for an invalid timeout, so check the conversion too.
    const auto tv = Poco::Net::socketTimeoutToTimeval(timeout);
    check(tv.tv_sec == std::numeric_limits<long>::max() && tv.tv_usec == 500'000, "select gets a valid timeval");

    Poco::Net::Socket::SocketList read_list;
    Poco::Net::Socket::SocketList write_list{pair.client};
    Poco::Net::Socket::SocketList except_list{pair.client};
    check(Poco::Net::Socket::select(read_list, write_list, except_list, timeout) == 1 && !write_list.empty(),
        "select accepts a timeout above 2^31 seconds on a writable socket");

    auto remaining = timeout;
    constexpr int select_write = Poco::Net::Socket::SELECT_WRITE;
    check(pair.client.impl()->waitForSendOrReceive(remaining, select_write) == select_write,
        "waitForSendOrReceive accepts a timeout above 2^31 seconds");

    pair.client.setReceiveTimeout(timeout);
    Poco::Timespan actual;
    pair.client.getOption(SOL_SOCKET, SO_RCVTIMEO, actual);
    check(actual.totalMilliseconds() == std::numeric_limits<DWORD>::max(), "the Winsock receive timeout saturates in milliseconds");

    pair.client.setReceiveTimeout(Poco::Timespan(500));
    pair.client.getOption(SOL_SOCKET, SO_RCVTIMEO, actual);
    check(actual.totalMilliseconds() == 1, "a sub-millisecond receive timeout rounds up to one millisecond");
}


/// Winsock has no per-call `MSG_DONTWAIT`; ClickHouse's Poco defines the flag anyway and strips
/// it before the syscall, so without the emulation in `SocketImpl::emulatedDontWaitWouldBlock`
/// this call reaches a plain blocking `recv` on an idle socket and waits.
///
/// The receive timeout is what keeps a regression from hanging the build job: a blocking `recv`
/// that inherits `SO_RCVTIMEO` gives up with `WSAETIMEDOUT`, which Poco turns into
/// `TimeoutException` - a failure of this check rather than a job that never ends.
void dontWaitOnIdleSocketReportsWouldBlock()
{
    SocketPair pair;
    pair.client.setBlocking(true);
    pair.client.setReceiveTimeout(Poco::Timespan(5, 0));

    char buffer[16] = {};
    try
    {
        const int received = pair.client.receiveBytes(buffer, sizeof(buffer), MSG_DONTWAIT);
        const int error = WSAGetLastError();
        check(received < 0 && error == WSAEWOULDBLOCK,
            "MSG_DONTWAIT on an idle blocking socket reports would-block "
            "(received " + std::to_string(received) + ", error " + std::to_string(error) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on an idle blocking socket reports would-block, but it threw: ") + e.what());
    }
}

/// The other half of the contract: the emulation must not report would-block for a socket that
/// is ready. A zero-timeout readiness probe that got its polarity wrong would still pass the
/// check above.
void dontWaitOnReadySocketReceives()
{
    SocketPair pair;
    pair.client.setBlocking(true);
    pair.client.setReceiveTimeout(Poco::Timespan(5, 0));

    static constexpr char message[] = "windows";
    pair.accepted.sendBytes(message, sizeof(message));

    /// Loopback delivery is not instantaneous; wait for the data the same way any reader would.
    check(pair.client.poll(Poco::Timespan(5, 0), Poco::Net::Socket::SELECT_READ), "the sent bytes arrive within five seconds");

    char buffer[sizeof(message)] = {};
    try
    {
        const int received = pair.client.receiveBytes(buffer, sizeof(buffer), MSG_DONTWAIT);
        check(received == static_cast<int>(sizeof(message)) && std::string(buffer) == message,
            "MSG_DONTWAIT on a ready blocking socket still receives (received " + std::to_string(received) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on a ready blocking socket still receives, but it threw: ") + e.what());
    }
}

/// The sending side cannot be emulated exactly: a writable stream socket may have room for only
/// part of the buffer, and a blocking Winsock `send` then waits for the rest. So `sendBytes`
/// refuses `MSG_DONTWAIT` on a blocking socket rather than turning it into a blocking send, and a
/// nonblocking socket still sends.
void dontWaitOnWritableSocketSends()
{
    SocketPair pair;
    pair.client.setBlocking(true);
    pair.client.setSendTimeout(Poco::Timespan(5, 0));

    static constexpr char message[] = "selftest";
    bool refused = false;
    try
    {
        pair.client.sendBytes(message, sizeof(message), MSG_DONTWAIT);
    }
    catch (const Poco::NotImplementedException &)
    {
        refused = true;
    }
    check(refused, "MSG_DONTWAIT on a blocking socket is refused by sendBytes instead of blocking");

    pair.client.setBlocking(false);
    try
    {
        const int sent = pair.client.sendBytes(message, sizeof(message), MSG_DONTWAIT);
        check(sent == static_cast<int>(sizeof(message)),
            "MSG_DONTWAIT on a writable nonblocking socket sends (sent " + std::to_string(sent) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on a writable nonblocking socket sends, but it threw: ") + e.what());
    }
}

/// `sendTo` and `receiveFrom` carry the same `MSG_DONTWAIT` contract as `sendBytes` and
/// `receiveBytes`, and they need their own checks: they take the flag through a different code
/// path, which used to poll unconditionally and to route the emulated would-block through the
/// blocking error handling.
///
/// A bound datagram socket that nobody has written to is the idle case here. Under the defect
/// the pre-poll ran first and waited for the whole receive timeout, then raised
/// `TimeoutException` - so this check fails, bounded by that timeout, instead of hanging.
void dontWaitOnIdleDatagramSocketReportsWouldBlock()
{
    Poco::Net::DatagramSocket socket(Poco::Net::SocketAddress("127.0.0.1", 0));
    socket.setBlocking(true);
    socket.setReceiveTimeout(Poco::Timespan(5, 0));

    char buffer[16] = {};
    Poco::Net::SocketAddress sender;
    try
    {
        const int received = socket.receiveFrom(buffer, sizeof(buffer), sender, MSG_DONTWAIT);
        const int error = WSAGetLastError();
        check(received < 0 && error == WSAEWOULDBLOCK,
            "MSG_DONTWAIT on an idle blocking datagram socket reports would-block "
            "(received " + std::to_string(received) + ", error " + std::to_string(error) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on an idle blocking datagram socket reports would-block, but it threw: ") + e.what());
    }
}

/// The other polarity for the datagram pair: a socket with room to send must send, and a socket
/// with a datagram waiting must deliver it, both with the flag set.
void dontWaitOnReadyDatagramSocketSendsAndReceives()
{
    Poco::Net::DatagramSocket receiver(Poco::Net::SocketAddress("127.0.0.1", 0));
    receiver.setBlocking(true);
    receiver.setReceiveTimeout(Poco::Timespan(5, 0));

    Poco::Net::DatagramSocket sender;
    sender.connect(receiver.address());
    sender.setBlocking(true);
    sender.setSendTimeout(Poco::Timespan(5, 0));

    static constexpr char message[] = "datagram";
    try
    {
        const int sent = sender.sendTo(message, sizeof(message), receiver.address(), MSG_DONTWAIT);
        check(sent == static_cast<int>(sizeof(message)),
            "MSG_DONTWAIT on a writable blocking datagram socket still sends (sent " + std::to_string(sent) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on a writable blocking datagram socket still sends, but it threw: ") + e.what());
        return;
    }

    /// Loopback delivery is not instantaneous; wait for the datagram the same way any reader would.
    check(receiver.poll(Poco::Timespan(5, 0), Poco::Net::Socket::SELECT_READ), "the sent datagram arrives within five seconds");

    char buffer[sizeof(message)] = {};
    Poco::Net::SocketAddress from;
    try
    {
        const int received = receiver.receiveFrom(buffer, sizeof(buffer), from, MSG_DONTWAIT);
        check(received == static_cast<int>(sizeof(message)) && std::string(buffer) == message,
            "MSG_DONTWAIT on a ready blocking datagram socket still receives (received " + std::to_string(received) + ")");
    }
    catch (const std::exception & e)
    {
        check(false, std::string("MSG_DONTWAIT on a ready blocking datagram socket still receives, but it threw: ") + e.what());
    }
}

/// The decision `getMemoryAmountOrZero` makes about a job object, exercised directly. It cannot
/// be exercised through the operating system here: Wine stubs
/// `JobObjectExtendedLimitInformation`, zeroing the caller's struct and reporting success (see
/// `NtQueryInformationJobObject` in Wine's `dlls/ntdll/unix/sync.c`), so a limit set with
/// `SetInformationJobObject` is never read back. That stub is also exactly the input the last
/// two rows below stand for.
void jobObjectMemoryLimitIsDecidedFromTheFlags()
{
    static constexpr uint64_t job_limit = 512ull << 20;
    static constexpr uint64_t process_limit = 256ull << 20;

    check(windowsJobObjectMemoryLimit(0, job_limit, process_limit) == std::nullopt,
        "no limit flag means no limit, whatever the limit fields hold");
    check(windowsJobObjectMemoryLimit(JOB_OBJECT_LIMIT_JOB_MEMORY, job_limit, process_limit) == job_limit,
        "the job-wide limit is used when only its flag is set");
    check(windowsJobObjectMemoryLimit(JOB_OBJECT_LIMIT_PROCESS_MEMORY, job_limit, process_limit) == process_limit,
        "the per-process limit is used when only its flag is set");
    check(windowsJobObjectMemoryLimit(JOB_OBJECT_LIMIT_JOB_MEMORY | JOB_OBJECT_LIMIT_PROCESS_MEMORY, job_limit, process_limit) == process_limit,
        "the smaller of the two limits wins when both flags are set");
    check(windowsJobObjectMemoryLimit(JOB_OBJECT_LIMIT_JOB_MEMORY | JOB_OBJECT_LIMIT_PROCESS_MEMORY, process_limit, job_limit) == process_limit,
        "the smaller of the two limits wins regardless of which field it is in");
    check(windowsJobObjectMemoryLimit(JOB_OBJECT_LIMIT_WORKINGSET, job_limit, process_limit) == std::nullopt,
        "an unrelated limit flag does not make the memory fields meaningful");
}

/// What the process actually reports, against what the operating system says about its job.
/// Under Wine the job reports nothing and this only proves the new query does not disturb the
/// answer - which is the regression that matters, since reading `JobMemoryLimit` without
/// checking its flag would clamp the amount to the zero Wine's stub leaves behind. On a real
/// Windows container, where the job does report a limit, it proves the clamp.
void memoryAmountRespectsTheJobObject()
{
    const uint64_t amount = getMemoryAmountOrZero();
    check(amount > 0, "the memory amount is known (" + std::to_string(amount) + " bytes)");

    JOBOBJECT_EXTENDED_LIMIT_INFORMATION info{};
    if (!QueryInformationJobObject(nullptr, JobObjectExtendedLimitInformation, &info, sizeof(info), nullptr))
    {
        std::cout << "INFO this process is not in a job object that can be queried (error "
                  << GetLastError() << "), so there is no limit to respect\n";
        return;
    }

    const std::optional<uint64_t> limit = windowsJobObjectMemoryLimit(
        info.BasicLimitInformation.LimitFlags,
        static_cast<uint64_t>(info.JobMemoryLimit),
        static_cast<uint64_t>(info.ProcessMemoryLimit));

    if (!limit.has_value())
    {
        std::cout << "INFO the job object imposes no memory limit (flags " << info.BasicLimitInformation.LimitFlags
                  << "), so there is no limit to respect\n";
        return;
    }

    check(amount <= *limit,
        "the memory amount stays within the job object limit (" + std::to_string(amount) + " <= " + std::to_string(*limit) + ")");
}

/// `ServerApplication::waitForTerminationRequest` on Windows waits on the named `POCOTRM<pid>`
/// event, because that is the object `Process::requestTermination` - and therefore
/// `ServerApplication::terminate` - signals. Nothing else wakes a graceful shutdown, so the two
/// sides have to keep naming the same object.
///
/// The wait is bounded, so that a regression fails this check instead of hanging the build job.
void terminationRequestSignalsTheEventTheServerWaitsOn()
{
    const std::string name = Poco::ProcessImpl::terminationEventName(Poco::Process::id());
    const std::wstring wide_name(name.begin(), name.end()); /// The name is `POCOTRM` plus hex digits.

    HANDLE event = CreateEventW(nullptr, 0, 0, wide_name.c_str());
    check(event != nullptr, "the termination event of this process can be created");
    if (!event)
        return;

    Poco::Process::requestTermination(Poco::Process::id());
    check(
        WaitForSingleObject(event, 5000) == WAIT_OBJECT_0,
        "`Process::requestTermination` signals the event `ServerApplication::waitForTerminationRequest` waits on");

    CloseHandle(event);
}

/// The global `operator new` replacements allocate through `base/alignedAlloc.h`, and on Windows
/// that is `_aligned_malloc`, which fails for zero bytes - while `operator new(0)` must succeed.
/// Memory tracking learns the size freed by an (always unsized, on Windows) `operator delete` from
/// `alignedAllocationSize`, so it has to report the size the block was requested with.
void alignedAllocationsOfZeroBytesSucceedAndReportTheirSize()
{
    void * ptr = DB::alignedMalloc(0);
    check(ptr != nullptr, "`alignedMalloc(0)` succeeds");
    check(ptr && DB::alignedAllocationSize(ptr, DB::DEFAULT_MALLOC_ALIGNMENT) == 1, "a zero-byte `alignedMalloc` block counts as one byte");
    DB::alignedFree(ptr);

    ptr = DB::alignedAlloc(64, 0);
    check(ptr != nullptr, "`alignedAlloc(64, 0)` succeeds");
    DB::alignedFree(ptr);

    ptr = DB::alignedCalloc(0, 8);
    check(ptr != nullptr, "`alignedCalloc(0, 8)` succeeds");
    DB::alignedFree(ptr);

    ptr = nullptr;
    check(DB::alignedPosixMemalign(&ptr, 64, 0) == 0 && ptr != nullptr, "`alignedPosixMemalign` of zero bytes succeeds");
    DB::alignedFree(ptr);

    ptr = DB::alignedMalloc(12345);
    check(ptr && DB::alignedAllocationSize(ptr, DB::DEFAULT_MALLOC_ALIGNMENT) == 12345, "`alignedAllocationSize` reports the requested size");
    DB::alignedFree(ptr);

    ptr = DB::alignedAlloc(256, 1024);
    check(ptr && DB::alignedAllocationSize(ptr, 256) == 1024, "`alignedAllocationSize` reports the requested size of an over-aligned block");
    DB::alignedFree(ptr);
}

/// mingw-w64 adds its overhead to the size without an overflow check, so these sizes would wrap
/// to a tiny block that is then written past; they must be rejected instead.
void alignedAllocationsRejectSizesThatOverflowTheOverhead()
{
    void * ptr = nullptr;
    const size_t max_size = static_cast<size_t>(-1);
    check(DB::alignedMalloc(max_size - 15) == nullptr, "`alignedMalloc` rejects a size that overflows the allocator overhead");
    check(DB::alignedMalloc(max_size) == nullptr, "`alignedMalloc(SIZE_MAX)` is rejected");
    check(DB::alignedCalloc(max_size - 15, 1) == nullptr, "`alignedCalloc` rejects a size that overflows the allocator overhead");
    check(DB::alignedAlloc(64, max_size - 63) == nullptr, "`alignedAlloc` rejects a size that overflows the allocator overhead");
    check(DB::alignedPosixMemalign(&ptr, 64, max_size - 63) == ENOMEM && ptr == nullptr,
        "`alignedPosixMemalign` rejects a size that overflows the allocator overhead with `ENOMEM`");

    ptr = DB::alignedMalloc(16);
    check(ptr && DB::alignedRealloc(ptr, max_size - 15) == nullptr, "`alignedRealloc` rejects a size that overflows the allocator overhead");
    check(ptr && DB::alignedAllocationSize(ptr, DB::DEFAULT_MALLOC_ALIGNMENT) == 16, "a rejected `alignedRealloc` leaves the original block intact");
    DB::alignedFree(ptr);
}

/// `sleepForNanoseconds` returned at once on Windows: it called `clock_nanosleep` of winpthreads with the
/// monotonic clock, which fails there. No query noticed, and every loop that waits with it did not wait.
///
/// The lower bounds are below the time that is asked for, because the clock of the timer and the clock of this
/// measurement are not the same one. Without a sleep both measurements are about zero.
void sleepSleeps()
{
    auto elapsed_ms = [](auto && function)
    {
        const auto start = std::chrono::steady_clock::now();
        function();
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    };

    auto ms = elapsed_ms([] { sleepForMilliseconds(300); });
    check(ms >= 250 && ms < 30000, "`sleepForMilliseconds(300)` sleeps for about 300 ms (" + std::to_string(ms) + " ms)");

    /// A sleep that is shorter than what the system can wait for is still a wait.
    ms = elapsed_ms([] { for (int i = 0; i < 100; ++i) sleepForMicroseconds(100); });
    check(ms >= 8 && ms < 30000, "100 calls of `sleepForMicroseconds(100)` sleep for at least 10 ms (" + std::to_string(ms) + " ms)");
}

/// mingw-w64's `signgam` is a process-global variable, so a `lgamma_r` built on `lgamma` races on it.
/// Threads computing arguments of both signs at once, including one that overflows, must each get
/// their own sign back, and `signgam` itself must not be touched.
void lgammaRIsReentrant()
{
    signgam = 12345;
    std::atomic<bool> wrong{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t)
    {
        threads.emplace_back([t, &wrong]
        {
            /// Gamma is negative on (-1, 0), and `lgamma` overflows to +inf for huge arguments.
            const double arg = (t % 2) ? -0.5 : 1e308;
            const int expected_sign = (t % 2) ? -1 : 1;
            for (int i = 0; i < 100000; ++i)
            {
                int sign = 0;
                const double result = lgamma_r(arg, &sign);
                const bool value_ok = (t % 2) ? std::abs(result - 1.2655121234846454) < 1e-12 : (std::isinf(result) && result > 0);
                if (sign != expected_sign || !value_ok)
                    wrong = true;
            }
        });
    }
    for (auto & thread : threads)
        thread.join();

    check(!wrong, "concurrent `lgamma_r` calls with arguments of both signs each return their own sign and value");
    check(signgam == 12345, "`lgamma_r` does not touch the global `signgam`");
}

/// The passphrase prompt needs a real console, which no CI job has, so only its two decisions are
/// checked here: where the prompt is written, and which console mode the read runs under.
void passphrasePromptDecisions()
{
    check(
        readpassphrase_prompt_needs_console_output(1, 0) != 0,
        "the prompt goes to the console when the passphrase is typed there and `stderr` is redirected");
    check(
        readpassphrase_prompt_needs_console_output(1, 1) == 0,
        "the prompt stays on `stderr` when `stderr` is that same console");
    check(
        readpassphrase_prompt_needs_console_output(0, 0) == 0,
        "the prompt stays on `stderr` when the passphrase is read from a redirected stdin");

    const unsigned long original = ENABLE_INSERT_MODE | ENABLE_ECHO_INPUT;
    const unsigned long hidden = readpassphrase_console_mode(original, 0);
    const unsigned long echoed = readpassphrase_console_mode(original, RPP_ECHO_ON);

    check((hidden & ENABLE_ECHO_INPUT) == 0, "echo is disabled while a passphrase is read");
    check((echoed & ENABLE_ECHO_INPUT) != 0, "echo stays enabled with `RPP_ECHO_ON`");
    check(
        (hidden & ENABLE_LINE_INPUT) != 0 && (hidden & ENABLE_PROCESSED_INPUT) != 0,
        "line and processed input stay enabled, so that editing and Ctrl+C keep working");
    check((hidden & ENABLE_INSERT_MODE) != 0, "the unrelated bits of the original console mode are preserved");
}


/// Without a console, the passphrase is the first line of the redirected stdin, and the query or the
/// data that follow it are read by the client through the raw handle. The line must therefore be read
/// without any read-ahead.
void passphraseLineLeavesTheRestOfTheInputUnread()
{
    HANDLE read_end = nullptr;
    HANDLE write_end = nullptr;
    check(CreatePipe(&read_end, &write_end, nullptr, 0) != 0, "an anonymous pipe can be created");
    if (!read_end || !write_end)
        return;

    const std::string input = "secret\r\nSELECT 1;\n";
    DWORD written = 0;
    check(
        WriteFile(write_end, input.data(), static_cast<DWORD>(input.size()), &written, nullptr) && written == input.size(),
        "the input is written to the pipe");
    CloseHandle(write_end);

    char line[64];
    const size_t length = readpassphrase_read_line(read_end, line, sizeof(line));
    check(length == 8 && std::string(line) == "secret\r\n", "the passphrase line is read up to and including its terminator");

    char rest[64];
    DWORD rest_length = 0;
    check(
        ReadFile(read_end, rest, sizeof(rest), &rest_length, nullptr) && std::string(rest, rest_length) == "SELECT 1;\n",
        "a raw read after the passphrase still receives the query that follows it");
    CloseHandle(read_end);
}


/// `platformPRead` must not move the position of the descriptor, as `pread` does not: `clickhouse-local`
/// reads the same `stdin` descriptor again in every query, positionally or sequentially depending on
/// `storage_file_read_method`. On the synchronous handle of a descriptor, `ReadFile` with an explicit
/// offset would still move the shared file position to the end of what it read.
void positionalReadLeavesTheDescriptorPositionAlone()
{
    char temp_dir[MAX_PATH + 1];
    char temp_file[MAX_PATH + 1];
    check(GetTempPathA(sizeof(temp_dir), temp_dir) != 0 && GetTempFileNameA(temp_dir, "chp", 0, temp_file) != 0,
        "a temporary file name can be made");
    const std::string path = temp_file;

    {
        const int fd = DB::platformOpenFile(path, O_WRONLY | O_TRUNC);
        check(fd >= 0, "the temporary file can be opened for writing");
        if (fd < 0)
            return;
        const std::string data = "0123456789";
        check(DB::platformWrite(fd, data.data(), data.size()) == static_cast<Int64>(data.size()), "the data is written");
        ::_close(fd);
    }

    const int fd = DB::platformOpenFile(path, O_RDONLY);
    check(fd >= 0, "the temporary file can be opened for reading");
    if (fd >= 0)
    {
        char buf[16] = {};
        check(DB::platformRead(fd, buf, 2) == 2 && std::string(buf, 2) == "01", "a sequential read starts at the beginning");

        check(DB::platformPRead(fd, buf, 3, 6) == 3 && std::string(buf, 3) == "678", "a positional read reads at its offset");
        check(::_lseeki64(fd, 0, SEEK_CUR) == 2, "a positional read leaves the descriptor position where it was");

        check(DB::platformPRead(fd, buf, 4, 8) == 2 && std::string(buf, 2) == "89", "a positional read up to the end is short");
        check(DB::platformPRead(fd, buf, 4, 10) == 0, "a positional read at the end reads nothing");

        check(DB::platformRead(fd, buf, 3) == 3 && std::string(buf, 3) == "234",
            "the next sequential read continues from where the previous one ended");
        ::_close(fd);
    }

    DeleteFileA(path.c_str());
}

/// `parallelSyncPaths` flushes a file through a descriptor of its own and remembers the files whose
/// flush failed by their identity. Both need what POSIX gives for free: `FlushFileBuffers` wants a
/// handle with write access, and the `st_dev` / `st_ino` of the CRT's `fstat` are zero for every
/// file, so the identity has to come from the volume serial number and the file index.
void fileIdentityTellsFilesApartAndAWriteOnlyDescriptorSyncs()
{
    char temp_dir[MAX_PATH + 1];
    char first_file[MAX_PATH + 1];
    char second_file[MAX_PATH + 1];
    check(GetTempPathA(sizeof(temp_dir), temp_dir) != 0
            && GetTempFileNameA(temp_dir, "chs", 0, first_file) != 0
            && GetTempFileNameA(temp_dir, "chs", 0, second_file) != 0,
        "two temporary file names can be made");

    const std::string first_file_link = std::string(first_file) + ".link";

    const int first = DB::platformOpenFile(first_file, O_WRONLY);
    const int first_again = DB::platformOpenFile(first_file, O_WRONLY);
    const int second = DB::platformOpenFile(second_file, O_WRONLY);
    check(first >= 0 && first_again >= 0 && second >= 0, "the temporary files can be opened for writing");

    if (first >= 0 && first_again >= 0 && second >= 0)
    {
        DB::PlatformFileVersion first_version;
        DB::PlatformFileVersion first_again_version;
        DB::PlatformFileVersion second_version;
        check(DB::platformFileVersionOfDescriptor(first, first_version) == 0
                && DB::platformFileVersionOfDescriptor(first_again, first_again_version) == 0
                && DB::platformFileVersionOfDescriptor(second, second_version) == 0,
            "the identity of an open file can be read");

        check(first_version.device_id == first_again_version.device_id && first_version.file_id == first_again_version.file_id,
            "two descriptors of one file have the same identity");
        check(first_version.device_id != second_version.device_id || first_version.file_id != second_version.file_id,
            "two different files have different identities");

        check(DB::platformFDataSync(first) == 0, "a write-only descriptor can be synced");
        check(DB::platformIsDescriptorUnlinked(first) == 0, "a file that still has its name is not reported as unlinked");

        /// Removing the name the file was opened by leaves it reachable by its other hard link.
        if (CreateHardLinkA(first_file_link.c_str(), first_file, nullptr) && DeleteFileA(first_file))
            check(DB::platformIsDescriptorUnlinked(first) == 0,
                "a file that lost one of its two hard links is not reported as unlinked");
    }

    for (int fd : {first, first_again, second})
        if (fd >= 0)
            ::_close(fd);

    DeleteFileA(first_file);
    DeleteFileA(first_file_link.c_str());
    DeleteFileA(second_file);
}

}


int main(int, char **)
{
    /// `WSAStartup`. Nothing in this executable goes through the `main` of `clickhouse.exe`,
    /// which is where the server does it.
    Poco::Net::initializeNetwork();

    largeSocketTimeouts();
    dontWaitOnIdleSocketReportsWouldBlock();
    dontWaitOnReadySocketReceives();
    dontWaitOnWritableSocketSends();
    dontWaitOnIdleDatagramSocketReportsWouldBlock();
    dontWaitOnReadyDatagramSocketSendsAndReceives();
    jobObjectMemoryLimitIsDecidedFromTheFlags();
    memoryAmountRespectsTheJobObject();
    terminationRequestSignalsTheEventTheServerWaitsOn();
    passphrasePromptDecisions();
    passphraseLineLeavesTheRestOfTheInputUnread();
    lgammaRIsReentrant();
    sleepSleeps();
    alignedAllocationsOfZeroBytesSucceedAndReportTheirSize();
    alignedAllocationsRejectSizesThatOverflowTheOverhead();
    positionalReadLeavesTheDescriptorPositionAlone();
    fileIdentityTellsFilesApartAndAWriteOnlyDescriptorSyncs();

    std::cout << (failures ? "FAILED: " + std::to_string(failures) + " check(s)\n" : "OK\n");
    return failures ? 1 : 0;
}
