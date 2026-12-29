/// Fault and termination handling built on `sigaction`. Windows reports faults through
/// Structured Exception Handling instead - `AddVectoredExceptionHandler` and friends - which
/// is a different mechanism, not a renamed one.
#include <Common/SignalHandlers.h>

#if defined(OS_WINDOWS)

bool isCrashed()
{
    return false;
}

#else

#include <Common/config_version.h>
#include <Common/getHashOfLoadedBinary.h>
#include <Common/ShellCommandsHolder.h>
#include <Common/CurrentThread.h>
#include <Common/SymbolIndex.h>
#include <Common/FramePointers.h>
#include <Common/ErrnoException.h>
#include <Common/ReadOnlyAfterInit.h>
#include <Common/setThreadName.h>
#include <Common/StackTraceServiceSignal.h>
#include <Daemon/BaseDaemon.h>
#include <Daemon/CrashWriter.h>
#include <Common/CoverageCollection.h>
#include <base/sleep.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromFileDescriptorDiscardOnFailure.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Poco/Environment.h>

#include <algorithm>
#include <thread>
#include <unistd.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_SET_SIGNAL_HANDLER;
extern const int CANNOT_SEND_SIGNAL;
}

}

extern const char * GIT_HASH;

static const std::vector<FramePointers> empty_stack;

/// Current exception stack trace captured in terminate_handler.
thread_local FramePointers terminate_current_exception_trace;
thread_local size_t terminate_current_exception_trace_size = 0;

using namespace DB;


static std::atomic_bool is_crashed = false;
static_assert(std::atomic_bool::is_always_lock_free, "is_crashed must be lock-free for use in signal handlers");
bool isCrashed() { return is_crashed.load(std::memory_order_relaxed); }

/// Set once the deadly signal handlers are reset to their previous actions; makes resetHandledSignals() a no-op afterwards.
static std::atomic_flag handled_signals_were_reset;

/// After re-raising the signal, the siginfo recorded in the core dump shows SI_TKILL with no si_addr,
/// so we need to preserve the address for core dump analysis.
static std::atomic<uintptr_t> saved_fault_address{0};
static_assert(std::atomic<uintptr_t>::is_always_lock_free, "saved_fault_address must be lock-free for use in signal handlers");
static std::atomic<const char *> saved_fault_access_type{nullptr};
static_assert(std::atomic<const char *>::is_always_lock_free, "saved_fault_access_type must be lock-free for use in signal handlers");

/// The signals a fault of the stack unwinder raises: SIGBUS from the frame-pointer walk on Darwin,
/// SIGILL from a failed return address authentication on AArch64 cores with FEAT_FPAC.
static constexpr int unwind_fault_signals[] = {
    SIGSEGV,
#if defined(OS_DARWIN)
    SIGBUS,
#endif
#if defined(OS_LINUX) && defined(__aarch64__)
    SIGILL,
#endif
};


void call_default_signal_handler(int sig)
{
#if !defined(OS_HAS_SIGNAL_HANDLERS)
    UNUSED(sig);
    /// Nothing to restore, and nothing to raise it with.
    return;
#else
    if (SIG_ERR == signal(sig, SIG_DFL))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");

    if (0 != raise(sig))
        throw ErrnoException(ErrorCodes::CANNOT_SEND_SIGNAL, "Cannot send signal");
#endif
}


void writeSignalIDtoSignalPipe(int sig)
{
    auto saved_errno = errno;   /// We must restore previous value of errno in signal handler.

    char buf[signal_pipe_buf_size];
    auto & signal_pipe = HandledSignals::instance().signal_pipe;
    WriteBufferFromFileDescriptor out(signal_pipe.fds_rw[1], signal_pipe_buf_size, buf);
    writeBinary(sig, out);
    out.finalize();

    errno = saved_errno;
}

void closeLogsSignalHandler(int sig, siginfo_t *, void *)
{
    DENY_ALLOCATIONS_IN_SCOPE;
    writeSignalIDtoSignalPipe(sig);
}

void terminateRequestedSignalHandler(int sig, siginfo_t *, void *)
{
    DENY_ALLOCATIONS_IN_SCOPE;
    writeSignalIDtoSignalPipe(sig);
}

void childSignalHandler(int sig, siginfo_t * info, void *)
{
    DENY_ALLOCATIONS_IN_SCOPE;
    auto saved_errno = errno;   /// We must restore previous value of errno in signal handler.

    char buf[signal_pipe_buf_size];
    auto & signal_pipe = HandledSignals::instance().signal_pipe;
    WriteBufferFromFileDescriptor out(signal_pipe.fds_rw[1], signal_pipe_buf_size, buf);
    writeBinary(sig, out);
    writeBinary(info->si_pid, out);

    out.finalize();
    errno = saved_errno;
}

StackTrace captureStackTraceInSignalHandler(const ucontext_t & signal_context)
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// The deadly and SIGTSTP registrations block these signals, and a blocked fault kills the process
    /// instead of reaching the recovery at the start of `signalHandler`.
    sigset_t unwind_fault_set;
    sigemptyset(&unwind_fault_set);
    for (int fault_sig : unwind_fault_signals)
        sigaddset(&unwind_fault_set, fault_sig);
    sigset_t previous_mask;
    pthread_sigmask(SIG_UNBLOCK, &unwind_fault_set, &previous_mask);
#endif
    StackTrace stack_trace(signal_context);
#if defined(OS_HAS_SIGNAL_HANDLERS)
    pthread_sigmask(SIG_SETMASK, &previous_mask, nullptr);
#endif
    return stack_trace;
}

/// Handler for "fault" or diagnostic signals. Send data about fault to separate thread to write into log.
static void signalHandler(int sig, siginfo_t * info, void * context)
{
    /// A fault while asynchronously unwinding another thread's stack (the query profiler and
    /// system.stack_trace) must be recovered by discarding the capture, not crash the server. Walking a
    /// bad frame pointer dereferences an invalid address and raises SIGSEGV. On macOS the frame-pointer
    /// walk in backtrace() can additionally land on a misaligned address (e.g. when the profiler
    /// interrupts a thread parked in frame-pointer-less libsystem code), which raises SIGBUS, so recover
    /// from that too there. We siglongjmp back to asynchronous_stack_unwinding_signal_jump_buffer, where
    /// the handler drops the capture (the profiler also increments ProfileEvents::QueryProfilerErrors).
    if (asynchronous_stack_unwinding && std::ranges::contains(unwind_fault_signals, sig))
        siglongjmp(asynchronous_stack_unwinding_signal_jump_buffer, 1);

    DENY_ALLOCATIONS_IN_SCOPE;
    auto saved_errno = errno;   /// We must restore previous value of errno in signal handler.

#if defined(OS_LINUX)
    /// A write to a global variable that is read-only after startup: its page is writable now,
    /// restart the instruction. The write is reported by `ReadOnlyAfterInitMonitor`.
    if (DB::handleWriteToReadOnlyAfterInit(sig, *info, *reinterpret_cast<const ucontext_t *>(context)))
    {
        errno = saved_errno;
        return;
    }
#endif

    if (sig == SIGSEGV || sig == SIGBUS || sig == SIGILL || sig == SIGFPE)
    {
        saved_fault_address.store(reinterpret_cast<uintptr_t>(info->si_addr), std::memory_order_relaxed);
        saved_fault_access_type.store(getFaultMemoryAccessType(sig, *info, *reinterpret_cast<const ucontext_t *>(context)).data(), std::memory_order_relaxed); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    }

    if (sig != SIGTSTP)
        is_crashed.store(true, std::memory_order_relaxed);

    char buf[signal_pipe_buf_size];
    auto & signal_pipe = HandledSignals::instance().signal_pipe;
    WriteBufferFromFileDescriptorDiscardOnFailure out(signal_pipe.fds_rw[1], signal_pipe_buf_size, buf);

    const ucontext_t * signal_context = reinterpret_cast<ucontext_t *>(context);
    const StackTrace stack_trace = captureStackTraceInSignalHandler(*signal_context);

    writeBinary(sig, out);
    writePODBinary(*info, out);
    writePODBinary(signal_context, out);
    writePODBinary(stack_trace, out);
    writeVectorBinary(Exception::enable_job_stack_trace ? Exception::getThreadFramePointers() : empty_stack, out);
    writeBinary(static_cast<UInt32>(getThreadId()), out);
    writePODBinary(current_thread.get(), out);
#if defined(OS_LINUX)
    writeBinary(static_cast<UInt8>(terminate_current_exception_trace_size), out);
    for (size_t i = 0; i < terminate_current_exception_trace_size; ++i)
        writePODBinary(terminate_current_exception_trace[i], out);
#endif
    out.finalize();

    if (sig != SIGTSTP) /// This signal is used for debugging.
    {
        /// The time that is usually enough for separate thread to print info into log.
        /// Under MSan full stack unwinding with DWARF info about inline functions takes 101 seconds in one case.
        for (size_t i = 0; i < 300; ++i)
        {
            /// We will synchronize with the thread printing the messages with an atomic variable to finish earlier.
            if (HandledSignals::instance().fatal_error_printed.test())
                break;

            /// This coarse method of synchronization is perfectly ok for fatal signals.
            sleepForSeconds(1);
        }

        /// Wait for all logs flush operations
        sleepForSeconds(3);
        call_default_signal_handler(sig);
    }

    errno = saved_errno;
}


[[noreturn]] void terminate_handler()
{
    static thread_local bool terminating = false;
    if (terminating)
        abort();

    terminating = true;

    std::string log_message;

    if (std::current_exception())
    {
        std::string exception_message = getCurrentExceptionMessage(true);
        log_message = "Terminate called for uncaught exception:\n" + exception_message;

        try
        {
            throw;
        }
        catch (const std::exception & e)
        {
            const auto trace = getStackTraceOfThrow(e);
            terminate_current_exception_trace_size = std::min(trace.size(), FRAMEPOINTER_CAPACITY);
            for (size_t i = 0; i < terminate_current_exception_trace_size; ++i)
                terminate_current_exception_trace[i] = trace[i];
        }
        catch (...) {} // NOLINT(bugprone-empty-catch) Ok: best-effort in terminate handler
    }
    else
    {
        log_message = "Terminate called without an active exception";
    }

    /// POSIX.1 says that write(2)s of less than PIPE_BUF bytes must be atomic - man 7 pipe
    /// And the buffer should not be too small because our exception messages can be large.
    static constexpr size_t buf_size = PIPE_BUF;

    if (log_message.size() > buf_size - 16)
        log_message.resize(buf_size - 16);

    char buf[buf_size];
    auto & signal_pipe = HandledSignals::instance().signal_pipe;
    WriteBufferFromFileDescriptor out(signal_pipe.fds_rw[1], buf_size, buf);

    writeBinary(static_cast<int>(SignalListener::StdTerminate), out);
    writeBinary(static_cast<UInt32>(getThreadId()), out);
    writeBinary(log_message, out);
    out.finalize();

    abort();
}

#if defined(SANITIZER)
extern "C" void __sanitizer_set_death_callback(void (*)());
extern "C" void __sanitizer_on_print(const char * str);

/// Captures sanitizer runtime output into a preallocated global buffer,
/// so that the core dump analyzer can read it.
extern "C"
{
char sanitizer_report[1 << 20];
unsigned long sanitizer_report_size = 0;
}

static char sanitizer_report_lock;

static DISABLE_SANITIZER_INSTRUMENTATION void appendToSanitizerReport(const char * str)
{
    unsigned long i = sanitizer_report_size;
    while (*str != '\0' && i < sizeof(sanitizer_report) - 1)
    {
        sanitizer_report[i] = *str;
        ++i;
        ++str;
    }
    sanitizer_report_size = i;
}

extern "C" DISABLE_SANITIZER_INSTRUMENTATION void __sanitizer_on_print(const char * str)
{
    /// Writing to sanitizer_report_size by previous thread must happen-before reading from sanitizer_report_size by this thread.
    /// Hence, we need acquire-release.
    while (__atomic_test_and_set(&sanitizer_report_lock, __ATOMIC_ACQUIRE))
        ;

    /// The preamble makes the buffer discoverable by scanning the core dump.
    /// It is assembled from parts so its only full copy is in this buffer.
    if (sanitizer_report_size == 0)
    {
        appendToSanitizerReport("CLICKHOUSE");
        appendToSanitizerReport(" SANITIZER");
        appendToSanitizerReport(" REPORT\n");
    }
    appendToSanitizerReport(str);

    __atomic_clear(&sanitizer_report_lock, __ATOMIC_RELEASE);
}

/// You should be very careful on which functions is called from the death callback, in some cases sanitizers will deadlock.
/// So let's disable instrumentation to avoid possible issues, but note:
/// - this will not disable instrumentation for other function calls
///   (you can try [[clang::always_inline]] attribute if you need to bypass this)
/// - disabling instrumentation may lead to other problems
///
/// See:
/// - https://github.com/google/sanitizers/issues/1543
/// - https://github.com/google/sanitizers/issues/1549
static DISABLE_SANITIZER_INSTRUMENTATION void sanitizerDeathCallback()
{
    DENY_ALLOCATIONS_IN_SCOPE;

    /// Sanitizer errors cannot be handled properly with our signal handlers, because it leads to deadlock.
    /// So we need to reset the signal handlers (this does not lead to deadlock),
    /// but closing the pipe leads to deadlock from death callback, so we will not close it.
    /// Use resetHandledSignals() (idempotent, does not construct the singleton) instead of
    /// HandledSignals::instance().reset() to stay safe when called at process exit.
    resetHandledSignals();
}
#endif

void HandledSignals::addSignalHandler(
    [[maybe_unused]] const std::vector<int> & signals,
    [[maybe_unused]] signal_function handler,
    [[maybe_unused]] bool register_signal,
    [[maybe_unused]] const std::vector<int> & additional_masked_signals,
    [[maybe_unused]] bool use_alt_stack)
{
#if !defined(OS_HAS_SIGNAL_HANDLERS)
    return;
#else
    struct sigaction sa{};
    memset(&sa, 0, sizeof(sa));
    sa.sa_sigaction = handler;
    sa.sa_flags = SA_SIGINFO;

    if (use_alt_stack)
        sa.sa_flags |= SA_ONSTACK;

#if defined(OS_DARWIN)
    sigemptyset(&sa.sa_mask);
    for (auto signal : signals)
        sigaddset(&sa.sa_mask, signal);
    for (auto signal : additional_masked_signals)
        sigaddset(&sa.sa_mask, signal);
#else
    if (sigemptyset(&sa.sa_mask))
        throw Poco::Exception("Cannot set signal handler.");

    for (auto signal : signals)
        if (sigaddset(&sa.sa_mask, signal))
            throw Poco::Exception("Cannot set signal handler.");

    for (auto signal : additional_masked_signals)
        if (sigaddset(&sa.sa_mask, signal))
            throw Poco::Exception("Cannot set signal handler.");
#endif

    const auto & asynchronous_signals = asynchronousHandledSignals();
    handled_signals.reserve(handled_signals.size() + signals.size());
    for (auto signal : signals)
    {
        struct sigaction previous{};
        if (sigaction(signal, &sa, &previous))
            throw Poco::Exception("Cannot set signal handler.");

        /// An asynchronous signal goes back to SIG_DFL: in a restarted watchdog child,
        /// its previous action is the watchdog's forwarding handler.
        if (std::ranges::contains(asynchronous_signals, signal))
        {
            previous = {};
            previous.sa_handler = SIG_DFL;
        }

        if (register_signal)
            handled_signals.emplace_back(signal, previous);
    }
#endif
}

void blockSignals([[maybe_unused]] const std::vector<int> & signals)
{
#if !defined(OS_HAS_SIGNAL_HANDLERS)
    return;
#else
    sigset_t sig_set;

#if defined(OS_DARWIN)
    sigemptyset(&sig_set);
    for (auto signal : signals)
        sigaddset(&sig_set, signal);
#else
    if (sigemptyset(&sig_set))
        throw Poco::Exception("Cannot block signal.");

    for (auto signal : signals)
        if (sigaddset(&sig_set, signal))
            throw Poco::Exception("Cannot block signal.");
#endif

    if (pthread_sigmask(SIG_BLOCK, &sig_set, nullptr))
        throw Poco::Exception("Cannot block signal.");
#endif
}

const std::vector<int> & processDirectedHandledSignals()
{
    /// Keep in sync with the handlers installed by `BaseDaemon::initializeTerminationAndSignalProcessing`:
    /// `SIGINT`/`SIGQUIT`/`SIGTERM` from `setupCommonTerminateRequestSignalHandlers`, plus `SIGHUP` and `SIGCHLD`.
    static const std::vector<int> signals{SIGINT, SIGQUIT, SIGTERM, SIGHUP, SIGCHLD};
    return signals;
}

const std::vector<int> & asynchronousHandledSignals()
{
    /// Plus `SIGTSTP` from `setupCommonDeadlySignalHandlers`: it prints the stack of the thread that receives it.
    static const std::vector<int> signals = []
    {
        std::vector<int> result = processDirectedHandledSignals();
        result.push_back(SIGTSTP);
        return result;
    }();
    return signals;
}

BlockSignalsScope::BlockSignalsScope(const std::vector<int> & signals, int how)
{
    sigset_t sig_set;

#if defined(OS_DARWIN)
    sigemptyset(&sig_set);
    for (auto signal : signals)
        sigaddset(&sig_set, signal);
#else
    if (sigemptyset(&sig_set))
        throw Poco::Exception("Cannot block signal.");

    for (auto signal : signals)
        if (sigaddset(&sig_set, signal))
            throw Poco::Exception("Cannot block signal.");
#endif

    if (pthread_sigmask(how, &sig_set, &saved_mask))
        throw Poco::Exception("Cannot block signal.");
}

BlockSignalsScope::~BlockSignalsScope()
{
    /// Nothing sensible can be done if restoring the mask fails, and throwing from a destructor is worse.
    pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);
}


SignalListener::SignalListener(BaseDaemon * daemon_, LoggerPtr log_, TerminateRequestCallback terminate_request_callback_)
    : daemon(daemon_), log(log_), terminate_request_callback(std::move(terminate_request_callback_))
{
}

void SignalListener::run()
{
    setThreadName(ThreadName::SIGNAL_LISTENER);
    /// Pre-warm the symbol index and this thread's compact-name workspace so symbolizing a fatal signal
    /// performs no allocations on the signal path. Mach-O binaries never carry the compact section, so on Darwin
    /// this only builds the index.
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    if (daemon)
    {
        /// The daemon does not build the index at initialization, so this is the first time it is built,
        /// and it can fail (for example, on a corrupted `clickhouse.debug` next to the executable).
        /// The exception must not leave this thread: it would reach the Poco error handler, and the server
        /// would be left without signal processing or hang in `std::terminate`. Instead, it is handed to the
        /// main thread, which rethrows it from `waitForTerminationRequest` and exits with this error.
        try
        {
            SymbolIndex::instance().warmUp();
        }
        catch (...)
        {
            /// Without the stack trace: symbolizing it would try to build the index again.
            LOG_FATAL(log, "Cannot build the symbol index, the server will be terminated: {}", getCurrentExceptionMessage(false));
            {
                std::lock_guard lock(terminate_request_mutex);
                symbol_index_exception = std::current_exception();
            }
            terminate_request_cv.notify_all();
        }
    }
#endif

    if (daemon)
    {
        build_id = [this]{ return daemon->build_id; };
        /// A daemon has read its build id during initialization (without the symbol index), so this is
        /// a plain string that neither builds anything nor waits for anything.
        build_id_if_already_known = build_id;
    }
    else
    {
        /// This is the case of clickhouse-client and clickhouse-local.
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
        /// This operation is heavy (0.5 sec under TSan) - we don't do it in constructor to not slow-down clickhouse-client,
        /// Do it lazily to not slow-down the termination of clickhouse-client.
        build_id = []{ return SymbolIndex::instance().getBuildIDHex(); };
        /// Everything printed before the bare stack trace has to come out even when the symbol index
        /// is unusable, so the short fault info must not be the thing that builds it: `SymbolIndex::instance`
        /// blocks on the function-local static's guard while another thread is inside the constructor,
        /// and a thread that faulted in there will never release that guard. The real build id is still
        /// printed in the full fault info, which comes after the bare dump.
        build_id_if_already_known = []
        {
            const SymbolIndex * symbol_index = SymbolIndex::instanceIfInitialized();
            return symbol_index ? symbol_index->getBuildIDHex() : String("<not yet known>");
        };
#else
        build_id = [] { return String("<unknown>"); };
        build_id_if_already_known = build_id;
#endif
    }

    static_assert(PIPE_BUF >= 512);
    static_assert(signal_pipe_buf_size <= PIPE_BUF, "Only write of PIPE_BUF to pipe is atomic and the minimal known PIPE_BUF across supported platforms is 512");
    /// Do not read past one signal ID. In particular, `StopThread` is only a request
    /// to stop this listener: a handled signal written after it must remain in the
    /// pipe for a listener started later.
    char buf[sizeof(int)];
    auto & signal_pipe = HandledSignals::instance().signal_pipe;
    ReadBufferFromFileDescriptor in(signal_pipe.fds_rw[0], sizeof(buf), buf);

    while (true)
    {
        {
#if defined(OS_LINUX)
            /// A daemon's process-directed signals are delivered to this thread only, and only while it waits for a record.
            std::optional<BlockSignalsScope> take_process_signals;
            if (daemon)
                take_process_signals.emplace(processDirectedHandledSignals(), SIG_UNBLOCK);
#endif
            if (in.eof())
                break;
        }

        int sig = 0;
        readBinary(sig, in);
        // We may log some specific signals afterwards, with different log
        // levels and more info, but for completeness we log all signals
        // here at trace level.
        // Don't use strsignal here, because it's not thread-safe.
        LOG_TRACE(log, "Received signal {}", sig);

        if (sig == StopThread)
        {
            LOG_INFO(log, "Stop SignalListener thread");
            break;
        }
        if (sig == SIGHUP)
        {
            LOG_DEBUG(log, "Received signal to close logs.");
            BaseDaemon::instance().closeLogs(BaseDaemon::instance().logger());
            LOG_INFO(log, "Opened new log file after received signal.");
        }
        else if (sig == StdTerminate)
        {
            UInt32 thread_num = 0;
            std::string message;

            readBinary(thread_num, in);
            readBinary(message, in);

            onTerminate(message, thread_num);
        }
        else if (sig == SIGINT || sig == SIGQUIT || sig == SIGTERM)
        {
            bool crashing = false;
            {
                std::lock_guard lock(terminate_request_mutex);
                ++terminate_requested;

                crashing = terminate_requested > 1;
                if (crashing)
                    LOG_INFO(log, "Received second termination signal ({}). Immediately terminate.", strsignal(sig)); // NOLINT(concurrency-mt-unsafe)
                else
                    LOG_INFO(log, "Received termination signal ({})", strsignal(sig)); // NOLINT(concurrency-mt-unsafe)

                if (terminate_request_callback)
                    terminate_request_callback(sig, crashing);
            }

            if (crashing)
            {
                call_default_signal_handler(sig);
                /// If the above did not help.
                _exit(128 + sig);
            }
            else
            {
                terminate_request_cv.notify_all();
            }
        }
        else if (sig == SIGCHLD)
        {
            pid_t child_pid = 0;
            readBinary(child_pid, in);
            ShellCommandsHolder::instance().removeCommand(child_pid);
        }
        else
        {
            siginfo_t info{};
            ucontext_t * context{};
            StackTrace stack_trace(NoCapture{});
            std::vector<FramePointers> thread_frame_pointers;
            UInt32 thread_num{};
            ThreadStatus * thread_ptr{};
            FramePointers exception_trace{};
            UInt8 exception_trace_size{};

            readPODBinary(info, in);
            readPODBinary(context, in);

            readPODBinary(stack_trace, in);
            readVectorBinary(thread_frame_pointers, in);
            readBinary(thread_num, in);
            readPODBinary(thread_ptr, in);
#if defined(OS_LINUX)
            readBinary(exception_trace_size, in);
            for (size_t i = 0; i < exception_trace_size; ++i)
                readPODBinary(exception_trace[i], in);
#endif

            onFault(sig, info, context, stack_trace, thread_frame_pointers, thread_num, thread_ptr, exception_trace, exception_trace_size);
        }
    }
}

bool SignalListener::waitForTerminationRequest(std::chrono::milliseconds timeout)
{
    std::unique_lock lock(terminate_request_mutex);
    auto condition = [&] { return terminate_requested > 0 || symbol_index_exception; };
    bool res = true;

    /// condition_variable::wait_for probably doesn't check for overflow, so we can't just pass max() to it.
    if (timeout == std::chrono::milliseconds::max())
        terminate_request_cv.wait(lock, condition);
    else
        res = terminate_request_cv.wait_for(lock, timeout, condition);

    if (symbol_index_exception)
        std::rethrow_exception(symbol_index_exception);

    return res;
}

void SignalListener::onTerminate(std::string_view message, UInt32 thread_num) const
{
    size_t pos = message.find('\n');

    LOG_FATAL(log, "(version {}{}, build id: {}, git hash: {}) (from thread {}) {}",
              VERSION_STRING, VERSION_OFFICIAL, build_id(), GIT_HASH, thread_num, message.substr(0, pos));

    /// Print trace from std::terminate exception line-by-line to make it easy for grep.
    while (pos != std::string_view::npos)
    {
        ++pos;
        size_t next_pos = message.find('\n', pos);
        size_t size = next_pos;
        if (next_pos != std::string_view::npos)
            size = next_pos - pos;

        LOG_FATAL(log, fmt::runtime(message.substr(pos, size)));
        pos = next_pos;
    }
}

/// Prints an instruction address in the same representation as the symbolized lines below it, so that
/// the two are comparable and the printed value survives ASLR of a position-independent executable.
///
/// This is the raw fallback that has to come out even when symbolization later fails, so it must not
/// depend on the symbol index being buildable. Without the index (a fault at startup, in the thread that
/// was building it, or in a program that is not a daemon) only addresses in the main executable resolve.
/// An address that does not resolve to a loaded object has no such form and is not printed.
static void writeResolvedAddress(const void * addr, WriteBuffer & out)
{
    const auto resolved = StackTrace::tryResolveAddress(addr);
    if (!resolved.address)
    {
        writeString("<unknown>", out);
        return;
    }

    writePointerHex(resolved.address, out);
    if (resolved.kind == StackTrace::AddressKind::OtherObject)
    {
        writeString(" in ", out);
        writeString(resolved.object, out);
    }
}

void SignalListener::onFault(
    int sig,
    const siginfo_t & info,
    ucontext_t * context,
    const StackTrace & stack_trace,
    const std::vector<FramePointers> & thread_frame_pointers,
    UInt32 thread_num,
    DB::ThreadStatus * thread_ptr,
    const FramePointers & exception_trace,
    size_t exception_trace_size) const
try
{
    ThreadStatus thread_status;

    /// First log those fields that are safe to access and that should not cause new fault.
    /// That way we will have some duplicated info in the log but we don't loose important info
    /// in case of double fault.

    LOG_FATAL(log, "########## Short fault info ############");
    LOG_FATAL(log, "(version {}{}, build id: {}, git hash: {}, architecture: {}) (from thread {}) Received signal {} ({})",
              VERSION_STRING, VERSION_OFFICIAL, build_id_if_already_known(), GIT_HASH, Poco::Environment::osArchitecture(),
              thread_num, sig,
              /// `si_pid` and `si_uid` are set only for signals sent by a process; for a fault they overlap `si_addr`.
              info.si_code > 0 || info.si_pid == getpid() ? "internal" : fmt::format("signal sent by pid {} from user {}", info.si_pid, info.si_uid));

    std::string signal_description = "Unknown signal";

    /// Some of these are not really signals, but our own indications on failure reason.
    if (sig == StdTerminate)
        signal_description = "std::terminate";
    else if (sig >= 0)
        signal_description = strsignal(sig); // NOLINT(concurrency-mt-unsafe) // it is not thread-safe but ok in this context

    LOG_FATAL(log, "Signal description: {}", signal_description);

    String error_message = signalToErrorMessage(sig, info, *context);
    LOG_FATAL(log, fmt::runtime(error_message));

    String bare_stacktrace_str;
    if (stack_trace.getSize())
    {
        /// Write bare stack trace (addresses) just in case if we will fail to print symbolized stack trace.
        /// NOTE: This still require memory allocations and mutex lock inside logger.
        ///       BTW we can also print it to stderr using write syscalls.

        WriteBufferFromOwnString bare_stacktrace;
        writeString("Stack trace:", bare_stacktrace);
        for (size_t i = stack_trace.getOffset(); i < stack_trace.getSize(); ++i)
        {
            writeChar(' ', bare_stacktrace);
            writeResolvedAddress(stack_trace.getFramePointers()[i], bare_stacktrace);
        }

        LOG_FATAL(log, fmt::runtime(bare_stacktrace.str()));
        bare_stacktrace_str = bare_stacktrace.str();
    }

    /// Now try to access potentially unsafe data in thread_ptr.

    String query_id;
    String query;

    /// Send logs from this thread to client if possible.
    /// It will allow client to see failure messages directly.
    if (thread_ptr)
    {
        query_id = thread_ptr->getQueryId();
        query = thread_ptr->getQueryForLog();

        if (auto logs_queue = thread_ptr->getInternalTextLogsQueue())
        {
            CurrentThread::attachInternalTextLogsQueue(logs_queue, LogsLevel::trace);
        }
    }

    LOG_FATAL(log, "########################################");

    if (query_id.empty())
    {
        LOG_FATAL(log, "(version {}{}, build id: {}, git hash: {}) (from thread {}) (no query) Received signal {} ({})",
                  VERSION_STRING, VERSION_OFFICIAL, build_id(), GIT_HASH,
                  thread_num, signal_description, sig);
    }
    else
    {
        LOG_FATAL(log, "(version {}{}, build id: {}, git hash: {}) (from thread {}) (query_id: {}) (query: {}) Received signal {} ({})",
                  VERSION_STRING, VERSION_OFFICIAL, build_id(), GIT_HASH,
                  thread_num, query_id, query, signal_description, sig);
    }

    LOG_FATAL(log, fmt::runtime(error_message));

    if (!bare_stacktrace_str.empty())
    {
        LOG_FATAL(log, fmt::runtime(bare_stacktrace_str));
    }

    /// Write symbolized stack trace line by line for better grep-ability.
    stack_trace.toStringEveryLine([&](std::string_view s) { LOG_FATAL(log, fmt::runtime(s)); });

    /// In case it's a scheduled job write all previous jobs origins call stacks
    std::for_each(thread_frame_pointers.rbegin(), thread_frame_pointers.rend(),
        [this](const FramePointers & frame_pointers)
        {
            if (size_t size = std::ranges::find(frame_pointers, nullptr) - frame_pointers.begin())
            {
                LOG_FATAL(log, "========================================");
                WriteBufferFromOwnString bare_stacktrace;
                writeString("Job's origin stack trace:", bare_stacktrace);
                std::for_each_n(frame_pointers.begin(), size,
                                [&bare_stacktrace](const void * ptr)
                                {
                                    writeChar(' ', bare_stacktrace);
                                    writeResolvedAddress(ptr, bare_stacktrace);
                                }
                );

                LOG_FATAL(log, fmt::runtime(bare_stacktrace.str()));

                StackTrace::toStringEveryLine(const_cast<void **>(frame_pointers.data()), 0, size, [this](std::string_view s) { LOG_FATAL(log, fmt::runtime(s)); });
            }
        }
    );

#if defined(OS_LINUX)
    /// Write information about binary checksum. It can be difficult to calculate, so do it only after printing stack trace.
    /// Please keep the below log messages in-sync with the ones in programs/server/Server.cpp

    if (daemon && daemon->stored_binary_hash.empty())
    {
        LOG_FATAL(log, "Integrity check of the executable skipped because the reference checksum could not be read.");
    }
    else if (daemon)
    {
        String calculated_binary_hash = getHashOfLoadedBinaryHex();
        if (calculated_binary_hash == daemon->stored_binary_hash)
        {
            LOG_FATAL(log, "Integrity check of the executable successfully passed (checksum: {})", calculated_binary_hash);
        }
        else
        {
            LOG_FATAL(
                log,
                "Calculated checksum of the executable ({0}) does not correspond"
                " to the reference checksum stored in the executable ({1})."
                " This may indicate one of the following:"
                " - the executable was changed just after startup;"
                " - the executable was corrupted on disk due to faulty hardware;"
                " - the loaded executable was corrupted in memory due to faulty hardware;"
                " - the file was intentionally modified;"
                " - a logical error in the code.",
                calculated_binary_hash,
                daemon->stored_binary_hash);
        }
    }
#endif

    /// Write crash to system.crash_log table if available.
    if (collectCrashLog)
    {
        const std::optional<UInt64> fault_address = getFaultAddress(sig, info);
        const String fault_access_type{getFaultMemoryAccessType(sig, info, *context)};
        const String si_code_description = getSignalCodeDescription(sig, info.si_code);

        collectCrashLog(
            sig, info.si_code, thread_num, query_id, query,
            stack_trace, fault_address, fault_access_type, si_code_description,
            exception_trace, exception_trace_size);
    }

    if (daemon)
         daemon->flushTextLogs();
    /// These handlers are installed before the global context is created, so it can still be absent during startup.
    if (auto global_context = Context::getGlobalContextInstance())
        global_context->handleCrash();

    /// Send crash report to developers (if configured)
    if (daemon)
    {
        CrashWriter::onSignal(sig, std::string_view(error_message), stack_trace.getFramePointers(), stack_trace.getOffset(), stack_trace.getSize());
    }

    /// Advice the user to send it manually.
    if (std::string_view(VERSION_OFFICIAL).contains("official build"))
    {
        /// Approximate support period, upper bound.
        if (time(nullptr) - makeDate(DateLUT::instance(), static_cast<UInt8>(2000 + VERSION_MAJOR), static_cast<UInt8>(VERSION_MINOR), 1) < (365 + 30) * 86400)
        {
            LOG_FATAL(log, "Report this error to https://github.com/ClickHouse/ClickHouse/issues");
        }
        else
        {
            LOG_FATAL(log, "ClickHouse version {} is old and should be upgraded to the latest version.", VERSION_STRING);
        }
    }

    /// List changed settings.
    if (!query_id.empty())
    {
        ContextPtr query_context = thread_ptr->tryGetQueryContext();
        if (query_context)
        {
            String changed_settings = query_context->getSettingsRef().toString(/* show_secrets */ false);

            if (changed_settings.empty())
                LOG_FATAL(log, "No settings were changed");
            else
                LOG_FATAL(log, "Changed settings: {}", changed_settings);
        }
    }

    /// When everything is done, we will try to send these error messages to the client.
    if (thread_ptr)
        thread_ptr->onFatalError();

#if defined(__ELF__) && !defined(OS_FREEBSD) && WITH_COVERAGE_DEPTH
    /// The process dies right after this, which loses the coverage since the last flush.
    flushCoverageToFilesOnExit();
#endif

    HandledSignals::instance().fatal_error_printed.test_and_set();
}
catch (...)
{
    /// onFault is called from the std::thread, and it should catch all exceptions; otherwise, you can get unrelated fatal errors.
    PreformattedMessage message = getCurrentExceptionMessageAndPattern(true);
    LOG_FATAL(log, message);
}

HandledSignals::HandledSignals()
{
    signal_pipe.setNonBlockingWrite();
    signal_pipe.tryIncreaseSize(1 << 20);
}

void HandledSignals::reset(bool close_pipe)
{
    handled_signals_were_reset.test_and_set();

    /// Restore the recorded actions, to avoid trying to write to the signal_pipe that will be closed after.
    /// Nothing was ever installed where there are no signals, so this loop is compiled out there.
#if defined(OS_HAS_SIGNAL_HANDLERS)
    for (auto it = handled_signals.rbegin(); it != handled_signals.rend(); ++it)
    {
        if (0 != sigaction(it->first, &it->second, nullptr))
        {
            try
            {
                throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");
            }
            catch (ErrnoException &)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }
#endif

    if (close_pipe)
        signal_pipe.close();
}

void resetHandledSignals()
{
    /// Already reset: do nothing, and in particular do not touch (or construct) HandledSignals.
    if (handled_signals_were_reset.test())
        return;

    HandledSignals::instance().reset(/* close_pipe= */ false);
}

HandledSignals::~HandledSignals()
{
    try
    {
        reset();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
};

HandledSignals & HandledSignals::instance()
{
    static HandledSignals res;
    return res;
}

void HandledSignals::setupTerminateHandler()
{
    std::set_terminate(terminate_handler);
}

void HandledSignals::setupCommonDeadlySignalHandlers()
{
    /// SIGTSTP is added for debugging purposes. To output a stack trace of any running thread at anytime.
    /// NOTE: that it is also used by clickhouse-test wrapper
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// The deadly handler captures the crashed thread's stack via StackTrace(ucontext_t), which uses the
    /// shared thread-local unwind-fault recovery (asynchronous_stack_unwinding + sigjmp_buf). The query
    /// profiler (SIGUSR1/SIGUSR2) and system.stack_trace (STACK_TRACE_SERVICE_SIGNAL) handlers use the
    /// same recovery state and already mask each other; block them here too so they cannot interrupt the
    /// deadly handler mid-unwind, clobber that buffer, and turn the next unwind fault into an invalid
    /// siglongjmp or a second fatal signal.
    const std::vector<int> unwind_recovery_signals{SIGUSR1, SIGUSR2, STACK_TRACE_SERVICE_SIGNAL};
#else
    const std::vector<int> unwind_recovery_signals;
#endif
    const std::vector<int> fault_signals{SIGABRT, SIGSEGV, SIGILL, SIGBUS, SIGSYS, SIGFPE, SIGTRAP};
    /// Each call masks the other's signals, so both keep the `sa_mask` of the single registration that
    /// once covered all eight.
    std::vector<int> fault_masked_signals = unwind_recovery_signals;
    fault_masked_signals.push_back(SIGTSTP);
    std::vector<int> tstp_masked_signals = unwind_recovery_signals;
    tstp_masked_signals.insert(tstp_masked_signals.end(), fault_signals.begin(), fault_signals.end());

    /// Not SIGTSTP: it is never raised by stack exhaustion, and its handler returns.
    addSignalHandler(fault_signals, signalHandler, true, fault_masked_signals, /*use_alt_stack=*/true);
    addSignalHandler({SIGTSTP}, signalHandler, true, tstp_masked_signals);

#if defined(SANITIZER)
    __sanitizer_set_death_callback(sanitizerDeathCallback);
#endif
}

void HandledSignals::setupCommonTerminateRequestSignalHandlers()
{
    addSignalHandler({SIGINT, SIGQUIT, SIGTERM}, terminateRequestedSignalHandler, true);
}

#pragma clang diagnostic pop

#endif
