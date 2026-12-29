#pragma once

/// Whether a fatal signal has already been handled and the process is on its way down.
/// Declared for every platform - `executeQuery` asks before starting work - although on Windows
/// nothing sets it, since there is no handler there to set it from.
bool isCrashed();

/// Fault and termination handling built on `sigaction`. Windows reports faults through
/// Structured Exception Handling instead - `AddVectoredExceptionHandler` and friends - which
/// is a different mechanism, not a renamed one.
#if !defined(OS_WINDOWS)

#include <csignal>
#include <exception>

#include <base/defines.h>
#include <Common/Logger_fwd.h>
#include <Common/PipeFDs.h>
#include <Common/StackTrace.h>
#include <Common/ThreadStatus.h>
#include <Core/Types.h>
#include <Poco/Runnable.h>


class BaseDaemon;

/** Reset signal handler to the default and send signal to itself.
  * It's called from user signal handler to write core dump.
  */
void call_default_signal_handler(int sig);

/// Captures the stack trace of the code that a signal interrupted, to be called from the handler of the signal.
/// If the unwinder faults, the stack trace is empty: the signals of such a fault are unblocked for the time
/// of the capture, so that the fault reaches the recovery in the handler of the fault signals.
StackTrace captureStackTraceInSignalHandler(const ucontext_t & signal_context);

const size_t signal_pipe_buf_size =
    sizeof(int)
    + sizeof(siginfo_t)
    + sizeof(ucontext_t*)
    + sizeof(StackTrace)
    + sizeof(UInt64)
    + sizeof(UInt32)
    + sizeof(void*)
#if defined(OS_LINUX)
    + sizeof(UInt8)
    + sizeof(FramePointers)
#endif
    ;

using signal_function = void(int, siginfo_t*, void*);

void writeSignalIDtoSignalPipe(int sig);

/** Signal handler for HUP */
void closeLogsSignalHandler(int sig, siginfo_t *, void *);

void terminateRequestedSignalHandler(int sig, siginfo_t *, void *);

void childSignalHandler(int sig, siginfo_t * info, void *);


/** To use with std::set_terminate.
  * Collects slightly more info than __gnu_cxx::__verbose_terminate_handler,
  *  and send it to pipe. Other thread will read this info from pipe and asynchronously write it to log.
  * Look at libstdc++-v3/libsupc++/vterminate.cc for example.
  */
[[noreturn]] void terminate_handler();

/// Avoid link time dependency on DB/Interpreters - will use this function only when linked.
__attribute__((__weak__)) void collectCrashLog(
    Int32 signal,
    Int32 signal_code,
    UInt64 thread_id,
    const String & query_id,
    const String & query,
    const StackTrace & stack_trace,
    std::optional<UInt64> fault_address,
    const String & fault_access_type,
    const String & signal_description,
    const FramePointers & current_exception_trace,
    size_t current_exception_trace_size);


/// Check if we are currently handing the fatal signal and going to terminate
/// it does not make sense to accept new connections and queries in this case.
bool isCrashed();


void blockSignals(const std::vector<int> & signals);

/// The handled signals a sender directs at the whole process. In a daemon on Linux only the signal listener thread takes them.
/// Not elsewhere: XNU leaves such a signal, when every thread blocks it, pending on one thread, where the listener's unblock
/// does not take it.
const std::vector<int> & processDirectedHandledSignals();

/// The handled signals that are delivered asynchronously, as opposed to the deadly signals
/// (`SIGSEGV`, `SIGBUS`, ...) that are raised synchronously by the faulting instruction and therefore
/// cannot be usefully blocked. Their handlers only write to the signal pipe, so blocking them in every
/// thread does not lose anything: the signal stays pending for the process and is delivered as soon as
/// some thread unblocks it again.
const std::vector<int> & asynchronousHandledSignals();

/// Blocks (or, with `how = SIG_UNBLOCK`, unblocks) the given signals in the calling thread and restores the previous
/// signal mask on destruction. Threads created while the scope is active inherit the mask.
class BlockSignalsScope
{
public:
    explicit BlockSignalsScope(const std::vector<int> & signals, int how = SIG_BLOCK);
    ~BlockSignalsScope();

    BlockSignalsScope(const BlockSignalsScope &) = delete;
    BlockSignalsScope & operator=(const BlockSignalsScope &) = delete;

private:
    sigset_t saved_mask{};
};

/// Reset the deadly signal handlers to their previous actions (like HandledSignals::reset(false)), idempotently.
/// Safe to call from the sanitizer death callback: it does not construct HandledSignals.
void resetHandledSignals();


/** The thread that read info about signal or std::terminate from pipe.
  * On HUP, close log files (for new files to be opened later).
  * On information about std::terminate, write it to log.
  * On other signals, write info to log.
  */
class SignalListener : public Poco::Runnable
{
public:
    static constexpr int StdTerminate = -1;
    static constexpr int StopThread = -2;

    /// Called on signals like SIGTERM, if setupCommonTerminateRequestSignalHandlers() was called.
    /// The first time such signal is received, the callback is called with `crashing = false`,
    /// then waitForTerminationRequest is unblocked.
    /// The second time, the callback is called with `crashing = true`, then we crash.
    using TerminateRequestCallback = std::function<void(int signal_id, bool crashing)>;

    explicit SignalListener(BaseDaemon * daemon_, LoggerPtr log_, TerminateRequestCallback terminate_request_callback_ = nullptr);
    void run() override;

    /// Also returns, by rethrowing it, when building the symbol index in this thread has failed (see `run`).
    bool waitForTerminationRequest(std::chrono::milliseconds timeout = std::chrono::milliseconds::max());

private:
    BaseDaemon * daemon;
    LoggerPtr log;
    std::function<String()> build_id;
    /// The build id only if it is already known, without building the symbol index to learn it.
    /// Used for the lines that are printed before the bare stack trace: see `SignalListener::run`.
    std::function<String()> build_id_if_already_known;
    TerminateRequestCallback terminate_request_callback;

    std::mutex terminate_request_mutex;
    std::condition_variable terminate_request_cv;
    size_t terminate_requested = 0;
    /// The failure to build the symbol index at the start of `run`, for the main thread to rethrow.
    std::exception_ptr symbol_index_exception;

    void onTerminate(std::string_view message, UInt32 thread_num) const;

    void onFault(
        int sig,
        const siginfo_t & info,
        ucontext_t * context,
        const StackTrace & stack_trace,
        const std::vector<FramePointers> & thread_frame_pointers,
        UInt32 thread_num,
        DB::ThreadStatus * thread_ptr,
        const FramePointers & exception_trace,
        size_t exception_trace_size) const;
};

struct HandledSignals
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// Each registered signal with the action `reset` restores, in reverse order.
    std::vector<std::pair<int, struct sigaction>> handled_signals;
#endif
    DB::PipeFDs signal_pipe;
    std::atomic_flag fatal_error_printed;

    HandledSignals();
    ~HandledSignals();

    void setupTerminateHandler();
    void setupCommonDeadlySignalHandlers();
    void setupCommonTerminateRequestSignalHandlers();

    /// `additional_masked_signals` are blocked while `handler` runs (added to `sa_mask`) but the
    /// handler is not registered for them.
    /// `use_alt_stack` requests `SA_ONSTACK`: required for any handler that must still run after the
    /// faulting thread's stack is exhausted.
    void addSignalHandler(
        const std::vector<int> & signals,
        signal_function handler,
        bool register_signal,
        const std::vector<int> & additional_masked_signals = {},
        bool use_alt_stack = false);

    void reset(bool close_pipe = true);

    static HandledSignals & instance();
};

#endif
