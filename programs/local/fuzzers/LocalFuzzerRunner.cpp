#include <base/phdr_cache.h>
#include <base/scope_guard.h>
#include <base/defines.h>
#include <base/sanitizer_options.h>

#include <Client/ClientBase.h>
#include <Common/EnvironmentChecks.h>
#include <Common/Exception.h>
#include <Common/StackTrace.h>
#include <Common/StackTraceServiceSignal.h>
#include <Common/StringUtils.h>
#include <Common/getHashOfLoadedBinary.h>
#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/ThreadStatus.h>

#include <boost/algorithm/string/split.hpp>


#include <csignal>
#include <ctime>
#include <pthread.h>
#include <poll.h>
#include <unistd.h>

#include <new>
#include <string_view>

#include "config.h"

#include <fstream>
#include <iostream>
#include <mutex>
#include <optional>
#include <thread>
#include <condition_variable>
#include <atomic>
#include <vector>

#include <LocalFuzzerRunner.h>

int mainEntryClickHouseLocal(int argc, char ** argv);
/// Also declared in ClientBase.cpp under `USE_FUZZING_MODE`.
int clickhouseMain(int argc_, char ** argv_);

namespace
{

using MainFunc = int (*)(int, char**);

}

/// Ignore messages which can be safely ignored, e.g. EAGAIN on pthread_create,
/// or messages that do not mean anything to the user.
#if USE_JEMALLOC
extern "C" void (*je_malloc_message)(void *, const char * s);
static __attribute__((constructor(0))) void init_je_malloc_message()
{
    je_malloc_message = [](void *, const char * str)
    {
        /// NOTE: You cannot have any allocations here

        std::string_view message_view{str};
        if (message_view == "<jemalloc>: background thread creation failed (11)\n")
            return;
        if (message_view == "<jemalloc>: Number of CPUs detected is not deterministic. Per-CPU arena disabled.\n")
            return;

#    if defined(SYS_write)
        syscall(SYS_write, STDERR_FILENO, message_view.data(), message_view.size());
#    else
        write(STDERR_FILENO, message_view.data(), message_view.size());
#    endif
    };
}
#endif

/// OpenSSL early initialization.
/// See also EnvironmentChecks.cpp for other static initializers.
/// Must be ran after EnvironmentChecks.cpp, as OpenSSL uses SSE4.1 and POPCNT.
static __attribute__((constructor(202))) void init_ssl()
{
    DB::OpenSSLInitializer::instance();
}

/// This allows to implement assert to forbid initialization of a class in static constructors.
/// Usage:
///
/// extern bool inside_main;
/// class C { C() { assert(inside_main); } };
bool inside_main = false;

int clickhouseMain(int argc_, char ** argv_)
{
    inside_main = true;
    SCOPE_EXIT({ inside_main = false; });

    /// PHDR cache is required for query profiler to work reliably
    /// It also speed up exception handling, but exceptions from dynamically loaded libraries (dlopen)
    ///  will work only after additional call of this function.
    /// Note: we forbid dlopen in our code.
    updatePHDRCache();

#if !defined(USE_MUSL)
    checkHarmfulEnvironment(argv_);
#endif

    /// This is used for testing. For example,
    /// clickhouse-local should be able to run a simple query without throw/catch.
    if (getenv("CLICKHOUSE_TERMINATE_ON_ANY_EXCEPTION")) // NOLINT(concurrency-mt-unsafe)
        DB::terminate_on_any_exception = true;

    /// Reset new handler to default (that throws std::bad_alloc)
    /// It is needed because LLVM library clobbers it.
    std::set_new_handler(nullptr);

    int exit_code = mainEntryClickHouseLocal(argc_, argv_);

    return exit_code;
}

namespace
{

bool isMerge(int argc, const char * const * argv)
{
    for (int i = 1; i < argc; ++i)
    {
        std::string_view arg{argv[i]};
        if (std::string_view{arg.begin(), std::ranges::find(arg, '=')} == "-ignore_remaining_args")
            break;
        if (std::string_view{arg.begin(), std::ranges::find(arg, '=')} == "-merge")
            return true;
    }
    return false;
}

std::mutex mutex;
std::condition_variable cv;
enum class FuzzerState
{
    NONE,
    WAITING_FOR_INPUT,
    DATA_READY,
    FINISHED
};
std::atomic<FuzzerState> state{FuzzerState::NONE};
String query;
/// When set, the runner executes this instead of `query` for the current input.
std::function<void(DB::ContextMutablePtr)> runner_task;

std::optional<std::thread> runner;
pthread_t runner_thread_id{};
struct sigaction original_sigalrm_action{};
struct sigaction original_sigusr1_action{};

String clickhouse{"clickhouse"};
std::vector<char *> clickhouse_args{clickhouse.data()};

/// Executed by the runner thread before the first input (fixture schema, data, settings).
String setup_queries_text;

/// `CLICKHOUSE_FUZZER_PRINT_QUERY_ERRORS=1`: print the error of every failed query to stderr
/// (one line per query; useful to see why fuzzed queries do not reach execution).
bool print_query_errors = false;

/// Signal-safe stderr print helper.
static void signalSafeWrite(const char * msg)
{
    (void)write(STDERR_FILENO, msg, __builtin_strlen(msg));
}

/// The stack of the runner thread, captured by its SIGUSR1 handler. The handler
/// only records the frame addresses: symbolizing a multi-gigabyte binary takes
/// many seconds, and while a thread is inside a signal handler it cannot run
/// anything else - a symbolizing runner could not take the next input, so the
/// dump made the next input time out. The main thread symbolizes and prints the
/// frames after libfuzzer's timeout is certain.
static StackTrace runner_stack_trace{NoCapture{}};

/// Flag set by the SIGUSR1 handler on the runner thread after capturing its stack.
static std::atomic<bool> runner_stack_captured{false};

/// Forward a signal to the handler that was installed before ours.
static void forwardToOriginalHandler(const struct sigaction & original, int sig, siginfo_t * info, void * ctx)
{
    /// `glibc` defines `sa_sigaction`/`sa_handler` as recursive macros expanding
    /// to `__sigaction_handler.sa_sigaction`/`__sigaction_handler.sa_handler`,
    /// which trips `-Wdisabled-macro-expansion` on aarch64.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    if (original.sa_flags & SA_SIGINFO)
    {
        if (original.sa_sigaction)
            original.sa_sigaction(sig, info, ctx);
    }
    else if (original.sa_handler != SIG_IGN
          && original.sa_handler != SIG_DFL)
    {
        original.sa_handler(sig);
    }
#pragma clang diagnostic pop
}

/// `CLOCK_REALTIME` nanoseconds at the start of the running `LLVMFuzzerTestOneInput`,
/// 0 while none is running. libfuzzer times a unit with `system_clock`, the same clock.
std::atomic<int64_t> iteration_start_ns{0};

/// The thread that calls `LLVMFuzzerTestOneInput`. libfuzzer handles SIGALRM only there.
std::atomic<pthread_t> fuzzing_thread{};

/// libfuzzer's `-timeout=N` value, parsed in `initialize`; 1200 s is libfuzzer's default.
std::atomic<int64_t> unit_timeout_sec{1200};

/// Set by the first runner-stack dump of an iteration so that later alarms do not repeat it.
/// Reset at the start of every input.
std::atomic<bool> dump_started{false};

static int64_t realtimeNs()
{
    struct timespec ts;
    (void)clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<int64_t>(ts.tv_sec) * 1'000'000'000 + ts.tv_nsec;
}

/// SIGUSR1 reaches this process from two senders which mean opposite things:
///
///  * `fuzzerSigalrmHandler` below `pthread_kill`s the runner thread so that it
///    captures the stack of the query that is stuck. A thread-directed signal is
///    reported as `SI_TKILL`, and only this one is ours.
///  * the CI harness (`tests/fuzz/runner.py`) `kill`s the whole process to ask
///    libfuzzer to stop a corpus merge which ran out of its time budget. That is
///    a process-directed signal, reported as `SI_USER`, and it has to reach
///    libfuzzer's own graceful-exit handler: a merge ignores `-max_total_time`
///    and SIGUSR1 is the only way to interrupt it. Swallowing it costs the whole
///    run - the harness `SIGKILL`s the merge and throws away the hour it spent.
static void fuzzerSigusr1Handler(int sig, siginfo_t * info, void * ctx)
{
    if (info && info->si_code == SI_TKILL)
    {
        /// The same async-signal-safe capture of the interrupted code that
        /// `system.stack_trace` uses for other threads.
        runner_stack_trace = StackTrace(*reinterpret_cast<const ucontext_t *>(ctx));
        runner_stack_captured.store(true, std::memory_order_release);
        return;
    }

    forwardToOriginalHandler(original_sigusr1_action, sig, info, ctx);
}

static inline void signal_safe_sleep_ms(int ms)
{
     (void)poll(nullptr, 0, ms);
}

/// Dump the runner's stack (via SIGUSR1) only for the alarm on which libfuzzer's `AlarmCallback`
/// exits: on the fuzzing thread, inside `LLVMFuzzerTestOneInput`, `-timeout` after its start.
static void fuzzerSigalrmHandler(int sig, siginfo_t * info, void * ctx)
{
    int64_t start = iteration_start_ns.load(std::memory_order_acquire);
    if (start != 0
        && pthread_equal(pthread_self(), fuzzing_thread.load(std::memory_order_acquire))
        && realtimeNs() - start >= unit_timeout_sec.load(std::memory_order_acquire) * 1'000'000'000)
    {
        bool expected = false;
        if (dump_started.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
        {
            signalSafeWrite("[fuzzer] SIGALRM handler: sending SIGUSR1 to runner thread\n");

            runner_stack_captured.store(false, std::memory_order_release);
            int rc = pthread_kill(runner_thread_id, SIGUSR1);

            if (rc != 0)
            {
                signalSafeWrite("[fuzzer] pthread_kill failed with error ");
                /// Signal-safe integer-to-string for small error codes.
                char err_buf[16];
                int pos = 14;
                err_buf[15] = '\0';
                err_buf[14] = '\n';
                int tmp = rc;
                do
                {
                    err_buf[--pos] = '0' + (tmp % 10);
                    tmp /= 10;
                } while (tmp > 0 && pos > 0);
                signalSafeWrite(err_buf + pos);
            }

            /// Wait for the runner thread to capture its stack, yielding CPU.
            constexpr int max_iterations = 3000;
            int i = 0;
            for (; i < max_iterations && !runner_stack_captured.load(std::memory_order_acquire); ++i)
                signal_safe_sleep_ms(1);

            /// The statement the runner is stuck on, so that a hang (e.g. a cancellation that never joins a
            /// pipeline thread) can be reproduced; the runner is blocked in this query, so `query` is not changing.
            signalSafeWrite("[fuzzer] stuck query: ");
            signalSafeWrite(query.c_str());
            signalSafeWrite("\n");

            if (i == max_iterations)
            {
                signalSafeWrite("[fuzzer] Timed out waiting for runner thread stack trace\n");
            }
            else
            {
                /// Symbolization allocates, which is not async-signal-safe. The
                /// main thread is blocked in `LLVMFuzzerTestOneInput` waiting for
                /// the runner, not inside the allocator, and libfuzzer's own
                /// handler symbolizes the main-thread stack right after this in
                /// the same way before it calls `_Exit`.
                signalSafeWrite("\n=== Runner thread stack trace (where the query is stuck) ===\n");
                runner_stack_trace.toStringEveryLine([](std::string_view line)
                {
                    (void)write(STDERR_FILENO, line.data(), line.size());
                    signalSafeWrite("\n");
                });
                signalSafeWrite("=== End runner thread stack trace ===\n\n");
            }
        }
    }

    /// Forward to libfuzzer's original SIGALRM handler. If this is a real
    /// timeout it will print the main-thread stack and `_Exit`; otherwise it
    /// returns and the wrapper stays installed for the next periodic alarm.
    forwardToOriginalHandler(original_sigalrm_action, sig, info, ctx);
}


}

namespace DB::LocalFuzzerRunner
{

bool isMergeRun(int argc, const char * const * argv)
{
    return isMerge(argc, argv);
}

void initialize(const int * argc, char *** argv, const String & setup_queries)
{
    setup_queries_text = setup_queries;
    if (const char * value = getenv("CLICKHOUSE_FUZZER_PRINT_QUERY_ERRORS")) // NOLINT(concurrency-mt-unsafe)
        print_query_errors = std::string_view(value) == "1";

    // Initialize as a main thread
    DB::MainThreadStatus::getInstance();

    // Collect clickhouse arguments and pick up libfuzzer's `-timeout=N` so
    // the SIGALRM wrapper can match libfuzzer's own timeout condition exactly.
    bool ignore = false;
    for (int i = 1; i < *argc; ++i)
        if (ignore)
        {
            /// Single-dash arguments after `-ignore_remaining_args` belong to the fuzz target itself
            /// (e.g. `-max_ast_depth=N` of `json_ast_sql_execution_fuzzer`); `clickhouse local`
            /// options are always spelled with two dashes.
            std::string_view arg{(*argv)[i]};
            if (arg.starts_with('-') && !arg.starts_with("--"))
                continue;
            clickhouse_args.push_back((*argv)[i]);
        }
        else
        {
            std::string_view arg{(*argv)[i]};
            std::string_view flag{arg.begin(), std::ranges::find(arg, '=')};
            if (flag == "-ignore_remaining_args")
                ignore = true;
            else if (flag == "-timeout" && flag.size() < arg.size())
            {
                int64_t t = std::atoi(arg.data() + flag.size() + 1);
                if (t > 0)
                    unit_timeout_sec.store(t, std::memory_order_release);
            }
        }

    /// Without `--path` or `--tmp`, `clickhouse local` works in the persistent application-data directory of the
    /// user's home, where the fixture and every object a previous run created are still there (`Table already
    /// exists`), and where a run of this process would leave fuzz-created state for the next one. A unique
    /// temporary directory per process keeps the runs independent.
    static String tmp_option{"--tmp"};
    if (std::ranges::none_of(clickhouse_args, [](const char * arg) { return std::string_view(arg).starts_with("--path") || std::string_view(arg) == "--tmp"; }))
        clickhouse_args.push_back(tmp_option.data());

    {
        // Start clickhouse local
        std::unique_lock lock(mutex);
        runner = std::thread(clickhouseMain, clickhouse_args.size(), clickhouse_args.data());
        runner_thread_id = runner->native_handle();
        /// The runner also executes the setup queries before it accepts inputs; a fixture with data
        /// takes tens of seconds on a loaded sanitizer build, so allow much longer in that case.
        const auto startup_timeout = std::chrono::seconds(setup_queries_text.empty() ? 30 : 900);
        if (!cv.wait_for(lock, startup_timeout, []{ return state == FuzzerState::WAITING_FOR_INPUT; }))
        {
            signalSafeWrite("[fuzzer] clickhouse local did not become ready in time\n");
            abort();
        }
    }

    /// libFuzzer ends a session (`-max_total_time`, `-runs`) with `exit` on its own thread. The static
    /// destructors of objects created lazily during the run (function-local singletons such as
    /// `S3::ClientCacheRegistry::instance()`) run before this handler, so shutting `clickhouse local` down
    /// now (`LocalServer::cleanup` destroys the tables the inputs created) dereferences destroyed
    /// singletons: UBSan `applying non-zero offset 8 to null pointer` in `ClientCacheRegistry::unregisterClient`
    /// from `~S3ObjectStorage`, an abort and an empty-input `crash-da39a3ee...` artifact. The runner is idle
    /// (the callback returns only when it waits for input) and stays blocked; the process leaves with `_exit`
    /// after the statistics printers a target registers *after* this call (they run before it). The temporary
    /// directory of `clickhouse local` (a few hundred KB) is not removed.
    int ret = std::atexit([]()
    {
        std::cout.flush();
        std::cerr.flush();
        fflush(nullptr);
        _exit(0);
    });

    if (ret != 0)
        abort();
}

void runOnRunnerThread(std::function<void(ContextMutablePtr)> task)
{
    runner_task = std::move(task);
    runQuery("");
    runner_task = nullptr;
}

void runQuery(const String & query_text)
{
    iteration_start_ns.store(realtimeNs(), std::memory_order_release);
    dump_started.store(false, std::memory_order_release);

    /// Install our SIGALRM and SIGUSR1 forwarders on the first call, after
    /// libfuzzer has already set up its own handlers (which we save as the
    /// originals). It has to be done here and not in `LLVMFuzzerInitialize`:
    /// libfuzzer calls `SetSignalHandler` *after* `LLVMFuzzerInitialize`, and
    /// its `SetSigaction` silently keeps an already installed handler instead of
    /// replacing it, so a handler installed earlier disables libfuzzer's own
    /// handling of that signal for good.
    static bool handlers_installed = false;
    if (!handlers_installed)
    {
        fuzzing_thread.store(pthread_self(), std::memory_order_release);

        /// `glibc` defines `sa_sigaction` as a recursive macro
        /// `#define sa_sigaction __sigaction_handler.sa_sigaction`,
        /// which trips `-Wdisabled-macro-expansion`.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        struct sigaction alrm = {};
        alrm.sa_sigaction = fuzzerSigalrmHandler;
        alrm.sa_flags = SA_SIGINFO;
        sigaction(SIGALRM, &alrm, &original_sigalrm_action);

        struct sigaction usr1 = {};
        usr1.sa_sigaction = fuzzerSigusr1Handler;
        usr1.sa_flags = SA_SIGINFO;
        /// `StackTrace(const ucontext_t &)` shares one thread-local unwind-fault recovery
        /// (`asynchronous_stack_unwinding` and its `sigjmp_buf`) with the query profiler,
        /// `system.stack_trace` and the `SIGTSTP` stack dumper. Block their signals while
        /// this handler runs, so none of them can nest and clobber that state.
        sigemptyset(&usr1.sa_mask);
        sigaddset(&usr1.sa_mask, SIGUSR2);
        sigaddset(&usr1.sa_mask, STACK_TRACE_SERVICE_SIGNAL);
        sigaddset(&usr1.sa_mask, SIGTSTP);
        sigaction(SIGUSR1, &usr1, &original_sigusr1_action);
#pragma clang diagnostic pop
        handlers_installed = true;
    }

    {
        std::unique_lock lock(mutex);
        cv.wait(lock, []{ return state == FuzzerState::WAITING_FOR_INPUT; });
        query = query_text;
        state = FuzzerState::DATA_READY;
        cv.notify_one();

        /// Wait for the runner to finish processing, so that libfuzzer's
        /// SIGALRM fires while we are inside the callback (RunningUserCallback=true).
        /// This way the timeout mechanism works correctly, and our handler
        /// can dump the runner thread's stack before libfuzzer exits.
        cv.wait(lock, []{ return state == FuzzerState::WAITING_FOR_INPUT || state == FuzzerState::FINISHED; });
    }

    iteration_start_ns.store(0, std::memory_order_release);
}

}

void DB::ClientBase::runLibFuzzer()
{
    // Initialize thread_status
    ThreadStatus thread_status;

    /// Block SIGALRM on the runner thread so libfuzzer's periodic timer
    /// signal is only delivered to the libfuzzer main thread. Without this,
    /// SIGALRM can land on the runner — it then runs `fuzzerSigalrmHandler`
    /// and `pthread_kill`'s SIGUSR1 to itself, so the slow runner-stack dump
    /// runs concurrently with the one the main thread is already doing.
    {
        sigset_t set;
        sigemptyset(&set);
        sigaddset(&set, SIGALRM);
        (void)pthread_sigmask(SIG_BLOCK, &set, nullptr);
    }

    if (!setup_queries_text.empty())
    {
        /// The fixture must be in place before any input runs; a failure here is fatal so that it is
        /// not mistaken for a fuzzing result.
        try
        {
            processQueryText(setup_queries_text);
        }
        catch (...)
        {
            signalSafeWrite("[fuzzer] The setup queries failed: ");
            signalSafeWrite(getCurrentExceptionMessage(true).c_str());
            signalSafeWrite("\n");
            abort();
        }
    }

    {
        std::lock_guard lock(mutex);
        state = FuzzerState::WAITING_FOR_INPUT;
    }
    cv.notify_one();

    while (true)
    {
        {
            std::unique_lock lock(mutex);
            cv.wait(lock, []{ return state == FuzzerState::FINISHED || state == FuzzerState::DATA_READY; });
            if (state == FuzzerState::FINISHED)
                break;

            try
            {
                if (runner_task)
                    runner_task(client_context);
                else
                    processQueryText(query);
                /// The bulk of query exceptions are caught inside `executeMultiQuery` and only
                /// recorded here; print them on request to see why fuzzed queries fail.
                if (print_query_errors && (server_exception || client_exception))
                {
                    const Exception & e = server_exception ? *server_exception : *client_exception;
                    std::cerr << "[fuzzer] query error: " << getExceptionMessage(e, false) << '\n';
                }
            }
            catch (const Exception & e)
            {
                /// Normal query errors (syntax, runtime, etc.) — ignore, same as
                /// interactive mode in runInteractive.
                if (print_query_errors)
                    std::cerr << "[fuzzer] query error: " << getExceptionMessage(e, false) << '\n';
            }
            catch (...)
            {
                /// Non-DB exception indicates a real bug. Log it and abort so that
                /// libfuzzer registers a crash with a meaningful message.
                /// (We can't rely on std::terminate because the stack is already
                /// unwound by then, losing the exception info.)
                signalSafeWrite("[fuzzer] Non-DB::Exception caught in runner thread: ");
                signalSafeWrite(getCurrentExceptionMessage(true).c_str());
                signalSafeWrite("\n");
                abort();
            }
            state = FuzzerState::WAITING_FOR_INPUT;
        }
        cv.notify_one();
    }
}
