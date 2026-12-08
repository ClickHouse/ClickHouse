#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/MemorySanitizer.h>
#include <Common/FramePointers.h>

#include <string>
#include <string_view>
#include <array>
#include <exception>
#include <optional>
#include <functional>
#include <span>
/** A standalone build of the parser (see `utils/wasm-parser`) has no signals, no `setjmp` and no
  * way to walk its own stack, and it does not link `StackTrace.cpp`. Everything below that needs
  * those is left out rather than making the whole header unavailable, since `Common/Exception.h`
  * includes it and so does most of the tree.
  */
#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
#include <csignal>
#include <csetjmp>
#endif

/// Windows has neither `ucontext_t` nor `siginfo_t`: it reports faults through Structured
/// Exception Handling rather than signals, so the parts of this interface that take a signal
/// context are declared only where signals exist. Capturing the *current* stack is portable and
/// stays available - only the "reconstruct the stack of a faulting thread from its signal
/// context" entry points are gone.
#if !defined(OS_WINDOWS) && !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
#ifdef OS_DARWIN
// ucontext is not available without _XOPEN_SOURCE
#   pragma clang diagnostic ignored "-Wreserved-id-macro"
#   define _XOPEN_SOURCE 700
#endif
#include <ucontext.h> // IWYU pragma: keep
#endif

#if defined(OS_DARWIN)
#include <pthread.h>
#include <sys/_types/_mach_port_t.h> /// not <mach/port.h>: its TRUE/FALSE macros leak into every includer
#endif

#if defined(OS_SUNOS)
/** illumos regset.h includes unprefixed macros for i386 gregset_t indices. These macros aren't used
  * in ClickHouse, and conflict with `ProgressOption::ERR` and the `FS` namespace.
  */
#undef ERR
#undef FS
#endif

/** The stack trace of the throw that created an exception, recorded inside the `std::exception`
  * itself by ClickHouse's patched libc++. See `STD_EXCEPTION_HAS_STACK_TRACE` in `base/defines.h`:
  * these two functions are the only place that copes with a C++ standard library which records
  * nothing, where they report an empty trace and do nothing respectively.
  *
  * The frames are un-poisoned for MSan, which does not see libc++ writing them.
  */
inline std::span<void *> getStackTraceOfThrow([[maybe_unused]] const std::exception & e)
{
#if STD_EXCEPTION_HAS_STACK_TRACE
    void ** frames = e.get_stack_trace_frames();
    const size_t size = e.get_stack_trace_size();
    __msan_unpoison(frames, size * sizeof(frames[0]));
    return {frames, size};
#else
    return {};
#endif
}

/// Make the throw-site stack trace of `from` the throw-site stack trace of `to`.
inline void copyStackTraceOfThrow([[maybe_unused]] const std::exception & from, [[maybe_unused]] std::exception & to)
{
#if STD_EXCEPTION_HAS_STACK_TRACE
    const auto trace = getStackTraceOfThrow(from);
    to.set_stack_trace(trace.data(), static_cast<int>(trace.size()));
#endif
}

struct NoCapture
{
};

/// Tries to capture current stack trace using libunwind or signal context
/// NOTE: StackTrace calculation is signal safe only if updatePHDRCache() was called beforehand.
class StackTrace
{
public:
    struct Frame
    {
        const void * virtual_addr = nullptr;
        void * physical_addr = nullptr;
        std::optional<std::string> symbol;
        std::optional<std::string> object;
        std::optional<std::string> file;
        std::optional<UInt64> line;
        std::optional<UInt64> column;
    };

    using Frames = std::array<Frame, FRAMEPOINTER_CAPACITY>;

    /// Tries to capture stack trace
    /// NO_INLINE to get correct line of StackTrace() caller in captured stack trace
    NO_INLINE StackTrace();

#if !defined(OS_WINDOWS) && !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
    /// Tries to capture stack trace. Fallbacks on parsing caller address from
    /// signal context if no stack trace could be captured
    explicit StackTrace(const ucontext_t & signal_context);
#endif

    /// Creates empty object for deferred initialization
    explicit StackTrace(NoCapture) {}

    StackTrace(FramePointers frame_pointers_, size_t size_, size_t offset_ = 0);

#if defined(OS_DARWIN) && !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
    /// What SuspendedThread needs to know about a thread, gathered while the thread runs. libpthread
    /// guards its thread list with a lock, taken by `pthread_from_mach_thread_np`, by
    /// `pthread_get_stackaddr_np` for a foreign thread and by thread creation and exit; a stopped
    /// thread may hold it, so none of these lookups may happen after the thread is stopped.
    struct ThreadHandle
    {
        mach_port_t mach_thread = 0;
        pthread_t thread = nullptr;
        uintptr_t stack_lo = 0;
        uintptr_t stack_hi = 0;

        /// The calling thread.
        static ThreadHandle current();
        /// A thread by a port from `task_threads`; empty if it has already exited.
        static std::optional<ThreadHandle> fromMachThread(mach_port_t mach_thread);
    };

    /// Stops another thread of this process with `thread_suspend` for the lifetime of the object, so
    /// its registers, stack and thread-local state can be read without interrupting it with a signal
    /// (a signal makes a thread waiting on a Darwin psynch lock lose its wakeup, Apple FB24027930).
    /// While the object exists only Mach calls and plain memory reads are allowed on the calling side:
    /// the stopped thread may hold any lock, malloc's and libpthread's included. Suspending the
    /// calling thread itself is refused, since nothing would ever resume it.
    class SuspendedThread
    {
    public:
        explicit SuspendedThread(const ThreadHandle & handle_);
        ~SuspendedThread();
        SuspendedThread(const SuspendedThread &) = delete;
        SuspendedThread & operator=(const SuspendedThread &) = delete;

        [[nodiscard]] bool isSuspended() const { return suspended; }

        /// Frame-pointer walk from the stopped thread's registers. Empty if the registers cannot be read.
        [[nodiscard]] StackTrace captureStackTrace() const;

    private:
        ThreadHandle handle;
        bool suspended = false;
    };
#endif

    [[nodiscard]] constexpr size_t getSize() const { return size; }
    [[nodiscard]] constexpr size_t getOffset() const { return offset; }
    [[nodiscard]] const FramePointers & getFramePointers() const { return frame_pointers; }
    [[nodiscard]] std::string toString() const;

    static std::string toString(void * const * frame_pointers, size_t offset, size_t size);
    static void dropCache();

    /// @param fatal - if true, will process inline frames (slower)
    static void forEachFrame(
        const FramePointers & frame_pointers,
        size_t offset,
        size_t size,
        std::function<void(const Frame &)> callback,
        bool fatal);

    /// Which address space `ResolvedAddress::address` is in. An offset alone does not identify an
    /// instruction: the offset ranges of the main executable and of the loaded libraries overlap.
    enum class AddressKind
    {
        MainObject,     /// Offset inside the main executable.
        OtherObject,    /// Offset inside the loaded object named by `object`.
        UnknownMapping, /// No loaded object is known to contain the address. The runtime address is not published, so it is null.
        Unsupported,    /// The platform keeps runtime addresses, so it is the argument unchanged.
    };

    struct ResolvedAddress
    {
        const void * address = nullptr;
        /// Owned by the `SymbolIndex` singleton, whose object list is built once and never resized.
        /// Empty unless `kind` is `OtherObject`.
        std::string_view object;
        AddressKind kind = AddressKind::Unsupported;
    };

    /// Converts a runtime instruction address into the ASLR-independent representation that the
    /// symbolized trace lines use, so that it can be fed to `addr2line` or `llvm-symbolizer`.
    static ResolvedAddress resolveAddress(const void * virtual_addr);

    /// The same as `resolveAddress`, but never builds the symbol index: when it has not been built
    /// yet, only addresses in the main executable are resolved, and any other one is `UnknownMapping`.
    /// For the fatal signal handler, whose first bare dump of addresses must not depend on the
    /// machinery the symbolized trace after it may fail or block on.
    static ResolvedAddress tryResolveAddress(const void * virtual_addr);

    /// The form to store an address in a bare integer column: an address in the main executable
    /// becomes its file offset, which stays valid across restarts and hosts, while any other address
    /// becomes 0: an offset into a library would read as a main executable one, and the runtime
    /// address must not be published. The slot is kept, so frame positions do not change.
    /// Raw runtime addresses must never leave the process (tables, logs, network): convert them with this function first.
    static UInt64 resolveAddressForStorage(const void * virtual_addr);

    void toStringEveryLine(std::function<void(std::string_view)> callback) const;
    static void toStringEveryLine(const FramePointers & frame_pointers, std::function<void(std::string_view)> callback);
    static void toStringEveryLine(void ** frame_pointers_raw, size_t offset, size_t size, std::function<void(std::string_view)> callback);

    /// Displaying the addresses can be disabled for security reasons.
    /// If you turn off addresses, it will be more secure, but we will be unable to help you with debugging.
    /// Please note: addresses are also available in the system.stack_trace and system.trace_log tables.
    static void setShowAddresses(bool show);
    static bool showAddresses();

    /// Renders the demangled name of a frame for display: shortens well-known libc++ spellings, and returns
    /// "?" for frames whose name carries no information. @param file is the source location of the frame.
    /// Public only so that it can be unit tested; use @c toStringEveryLine to format a stack trace.
    static String collapseDemangledNames(std::optional<std::string_view> file, String symbol_name);

protected:
    void tryCapture();

    size_t size = 0;
    size_t offset = 0;  /// How many frames to skip while displaying.
    FramePointers frame_pointers{};
};

#if !defined(OS_WINDOWS) && !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
std::string signalToErrorMessage(int sig, const siginfo_t & info, const ucontext_t & context);

std::optional<UInt64> getFaultAddress(int sig, const siginfo_t & info);
std::string_view getFaultMemoryAccessType(int sig, const siginfo_t & info, const ucontext_t & context);
#endif
std::string getSignalCodeDescription(int sig, int si_code);

/// Special handling for errors during asynchronous stack unwinding,
/// Which is used in Query Profiler
/// The recovery path for a fault taken *while* unwinding: the signal handler
/// `siglongjmp`s back here. Both halves are POSIX-signal machinery, and their only users -
/// `QueryProfiler` and `SignalHandlers` - are not built on Windows either.
#if !defined(OS_WINDOWS) && !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
extern thread_local bool asynchronous_stack_unwinding;
extern thread_local sigjmp_buf asynchronous_stack_unwinding_signal_jump_buffer;
#endif
