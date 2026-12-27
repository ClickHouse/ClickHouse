#pragma once

#include <IO/WriteBufferFromFileDescriptor.h>
#include <Common/Stopwatch.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <limits>

namespace DB
{

/// Counts the interrupt signals (Ctrl+C) of a query. A signal handler can run in any thread, so one atomic holds the state:
///   > 0          the query runs, and this many signals are left until it is interrupted;
///   0, -1, ...   the query is interrupted, also after `stop`, until `finish`;
///   not_running  there is no query, or it has ended without an interrupt: the next signal exits the process.
class QueryInterruptHandler : private boost::noncopyable
{
public:
    void start(Int32 signals_before_stop = 1) { exit_after_signals.store(signals_before_stop); }

    void stop()
    {
        Int32 left = exit_after_signals.load();
        while (left > 0 && !exit_after_signals.compare_exchange_weak(left, not_running)) {}
    }

    /// The last output of the query is written.
    void finish()
    {
        exit_after_signals.store(not_running);
        output_deadline_ns.store(0);
    }

    /// Return true if the query was stopped: it received at least "signals_before_stop" interrupt signals.
    bool tryStop() { return exit_after_signals.fetch_sub(1) <= 0; }
    bool cancelled() { return exit_after_signals.load() <= 0; }

    /// Return how much interrupt signals remain before stop.
    Int32 cancelled_status() { return exit_after_signals.load(); }

    /// Unlike `cancelled`, false when there is no query.
    bool interrupted()
    {
        const Int32 left = exit_after_signals.load();
        return left <= 0 && left > not_running / 2;
    }

    /// All messages after the interrupt wait for a reader that does not read at most one second together.
    UInt64 outputDeadline()
    {
        UInt64 deadline = 0;
        const UInt64 new_deadline = clock_gettime_ns(CLOCK_MONOTONIC) + 1'000'000'000ULL;
        return output_deadline_ns.compare_exchange_strong(deadline, new_deadline) ? new_deadline : deadline;
    }

private:
    static constexpr Int32 not_running = std::numeric_limits<Int32>::min() / 2;

    std::atomic<Int32> exit_after_signals = not_running;
    std::atomic<UInt64> output_deadline_ns = 0;
};

/// The output of the client. A terminal, a pipe or a socket can block for any time if nobody reads it, and a signal does
/// not end a `write` in another thread. So this buffer waits in `poll` and looks at the state of the query every 100 ms.
/// On Windows and in WebAssembly a write still blocks.
class ClientOutputBuffer : public WriteBufferFromFileDescriptor
{
public:
    enum class Mode : uint8_t
    {
        Result,     /// After Ctrl+C a write throws `QUERY_WAS_CANCELLED`, which stops the output format.
        Auxiliary,  /// After Ctrl+C the data is written until `outputDeadline` and then dropped.
        Message,    /// As `Auxiliary`, and a failed write is never an error.
    };

    /// Without `interrupt_` a write can block. `reader_is_gone_` is set on `EPIPE`, as in `clickhouse-local -q '...' | head -1`.
    ClientOutputBuffer(int fd_, QueryInterruptHandler * interrupt_, Mode mode_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE, std::atomic<bool> * reader_is_gone_ = nullptr);
    ~ClientOutputBuffer() override;

private:
    void nextImpl() override;

    [[maybe_unused]] QueryInterruptHandler * const interrupt;
    const Mode mode;
    std::atomic<bool> * const reader_is_gone;

    [[maybe_unused]] bool can_block = false;
    [[maybe_unused]] bool is_terminal = false;
    [[maybe_unused]] bool is_socket = false;
    /// A non-blocking descriptor of the same terminal or pipe. `O_NONBLOCK` on `fd` itself would affect everybody who has
    /// inherited the descriptor, such as the shell.
    [[maybe_unused]] int private_fd = -1;
    /// The `outputDeadline` at which this buffer has started to drop the data.
    [[maybe_unused]] UInt64 missed_deadline = 0;
};

}
