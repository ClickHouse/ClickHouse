#pragma once

/// Transport abstraction: blocking-with-deadline byte I/O. The TCP
/// implementation lives in TCPTransport.{h,cpp}; tests use an in-memory
/// scripted implementation. TLS later = another implementation, additive.

#include <Storages/Kafka/Clients/Error.h>

#include <base/types.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB::Kafka::Net
{

/// Absolute point in time an operation must finish by (steady clock).
class Deadline
{
public:
    static Deadline after(std::chrono::milliseconds timeout) { return Deadline{std::chrono::steady_clock::now() + timeout}; }
    static Deadline never() { return Deadline{}; }

    [[nodiscard]] bool expired() const { return at && std::chrono::steady_clock::now() >= *at; }

    /// Remaining time clamped to [0, cap]; `cap` bounds each poll slice so
    /// wakeups are observed promptly even if the eventfd race is lost.
    /// Rounded up to milliseconds: it is zero only when the deadline has expired, and a wait
    /// of this length does not end before the deadline. Rounded down, the last fraction of a
    /// millisecond would be a wait of zero, repeated in a loop until the deadline comes.
    [[nodiscard]] std::chrono::milliseconds remainingClamped(std::chrono::milliseconds cap) const
    {
        if (!at)
            return cap;
        const auto now = std::chrono::steady_clock::now();
        if (now >= *at)
            return std::chrono::milliseconds::zero();
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(*at - now);
        return left < cap ? left : cap;
    }

private:
    Deadline() = default;
    explicit Deadline(std::chrono::steady_clock::time_point at_) : at(at_) { }
    std::optional<std::chrono::steady_clock::time_point> at;
};

/// Cross-thread interruption for blocked calls (the analogue of
/// RabbitMQConsumer::wakeUp in ClickHouse). wakeup() bumps a generation
/// counter and pokes a self-pipe; every blocking loop polls the pipe and
/// re-checks the generation each slice.
class WakeupSource
{
public:
    WakeupSource();
    ~WakeupSource();
    WakeupSource(const WakeupSource &) = delete;
    WakeupSource & operator=(const WakeupSource &) = delete;

    /// Interrupt every call currently blocked on this source. One-shot:
    /// calls started after wakeup() proceed normally.
    void wakeup();

    /// Makes every wait on this source look at the `InterruptionScope` of its thread at once, and not
    /// at the end of its slice. It does not interrupt a wait by itself.
    void notify() const;

    UInt64 getGeneration() const { return generation.load(); }
    /// Read end of the self-pipe, for poll().
    int getFd() const { return read_fd; }
    /// Non-blocking drain of the pipe.
    void drain() const;

private:
    std::atomic<UInt64> generation{0};
    int read_fd = -1;
    int write_fd = -1;
};

/// Stops what the current thread does with the brokers when a flag is set: while a scope is alive and
/// its flag is set, every wait of the thread, the one in progress and the ones that it starts, throws
/// an `Exception` of the kind `Wakeup`.
///
/// It is for a sequence of calls that has to stop as a whole, like the reading of a table that is being
/// shut down. `WakeupSource::wakeup` interrupts only the waits that are in progress: a call of a consumer
/// is many waits (connect, send, receive, for several brokers), and a wakeup that comes between two of
/// them is not seen by the next one, which then lasts as long as its own timeout. A flag is seen whenever
/// it was set. The scope also says what is not to be stopped: a call outside of it, like the commit of
/// the offsets of a block that is already written, is not affected by the flag.
///
/// The one who sets the flag calls `WakeupSource::notify` after it (see `Client::notify`), so that a wait
/// that sleeps looks at the flag at once; without it the wait sees the flag at the end of its slice.
class InterruptionScope
{
public:
    explicit InterruptionScope(const std::atomic<bool> & flag_);
    ~InterruptionScope();
    InterruptionScope(const InterruptionScope &) = delete;
    InterruptionScope & operator=(const InterruptionScope &) = delete;

    /// True when the flag of a scope of the current thread is set.
    [[nodiscard]] static bool isRequested();
    /// Throws when it is: `operation` is what was going to wait.
    static void throwIfRequested(std::string_view operation);

private:
    const std::atomic<bool> & flag;
    const InterruptionScope * const outer;
};

/// Byte transport with deadlines. Implementations throw Exception with kind
/// Connection (socket failure / peer closed), Timeout (deadline reached) or
/// Wakeup (interrupted via WakeupSource, or by an `InterruptionScope`).
class Transport
{
public:
    virtual ~Transport() = default;

    virtual void connect(const String & host, UInt16 port, const Deadline & deadline) = 0;
    /// The peer has proved to be a working broker: it answered the handshake of the protocol.
    /// A transport that chooses among several addresses of a host name remembers the one that works.
    virtual void confirmPeer() { }
    /// Read 1..size bytes (blocks until data, deadline or wakeup).
    virtual size_t readSome(char * data, size_t size, const Deadline & deadline) = 0;
    /// Write all bytes.
    virtual void writeAll(std::string_view data, const Deadline & deadline) = 0;
    /// True when readSome would not block (data buffered, EOF or error
    /// pending). Zero-timeout probe; never throws.
    virtual bool readable() = 0;
    virtual void close() = 0;
    [[nodiscard]] virtual bool isOpen() const = 0;
    /// A file descriptor that becomes readable when the peer sends something, for waiting on
    /// several transports at once (see `waitAnyReadable`); -1 when there is none (in-memory
    /// transports of the tests, closed transports).
    [[nodiscard]] virtual int getPollFD() const { return -1; }
};

/// Blocks until `readable` is true for at least one of the transports (returns true), or the
/// deadline expires (returns false). Throws `Exception` of the kind `Wakeup` when interrupted
/// through `wakeup` (which may be null) or by an `InterruptionScope`. A consumer that fetches from
/// several brokers waits for whichever answers first this way.
bool waitAnyReadable(const std::vector<Transport *> & transports, const Deadline & deadline, const WakeupSource * wakeup);

}
