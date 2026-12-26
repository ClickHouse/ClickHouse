#pragma once

#include <base/strong_typedef.h>
#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>

#include <Common/MapWithMemoryTracking.h>
#include <Common/NonblockingBoundedQueue.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

#include <Poco/AutoPtr.h>
#include <Poco/Channel.h>
#include <Poco/Runnable.h>
#include <Poco/Thread.h>

#include <Common/SharedMutex.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Loggers/OwnPatternFormatter.h>
#include <Poco/RegularExpression.h>

namespace ProfileEvents
{
using Event = StrongTypedef<size_t, struct EventTag>;
}

namespace DB
{

class OwnFormattingChannel;
class InternalTextLogsQueue;
template <typename>
class SystemLogQueue;
struct TextLogElement;
using TextLogQueue = SystemLogQueue<TextLogElement>;

using AsyncLogQueueSize = std::pair<std::string, size_t>;
using AsyncLogQueueSizes = VectorWithMemoryTracking<AsyncLogQueueSize>;

class ExtendedLogMessage;
enum class ThreadName : uint8_t;

struct RegexpFilterRule
{
    std::shared_ptr<const Poco::RegularExpression> positive;
    std::shared_ptr<const Poco::RegularExpression> negative;
    /// Set on a pattern-dependent match error, so later messages skip this rule.
    std::shared_ptr<std::atomic<bool>> match_failed = std::make_shared<std::atomic<bool>>(false);
};

/// Structurally immutable after publication; only the atomic `match_failed` flags are updated at runtime.
struct RegexpFilterRules
{
    RegexpFilterRule global_rule;
    UnorderedMapWithMemoryTracking<std::string, RegexpFilterRule> by_logger;
};

/// Messages (and the arguments of their format strings) longer than this are cut: the head and the tail are kept
/// and the middle is replaced with a marker. 0 means no limit. Applies to every log channel, `system.text_log`
/// and the logs sent to clients.
void setMaxLogMessageSize(size_t max_size);

class OwnSplitChannelBase : public Poco::Channel
{
public:
    using ChannelPtr = std::shared_ptr<OwnFormattingChannel>;

    /// Makes an extended message from msg and passes it to the client logs queue and child (if possible)
    void log(const Poco::Message & msg) override = 0;
    void log(Poco::Message && msg) override = 0;

    virtual void setChannelProperty(const std::string & channel_name, const std::string & name, const std::string & value) = 0;

    /// Adds a child channel
    virtual void addChannel(
        ChannelPtr channel,
        const std::string & name,
        int level,
        const ProfileEvents::Event & event_on_passed_message_,
        const ProfileEvents::Event & event_on_dropped_message_)
        = 0;

    virtual void addTextLog(std::shared_ptr<DB::TextLogQueue> log_queue, int max_priority) = 0;
    /// Changes the level of the text_log sink added with addTextLog (e.g. on configuration reload).
    virtual void setTextLogLevel(int max_priority) = 0;

    virtual void setLevel(const std::string & name, int level) = 0;

    void setFilterRules(std::shared_ptr<const RegexpFilterRules> new_rules);

    /// Must be set once before the channel is installed; never replaced, so reads need no lock.
    void setFilterFormatter(Poco::AutoPtr<OwnPatternFormatter> formatter);

protected:
    bool filteredOut(const Poco::Message & msg);

private:
    mutable DB::SharedMutex filter_rules_mutex;
    std::shared_ptr<const RegexpFilterRules> filter_rules;

    /// Fast path for the default (no regexp): one acquire load, no lock or refcount.
    std::atomic<bool> filtering_configured{false};

    Poco::AutoPtr<OwnPatternFormatter> filter_formatter;

    /// Report the first runtime match error per channel instance, then stay silent.
    std::atomic<bool> match_error_reported{false};
};

/// Works as Poco::SplitterChannel, but performs additional work:
///  passes logs to Client via TCP interface
///  tries to use extended logging interface of child for more comprehensive logging
class OwnSplitChannel final : public OwnSplitChannelBase
{
public:
    /// Makes an extended message from msg and passes it to the client logs queue and child (if possible)
    void log(const Poco::Message & msg) override;
    void log(Poco::Message && msg) override;

    /// Logs a message that is already masked and cut if `is_masked_and_cut`.
    void logImpl(Poco::Message && msg, bool is_masked_and_cut);

    void open() override;
    void close() override;

    void setChannelProperty(const std::string & channel_name, const std::string & name, const std::string & value) override;

    /// Adds a child channel
    void addChannel(
        ChannelPtr channel, const std::string & name, int level, const ProfileEvents::Event &, const ProfileEvents::Event &) override;

    void addTextLog(std::shared_ptr<DB::TextLogQueue> log_queue, int max_priority) override;
    void setTextLogLevel(int max_priority) override;

    void setLevel(const std::string & name, int level) override;

    void logSplit(
        const ExtendedLogMessage & msg_ext, const std::shared_ptr<InternalTextLogsQueue> & logs_queue, ThreadName msg_thread_name);

    MapWithMemoryTracking<std::string, ChannelPtr> channels;
    std::weak_ptr<DB::TextLogQueue> text_log;
    std::atomic<int> text_log_max_priority = 0;
    std::atomic<bool> stop_logging = false;
};

struct OwnRunnableForChannel;
struct OwnRunnableForTextLog;

class AsyncLogMessage;
using AsyncLogMessagePtr = std::shared_ptr<AsyncLogMessage>;

/// Like OwnSplitChannel but logs on background threads — one per channel (plus text_log), to preserve order; internalTextLogsQueue (--send-logs-level) is still written synchronously.
class OwnAsyncSplitChannel final : public OwnSplitChannelBase, public boost::noncopyable
{
public:
    explicit OwnAsyncSplitChannel(size_t async_queue_size_);
    ~OwnAsyncSplitChannel() override;

    void open() override;
    /// Best-effort: reports a failed thread join to stderr and returns. For shutdown paths
    /// (destructor, `Loggers::stopLogging`), where there is nothing better to do with the error.
    void close() override;
    /// Fail-closed variant of `close`: propagates a failed thread join. For callers whose correctness
    /// depends on no logging thread surviving, e.g. quiescing the process around `remapExecutable`.
    void closeAndJoinThreads();

    void log(const Poco::Message & msg) override;
    void log(Poco::Message && msg) override;

    /// Logs a message that is already masked and cut if `is_masked_and_cut`.
    void logImpl(Poco::Message && msg, bool is_masked_and_cut);
    void runChannel(size_t i);
    void runTextLog();

    void setChannelProperty(const std::string & channel_name, const std::string & name, const std::string & value) override;
    void addChannel(
        ChannelPtr channel,
        const std::string & name,
        int level,
        const ProfileEvents::Event & event_on_passed_message_,
        const ProfileEvents::Event & event_on_dropped_message_) override;

    void addTextLog(std::shared_ptr<DB::TextLogQueue> log_queue, int max_priority) override;
    void setTextLogLevel(int max_priority) override;
    void setLevel(const std::string & name, int level) override;

    void flushTextLogs();

    AsyncLogQueueSizes getAsynchronousMetrics();

private:
    /// One channel's queue: lock-free bounded MPSC with drop-on-overflow accounting; producers are `log` callers, the single consumer is the background thread feeding the channel (or text_log).
    struct LogQueue : boost::noncopyable
    {
        LogQueue(
            size_t max_size,
            const ProfileEvents::Event & event_on_passed_message_,
            const ProfileEvents::Event & event_on_dropped_message_)
            : messages(max_size)
            , event_on_passed_message(event_on_passed_message_)
            , event_on_dropped_message(event_on_dropped_message_)
        {
        }

        /// Fixed power-of-two capacity, slots preallocated; new messages are dropped on overflow.
        NonblockingBoundedQueue<AsyncLogMessagePtr> messages;
        const ProfileEvents::Event & event_on_passed_message;
        const ProfileEvents::Event & event_on_dropped_message;
        /// Overflow drops so far: incremented by producers, reported and reset by the consumer.
        std::atomic<size_t> dropped_messages = 0;
    };

    /// Pushes the message into the queue. If the queue is full, drops the message and counts the drop.
    static void enqueueMessage(LogQueue & queue, AsyncLogMessagePtr message);

    /// Publishes the current flush request counter as completed and wakes the waiters.
    void releaseWaitingFlushers();

    /// Waits until every producer that entered the asynchronous path before close started has
    /// either published its message or switched to the synchronous path. Consumers call this
    /// before taking their final drain boundary.
    void waitForActiveAsyncLoggers();

    std::atomic<bool> is_open = false;
    /// Producers that have observed an open channel and may still enqueue asynchronously. Closing waits
    /// for this count to reach zero before draining, preventing a producer from adding a message after the
    /// final drain.
    std::atomic<size_t> active_async_loggers = 0;
    const size_t async_queue_size;

    /// Serializes channel registration (`addChannel`, `addTextLog`) with `getAsynchronousMetrics`. Keeper starts
    /// the `AsynchronousMetrics` thread before it rebuilds the loggers, so that thread can run while channels are
    /// being added and must not see `channels` already extended but `queues` not yet.
    std::mutex registration_mutex;

    /// Each channel has a different queue, and each one a single thread handling it
    MapWithMemoryTracking<std::string, ChannelPtr> name_to_channels;
    VectorWithMemoryTracking<OwnFormattingChannel *> channels;
    VectorWithMemoryTracking<std::unique_ptr<LogQueue>> queues;
    VectorWithMemoryTracking<std::unique_ptr<Poco::Thread>> threads;
    VectorWithMemoryTracking<std::unique_ptr<OwnRunnableForChannel>> runnables;

    /// system.text_log does not have a channel, but it's also async
    LogQueue text_log_queue;
    /// Flush handshake. A flushTextLogs caller increments text_log_flush_requested and waits until
    /// text_log_flush_completed reaches its request number. The text log thread loads the request counter,
    /// only then samples the queue's enqueue position, drains up to it, and publishes the request number it
    /// served. Sampling after the load makes the boundary exact: the acquire load of the request counter
    /// synchronizes with every requester's increment (an RMW extends the release sequence), so every record
    /// enqueued before a served request is covered by the sampled position (read-write coherence).
    /// This covers records pushed by threads other than the requester too. The only observable sense in
    /// which such a push precedes the request is a happens-before chain from the completed tryPush to the
    /// requester's increment (the requester learned of the record through some synchronization — a query
    /// response, a mutex, a pipe); prepending that chain to the edge above orders the push's enqueue_pos
    /// update before the sample, so coherence still applies. A push with no such chain is concurrent with
    /// the request, and no data-race-free program can tell whether it "was accepted first" — a mutex-based
    /// boundary would make no stronger observable promise.
    /// Distinct request numbers also keep concurrent flushers exact: a flush that starts during another
    /// flush gets a higher number and is not released by the earlier drain, whose boundary was sampled
    /// before its records were pushed.
    std::atomic<UInt64> text_log_flush_requested = 0;
    std::atomic<UInt64> text_log_flush_completed = 0;
    std::unique_ptr<Poco::Thread> text_log_thread;
    std::unique_ptr<OwnRunnableForTextLog> text_log_runnable;
    std::weak_ptr<DB::TextLogQueue> text_log;
    std::atomic<int> text_log_max_priority = 0;
    /// Set by the first `open` that starts the text_log consumer (the level was not `none` then) and never
    /// cleared. Distinguishes an absent consumer from a running one whose level was later reloaded to `none`:
    /// the latter must still serve flushes for messages accepted before the reload, and must be restarted
    /// by `open` after `remapExecutable` so the level can be raised again on a later reload.
    std::atomic<bool> text_log_has_consumer = false;
};


struct OwnRunnableForChannel : public Poco::Runnable
{
    OwnRunnableForChannel(OwnAsyncSplitChannel & split_, size_t i_)
        : split(split_)
        , i(i_)
    {
    }
    ~OwnRunnableForChannel() override = default;

    void run() override { split.runChannel(i); }

private:
    OwnAsyncSplitChannel & split;
    size_t i;
};

struct OwnRunnableForTextLog : public Poco::Runnable
{
    explicit OwnRunnableForTextLog(OwnAsyncSplitChannel & split_)
        : split(split_)
    {
    }
    ~OwnRunnableForTextLog() override = default;

    void run() override { split.runTextLog(); }

private:
    OwnAsyncSplitChannel & split;
};
};
