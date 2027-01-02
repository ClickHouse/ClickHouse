#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ShuffleHost.h>
#include <Coordination/KeeperConstants.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>

#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Net/SocketAddress.h>

#include <algorithm>
#include <map>
#include <mutex>
#include <chrono>
#include <memory>
#include <atomic>
#include <cstdint>
#include <exception>
#include <optional>
#include <random>
#include <string_view>
#include <utility>
#include <vector>

#include "config.h"

#if USE_SILK
#include <silk/fibers/event.h>
#endif


/** ZooKeeper C++ library, a replacement for libzookeeper.
  *
  * Motivation.
  *
  * libzookeeper has many bugs:
  * - segfaults: for example, if zookeeper connection was interrupted while reading result of multi response;
  * - memory corruption: for example, as a result of double free inside libzookeeper;
  * - no timeouts for synchronous operations: they may stuck forever under simple Jepsen-like tests;
  * - logical errors: for example, chroot prefix is not removed from the results of multi responses.
  * - data races;
  *
  * The code of libzookeeper is over complicated:
  * - memory ownership is unclear and bugs are very difficult to track and fix.
  * - extremely creepy code for implementation of "chroot" feature.
  *
  * As of 2018, there are no active maintainers of libzookeeper:
  * - bugs in JIRA are fixed only occasionally with ad-hoc patches by library users.
  *
  * libzookeeper is a classical example of bad code written in C.
  *
  * In Go, Python and Rust programming languages,
  *  there are separate libraries for ZooKeeper, not based on libzookeeper.
  * Motivation is almost the same. Example:
  * https://github.com/python-zk/kazoo/blob/master/docs/implementation.rst
  *
  * About "session restore" feature.
  *
  * libzookeeper has the feature of session restore. Client receives session id and session token from the server,
  *  and when connection is lost, it can quickly reconnect to any server with the same session id and token,
  *  to continue with existing session.
  * libzookeeper performs this reconnection automatically.
  *
  * This feature is proven to be harmful.
  * For example, it makes very difficult to correctly remove ephemeral nodes.
  * This may lead to weird bugs in application code.
  * For example, our developers have found that type of bugs in Curator Java library.
  *
  * On the other side, session restore feature has no advantages,
  *  because every application should be able to establish new session and reinitialize internal state,
  *  when the session is lost and cannot be restored.
  *
  * This library never restores the session. In case of any error, the session is considered as expired
  *  and you should create a new instance of ZooKeeper object and reinitialize the application state.
  *
  * This library is not intended to be CPU efficient. Hundreds of thousands operations per second is usually enough.
  */


namespace CurrentMetrics
{
    extern const Metric ZooKeeperSession;
}

namespace DB
{
    class ZooKeeperLog;
    class AggregatedZooKeeperLog;
}

namespace HistogramMetrics
{
    struct Metric;
}

namespace Coordination
{

using namespace DB;

/** Usage scenario: look at the documentation for IKeeper class.
  */
class ZooKeeper final : public IKeeper
{
public:
    /** Connection to nodes is performed in order. If you want, shuffle them manually.
      * Operation timeout couldn't be greater than session timeout.
      * Operation timeout applies independently for network read, network write, waiting for events and synchronization.
      */
    /// `notify_session_expiry_`: whether the expiry of this session wakes the global `ZSESSIONEXPIRED` subscribers.
    ZooKeeper(
        const zkutil::ShuffleHosts & nodes,
        const zkutil::ZooKeeperArgs & args_,
        std::shared_ptr<ZooKeeperLog> zk_log_,
        std::shared_ptr<AggregatedZooKeeperLog> aggregated_zookeeper_log_,
        bool notify_session_expiry_ = true);

    ~ZooKeeper() override;

    void enableSessionExpiryNotification();

    /// If expired, you can only destroy the object. All other methods will throw exception.
    bool isExpired() const override { return finalization_started.test() || requests_queue.isFinished(); }
    silk::FiberEvent & getExpiredEvent() override;

    std::optional<int8_t> getConnectedNodeIdx() const override;
    String getConnectedHostPort() const override;
    int64_t getConnectionXid() const override;

    String tryGetAvailabilityZone() override;

    std::optional<String> tryGetClusterConfig(std::string_view path);

    /// Useful to check owner of ephemeral node.
    int64_t getSessionID() const override { return session_id; }

    WatchesSnapshot getWatchesSnapshot() const;

    void executeGenericRequest(
        const ZooKeeperRequestPtr & request,
        ResponseCallback callback,
        WatchCallbackPtrOrEventPtr watch = {});

    /// See the documentation about semantics of these methods in IKeeper class.

    void create(
        const String & path,
        const String & data,
        bool is_ephemeral,
        bool is_sequential,
        const ACLs & acls,
        CreateCallback callback) override;

    void remove(
        const String & path,
        int32_t version,
        RemoveCallback callback) override;

    void removeRecursive(
        const String &path,
        uint32_t remove_nodes_limit,
        RemoveRecursiveCallback callback) override;

    void listRecursive(
        const String & path,
        uint32_t get_children_recursive_nodes_limit,
        ListRecursiveCallback callback) override;

    void listWithOptions(
        const String & path,
        const ListOptions & options,
        ListWithOptionsCallback callback,
        WatchCallbackPtrOrEventPtr watch) override;

    void exists(
        const String & path,
        ExistsCallback callback,
        WatchCallbackPtrOrEventPtr watch) override;

    void get(
        const String & path,
        GetCallback callback,
        WatchCallbackPtrOrEventPtr watch) override;

    void set(
        const String & path,
        const String & data,
        int32_t version,
        SetCallback callback) override;

    void list(
        const String & path,
        ListRequestType list_request_type,
        ListCallback callback,
        WatchCallbackPtrOrEventPtr watch,
        bool with_stat,
        bool with_data) override;

    void check(
        const String & path,
        int32_t version,
        CheckCallback callback) override;

    void sync(
         const String & path,
         SyncCallback callback) override;

    void reconfig(
        std::string_view joining,
        std::string_view leaving,
        std::string_view new_members,
        int32_t version,
        ReconfigCallback callback) final;

    void multi(
        std::span<const RequestPtr> requests,
        MultiCallback callback) override;

    void multi(
        const Requests & requests,
        MultiCallback callback) override;

    void getACL(const String & path, GetACLCallback callback) override;

    bool isFeatureEnabled(KeeperFeatureFlag feature_flag) const override;

    /// Without forcefully invalidating (finalizing) ZooKeeper session before
    /// establishing a new one, there was a possibility that server is using
    /// two ZooKeeper sessions simultaneously in different parts of code.
    /// This is strong antipattern and we always prevented it.

    /// ZooKeeper is linearizeable for writes, but not linearizeable for
    /// reads, it only maintains "sequential consistency": in every session
    /// you observe all events in order but possibly with some delay. If you
    /// perform write in one session, then notify different part of code and
    /// it will do read in another session, that read may not see the
    /// already performed write.

    void finalize(const String & reason)  override { finalize(false, false, reason); }

    std::shared_ptr<ZooKeeperLog> getZooKeeperLog();
    std::shared_ptr<AggregatedZooKeeperLog> getAggregatedZooKeeperLog();

    void setServerCompletelyStarted();

    const KeeperFeatureFlags * getKeeperFeatureFlags() const override { return &keeper_feature_flags; }

    /// Effective enforced max request size: min of client config and server limit, clamped to the int32 hard limit; never 0.
    UInt64 getMaxRequestSize() const
    {
        UInt64 limit = Coordination::MAX_REQUEST_SIZE_HARD_LIMIT;
        if (args.max_request_size != 0)
            limit = std::min(limit, args.max_request_size);
        if (keeper_max_request_size != 0)
            limit = std::min(limit, keeper_max_request_size);
        return limit;
    }

    int64_t getLastZXIDSeen() const override { return last_zxid_seen.load(std::memory_order_relaxed); }

    Int64 getLastReceivedTimestamp() const override
    {
        return last_received_timestamp_us.load(std::memory_order_relaxed);
    }

    UInt64 getLastReceivedCycles() const override
    {
        return last_received_cycles.load(std::memory_order_relaxed);
    }

private:
    const Int32 send_receive_os_threads_nice_value;

    ACLs default_acls;
    zkutil::ZooKeeperArgs::PathAclMap path_acls;

    zkutil::ZooKeeperArgs args;
    std::atomic<int8_t> original_index{-1};

    /// Fault injection
    void maybeInjectSendFault();
    void maybeInjectRecvFault();
    void maybeInjectSendSleep();
    void maybeInjectRecvSleep();
    void setupFaultDistributions();
    std::atomic_flag inject_setup = ATOMIC_FLAG_INIT;
    std::optional<std::bernoulli_distribution> send_inject_fault;
    std::optional<std::bernoulli_distribution> recv_inject_fault;
    std::optional<std::bernoulli_distribution> send_inject_sleep;
    std::optional<std::bernoulli_distribution> recv_inject_sleep;

    Poco::Net::StreamSocket socket;
    /// To avoid excessive getpeername(2) calls.
    Poco::Net::SocketAddress socket_address;

    std::optional<ReadBufferFromPocoSocket> in;
    std::optional<WriteBufferFromPocoSocket> out;
    std::optional<CompressedReadBuffer> compressed_in;
    std::optional<CompressedWriteBuffer> compressed_out;

    bool use_compression = false;
    bool use_xid_64 = false;
    /// Set by `enablePipelinedRequests` while the send thread already runs.
    std::atomic<bool> coalesce_sends = false;
    bool pass_opentelemetry_tracing_context = false;
    bool enforce_component_tracking = false;

    int64_t close_xid = CLOSE_XID;

    int64_t session_id = 0;

    std::atomic<XID> next_xid {1};
    /// Mark session finalization start. Used to avoid simultaneous
    /// finalization from different threads. One-shot flag.
    std::atomic_flag finalization_started;

    using clock = std::chrono::steady_clock;

    struct RequestInfo
    {
        ZooKeeperRequestPtr request;
        ResponseCallback callback;
        WatchCallbackPtrOrEventPtr watch;
        StaticString component;
    };

    using RequestsQueue = ConcurrentBoundedQueue<RequestInfo>;

    RequestsQueue requests_queue{1024};
#if USE_SILK
    silk::FiberEvent expired_event;
#endif
    void pushRequest(RequestInfo && info);

    using Operations = std::map<XID, RequestInfo>;

    Operations operations TSA_GUARDED_BY(operations_mutex);
    std::mutex operations_mutex;

    using WatchCallbacksWithCreateInfo = std::unordered_map<WatchCallbackPtrOrEventPtr, WatchCreateInfo>;
    using WatchesWithCreateInfo = std::unordered_map<String, WatchCallbacksWithCreateInfo>;

    WatchesWithCreateInfo watches TSA_GUARDED_BY(watches_mutex);
    WatchesWithCreateInfo list_watches TSA_GUARDED_BY(watches_mutex);

    /// A wrapper around ThreadFromGlobalPool that allows to call join() on it from multiple threads.
    class ThreadReference
    {
    public:
        ThreadReference & operator = (ThreadFromGlobalPool && thread_)
        {
            std::lock_guard<std::mutex> l(lock);
            thread = std::move(thread_);
            return *this;
        }

        void join()
        {
            std::lock_guard<std::mutex> l(lock);
            if (thread.joinable())
                thread.join();
        }
    private:
        std::mutex lock;
        ThreadFromGlobalPool thread;
    };

    ThreadReference send_thread;
    ThreadReference receive_thread;

    /// Exceptions from session cleanup are logged only after all pending callbacks have run.
    /// Contexts are string literals and remain valid until deferred logging.
    std::mutex deferred_exceptions_mutex;
    std::vector<std::pair<std::exception_ptr, std::string_view>> deferred_exceptions;

    void deferException(std::exception_ptr exception, std::string_view context) noexcept;
    void logDeferredExceptions() noexcept;

    LoggerPtr log;

    void connect(
        const zkutil::ShuffleHosts & node,
        Poco::Timespan connection_timeout);

    void sendHandshake();
    void receiveHandshake();

    void sendAuth(const String & scheme, const String & data);

    void receiveEvent();

    void sendThread();
    void receiveThread();

    void close();

    /// Call all remaining callbacks and watches, passing errors to them.
    void finalize(bool error_send, bool error_receive, const String & reason);

    template <typename T>
    void write(const T &);

    template <typename T>
    void read(T &);

    WriteBuffer & getWriteBuffer();
    void flushWriteBuffer();
    void cancelWriteBuffer() noexcept;
    ReadBuffer & getReadBuffer();

    void logOperationIfNeeded(const ZooKeeperRequestPtr & request, const ZooKeeperResponsePtr & response = nullptr, bool finalize = false, UInt64 elapsed_microseconds = 0);

    /// Observes the operation in Aggregated ZooKeeper Log.
    void observeOperation(const ZooKeeperRequest * request, const Response * response, UInt64 elapsed_microseconds, StaticString component, bool is_subrequest = false);

    std::optional<String> tryGetSystemZnode(std::string_view path, const std::string & description);

    void initFeatureFlags();
    void initMaxRequestSize();
    void enablePipelinedRequests();

    /// Whether a serialized request of this size fits getMaxRequestSize.
    bool checkRequestSize(size_t request_size) const { return request_size <= getMaxRequestSize(); }
    /// Rejection details shared by the throw in `pushRequest` and the log in `sendThread`.
    String formatRequestSizeExceeded(size_t request_size, const ZooKeeperRequest & request) const;

    CurrentMetrics::Increment active_session_metric_increment{CurrentMetrics::ZooKeeperSession};
    std::atomic<bool> notify_session_expiry;
    std::shared_ptr<ZooKeeperLog> zk_log;
    std::shared_ptr<AggregatedZooKeeperLog> aggregated_zookeeper_log;

    bool resolveSystemLogs();
    enum class SystemLogsState { Unresolved, InProgress, Resolved };
    std::atomic<SystemLogsState> system_logs_state{SystemLogsState::Unresolved};

    std::atomic<int64_t> last_zxid_seen;

    /// Timestamp of the last data received from the server (any kind: response,
    /// heartbeat, or watch event), in microseconds since `steady_clock` epoch.
    /// Updated by `receiveThread` after each `receiveEvent` call.
    /// Read by sync wrappers via `getLastReceivedTimestamp` for progress-based timeout.
    std::atomic<Int64> last_received_timestamp_us{0};
    std::atomic<UInt64> last_received_cycles{0};

    DB::KeeperFeatureFlags keeper_feature_flags;
    /// Server-advertised max request size in bytes, resolved at connect; 0 == unlimited/unset.
    UInt64 keeper_max_request_size = 0;
};

/// Sends a four-letter word command to the node and returns the whole answer.
String sendFourLetterWordCommand(
    const zkutil::ShuffleHost & node, std::string_view command, Poco::Timespan connection_timeout, Poco::Timespan operation_timeout);

/// Splits each line of a four-letter word answer at the last `separator` into a key and a value.
std::map<std::string_view, std::string_view> parseFourLetterWordResponse(std::string_view response, std::string_view separator);

}
