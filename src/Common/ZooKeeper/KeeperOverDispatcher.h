#pragma once

#include "config.h"

#if USE_NURAFT

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include <Poco/Timespan.h>

#include <Common/ThreadPool_fwd.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Coordination/KeeperDispatcher.h>

namespace Coordination
{

class KeeperOverDispatcher final : public IKeeper
{
public:
    /// With `keep_alive_`, a background thread sends a heartbeat every third of the session
    /// timeout, so the session survives periods without requests.
    explicit KeeperOverDispatcher(
        const std::shared_ptr<KeeperDispatcher> & keeper_dispatcher_,
        const Poco::Timespan & session_timeout_,
        bool keep_alive_ = false);
    ~KeeperOverDispatcher() override;

    /// Stops and joins the heartbeat thread, if any. Call before the global thread pool shuts
    /// down if this object outlives the pool.
    void stopHeartbeats();

    bool isExpired() const override { return callback_state->expired; }
    silk::FiberEvent & getExpiredEvent() override;
    std::optional<int8_t> getConnectedNodeIdx() const override { return 0; }
    String getConnectedHostPort() const override { return "KeeperOverDispatcher:0000"; }
    int64_t getConnectionXid() const override { return 0; }
    int64_t getSessionID() const override { return session_id; }
    int64_t getLastZXIDSeen() const override { return 0; }

    Int64 getLastReceivedTimestamp() const override
    {
        return callback_state->last_received_timestamp_us.load(std::memory_order_relaxed);
    }

    using ResponseCallback = std::function<void(const ZooKeeperResponsePtr &)>;

    /// Build the callback multi() installs: it promotes a failed multi's aggregate error
    /// (the in-process path would otherwise leave it ZOK) before forwarding to the user
    /// callback.
    static ResponseCallback promotingMultiCallback(MultiCallback callback);

    /// Shared state that outlives `KeeperOverDispatcher` itself.
    /// The response callback registered with `KeeperDispatcher` captures this by `shared_ptr`,
    /// so the state remains valid even after `~KeeperOverDispatcher` has run and `finishSession`
    /// has been called. This prevents a use-after-free race between `setResponse` (which invokes
    /// callbacks outside its mutex) and `finishSession` (which may destroy this object).
    struct CallbackState
    {
        /// A request awaiting its response. The request is kept to build its response when the
        /// session expires.
        struct PendingRequest
        {
            ZooKeeperRequestPtr request;
            ResponseCallback callback;
        };

        std::atomic<bool> expired{false};
        /// Progress tracker: microseconds since `steady_clock` epoch of the last received data.
        std::atomic<Int64> last_received_timestamp_us{0};
        std::mutex callbacks_mutex;
        std::unordered_map<XID, PendingRequest> pending;
        /// One-shot watches by path, as in the network client: data watches (`exists`, `get`)
        /// and child watches (`list`, `listWithOptions`). Guarded by `callbacks_mutex`.
        std::unordered_map<String, std::vector<WatchCallbackPtrOrEventPtr>> watches;
        std::unordered_map<String, std::vector<WatchCallbackPtrOrEventPtr>> list_watches;

        /// Registers `watch` for `path`; a watch already registered there is not added again.
        /// After `expire`, fires `watch` with a session-expired event instead.
        void addWatch(const String & path, WatchCallbackPtrOrEventPtr watch, bool is_list);
        /// Fires and drops the watches that `response.type` selects for `response.path`.
        void triggerWatches(const WatchResponse & response);
        /// Marks the session expired, answers every pending request with `ZSESSIONEXPIRED` and
        /// fires every watch with a session-expired event: the dispatcher drops the requests of a
        /// closed session without a response. Safe to call repeatedly.
        void expire();
        /// Handles a response from the dispatcher: a close expires the session, a watch event
        /// fires watches, any other response is passed to the callback of its request.
        void onResponse(const ZooKeeperResponsePtr & response);
    };

    /// Registers `callback` under the request's xid, then runs `submit`. When `submit` returns
    /// false or throws, the request was not queued, so the callback is removed again before
    /// the error propagates, unless `expire` already answered it: then `callback` has
    /// its `ZSESSIONEXPIRED` response and nothing is thrown. After `expire`, nothing is
    /// submitted and `callback` gets a `ZSESSIONEXPIRED` response at once.
    static void submitRequest(CallbackState & state, const ZooKeeperRequestPtr & request, ResponseCallback callback, const std::function<bool()> & submit);

    /// Builds the callback a watched read installs. It registers `watch` in `state` only when
    /// Keeper installed one, i.e. for a successful read, or for `exists` of a missing node
    /// when `watch_missing_node`, then forwards to `callback`.
    static ResponseCallback watchingCallback(
        std::shared_ptr<CallbackState> state,
        String path,
        WatchCallbackPtrOrEventPtr watch,
        bool is_list,
        bool watch_missing_node,
        ResponseCallback callback);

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
        const String & path,
        uint32_t remove_nodes_limit,
        RemoveRecursiveCallback callback) override;

    void exists(
        const String & path,
        ExistsCallback callback,
        WatchCallbackPtrOrEventPtr watch) override;

    void get(
        const String & path,
        GetCallback callback,
        WatchCallbackPtrOrEventPtr watch) override;

    void listRecursive(
        const String & path,
        uint32_t get_children_recursive_nodes_limit,
        ListRecursiveCallback callback) override;

    void listWithOptions(
        const String & path,
        const ListOptions & options,
        ListWithOptionsCallback callback,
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
        ReconfigCallback callback) override;

    void multi(
        std::span<const RequestPtr> requests,
        MultiCallback callback) override;

    void multi(
        const Requests & requests,
        MultiCallback callback) override;

    void finalize(const String & reason) override;

    bool isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const override;

    void getACL(const String & path, GetACLCallback  callback) override;

private:
    void pushRequest(ZooKeeperRequestPtr request, ResponseCallback callback);
    void pushWatchedRead(
        ZooKeeperRequestPtr request,
        const String & path,
        WatchCallbackPtrOrEventPtr watch,
        bool is_list,
        bool watch_missing_node,
        ResponseCallback callback);

    std::shared_ptr<KeeperDispatcher> keeper_dispatcher;
    Poco::Timespan session_timeout;
    int64_t session_id;
    std::shared_ptr<CallbackState> callback_state = std::make_shared<CallbackState>();

    /// Intentionally lock-free (not protected by callbacks_mutex) to avoid contention
    /// on xid allocation. Uniqueness is guaranteed by std::atomic increment.
    std::atomic<XID> next_xid{1};

    void heartbeatThread();

    /// Serializes `stopHeartbeats`, so a second caller returns only once the thread is joined.
    std::mutex stop_heartbeats_mutex;
    std::mutex heartbeat_mutex;
    std::condition_variable heartbeat_cv;
    bool heartbeat_stop = false;
    std::unique_ptr<ThreadFromGlobalPool> heartbeat_thread;
};

}

#endif
