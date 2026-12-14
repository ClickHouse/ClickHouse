#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include "config.h"

#if USE_NURAFT

#include <Common/Exception.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperOverDispatcher.h>
#include <Common/ZooKeeper/KeeperSpans.h>
#include <Coordination/KeeperContext.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int TIMEOUT_EXCEEDED;
}


namespace Coordination
{

namespace
{

ZooKeeperResponsePtr sessionExpiredResponse(const ZooKeeperRequest & request)
{
    auto response = request.makeResponse();
    response->xid = request.xid;
    response->error = Error::ZSESSIONEXPIRED;
    return response;
}

WatchResponse sessionExpiredWatchResponse()
{
    WatchResponse response;
    response.type = SESSION;
    response.state = EXPIRED_SESSION;
    response.error = Error::ZSESSIONEXPIRED;
    return response;
}

}

void KeeperOverDispatcher::CallbackState::addWatch(const String & path, WatchCallbackPtrOrEventPtr watch, bool is_list)
{
    {
        std::lock_guard lock(callbacks_mutex);
        if (!watches_closed)
        {
            auto & path_watches = is_list ? list_watches[path] : watches[path];
            if (std::find(path_watches.begin(), path_watches.end(), watch) == path_watches.end())
                path_watches.push_back(std::move(watch));
            return;
        }
    }

    /// The session closed while this read was in flight: nothing would fire the watch later.
    try
    {
        watch.invoke(sessionExpiredWatchResponse());
    }
    catch (...)
    {
        tryLogCurrentException("KeeperOverDispatcher", "Exception in a watch callback of an expired session");
    }
}

void KeeperOverDispatcher::CallbackState::failPending()
{
    std::unordered_map<XID, PendingRequest> failed;
    {
        std::lock_guard lock(callbacks_mutex);
        expired = true;
        failed.swap(pending);
    }

    for (auto & [xid, entry] : failed)
    {
        if (!entry.callback)
            continue;

        try
        {
            entry.callback(sessionExpiredResponse(*entry.request));
        }
        catch (...)
        {
            tryLogCurrentException("KeeperOverDispatcher", "Exception in a callback of a request of an expired session");
        }
    }
}

void KeeperOverDispatcher::CallbackState::onResponse(const ZooKeeperResponsePtr & response)
{
    if (dynamic_cast<const ZooKeeperCloseResponse *>(response.get()))
    {
        failPending();
        expireWatches();
        return;
    }

    last_received_timestamp_us.store(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count(),
        std::memory_order_relaxed);

    if (response->xid == WATCH_XID)
    {
        if (const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(response.get()))
            triggerWatches(*watch_response);
        return;
    }

    ResponseCallback callback;
    {
        std::lock_guard lock(callbacks_mutex);
        auto it = pending.find(response->xid);
        if (it != pending.end())
        {
            callback = std::move(it->second.callback);
            pending.erase(it);
        }
    }

    if (callback)
        callback(response);
}

void KeeperOverDispatcher::CallbackState::triggerWatches(const WatchResponse & response)
{
    std::vector<WatchCallbackPtrOrEventPtr> fired;
    {
        std::lock_guard lock(callbacks_mutex);
        auto take = [&](auto & container)
        {
            auto it = container.find(response.path);
            if (it == container.end())
                return;

            fired.insert(fired.end(), it->second.begin(), it->second.end());
            container.erase(it);
        };
        switch (response.type)
        {
            case Event::CREATED:
            case Event::CHANGED:
                take(watches);
                break;
            case Event::DELETED:
                take(watches);
                take(list_watches);
                break;
            case Event::CHILD:
                take(list_watches);
                break;
            default:
                break;
        }
    }
    for (const auto & watch : fired)
    {
        try
        {
            watch.invoke(response);
        }
        catch (...)
        {
            tryLogCurrentException("KeeperOverDispatcher", "Exception in a watch callback");
        }
    }
}

void KeeperOverDispatcher::CallbackState::expireWatches()
{
    std::vector<WatchCallbackPtrOrEventPtr> fired;
    {
        std::lock_guard lock(callbacks_mutex);
        watches_closed = true;
        for (auto * container : {&watches, &list_watches})
        {
            for (auto & [_, path_watches] : *container)
                fired.insert(fired.end(), path_watches.begin(), path_watches.end());
            container->clear();
        }
    }
    const auto response = sessionExpiredWatchResponse();
    for (const auto & watch : fired)
    {
        try
        {
            watch.invoke(response);
        }
        catch (...)
        {
            tryLogCurrentException("KeeperOverDispatcher", "Exception in a watch callback of an expired session");
        }
    }
}

KeeperOverDispatcher::ResponseCallback KeeperOverDispatcher::watchingCallback(
    std::shared_ptr<CallbackState> state_,
    String path_,
    WatchCallbackPtrOrEventPtr watch_,
    bool is_list,
    bool watch_missing_node,
    ResponseCallback callback_)
{
    return [state = std::move(state_), path = std::move(path_), watch = std::move(watch_), is_list,
            watch_missing_node, callback = std::move(callback_)](const ZooKeeperResponsePtr & response)
    {
        /// The response is delivered before any event of the watch it installed.
        if (response->error == Error::ZOK || (watch_missing_node && response->error == Error::ZNONODE))
            state->addWatch(path, watch, is_list);

        callback(response);
    };
}

KeeperOverDispatcher::KeeperOverDispatcher(
    const std::shared_ptr<KeeperDispatcher> & keeper_dispatcher_,
    const Poco::Timespan & session_timeout_,
    bool keep_alive_)
    : keeper_dispatcher(keeper_dispatcher_)
    , session_timeout(session_timeout_)
    , session_id(keeper_dispatcher_->getSessionID(session_timeout_.totalMilliseconds()))
{
    LOG_DEBUG(&Poco::Logger::get("KeeperOverDispatcher"), "Created KeeperOverDispatcher session {} with timeout {} ms", session_id, session_timeout_.totalMilliseconds());

    /// Register session with a callback that dispatches responses based on XID.
    /// Capture callback_state by shared_ptr so the lambda remains valid even after
    /// this KeeperOverDispatcher is destroyed (prevents use-after-free when
    /// setResponse invokes the callback outside its mutex).
    auto state = callback_state;
    auto response_callback = [state](const ZooKeeperResponsePtr & response, ZooKeeperRequestPtr) -> bool
    {
        state->onResponse(response);
        return false;
    };

    keeper_dispatcher->registerSession(session_id, response_callback);

    callback_state->last_received_timestamp_us.store(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count(),
        std::memory_order_relaxed);

    if (keep_alive_)
    {
        try
        {
            heartbeat_thread = std::make_unique<ThreadFromGlobalPool>([this] { heartbeatThread(); });
        }
        catch (...)
        {
            keeper_dispatcher->finishSession(session_id);
            throw;
        }
    }
}

void KeeperOverDispatcher::heartbeatThread()
{
    const auto interval = std::chrono::milliseconds(std::max<Int64>(1, session_timeout.totalMilliseconds() / 3));
    std::unique_lock lock(heartbeat_mutex);
    while (!heartbeat_cv.wait_for(lock, interval, [this] { return heartbeat_stop; }))
    {
        /// A shut down dispatcher may drop the session without a close response, which `expired` would miss.
        if (callback_state->expired || keeper_dispatcher->getKeeperContext()->isShutdownCalled())
            return;

        lock.unlock();
        try
        {
            pushRequest(std::make_shared<ZooKeeperHeartbeatRequest>(), [](const ZooKeeperResponsePtr &) {});
        }
        catch (...)
        {
            tryLogCurrentException("KeeperOverDispatcher", "Failed to send a session heartbeat");
        }
        lock.lock();
    }
}

void KeeperOverDispatcher::stopHeartbeats()
{
    std::lock_guard stop_lock(stop_heartbeats_mutex);
    if (!heartbeat_thread)
        return;

    {
        std::lock_guard lock(heartbeat_mutex);
        heartbeat_stop = true;
    }
    heartbeat_cv.notify_all();
    heartbeat_thread->join();
    heartbeat_thread.reset();
}

KeeperOverDispatcher::~KeeperOverDispatcher()
{
    stopHeartbeats();
    keeper_dispatcher->finishSession(session_id);
    callback_state->failPending();
    callback_state->expireWatches();
}

void KeeperOverDispatcher::finalize(const String & /* reason */)
{
    callback_state->failPending();
    callback_state->expireWatches();
}

silk::FiberEvent & KeeperOverDispatcher::getExpiredEvent()
{
    throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "KeeperOverDispatcher does not support waiting for the session to expire");
}

bool KeeperOverDispatcher::isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const
{
    return keeper_dispatcher->getKeeperContext()->getFeatureFlags().isEnabled(feature_flag);
}

void KeeperOverDispatcher::submitRequest(CallbackState & state, const ZooKeeperRequestPtr & request, ResponseCallback callback, const std::function<bool()> & submit)
{
    const XID xid = request->xid;
    {
        std::unique_lock lock(state.callbacks_mutex);
        /// Checked under the lock `failPending` takes: a request is either answered by it or
        /// sees the session expired here.
        if (state.expired)
        {
            lock.unlock();
            callback(sessionExpiredResponse(*request));
            return;
        }

        state.pending[xid] = {request, std::move(callback)};
    }

    /// A request that was not queued gets no response, so nothing else would retire it. When
    /// `failPending` already took it, the session closed meanwhile and the callback was answered.
    auto retire = [&]
    {
        std::lock_guard lock(state.callbacks_mutex);
        return state.pending.erase(xid) > 0;
    };

    bool submitted = false;
    try
    {
        submitted = submit();
    }
    catch (...)
    {
        if (retire())
            throw;
        return;
    }

    if (!submitted && retire())
        throw DB::Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Session was disconnected");
}

void KeeperOverDispatcher::pushRequest(ZooKeeperRequestPtr request, ResponseCallback callback)
{
    request->xid = next_xid++;
    submitRequest(*callback_state, request, std::move(callback),
        [&] { return keeper_dispatcher->putRequest(request, session_id, false); });
}

void KeeperOverDispatcher::create(
    const String & path,
    const String & data,
    bool is_ephemeral,
    bool is_sequential,
    const ACLs & acls,
    CreateCallback callback)
{
    const auto request = std::make_shared<ZooKeeperCreateRequest>();
    request->path = path;
    request->data = data;
    request->is_ephemeral = is_ephemeral;
    request->is_sequential = is_sequential;
    request->acls = acls;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const CreateResponse &>(*response));
    });
}

void KeeperOverDispatcher::remove(
    const String & path,
    int32_t version,
    RemoveCallback callback)
{
    const auto request = std::make_shared<ZooKeeperRemoveRequest>();
    request->path = path;
    request->version = version;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const RemoveResponse &>(*response));
    });
}

void KeeperOverDispatcher::removeRecursive(
    const String & path,
    uint32_t remove_nodes_limit,
    RemoveRecursiveCallback callback)
{
    const auto request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    request->path = path;
    request->remove_nodes_limit = remove_nodes_limit;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const RemoveRecursiveResponse &>(*response));
    });
}

void KeeperOverDispatcher::exists(
    const String & path,
    ExistsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    const auto request = std::make_shared<ZooKeeperExistsRequest>();
    request->path = path;
    ResponseCallback on_response = [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ExistsResponse &>(*response));
    };
    if (watch)
    {
        request->has_watch = true;
        on_response = watchingCallback(callback_state, path, std::move(watch), /*is_list=*/false, /*watch_missing_node=*/true, std::move(on_response));
    }

    pushRequest(request, std::move(on_response));
}

void KeeperOverDispatcher::get(
    const String & path,
    GetCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    const auto request = std::make_shared<ZooKeeperGetRequest>();
    request->path = path;
    ResponseCallback on_response = [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const GetResponse &>(*response));
    };
    if (watch)
    {
        request->has_watch = true;
        on_response = watchingCallback(callback_state, path, std::move(watch), /*is_list=*/false, /*watch_missing_node=*/false, std::move(on_response));
    }

    pushRequest(request, std::move(on_response));
}

void KeeperOverDispatcher::listRecursive(
    const String & path,
    uint32_t get_children_recursive_nodes_limit,
    ListRecursiveCallback callback)
{
    const auto request = std::make_shared<ZooKeeperListRecursiveRequest>();
    request->path = path;
    request->children_nodes_limit = get_children_recursive_nodes_limit;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ListRecursiveResponse &>(*response));
    });
}

void KeeperOverDispatcher::listWithOptions(
    const String & path,
    const ListOptions & options,
    ListWithOptionsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    options.validate();
    if (options.recursive && watch)
        throw Coordination::Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions does not support recursive watches");
    if (!isFeatureEnabled(DB::KeeperFeatureFlag::LIST_WITH_OPTIONS))
        throw Coordination::Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions is not supported by this Keeper cluster");

    const auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
    request->path = path;
    request->addRootPath({});
    request->options_version = requiredListOptionsVersion(options);
    request->options = options;
    ResponseCallback on_response = [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ListWithOptionsResponse &>(*response));
    };
    if (watch)
    {
        request->has_watch = true;
        on_response = watchingCallback(callback_state, path, std::move(watch), /*is_list=*/true, /*watch_missing_node=*/false, std::move(on_response));
    }

    pushRequest(request, std::move(on_response));
}

void KeeperOverDispatcher::set(
    const String & path,
    const String & data,
    int32_t version,
    SetCallback callback)
{
    const auto request = std::make_shared<ZooKeeperSetRequest>();
    request->path = path;
    request->data = data;
    request->version = version;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const SetResponse &>(*response));
    });
}

void KeeperOverDispatcher::list(
    const String & path,
    ListRequestType list_request_type,
    ListCallback callback,
    WatchCallbackPtrOrEventPtr watch,
    bool with_stat,
    bool with_data)
{
    if (with_stat || with_data)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "with_stat and with_data are not implemented");

    const auto request = std::make_shared<ZooKeeperListRequest>();
    request->path = path;
    request->list_request_type = list_request_type;
    ResponseCallback on_response = [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ListResponse &>(*response));
    };
    if (watch)
    {
        request->has_watch = true;
        on_response = watchingCallback(callback_state, path, std::move(watch), /*is_list=*/true, /*watch_missing_node=*/false, std::move(on_response));
    }

    pushRequest(request, std::move(on_response));
}

void KeeperOverDispatcher::check(
    const String & path,
    int32_t version,
    CheckCallback callback)
{
    const auto request = std::make_shared<ZooKeeperCheckRequest>();
    request->path = path;
    request->version = version;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const CheckResponse &>(*response));
    });
}

void KeeperOverDispatcher::sync(
    const String & path,
    SyncCallback callback)
{
    const auto request = std::make_shared<ZooKeeperSyncRequest>();
    request->path = path;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const SyncResponse &>(*response));
    });
}

void KeeperOverDispatcher::reconfig(
    std::string_view joining,
    std::string_view leaving,
    std::string_view new_members,
    int32_t version,
    ReconfigCallback callback)
{
    const auto request = std::make_shared<ZooKeeperReconfigRequest>();
    request->joining = joining;
    request->leaving = leaving;
    request->new_members = new_members;
    request->version = version;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ReconfigResponse &>(*response));
    });
}

void KeeperOverDispatcher::multi(
        const Requests & requests,
        MultiCallback callback)
{
    multi(std::span(requests), std::move(callback));
}

KeeperOverDispatcher::ResponseCallback KeeperOverDispatcher::promotingMultiCallback(MultiCallback callback)
{
    return [user_callback = std::move(callback)](const ZooKeeperResponsePtr & response)
    {
        auto & multi_response = dynamic_cast<MultiResponse &>(*response);
        /// In-process responses do not pass through ZooKeeperMultiResponse::readImpl, so a
        /// failed multi still has a ZOK aggregate here; normalize it before the user callback.
        promoteMultiResponseError(multi_response);
        user_callback(multi_response);
    };
}

void KeeperOverDispatcher::multi(
    std::span<const RequestPtr> requests,
    MultiCallback callback)
{
    for (const auto & subrequest : requests)
    {
        const auto * zk_subrequest = dynamic_cast<const ZooKeeperRequest *>(subrequest.get());
        if (zk_subrequest && zk_subrequest->watch_callback)
            throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Watches in multi requests are not implemented");
    }

    const auto request = std::shared_ptr<ZooKeeperMultiRequest>(new ZooKeeperMultiRequest(requests, {}));  // NOLINT(modernize-make-shared)

    pushRequest(request, promotingMultiCallback(std::move(callback)));
}

void KeeperOverDispatcher::getACL(const String & path, GetACLCallback callback)
{
    const auto request = std::make_shared<ZooKeeperGetACLRequest>();
    request->path = path;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const GetACLResponse &>(*response));
    });
}


}

#endif
