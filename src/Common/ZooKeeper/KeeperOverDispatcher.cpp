#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include "config.h"

#if USE_NURAFT

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperOverDispatcher.h>
#include <Common/ZooKeeper/KeeperSpans.h>
#include <Coordination/KeeperContext.h>
#include <base/scope_guard.h>

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int TIMEOUT_EXCEEDED;
}


namespace Coordination
{

void KeeperOverDispatcher::CallbackState::expire()
{
    std::lock_guard invoke_lock(invoke_mutex);

    std::unordered_map<XID, PendingRequest> pending;
    {
        /// `pushRequest` checks `expired` under the same mutex, so nothing is registered after this swap.
        std::lock_guard lock(callbacks_mutex);
        expired = true;
        pending.swap(callbacks);
    }

    for (auto & [xid, pending_request] : pending)
    {
        try
        {
            ZooKeeperResponsePtr response;
            {
                LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
                response = pending_request.request->makeResponse();
            }
            response->xid = xid;
            /// The request may already be in the Raft log or committed, so its result is unknown.
            response->error = Error::ZCONNECTIONLOSS;
            pending_request.callback(response);
        }
        catch (...)
        {
            tryLogCurrentException("KeeperOverDispatcher");
        }
    }
}

KeeperOverDispatcher::KeeperOverDispatcher(
    const std::shared_ptr<KeeperDispatcher> & keeper_dispatcher_,
    const Poco::Timespan & session_timeout_)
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
        if (dynamic_cast<const ZooKeeperCloseResponse *>(response.get()))
        {
            state->expire();
            return false;
        }

        /// Update progress tracker for normal operation responses.
        state->last_received_timestamp_us.store(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count(),
            std::memory_order_relaxed);

        std::lock_guard invoke_lock(state->invoke_mutex);
        ResponseCallback callback;
        {
            std::lock_guard lock(state->callbacks_mutex);
            auto it = state->callbacks.find(response->xid);
            if (it != state->callbacks.end())
            {
                callback = std::move(it->second.callback);
                state->callbacks.erase(it);
            }
        }

        if (callback)
            callback(response);

        return false;
    };

    keeper_dispatcher->registerSession(session_id, response_callback);

    callback_state->last_received_timestamp_us.store(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count(),
        std::memory_order_relaxed);
}

KeeperOverDispatcher::~KeeperOverDispatcher()
{
    keeper_dispatcher->finishSession(session_id);
}

void KeeperOverDispatcher::finalize(const String & /* reason */)
{
    /// `expire` goes last, so that the dispatcher skips the requests that are still queued.
    SCOPE_EXIT(callback_state->expire());
    keeper_dispatcher->finishSession(session_id);
}

silk::FiberEvent & KeeperOverDispatcher::getExpiredEvent()
{
    throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "KeeperOverDispatcher does not support waiting for the session to expire");
}

bool KeeperOverDispatcher::isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const
{
    return keeper_dispatcher->getKeeperContext()->getFeatureFlags().isEnabled(feature_flag);
}

void KeeperOverDispatcher::pushRequest(ZooKeeperRequestPtr request, ResponseCallback callback)
{
    const XID xid = next_xid++;
    request->xid = xid;

    {
        std::lock_guard lock(callback_state->callbacks_mutex);
        if (callback_state->expired)
            throw Coordination::Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired");
        callback_state->callbacks.emplace(xid, CallbackState::PendingRequest{request, std::move(callback)});
    }

    /// False when `expire` has already answered the request: its callback reported the failure, so do not throw.
    auto erase_pending = [&]
    {
        std::lock_guard lock(callback_state->callbacks_mutex);
        return callback_state->callbacks.erase(xid) > 0;
    };

    bool pushed = false;
    try
    {
        pushed = keeper_dispatcher->putRequest(request, session_id, false);
    }
    catch (...)
    {
        if (erase_pending())
            throw;
        return;
    }

    if (!pushed && erase_pending())
        throw DB::Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Session was disconnected");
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
    if (watch)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Watch is not implemented");

    const auto request = std::make_shared<ZooKeeperExistsRequest>();
    request->path = path;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ExistsResponse &>(*response));
    });
}

void KeeperOverDispatcher::get(
    const String & path,
    GetCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    if (watch)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Watch is not implemented");

    const auto request = std::make_shared<ZooKeeperGetRequest>();
    request->path = path;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const GetResponse &>(*response));
    });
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
    if (watch)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Watch is not implemented");
    if (!isFeatureEnabled(DB::KeeperFeatureFlag::LIST_WITH_OPTIONS))
        throw Coordination::Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions is not supported by this Keeper cluster");

    const auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
    request->path = path;
    request->addRootPath({});
    request->options_version = requiredListOptionsVersion(options);
    request->options = options;
    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ListWithOptionsResponse &>(*response));
    });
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
    if (watch)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Watch is not implemented");
    if (with_stat || with_data)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "with_stat and with_data are not implemented");

    const auto request = std::make_shared<ZooKeeperListRequest>();
    request->path = path;
    request->list_request_type = list_request_type;

    pushRequest(request, [callback](const ZooKeeperResponsePtr & response)
    {
        callback(dynamic_cast<const ListResponse &>(*response));
    });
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
