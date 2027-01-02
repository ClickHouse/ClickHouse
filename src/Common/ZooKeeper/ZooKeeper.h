#pragma once

#include <Core/Types.h>

#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Coordination/KeeperConstants.h>

#include <expected>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <variant>
#include <unistd.h>


namespace Poco::Net
{
    class SocketAddress;
}


namespace ProfileEvents
{
    extern const Event CannotRemoveEphemeralNode;
    extern const Event ZooKeeperWatchTriggeredOther;
}

namespace CurrentMetrics
{
    extern const Metric EphemeralNode;
}

namespace DB
{
class ZooKeeperLog;
class AggregatedZooKeeperLog;
class ZooKeeperWithFaultInjection;
class BackgroundSchedulePoolTaskHolder;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

}

namespace zkutil
{

/// Preferred size of multi command (in the number of operations)
constexpr size_t MULTI_BATCH_SIZE = 100;

struct ShuffleHost;

struct RemoveException
{
    explicit RemoveException(std::string_view path_ = "", bool remove_subtree_ = true)
        : path(path_)
        , remove_subtree(remove_subtree_)
    {}

    std::string_view path;
    // whether we should keep the child node and its subtree or just the child node
    bool remove_subtree;
};

using GetPriorityForLoadBalancing = DB::GetPriorityForLoadBalancing;

template <typename T>
concept ZooKeeperResponse = std::derived_from<T, Coordination::Response>;

template <ZooKeeperResponse ResponseType, bool try_multi>
struct MultiReadResponses
{
    MultiReadResponses() = default;

    template <typename TResponses>
    explicit MultiReadResponses(TResponses responses_) : responses(std::move(responses_))
    {}

    /// One MultiRead request in flight, see `ZooKeeper::asyncTryGet`.
    MultiReadResponses(std::future<Coordination::MultiResponse> future_, size_t num_requests_)
        : responses(MultiResponseWithFuture{std::move(future_), num_requests_})
    {
        /// The response is checked with the rule of `tryMulti`; `multi` would also have to report the failed sub-request.
        static_assert(try_multi, "A MultiRead awaited on the first access exists only for try-requests");
    }

    [[nodiscard]] size_t size() const
    {
        return std::visit(
            [&]<typename TResponses>(const TResponses & resp) -> size_t
            {
                if constexpr (std::same_as<TResponses, std::monostate>)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "No responses set for MultiRead");
                else
                    return resp.size();
            },
            responses);
    }

    ResponseType & operator[](size_t index)
    {
        return std::visit(
            [&]<typename TResponses>(TResponses & resp) -> ResponseType &
            {
                if constexpr (std::same_as<TResponses, RegularResponses>)
                {
                    return dynamic_cast<ResponseType &>(*resp[index]);
                }
                else if constexpr (std::same_as<TResponses, ResponsesWithFutures>)
                {
                    if constexpr (try_multi)
                    {
                        /// We should not ignore errors except ZNONODE
                        /// for consistency with exists, tryGet and tryGetChildren
                        const auto & error = resp[index].error;
                        if (error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
                            throw KeeperException(error);
                    }
                    return resp[index];
                }
                else if constexpr (std::same_as<TResponses, MultiResponseWithFuture>)
                {
                    return dynamic_cast<ResponseType &>(*resp.get()[index]);
                }
                else
                {
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "No responses set for MultiRead");
                }
            },
            responses);
    }

    /// If Keeper/ZooKeeper doesn't support MultiRead feature we will dispatch
    /// asynchronously all the read requests separately; a MultiRead request sent
    /// with `ZooKeeper::asyncTryGet` is awaited on the first access as well.
    /// Sometimes it's important to process all requests instantly
    /// e.g. we want to trigger exceptions while we are in the ZK client retry loop
    void waitForResponses()
    {
        if (auto * responses_with_futures = std::get_if<ResponsesWithFutures>(&responses))
            responses_with_futures->waitForResponses();
        else if (auto * multi_response_with_future = std::get_if<MultiResponseWithFuture>(&responses))
            multi_response_with_future->get();
    }

private:
    using RegularResponses = std::vector<Coordination::ResponsePtr>;
    using FutureResponses = std::vector<std::future<ResponseType>>;

    struct ResponsesWithFutures
    {
        ResponsesWithFutures(FutureResponses future_responses_) : future_responses(std::move(future_responses_)) /// NOLINT(google-explicit-constructor)
        {
            cached_responses.resize(future_responses.size());
        }

        FutureResponses future_responses;
        std::vector<std::optional<ResponseType>> cached_responses;

        ResponseType & operator[](size_t index)
        {
            if (cached_responses[index].has_value())
                return *cached_responses[index];

            cached_responses[index] = future_responses[index].get();
            return *cached_responses[index];
        }

        void waitForResponses()
        {
            for (size_t i = 0; i < size(); ++i)
            {
                if (!cached_responses[i].has_value())
                    cached_responses[i] = future_responses[i].get();
            }
        }

        [[nodiscard]] size_t size() const { return future_responses.size(); }
    };

    /// One MultiRead request in flight, awaited on the first access: the lazy counterpart of
    /// `RegularResponses`, as `ResponsesWithFutures` is for [Zoo]Keepers without the MultiRead feature.
    /// Awaited with a plain `future.get` like those futures: the receive thread finalizes the session
    /// after a session timeout without responses or three session timeouts with a request unanswered.
    struct MultiResponseWithFuture
    {
        MultiResponseWithFuture(std::future<Coordination::MultiResponse> future_, size_t num_requests_)
            : future(std::move(future_)), num_requests(num_requests_)
        {}

        std::future<Coordination::MultiResponse> future;
        size_t num_requests;
        std::optional<Coordination::MultiResponse> response;

        Coordination::Responses & get()
        {
            if (!response.has_value())
                response = future.get();
            /// The rule of `tryMulti` (the constructor allows try-requests only): user errors such as
            /// `ZNONODE` stay in the sub-responses, anything else throws.
            if (response->error != Coordination::Error::ZOK && !Coordination::isUserError(response->error))
                throw KeeperException(response->error);

            return response->responses;
        }

        [[nodiscard]] size_t size() const { return num_requests; }
    };

    std::variant<std::monostate, RegularResponses, ResponsesWithFutures, MultiResponseWithFuture> responses;
};

/// ZooKeeper session. The interface is substantially different from the usual libzookeeper API.
///
/// Poco::Event objects are used for watches. The event is set only once on the first
/// watch notification.
/// Callback-based watch interface is also provided.
///
/// Modifying methods do not retry, because it leads to problems of the double-delete type.
///
/// Methods with names not starting at try- raise KeeperException on any error.
class ZooKeeper
{
    /// ZooKeeperWithFaultInjection wants access to `impl` pointer to reimplement some async functions with faults
    friend class DB::ZooKeeperWithFaultInjection;

    explicit ZooKeeper(
        ZooKeeperArgs args_,
        std::shared_ptr<DB::ZooKeeperLog> zk_log_ = nullptr,
        std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_ = nullptr);

    /// Allows to keep info about availability zones when starting a new session
    ZooKeeper(
        const ZooKeeperArgs & args_,
        std::shared_ptr<DB::ZooKeeperLog> zk_log_,
        std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_,
        Strings availability_zones_,
        std::unique_ptr<Coordination::IKeeper> existing_impl);

    explicit ZooKeeper(std::unique_ptr<Coordination::IKeeper> existing_impl);

    /// See addCheckSessionOp
    void initSession();

public:
        using Ptr = std::shared_ptr<ZooKeeper>;
        using ErrorsList = std::initializer_list<Coordination::Error>;

    ~ZooKeeper();

    const ZooKeeperArgs & getArgs() const { return args; }

    std::vector<ShuffleHost> shuffleHosts() const;

    static Ptr create(ZooKeeperArgs args_,
                      std::shared_ptr<DB::ZooKeeperLog> zk_log_,
                      std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log_);

    /// Creates ZooKeeper from a custom IKeeper implementation using a factory.
    /// The factory is stored and used by startNewSession() for reconnection.
    static Ptr createFromImpl(std::function<std::unique_ptr<Coordination::IKeeper>()> factory);

    template <typename... Args>
    static Ptr createWithoutKillingPreviousSessions(Args &&... args)
    {
        return std::shared_ptr<ZooKeeper>(new ZooKeeper(std::forward<Args>(args)...));
    }

    /// Creates a new session with the same parameters. This method can be used for reconnecting
    /// after the session has expired.
    /// This object remains unchanged, and the new session is returned.
    Ptr startNewSession() const;

    bool configChanged(const Poco::Util::AbstractConfiguration & config, const std::string & config_name) const;

    /// Returns true, if the session has expired.
    bool expired();

    bool isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const;

    Coordination::WatchCallbackPtrOrEventPtr createWatchFromRawCallback(const String & id, const Coordination::IKeeper::WatchCallbackCreator & creator);

    /// Create a znode.
    /// Throw an exception if something went wrong.
    std::string create(const std::string & path, const std::string & data, int32_t mode);

    /// Does not throw in the following cases:
    /// * The parent for the created node does not exist
    /// * The parent is ephemeral.
    /// * The node already exists.
    /// In case of other errors throws an exception.
    Coordination::Error tryCreate(const std::string & path, const std::string & data, int32_t mode, std::string & path_created);
    Coordination::Error tryCreate(const std::string & path, const std::string & data, int32_t mode);

    /// Create a Persistent node.
    /// Does nothing if the node already exists.
    void createIfNotExists(const std::string & path, const std::string & data);

    /// Increments the number in the node by `delta` and returns the new value. If the node does not exist, creates it with the value `delta`.
    /// See `Coordination::IncrementRequest`: to use the new value in the same transaction, add `makeIncrementRequest` to a multi request.
    /// Throws if Keeper does not support the `Increment` request: check `KeeperFeatureFlag::INCREMENT` before.
    Int64 increment(const std::string & path, Int64 delta = 1);

    /// The same, but returns the error of Keeper instead of throwing it, as `tryMultiNoThrow` does.
    /// For example, `ZBADARGUMENTS` if the node has something else than a number, or if the new value does not fit into `Int64`.
    Coordination::Error tryIncrement(const std::string & path, Int64 delta, Int64 & value);

    /// Creates all non-existent ancestors of the given path with empty contents.
    /// Does not create the node itself.
    void createAncestors(const std::string & path);

    void checkExistsAndGetCreateAncestorsOps(const std::string & path, Coordination::Requests & requests);

    /// Remove the node if the version matches. (if version == -1, remove any version).
    void remove(const std::string & path, int32_t version = -1);

    /// Doesn't throw in the following cases:
    /// * The node doesn't exist
    /// * Versions don't match
    /// * The node has children.
    Coordination::Error tryRemove(const std::string & path, int32_t version = -1);

    bool exists(const std::string & path, Coordination::Stat * stat = nullptr, const Coordination::EventPtr & watch = nullptr);
    bool existsWatch(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback);

    using MultiExistsResponse = MultiReadResponses<Coordination::ExistsResponse, true>;
    template <typename TIter>
    MultiExistsResponse exists(TIter start, TIter end)
    {
        return multiRead<Coordination::ExistsResponse, true>(
            start, end, [&](const auto & path) { return zkutil::makeExistsRequest(path); }, [&](const auto & path) { return asyncExists(path); });
    }

    MultiExistsResponse exists(const std::vector<std::string> & paths)
    {
        return exists(paths.begin(), paths.end());
    }

    bool anyExists(const std::vector<std::string> & paths);

    std::string get(const std::string & path, Coordination::Stat * stat = nullptr, const Coordination::EventPtr & watch = nullptr);
    std::string getWatch(const std::string & path, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback);

    using MultiGetResponse = MultiReadResponses<Coordination::GetResponse, false>;
    using MultiTryGetResponse = MultiReadResponses<Coordination::GetResponse, true>;

    template <typename TIter>
    MultiGetResponse get(TIter start, TIter end)
    {
        return multiRead<Coordination::GetResponse, false>(
            start, end, [&](const auto & path) { return zkutil::makeGetRequest(path); }, [&](const auto & path) { return asyncGet(path); });
    }

    MultiGetResponse get(const std::vector<std::string> & paths)
    {
        return get(paths.begin(), paths.end());
    }

    /// Doesn't not throw in the following cases:
    /// * The node doesn't exist. Returns false in this case.
    bool tryGet(
        const std::string & path,
        std::string & res,
        Coordination::Stat * stat = nullptr,
        const Coordination::EventPtr & watch = nullptr,
        Coordination::Error * code = nullptr);

    bool tryGetWatch(
        const std::string & path,
        std::string & res,
        Coordination::Stat * stat,
        Coordination::WatchCallbackPtrOrEventPtr watch_callback,
        Coordination::Error * code = nullptr);

    template <typename TIter>
    MultiTryGetResponse tryGet(TIter start, TIter end)
    {
        return multiRead<Coordination::GetResponse, true>(
            start, end, [&](const auto & path) { return zkutil::makeGetRequest(path); }, [&](const auto & path) { return asyncTryGet(path); });
    }

    MultiTryGetResponse tryGet(const std::vector<std::string> & paths)
    {
        return tryGet(paths.begin(), paths.end());
    }

    void set(const std::string & path, const std::string & data,
             int32_t version = -1, Coordination::Stat * stat = nullptr);

    /// Creates the node if it doesn't exist. Updates its contents otherwise.
    void createOrUpdate(const std::string & path, const std::string & data, int32_t mode);

    /// Doesn't not throw in the following cases:
    /// * The node doesn't exist.
    /// * Versions do not match.
    Coordination::Error trySet(const std::string & path, const std::string & data,
                   int32_t version = -1, Coordination::Stat * stat = nullptr);

    Strings getChildren(const std::string & path,
                        Coordination::Stat * stat = nullptr,
                        const Coordination::EventPtr & watch = nullptr,
                        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
                        bool with_stat = false,
                        bool with_data = false);

    Strings getChildrenWatch(const std::string & path,
                             Coordination::Stat * stat,
                             Coordination::WatchCallbackPtrOrEventPtr watch_callback,
                             Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
                             bool with_stat = false,
                             bool with_data = false);

    using MultiGetChildrenResponse = MultiReadResponses<Coordination::ListResponse, false>;
    using MultiTryGetChildrenResponse = MultiReadResponses<Coordination::ListResponse, true>;

    template <typename TIter>
    MultiGetChildrenResponse
    getChildren(TIter start, TIter end, Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL, bool with_stat = false, bool with_data = false)
    {
        return multiRead<Coordination::ListResponse, false>(
            start,
            end,
            [list_request_type, with_stat, with_data](const auto & path) { return zkutil::makeListRequest(path, list_request_type, with_stat, with_data); },
            [&](const auto & path) { return asyncGetChildren(path, list_request_type, with_stat, with_data); });
    }

    MultiGetChildrenResponse
    getChildren(const std::vector<std::string> & paths, Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL, bool with_stat = false, bool with_data = false)
    {
        return getChildren(paths.begin(), paths.end(), list_request_type, with_stat, with_data);
    }

    /// Doesn't not throw in the following cases:
    /// * The node doesn't exist.
    Coordination::Error tryGetChildren(
        const std::string & path,
        Strings & res,
        Coordination::Stat * stat = nullptr,
        const Coordination::EventPtr & watch = nullptr,
        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
        bool with_stat = false,
        bool with_data = false);

    Coordination::Error tryGetChildrenWatch(
        const std::string & path,
        Strings & res,
        Coordination::Stat * stat,
        Coordination::WatchCallbackPtrOrEventPtr watch_callback,
        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
        bool with_stat = false,
        bool with_data = false);

    template <typename TIter>
    MultiTryGetChildrenResponse
    tryGetChildren(TIter start, TIter end, Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL, bool with_stat = false, bool with_data = false)
    {
        return multiRead<Coordination::ListResponse, true>(
            start,
            end,
            [list_request_type, with_stat, with_data](const auto & path) { return zkutil::makeListRequest(path, list_request_type, with_stat, with_data); },
            [&](const auto & path) { return asyncTryGetChildren(path, list_request_type, with_stat, with_data); });
    }

    MultiTryGetChildrenResponse
    tryGetChildren(const std::vector<std::string> & paths, Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL, bool with_stat = false, bool with_data = false)
    {
        return tryGetChildren(paths.begin(), paths.end(), list_request_type, with_stat, with_data);
    }

    Coordination::ACLs getACL(const std::string & path, Coordination::Stat * stat = nullptr);

    /// Doesn't not throw in the following cases:
    /// * The node doesn't exist. Returns false in this case.
    bool tryGetACL(
        const std::string & path,
        Coordination::ACLs & res,
        Coordination::Stat * stat = nullptr,
        Coordination::Error * code = nullptr);

    /// Performs several operations in a transaction.
    /// Throws on every error.
    /// For check_session_valid see addCheckSessionOp
    Coordination::Responses multi(const Coordination::Requests & requests, bool check_session_valid = false);
    /// Throws only if some operation has returned an "unexpected" error - an error that would cause
    /// the corresponding try- method to throw.
    /// On exception, `responses` may or may not be populated.
    Coordination::Error tryMulti(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid = false);
    /// Throws nothing (even session expired errors)
    Coordination::Error tryMultiNoThrow(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid = false);

    std::string sync(const std::string & path);

    Coordination::Error trySync(const std::string & path, std::string & returned_path);

    Int64 getClientID() const;

    Coordination::IKeeper::WatchesSnapshot getWatchesSnapshot() const;

    /// Remove the node with the subtree.
    /// If Keeper supports RemoveRecursive operation then it will be performed atomically.
    /// Otherwise if someone concurrently adds or removes a node in the subtree, the result is undefined.
    void removeRecursive(const std::string & path, uint32_t remove_nodes_limit = 1000);

    /// Same as removeRecursive but in case if Keeper does not supports RemoveRecursive and
    /// if someone concurrently removes a node in the subtree, this will not cause errors.
    /// For instance, you can call this method twice concurrently for the same node and the end
    /// result would be the same as for the single call.
    Coordination::Error tryRemoveRecursive(const std::string & path, uint32_t remove_nodes_limit = 1000);

    /// Lists all descendant paths under `path`.
    Strings listRecursive(const std::string & path, uint32_t children_nodes_limit = 1000000);

    Coordination::Error tryListRecursive(const std::string & path, Strings & res, uint32_t children_nodes_limit = 1000000);

    /// Similar to removeRecursive(...) and tryRemoveRecursive(...), but does not remove path itself.
    /// Node defined as RemoveException will not be deleted.
    void removeChildrenRecursive(const std::string & path, RemoveException keep_child = RemoveException{});
    /// If probably_flat is true, this method will optimistically try to remove children non-recursive
    /// and will fall back to recursive removal if it gets ZNOTEMPTY for some child.
    /// Returns true if no kind of fallback happened.
    /// Node defined as RemoveException will not be deleted.
    /// throw_if_cancelled is called before each batch of removals and stops them by throwing.
    bool tryRemoveChildrenRecursive(
        const std::string & path,
        bool probably_flat = false,
        RemoveException keep_child = RemoveException{},
        const std::function<void()> & throw_if_cancelled = {});

    /// Remove all children nodes (non recursive).
    void removeChildren(const std::string & path);

    using WaitCondition = std::function<bool()>;

    /// Wait for the node to disappear or return immediately if it doesn't exist.
    /// If condition is specified, it is used to return early (when condition returns false)
    /// The function returns true if waited and false if waiting was interrupted by condition.
    /// triggered_event identifies the subsystem owning the watch for profile-event accounting.
    bool waitForDisappear(
        const std::string & path,
        const WaitCondition & condition = {},
        ProfileEvents::Event triggered_event = ProfileEvents::ZooKeeperWatchTriggeredOther);

    /// Checks if a the ephemeral node exists. These nodes are removed automatically by ZK when the session ends
    /// If the node exists and its value is equal to fast_delete_if_equal_value it will remove it
    /// If the node exists and its value is different, it will wait for it to disappear. It will throw
    /// REPLICA_ALREADY_EXISTS if the node doesn't disappear automatically after 3x session_timeout, or if it was
    /// rewritten between the read and the removal.
    void deleteEphemeralNodeIfContentMatches(const std::string & path, const std::string & fast_delete_if_equal_value);
    void deleteEphemeralNodeIfContentMatches(const std::string & path, std::function<bool(const std::string &)> condition);

    /// Same, but returns the error message instead of throwing REPLICA_ALREADY_EXISTS. Keeper errors still throw.
    std::expected<void, String> tryDeleteEphemeralNodeIfContentMatches(const std::string & path, const std::string & fast_delete_if_equal_value);
    std::expected<void, String> tryDeleteEphemeralNodeIfContentMatches(const std::string & path, std::function<bool(const std::string &)> condition);

    Coordination::ReconfigResponse reconfig(
        const std::string & joining,
        const std::string & leaving,
        const std::string & new_members,
        int32_t version = -1);

    /// Async interface (a small subset of operations is implemented).
    ///
    /// Usage:
    ///
    /// // Non-blocking calls:
    /// auto future1 = zk.asyncGet("/path1");
    /// auto future2 = zk.asyncGet("/path2");
    /// ...
    ///
    /// // These calls can block until the operations are completed:
    /// auto result1 = future1.get();
    /// auto result2 = future2.get();
    ///
    /// NoThrow versions never throw any exception on future.get(), even on SessionExpired error.

    using FutureCreate = std::future<Coordination::CreateResponse>;
    FutureCreate asyncCreate(const std::string & path, const std::string & data, int32_t mode);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureCreate asyncTryCreateNoThrow(const std::string & path, const std::string & data, int32_t mode);

    using FutureGet = std::future<Coordination::GetResponse>;
    FutureGet asyncGet(const std::string & path);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureGet asyncTryGetNoThrow(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch_callback = {});

    using FutureExists = std::future<Coordination::ExistsResponse>;
    FutureExists asyncExists(const std::string & path);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureExists asyncTryExistsNoThrow(const std::string & path, Coordination::WatchCallbackPtrOrEventPtr watch_callback = {});

    using FutureGetChildren = std::future<Coordination::ListResponse>;
    FutureGetChildren asyncGetChildren(
        const std::string & path,
        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
        bool with_stat = false,
        bool with_data = false);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureGetChildren asyncTryGetChildrenNoThrow(
        const std::string & path,
        Coordination::WatchCallbackPtrOrEventPtr watch_callback = {},
        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
        bool with_stat = false,
        bool with_data = false);

    using FutureListWithOptions = std::future<Coordination::ListWithOptionsResponse>;
    FutureListWithOptions asyncListWithOptions(const std::string & path, const Coordination::ListOptions & options);
    FutureListWithOptions asyncTryListWithOptionsNoThrow(
        const std::string & path,
        const Coordination::ListOptions & options,
        Coordination::WatchCallbackPtrOrEventPtr watch_callback = {});

    using FutureSet = std::future<Coordination::SetResponse>;
    FutureSet asyncSet(const std::string & path, const std::string & data, int32_t version = -1);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureSet asyncTrySetNoThrow(const std::string & path, const std::string & data, int32_t version = -1);

    using FutureRemove = std::future<Coordination::RemoveResponse>;
    FutureRemove asyncRemove(const std::string & path, int32_t version = -1);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureRemove asyncTryRemoveNoThrow(const std::string & path, int32_t version = -1);

    using FutureMulti = std::future<Coordination::MultiResponse>;
    FutureMulti asyncMulti(const Coordination::Requests & ops);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureMulti asyncTryMultiNoThrow(const Coordination::Requests & ops);
    FutureMulti asyncTryMultiNoThrow(std::span<const Coordination::RequestPtr> ops);

    using FutureSync = std::future<Coordination::SyncResponse>;
    FutureSync asyncSync(const std::string & path);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureSync asyncTrySyncNoThrow(const std::string & path);

    using FutureGetACL = std::future<Coordination::GetACLResponse>;
    FutureGetACL asyncGetACL(const std::string & path);
    /// Like the previous one but don't throw any exceptions on future.get()
    FutureGetACL asyncTryGetACLNoThrow(const std::string & path);

    /// Very specific methods introduced without following general style. Implements
    /// some custom throw/no throw logic on future.get().
    ///
    /// Doesn't throw in the following cases:
    /// * The node doesn't exist
    /// * The versions do not match
    /// * The node has children
    FutureRemove asyncTryRemove(const std::string & path, int32_t version = -1);

    /// Doesn't throw in the following cases:
    /// * The node doesn't exist
    FutureGet asyncTryGet(const std::string & path);

    /// Like `tryGet` with several paths, but does not wait for the responses: the request is sent here and
    /// awaited on the first access to the result (or in `waitForResponses`), so that the requests of several
    /// callers can be in flight at once. A hardware error of the request is thrown on that first access;
    /// the per-path results, a missing node included, are in the sub-responses as with `tryGet`.
    MultiTryGetResponse asyncTryGet(const std::vector<std::string> & paths)
    {
        return multiRead<Coordination::GetResponse, /*try_multi=*/ true, /*async=*/ true>(
            paths.begin(),
            paths.end(),
            [&](const auto & path) { return zkutil::makeGetRequest(path); },
            [&](const auto & path) { return asyncTryGet(path); });
    }

    /// Doesn't throw in the following cases:
    /// * The node doesn't exist
    FutureGetChildren asyncTryGetChildren(
        const std::string & path,
        Coordination::ListRequestType list_request_type = Coordination::ListRequestType::ALL,
        bool with_stat = false,
        bool with_data = false);

    using FutureReconfig = std::future<Coordination::ReconfigResponse>;
    FutureReconfig asyncReconfig(
        const std::string & joining,
        const std::string & leaving,
        const std::string & new_members,
        int32_t version = -1);

    void finalize(const String & reason);

    UInt32 getSessionUptime() const { return static_cast<UInt32>(session_uptime.elapsedSeconds()); }

    uint64_t getSessionTimeoutMS() const { return args.session_timeout_ms; }

    int64_t getLastZXIDSeen() const { return impl->getLastZXIDSeen(); }

    void setServerCompletelyStarted();

    std::optional<int8_t> getConnectedHostIdx() const;
    String getConnectedHostPort() const;
    int64_t getConnectionXid() const;

    String getConnectedHostAvailabilityZone() const;

    const DB::KeeperFeatureFlags * getKeeperFeatureFlags() const { return impl->getKeeperFeatureFlags(); }

    Coordination::IKeeper & getImpl() { return *impl; }

    /// Checks that our session was not killed, and allows to avoid applying a request from an old lost session.
    /// Imagine a "connection-loss-on-commit" situation like this:
    /// - We have written some write requests to the socket and immediately disconnected (e.g. due to "Operation timeout")
    /// - The requests were sent, but the destination [Zoo]Keeper host will receive it later (it doesn't know about our requests yet)
    /// - We don't know the status of our requests
    /// - We connect to another [Zoo]Keeper replica with a new session, and do some reads
    ///   to find out the status of our requests. We see that they were not committed.
    /// - The packets from our old session finally arrive to the destination [Zoo]Keeper host. The requests get processed.
    /// - Changes are committed (although, we have already seen that they are not)
    ///
    /// We need a way to reject requests from old sessions somehow.
    ///
    /// So we update the version of /clickhouse/sessions/server_uuid node when starting a new session.
    /// And there's an option to check this version when committing something.
    void addCheckSessionOp(Coordination::Requests & requests) const;
private:
    void init(ZooKeeperArgs args_, std::unique_ptr<Coordination::IKeeper> existing_impl);
    void updateAvailabilityZones();

    /// The following methods don't any throw exceptions but return error codes.
    Coordination::Error createImpl(const std::string & path, const std::string & data, int32_t mode, std::string & path_created);
    Coordination::Error removeImpl(const std::string & path, int32_t version);
    Coordination::Error getImpl(
        const std::string & path, std::string & res, Coordination::Stat * stat, Coordination::WatchCallbackPtrOrEventPtr watch_callback);
    Coordination::Error setImpl(const std::string & path, const std::string & data, int32_t version, Coordination::Stat * stat);
    Coordination::Error getChildrenImpl(
        const std::string & path,
        Strings & res,
        Coordination::Stat * stat,
        Coordination::WatchCallbackPtrOrEventPtr watch_callback,
        Coordination::ListRequestType list_request_type,
        bool with_stat,
        bool with_data);
    Coordination::Error getACLImpl(const std::string & path, Coordination::ACLs & res, Coordination::Stat * stat);

    /// returns error code with optional reason
    std::pair<Coordination::Error, std::string>
    multiImpl(const Coordination::Requests & requests, Coordination::Responses & responses, bool check_session_valid);

    Coordination::Error existsImpl(const std::string & path, Coordination::Stat * stat_, Coordination::WatchCallbackPtrOrEventPtr watch_callback);
    Coordination::Error syncImpl(const std::string & path, std::string & returned_path);

    bool sampleForOpenTelemetryTracing() const
    {
        /// Avoiding using random number generation and std::bernoulli_distribution because it's too slow.
        /// Instead, we're effectively doing:
        /// hash(session_id, request_number++) % 1024 < probability * 1024
        /// which is much more optimal.
        return static_cast<int32_t>((impl->getSessionID() ^ getConnectionXid()) & 1023) < static_cast<int32_t>(opentelemetry_start_keeper_trace_probability * 1024.0f);
    }

    using RequestFactory = std::function<Coordination::RequestPtr(const std::string &)>;
    template <typename TResponse>
    using AsyncFunction = std::function<std::future<TResponse>(const std::string &)>;

    /// `async`: with the MultiRead feature, return before the response arrives and wait for it on the first
    /// access to the result, as the futures of the path without MultiRead do anyway. Only for try-requests.
    template <typename TResponse, bool try_multi, bool async = false, typename TIter>
    MultiReadResponses<TResponse, try_multi> multiRead(
        TIter start, TIter end, RequestFactory request_factory, AsyncFunction<TResponse> async_fun)
    {
        static_assert(try_multi || !async, "A MultiRead awaited on the first access exists only for try-requests");

        if (isFeatureEnabled(DB::KeeperFeatureFlag::MULTI_READ))
        {
            Coordination::Requests requests;
            for (auto it = start; it != end; ++it)
                requests.push_back(request_factory(*it));

            if constexpr (try_multi)
            {
                if constexpr (async)
                {
                    /// An empty MultiRead is not sent: `tryMulti` answers it without a request.
                    if (!requests.empty())
                        return MultiReadResponses<TResponse, try_multi>{asyncTryMultiNoThrow(requests), requests.size()};
                }

                Coordination::Responses responses;
                tryMulti(requests, responses);
                return MultiReadResponses<TResponse, try_multi>{std::move(responses)};
            }
            else
            {
                auto responses = multi(requests);
                return MultiReadResponses<TResponse, try_multi>{std::move(responses)};
            }
        }

        auto responses_size = std::distance(start, end);
        std::vector<std::future<TResponse>> future_responses;

        if (responses_size == 0)
            return MultiReadResponses<TResponse, try_multi>(std::move(future_responses));

        future_responses.reserve(responses_size);

        for (auto it = start; it != end; ++it)
            future_responses.push_back(async_fun(*it));

        return MultiReadResponses<TResponse, try_multi>{std::move(future_responses)};
    }

    /// Wait for a future with progress-based timeout using session_timeout_ms.
    /// On each iteration, waits up to session_timeout_ms for the future. If it
    /// becomes ready, returns true. Otherwise, checks if the server made progress
    /// (any received data via `getLastReceivedTimestamp`). If yes, waits another full
    /// session_timeout_ms. If no progress for a full session_timeout_ms — gives up.
    /// Worst-case latency: session_timeout_ms after no progress before returning false.
    /// Defense-in-depth: only fires if the receive thread is stuck.
    template <typename T>
    bool waitForFutureWithProgress(std::future<T> & future) const;

    std::unique_ptr<Coordination::IKeeper> impl;
    mutable std::unique_ptr<Coordination::IKeeper> optimal_impl;

    /// Factory to create new IKeeper instances for reconnection (used by createFromImpl)
    std::function<std::unique_ptr<Coordination::IKeeper>()> impl_factory;

    ZooKeeperArgs args;

    Strings availability_zones;

    /// Probability for starting OpenTelemetry traces for Keeper operations (0.0 = no tracing, 1.0 = trace all)
    const float opentelemetry_start_keeper_trace_probability;

    LoggerPtr log = nullptr;
    std::shared_ptr<DB::ZooKeeperLog> zk_log;
    std::shared_ptr<DB::AggregatedZooKeeperLog> aggregated_zookeeper_log;

    AtomicStopwatch session_uptime;

    int32_t session_node_version{};

    std::unique_ptr<DB::BackgroundSchedulePoolTaskHolder> reconnect_task;
};


using ZooKeeperPtr = ZooKeeper::Ptr;


/// Creates an ephemeral node in the constructor, removes it in the destructor.
class EphemeralNodeHolder
{
public:
    using Ptr = std::shared_ptr<EphemeralNodeHolder>;

    EphemeralNodeHolder(const std::string & path_, ZooKeeper & zookeeper_, bool create, bool try_create, bool sequential, const std::string & data)
            : path(path_), zookeeper(zookeeper_)
    {
        if (create)
        {
            path = zookeeper.create(path, data, sequential ? CreateMode::EphemeralSequential : CreateMode::Ephemeral);
            need_remove = created = true;
        }
        else if (try_create)
        {
            need_remove = created = Coordination::Error::ZOK == zookeeper.tryCreate(path, data, sequential ? CreateMode::EphemeralSequential : CreateMode::Ephemeral);
        }
    }

    [[nodiscard]] std::string getPath() const
    {
        return path;
    }

    [[nodiscard]] ZooKeeper & getZooKeeper() const
    {
        return zookeeper;
    }

    /// Keeper removes the ephemeral nodes of an expired session.
    [[nodiscard]] bool isLost() const
    {
        return zookeeper.expired();
    }

    [[nodiscard]] bool isCreated() const
    {
        return created;
    }

    static Ptr create(const std::string & path, ZooKeeper & zookeeper, const std::string & data = "")
    {
        return std::make_shared<EphemeralNodeHolder>(path, zookeeper, true, false, false, data);
    }

    static Ptr tryCreate(const std::string & path, ZooKeeper & zookeeper, const std::string & data = "")
    {
        auto node = std::make_shared<EphemeralNodeHolder>(path, zookeeper, false, true, false, data);
        if (node->isCreated())
            return node;
        return nullptr;
    }

    static Ptr createSequential(const std::string & path, ZooKeeper & zookeeper, const std::string & data = "")
    {
        return std::make_shared<EphemeralNodeHolder>(path, zookeeper, true, false, true, data);
    }

    static Ptr existing(const std::string & path, ZooKeeper & zookeeper)
    {
        return std::make_shared<EphemeralNodeHolder>(path, zookeeper, false, false, false, "");
    }

    void setAlreadyRemoved()
    {
        need_remove = false;
    }

    ~EphemeralNodeHolder()
    {
        if (!need_remove)
            return;
        try
        {
            if (!zookeeper.expired())
                zookeeper.tryRemove(path);
            else
            {
                ProfileEvents::increment(ProfileEvents::CannotRemoveEphemeralNode);
                LOG_DEBUG(getLogger("EphemeralNodeHolder"), "Cannot remove {} since session has been expired", path);
            }
        }
        catch (...)
        {
            ProfileEvents::increment(ProfileEvents::CannotRemoveEphemeralNode);
            DB::tryLogCurrentException(__PRETTY_FUNCTION__, "Cannot remove " + path);
        }
    }

private:
    std::string path;
    ZooKeeper & zookeeper;
    CurrentMetrics::Increment metric_increment{CurrentMetrics::EphemeralNode};
    bool need_remove = true;
    bool created = false;
};

using EphemeralNodeHolderPtr = EphemeralNodeHolder::Ptr;

String getSequentialNodeName(const String & prefix, UInt64 number);

void validateZooKeeperConfig(const Poco::Util::AbstractConfiguration & config);

bool hasZooKeeperConfig(const Poco::Util::AbstractConfiguration & config);

String getZooKeeperConfigName(const Poco::Util::AbstractConfiguration & config);

template <class Client>
void addCheckNotExistsRequest(Coordination::Requests & requests, const Client & client, const std::string & path);

}
