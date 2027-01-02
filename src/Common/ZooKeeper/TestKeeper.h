#pragma once

#include <mutex>
#include <map>
#include <atomic>
#include <chrono>

#include <Poco/Timespan.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/ThreadPool.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>


namespace Coordination
{

struct TestKeeperRequest;
using TestKeeperRequestPtr = std::shared_ptr<TestKeeperRequest>;


/** Looks like ZooKeeper but stores all data in memory of server process.
  * All data is not shared between different servers and is lost after server restart.
  *
  * The only purpose is to more simple testing for interaction with ZooKeeper within a single server.
  * This still makes sense, because multiple replicas of a single table can be created on a single server,
  *  and it is used to test replication logic.
  *
  * Does not support ACLs. Does not support NULL node values.
  *
  * NOTE: You can add various failure modes for better testing.
  */
class TestKeeper final : public IKeeper
{
public:
    /// `list_watch_on_child_data_change_` does what the Keeper coordination setting of that name does.
    explicit TestKeeper(const zkutil::ZooKeeperArgs & args_, bool list_watch_on_child_data_change_ = false);
    ~TestKeeper() override;

    bool isExpired() const override { return expired; }
    silk::FiberEvent & getExpiredEvent() override;
    std::optional<int8_t> getConnectedNodeIdx() const override { return 0; }
    String getConnectedHostPort() const override { return "TestKeeper:0000"; }
    int64_t getConnectionXid() const override { return 0; }
    int64_t getSessionID() const override { return 0; }
    int64_t getLastZXIDSeen() const override { return 0; }
    bool isFeatureEnabled(DB::KeeperFeatureFlag flag) const override { return keeper_feature_flags.isEnabled(flag); }
    const DB::KeeperFeatureFlags * getKeeperFeatureFlags() const override { return &keeper_feature_flags; }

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
        const Requests & requests,
        MultiCallback callback) override;

    void multi(
        std::span<const RequestPtr> requests,
        MultiCallback callback) override;

    void getACL(const String & path, GetACLCallback callback) override;

    void finalize(const String & reason) override;

    struct Node
    {
        String data;
        ACLs acls;
        bool is_ephemeral = false;
        bool is_sequental = false;
        bool is_ttl = false;
        int64_t ttl = 0;
        Stat stat{};
        int32_t seq_num = 0;
    };

    using Container = std::map<std::string, Node>;

    /// The callbacks of a path's list requests with children stats or data, and their children filter: `ALL` if they differ.
    struct ListWithDataWatch
    {
        WatchCallbacks callbacks;
        ListRequestType filter = ListRequestType::ALL;
    };

    using ListWithDataWatches = std::map<String, ListWithDataWatch>;

private:
    using clock = std::chrono::steady_clock;

    struct RequestInfo
    {
        TestKeeperRequestPtr request;
        ResponseCallback callback;
        WatchCallbackPtrOrEventPtr watch;
        clock::time_point time;
    };

    Container container;

    zkutil::ZooKeeperArgs args;
    const bool list_watch_on_child_data_change;

    std::mutex push_request_mutex;
    std::atomic<bool> expired{false};

    int64_t zxid = 0;
    DB::KeeperFeatureFlags keeper_feature_flags;

    Watches watches;
    Watches list_watches; /// Watches for 'list' request (watches on children).
    /// Same for a 'list' request with children stats or data: also fires on a child's data change.
    /// Set only with `list_watch_on_child_data_change`.
    ListWithDataWatches list_with_data_watches;

    int64_t last_ttl_cleanup_ms = 0;

    using RequestsQueue = ConcurrentBoundedQueue<RequestInfo>;
    RequestsQueue requests_queue{1};

    void pushRequest(RequestInfo && request);
    void exprireRequest(RequestInfo && request);

    void clearExpiredTTLNodes();

    ThreadFromGlobalPool processing_thread;

    void processingThread();
};

}
