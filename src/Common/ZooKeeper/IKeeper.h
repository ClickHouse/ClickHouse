#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>

#include <chrono>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <memory>
#include <cstdint>
#include <span>
#include <functional>

#include <fmt/format.h>
#include <Poco/Event.h>

/** Generic interface for ZooKeeper-like services.
  * Possible examples are:
  * - ZooKeeper client itself;
  * - fake ZooKeeper client for testing;
  * - ZooKeeper emulation layer on top of Etcd, FoundationDB, whatever.
  */

namespace ProfileEvents
{
    extern const Event ZooKeeperWatchTriggeredOther;
}

namespace silk
{
class FiberEvent;
}

namespace Coordination
{

using namespace DB;


struct ACL
{
    static constexpr int32_t Read = 1;
    static constexpr int32_t Write = 2;
    static constexpr int32_t Create = 4;
    static constexpr int32_t Delete = 8;
    static constexpr int32_t Admin = 16;
    static constexpr int32_t All = 0x1F;

    int32_t permissions{};
    String scheme;
    String id;

    bool operator<(const ACL & other) const
    {
        return std::tuple(permissions, scheme, id)
            < std::tuple(other.permissions, other.scheme, other.id);
    }

    bool operator==(const ACL & other) const = default;
};

using ACLs = std::vector<ACL>;

struct Stat
{
    int64_t czxid{0};
    int64_t mzxid{0};
    int64_t ctime{0};
    int64_t mtime{0};
    int32_t version{0};
    int32_t cversion{0};
    int32_t aversion{0};
    int64_t ephemeralOwner{0}; /// NOLINT
    int32_t dataLength{0}; /// NOLINT
    int32_t numChildren{0}; /// NOLINT
    int64_t pzxid{0};

    bool operator==(const Stat &) const = default;
};

enum class Error : int32_t
{
    ZOK = 0,

    /** System and server-side errors.
        * This is never thrown by the server, it shouldn't be used other than
        * to indicate a range. Specifically error codes greater than this
        * value, but lesser than ZAPIERROR, are system errors.
        */
    ZSYSTEMERROR = -1,

    ZRUNTIMEINCONSISTENCY = -2, /// A runtime inconsistency was found
    ZDATAINCONSISTENCY = -3,    /// A data inconsistency was found
    ZCONNECTIONLOSS = -4,       /// Connection to the server has been lost
    ZMARSHALLINGERROR = -5,     /// Error while marshalling or unmarshalling data
    ZUNIMPLEMENTED = -6,        /// Operation is unimplemented
    ZOPERATIONTIMEOUT = -7,     /// Operation timeout
    ZBADARGUMENTS = -8,         /// Invalid arguments
    ZINVALIDSTATE = -9,         /// Invalid zhandle state
    ZOUTOFMEMORY = -10,         /// Keeper has reached soft memory limit

    /** API errors.
        * This is never thrown by the server, it shouldn't be used other than
        * to indicate a range. Specifically error codes greater than this
        * value are API errors.
        */
    ZAPIERROR = -100,

    ZNONODE = -101,                     /// Node does not exist
    ZNOAUTH = -102,                     /// Not authenticated
    ZBADVERSION = -103,                 /// Version conflict
    ZNOCHILDRENFOREPHEMERALS = -108,    /// Ephemeral nodes may not have children
    ZNODEEXISTS = -110,                 /// The node already exists
    ZNOTEMPTY = -111,                   /// The node has children
    ZSESSIONEXPIRED = -112,             /// The session has been expired by the server
    ZINVALIDCALLBACK = -113,            /// Invalid callback specified
    ZINVALIDACL = -114,                 /// Invalid ACL specified
    ZAUTHFAILED = -115,                 /// Client authentication failed
    ZCLOSING = -116,                    /// ZooKeeper is closing
    ZNOTHING = -117,                    /// (not error) no server responses to process
    ZSESSIONMOVED = -118,               /// Session moved to another server, so operation is ignored
    ZNOTREADONLY = -119,                /// State-changing request is passed to read-only server
    ZNOWATCHER = -121,                  /// No wathces were found

    /// IMPORTANT: Update these when adding new error codes.
    MIN = ZNOWATCHER,
    MAX = ZOK,
};

/// Network errors and similar. You should reinitialize ZooKeeper session in case of these errors
bool isHardwareError(Error code);

/// Valid errors sent from the server about database state (like "no node"). Logical and authentication errors (like "bad arguments") are not here.
bool isUserError(Error code);

const char * errorMessage(Error code);

/// Strips the chroot `root_path` from a path received from the server; `root_path` itself becomes "/".
void removeRootPath(String & path, const String & root_path);

struct Request;
using RequestPtr = std::shared_ptr<Request>;
using Requests = std::vector<RequestPtr>;

struct Request
{
    Request() = default;
    Request(const Request &) = default;
    Request & operator=(const Request &) = default;
    virtual ~Request() = default;
    [[nodiscard]] virtual String getPath() const = 0;
    virtual void addRootPath(const String & /* root_path */) {}
    [[nodiscard]] virtual size_t bytesSize() const { return 0; }
};

struct Response;
using ResponsePtr = std::shared_ptr<Response>;
using Responses = std::vector<ResponsePtr>;
using ResponseCallback = std::function<void(const Response &)>;

struct Response
{
    Error error = Error::ZOK;
    int64_t zxid = 0;

    Response() = default;
    Response(const Response &) = default;
    Response & operator=(const Response &) = default;
    virtual ~Response() = default;
    virtual void removeRootPath(const String & /* root_path */) {}
    [[nodiscard]] virtual size_t bytesSize() const { return 0; }
};

struct WatchResponse : virtual Response
{
    int32_t type = 0;
    int32_t state = 0;
    String path;

    void removeRootPath(const String & root_path) override;

    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(type) + sizeof(state); }
};

using WatchCallback = std::function<void(const WatchResponse &)>;
using WatchCallbackPtr = std::shared_ptr<WatchCallback>;
using EventPtr = std::shared_ptr<Poco::Event>;
struct TestKeeperRequest;

struct WatchCallbackPtrOrEventPtr
{
private:
    friend class IKeeper;
    friend class ZooKeeper;
    friend class TestKeeper;
    friend struct TestKeeperRequest;

    WatchCallbackPtr callback;
    EventPtr event;
    /// The ProfileEvent incremented when this watch is triggered, identifying the subsystem that owns the callback.
    ProfileEvents::Event triggered_event = ProfileEvents::ZooKeeperWatchTriggeredOther;

    void operator()(const WatchResponse & response) const
    {
        if (callback)
            (*callback)(response);
        else if (event)
            event->set();
    }

public:
    WatchCallbackPtrOrEventPtr() = default;

    WatchCallbackPtrOrEventPtr(WatchCallbackPtr callback_) : callback(std::move(callback_)) {} // NOLINT(google-explicit-constructor)
    WatchCallbackPtrOrEventPtr(EventPtr event_) : event(std::move(event_)) {} // NOLINT(google-explicit-constructor)
    WatchCallbackPtrOrEventPtr(WatchCallbackPtr callback_, ProfileEvents::Event triggered_event_)
        : callback(std::move(callback_)), triggered_event(triggered_event_) {} // NOLINT(google-explicit-constructor)
    WatchCallbackPtrOrEventPtr(EventPtr event_, ProfileEvents::Event triggered_event_)
        : event(std::move(event_)), triggered_event(triggered_event_) {} // NOLINT(google-explicit-constructor)

    [[nodiscard]] ProfileEvents::Event getTriggeredEvent() const { return triggered_event; }
    void setTriggeredEvent(ProfileEvents::Event triggered_event_) { triggered_event = triggered_event_; }

    void invoke(const WatchResponse & response) const { (*this)(response); }

    WatchCallbackPtrOrEventPtr(WatchCallbackPtrOrEventPtr &&) = default;
    WatchCallbackPtrOrEventPtr(const WatchCallbackPtrOrEventPtr &) = default;
    WatchCallbackPtrOrEventPtr & operator=(WatchCallbackPtrOrEventPtr &&) = default;
    WatchCallbackPtrOrEventPtr & operator=(const WatchCallbackPtrOrEventPtr &) = default;

    explicit operator bool() const
    {
        return static_cast<bool>(event) || static_cast<bool>(callback);
    }

    bool operator==(const WatchCallbackPtrOrEventPtr & rhs) const
    {
        return std::tie(callback, event) == std::tie(rhs.callback, rhs.event);
    }

    [[nodiscard]] size_t hash() const
    {
        if (callback)
        {
            std::hash<Coordination::WatchCallbackPtr> hasher;
            return hasher(callback);
        }
        if (event)
        {
            std::hash<Coordination::EventPtr> hasher;
            return hasher(event);
        }
        return 0;
    }
};


struct SetACLRequest : virtual Request
{
    String path;
    ACLs acls;
    int32_t version = -1;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }
    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(version) + acls.size() * sizeof(ACL); }
};

struct SetACLResponse : virtual Response
{
    Stat stat;

    [[nodiscard]] size_t bytesSize() const override { return sizeof(Stat); }
};

struct GetACLRequest : virtual Request
{
    String path;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }
    [[nodiscard]] size_t bytesSize() const override { return path.size(); }
};

struct GetACLResponse : virtual Response
{
    ACLs acl;
    Stat stat;
    [[nodiscard]] size_t bytesSize() const override { return sizeof(Stat) + acl.size() * sizeof(ACL); }
};

struct CheckWatchRequest : virtual Request
{
    enum class CheckWatchType : int32_t
    {
        CHILDREN = 1,
        DATA = 2,
        ANY = 3,
        PERSISTENT = 4,
        PERSISTENT_RECURSIVE = 5
    };

    String path;
    CheckWatchType type{};

    [[nodiscard]] String getPath() const override { return path; }
    void addRootPath(const String & root_path) override { path = root_path; }

    [[nodiscard]] size_t bytesSize() const override
    {
        return path.size() + sizeof(type);
    }
};

struct CheckWatchResponse : virtual Response
{
};

struct RemoveWatchRequest : virtual Request
{
    String path;
    enum class WatchType : int32_t
    {
        CHILDREN = 1,
        DATA = 2,
        PERSISTENT = 4,
        PERSISTENTRECURSIVE = 5,
        ANY = 3
    } type{};

    [[nodiscard]] String getPath() const override { return path; }
    void addRootPath(const String & root_path) override { path = root_path; }

    [[nodiscard]] size_t bytesSize() const override
    {
        return path.size() + sizeof(type);
    }
};

struct RemoveWatchResponse : virtual Response
{
};

struct AddWatchRequest : virtual Request
{
    enum class AddWatchMode : int32_t
    {
        PERSISTENT = 0,
        PERSISTENT_RECURSIVE = 1,
    };

    String path;
    AddWatchMode mode{};

    [[nodiscard]] String getPath() const override { return path; }
    void addRootPath(const String & root_path) override { path = root_path; }

    [[nodiscard]] size_t bytesSize() const override
    {
        return path.size() + sizeof(mode);
    }
};

struct AddWatchResponse : virtual Response
{
};

struct SetWatchesRequest : virtual Request
{
    int64_t zxid{};
    std::vector<String> child_watches;
    std::vector<String> exist_watches;
    std::vector<String> data_watches;

    [[nodiscard]] String getPath() const override { return data_watches.empty() ? String{} : data_watches[0]; }
    void addRootPath(const String &) override {}
    [[nodiscard]] size_t bytesSize() const override
    {
        size_t result = sizeof(zxid);
        result += pathesSize(data_watches);
        result += pathesSize(exist_watches);
        result += pathesSize(child_watches);

        return result;
    }

protected:
    static size_t pathesSize(const std::vector<String> & paths)
    {
        size_t result = sizeof(Int32);
        for (const auto & elem : paths)
            result += sizeof(Int32) + elem.size();
        return result;
    }
};

struct SetWatchesResponse : virtual Response
{
};


struct SetWatches2Request : virtual SetWatchesRequest
{
    std::vector<String> persistent_watches;
    std::vector<String> persistent_recursive_watches;

    [[nodiscard]] String getPath() const override { return data_watches.empty() ? String{} : data_watches[0]; }
    void addRootPath(const String &) override {}
    [[nodiscard]] size_t bytesSize() const override
    {
        size_t result = SetWatchesRequest::bytesSize();
        result += pathesSize(persistent_watches);
        result += pathesSize(persistent_recursive_watches);
        return result;
    }
};

struct SetWatches2Response : virtual Response
{
};

struct CreateRequest : virtual Request
{
    String path;
    String data;
    bool is_ephemeral = false;
    bool is_sequential = false;
    bool is_container = false;
    ACLs acls;
    bool include_stats = false;
    bool include_ttl = false;
    int64_t ttl = 0;

    /// should it succeed if node already exists
    bool not_exists = false;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override
    {
        auto base_size = path.size() + data.size()
            + sizeof(is_ephemeral) + sizeof(is_sequential) + acls.size() * sizeof(ACL);
        if (include_ttl)
            base_size += sizeof(ttl);
        return base_size;
    }
};

struct CreateResponse : virtual Response
{
    String path_created;

    void removeRootPath(const String & root_path) override;

    [[nodiscard]] size_t bytesSize() const override { return path_created.size(); }
};

struct RemoveRequest : virtual Request
{
    String path;
    int32_t version = -1;
    bool try_remove = false;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(version); }
};

struct RemoveResponse : virtual Response
{
};

struct RemoveRecursiveRequest : virtual Request
{
    String path;

    /// strict limit for number of deleted nodes
    uint32_t remove_nodes_limit = 1;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(remove_nodes_limit); }
};

struct RemoveRecursiveResponse : virtual Response
{
};


struct ListRecursiveResponse : virtual Response
{
    std::vector<String> children;

    void removeRootPath(const String & root_path) override;

    [[nodiscard]] size_t bytesSize() const override
    {
        size_t result = 0;
        for (const auto & child : children)
            result += child.size();
        return result;
    }
};

struct ExistsRequest : virtual Request
{
    String path;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size(); }
};

struct ExistsResponse : virtual Response
{
    Stat stat;

    [[nodiscard]] size_t bytesSize() const override { return sizeof(Stat); }
};

struct GetRequest : virtual Request
{
    String path;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size(); }
};

struct GetResponse : virtual Response
{
    String data;
    Stat stat;

    [[nodiscard]] size_t bytesSize() const override { return data.size() + sizeof(stat); }
};

struct SetRequest : virtual Request
{
    String path;
    String data;
    int32_t version = -1;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size() + data.size() + sizeof(version); }
};

struct SetResponse : virtual Response
{
    Stat stat;

    [[nodiscard]] size_t bytesSize() const override { return sizeof(stat); }
};

/// Increments the value of a node by `delta` (by one by default) and returns the new value.
/// The value is a decimal number in the data of the node.
/// If the node does not exist, it is created as a persistent node, as if its value was 0 before: with the value `delta`.
/// So the request allocates `delta` consecutive numbers, the new value is the last of them, and the first number of a new node is 1.
///
/// The new value can be used by the requests that follow in the same multi request: if `placeholder` is not empty,
/// every occurrence of it in the paths and in the data of the following requests is replaced with the new value,
/// up to the next `IncrementRequest` that has a placeholder. For example, a node whose name contains the new value
/// can be created in the same transaction that allocates the value, so the values that are in use
/// are ordered in the same way as the transactions.
///
/// It is a request of ClickHouse Keeper, which closes the session of a request that it does not support:
/// check `KeeperFeatureFlag::INCREMENT` before sending it. The feature flag is not enabled by default: the request is written
/// to the log of Keeper, so it is enabled when all servers of the Keeper cluster have a version that can read it.
struct IncrementRequest : virtual Request
{
    /// The placeholder is not shorter than the longest value, so a replacement never makes a request longer.
    static constexpr size_t MIN_PLACEHOLDER_SIZE = 20;
    /// And it is a short string, so looking for it is cheap.
    static constexpr size_t MAX_PLACEHOLDER_SIZE = 256;

    String path;
    /// At least 1.
    int64_t delta = 1;
    String placeholder;
    /// The ACLs of the node if it is created.
    ACLs acls;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override
    {
        return path.size() + sizeof(delta) + placeholder.size() + acls.size() * sizeof(ACL);
    }
};

struct IncrementResponse : virtual Response
{
    int64_t value = 0;

    [[nodiscard]] size_t bytesSize() const override { return sizeof(value); }
};

enum class ListRequestType : uint8_t
{
    ALL,
    PERSISTENT_ONLY,
    EPHEMERAL_ONLY
};

enum class ListOptionsVersion : int32_t
{
    V1 = 1,
};

struct ListOptions
{
    ListRequestType filter = ListRequestType::ALL;
    bool with_stat = false;
    bool with_data = false;
    bool recursive = false;
    uint32_t max_results = 0;
    bool shuffle = false;

    void validate() const;
};

ListOptionsVersion requiredListOptionsVersion(const ListOptions & options);

struct ListRequest : virtual Request
{
    String path;

    /// FILTERED_LIST extension.
    std::optional<ListRequestType> list_request_type;

    /// LIST_WITH_STAT_AND_DATA extension.
    std::optional<bool> with_stat;
    std::optional<bool> with_data;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(list_request_type) + sizeof(with_stat) + sizeof(with_data); }
};

struct ListResponse : virtual Response
{
    std::vector<String> names;
    Stat stat;

    /// Optional fields for LIST_WITH_STAT_AND_DATA feature
    std::vector<Stat> stats;  /// Per-child stats (if requested via with_stat)
    std::vector<String> data; /// Per-child data (if requested via with_data)

    [[nodiscard]] size_t bytesSize() const override
    {
        size_t size = sizeof(stat);
        for (const auto & name : names)
            size += name.size();
        size += stats.size() * sizeof(Stat);
        for (const auto & child_data : data)
            size += child_data.size();
        return size;
    }
};

struct ListWithOptionsRequest : virtual Request
{
    String path;
    ListOptionsVersion options_version = ListOptionsVersion::V1;
    ListOptions options;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }
    [[nodiscard]] size_t bytesSize() const override
    {
        return path.size() + sizeof(options_version) + sizeof(options);
    }
};

struct ListWithOptionsResponse : virtual Response
{
    std::vector<String> names;
    Stat stat;
    std::vector<Stat> stats;
    std::vector<String> data;
    bool truncated = false;

    /// Decoder context copied from the matching request. It is not serialized.
    ListOptionsVersion expected_options_version = ListOptionsVersion::V1;
    bool expected_with_stat = false;
    bool expected_with_data = false;

    void removeRootPath(const String &) override {}
    [[nodiscard]] size_t bytesSize() const override;
};

struct ListRecursiveRequest : virtual ListRequest
{
    /// strict limit for number of listed nodes
    uint32_t children_nodes_limit = std::numeric_limits<uint32_t>::max();

    [[nodiscard]] size_t bytesSize() const override { return ListRequest::bytesSize() + sizeof(children_nodes_limit); }
};

struct CheckRequest : virtual Request
{
    String path;
    int32_t version = -1;

    /// should it check if a node DOES NOT exist
    bool not_exists = false;

    /// should it check node stat
    std::optional<Stat> stat_to_check;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size() + sizeof(version) + sizeof(stat_to_check); }
};

struct CheckResponse : virtual Response
{
};

struct SyncRequest : virtual Request
{
    String path;

    void addRootPath(const String & root_path) override;
    [[nodiscard]] String getPath() const override { return path; }

    [[nodiscard]] size_t bytesSize() const override { return path.size(); }
};

struct SyncResponse : virtual Response
{
    String path;

    [[nodiscard]] size_t bytesSize() const override { return path.size(); }
};

struct ReconfigRequest : virtual Request
{
    String joining;
    String leaving;
    String new_members;
    int32_t version{};

    [[nodiscard]] String getPath() const final { return String(keeper_config_path); }

    [[nodiscard]] size_t bytesSize() const final
    {
        return joining.size() + leaving.size() + new_members.size() + sizeof(version);
    }
};

struct ReconfigResponse : virtual Response
{
    String value;
    Stat stat;

    [[nodiscard]] size_t bytesSize() const override { return value.size() + sizeof(stat); }
};

template <typename T>
struct MultiRequest : virtual Request
{
    std::vector<T> requests;

    void addRootPath(const String & root_path) override
    {
        for (auto & request : requests)
            request->addRootPath(root_path);
    }

    [[nodiscard]] String getPath() const override { return {}; }

    [[nodiscard]] size_t bytesSize() const override
    {
        size_t size = 0;
        for (const auto & request : requests)
            size += request->bytesSize();
        return size;
    }
};

struct MultiResponse : virtual Response
{
    Responses responses;

    void removeRootPath(const String & root_path) override;

    [[nodiscard]] size_t bytesSize() const override
    {
        size_t size = 0;
        for (const auto & response : responses)
            size += response->bytesSize();
        return size;
    }
};

/// This response may be received only as an element of responses in MultiResponse.
struct ErrorResponse : virtual Response
{
};


using CreateCallback = std::function<void(const CreateResponse &)>;
using RemoveCallback = std::function<void(const RemoveResponse &)>;
using RemoveRecursiveCallback = std::function<void(const RemoveRecursiveResponse &)>;
using ExistsCallback = std::function<void(const ExistsResponse &)>;
using GetCallback = std::function<void(const GetResponse &)>;
using SetCallback = std::function<void(const SetResponse &)>;
using ListCallback = std::function<void(const ListResponse &)>;
using CheckCallback = std::function<void(const CheckResponse &)>;
using SyncCallback = std::function<void(const SyncResponse &)>;
using ReconfigCallback = std::function<void(const ReconfigResponse &)>;
using MultiCallback = std::function<void(const MultiResponse &)>;
using GetACLCallback = std::function<void(const GetACLResponse &)>;
using ListRecursiveCallback = std::function<void(const ListRecursiveResponse &)>;
using ListWithOptionsCallback = std::function<void(const ListWithOptionsResponse &)>;

/// For watches.
enum State
{
    EXPIRED_SESSION = -112,
    AUTH_FAILED = -113,
    CONNECTING = 1,
    ASSOCIATING = 2,
    CONNECTED = 3,
    READONLY = 5,
    NOTCONNECTED = 999
};

enum Event
{
    CREATED = 1,
    DELETED = 2,
    CHANGED = 3,
    CHILD = 4,
    SESSION = -1,
    NOTWATCHING = -2
};

class SimpleFaultInjection
{
public:
    SimpleFaultInjection(Float64 probability_before, Float64 probability_after_, const String & description_);
    ~SimpleFaultInjection() noexcept(false);

private:
    Float64 probability_after = 0;
    String description;
    int exceptions_level = 0;
};


/** Usage scenario:
  * - create an object and issue commands;
  * - you provide callbacks for your commands; callbacks are invoked in internal thread and must be cheap:
  *   for example, just signal a condvar / fulfill a promise.
  * - you also may provide callbacks for watches; they are also invoked in internal thread and must be cheap.
  * - whenever you receive exception with ZSESSIONEXPIRED code or method isExpired returns true,
  *   the ZooKeeper instance is no longer usable - you may only destroy it and probably create another.
  * - whenever session is expired or ZooKeeper instance is destroying, all callbacks are notified with special event.
  * - data for callbacks must be alive when ZooKeeper instance is alive, so try to avoid capturing references in callbacks, it's error-prone.
  */
class IKeeper
{
public:
    virtual ~IKeeper() = default;

    /// If expired, you can only destroy the object. All other methods will throw exception.
    virtual bool isExpired() const = 0;

    /// The event set when the session expires, for waiters that must also watch something else.
    virtual silk::FiberEvent & getExpiredEvent() = 0;

    /// Get the current connected node idx.
    virtual std::optional<int8_t> getConnectedNodeIdx() const = 0;

    /// Get the current connected host and port.
    virtual String getConnectedHostPort() const = 0;

    /// Get the xid of current connection.
    virtual int64_t getConnectionXid() const = 0;

    /// Useful to check owner of ephemeral node.
    virtual int64_t getSessionID() const = 0;

    virtual int64_t getLastZXIDSeen() const = 0;

    /// Returns the timestamp (in microseconds since `steady_clock` epoch) of the
    /// last data received from the server (any kind: response, heartbeat, or
    /// watch event). Used by progress-based timeout logic in sync wrappers.
    /// Returns 0 (epoch) by default, meaning implementations without progress
    /// tracking will fall back to plain timeout.
    virtual Int64 getLastReceivedTimestamp() const { return 0; }

    virtual UInt64 getLastReceivedCycles() const { return 0; }

    virtual String tryGetAvailabilityZone() { return ""; }

    using WatchCallbackCreator = std::function<WatchCallback()>;
    WatchCallbackPtrOrEventPtr createWatchFromRawCallback(const String & id, const WatchCallbackCreator & creator);

    /// If the method will throw an exception, callbacks won't be called.
    ///
    /// After the method is executed successfully, you must wait for callbacks
    ///  (don't destroy callback data before it will be called).
    /// TODO: The above line is the description of an error-prone interface. It's better
    ///  to replace callbacks with std::future results, so the caller shouldn't think about
    ///  lifetime of the callback data.
    ///
    /// All callbacks are executed sequentially (the execution of callbacks is serialized).
    ///
    /// If an exception is thrown inside the callback, the session will expire,
    ///  and all other callbacks will be called with "Session expired" error.

    virtual void create(
        const String & path,
        const String & data,
        bool is_ephemeral,
        bool is_sequential,
        const ACLs & acls,
        CreateCallback callback) = 0;

    virtual void remove(
        const String & path,
        int32_t version,
        RemoveCallback callback) = 0;

    virtual void removeRecursive(
        const String & path,
        uint32_t remove_nodes_limit,
        RemoveRecursiveCallback callback) = 0;

    virtual void listRecursive(
        const String & path,
        uint32_t get_children_recursive_nodes_limit,
        ListRecursiveCallback callback) = 0;

    virtual void listWithOptions(
        const String & path,
        const ListOptions & options,
        ListWithOptionsCallback callback,
        WatchCallbackPtrOrEventPtr watch) = 0;

    virtual void exists(
        const String & path,
        ExistsCallback callback,
        WatchCallbackPtrOrEventPtr watch) = 0;

    virtual void get(
        const String & path,
        GetCallback callback,
        WatchCallbackPtrOrEventPtr watch) = 0;

    virtual void set(
        const String & path,
        const String & data,
        int32_t version,
        SetCallback callback) = 0;

    virtual void list(
        const String & path,
        ListRequestType list_request_type,
        ListCallback callback,
        WatchCallbackPtrOrEventPtr watch,
        bool with_stat,
        bool with_data) = 0;

    virtual void check(
        const String & path,
        int32_t version,
        CheckCallback callback) = 0;

    virtual void sync(
        const String & path,
        SyncCallback callback) = 0;

    virtual void reconfig(
        std::string_view joining,
        std::string_view leaving,
        std::string_view new_members,
        int32_t version,
        ReconfigCallback callback) = 0;

    virtual void multi(
        std::span<const RequestPtr> requests,
        MultiCallback callback) = 0;

    virtual void multi(
        const Requests & requests,
        MultiCallback callback) = 0;

    virtual void getACL(const String & path, GetACLCallback  callback) = 0;

    virtual bool isFeatureEnabled(DB::KeeperFeatureFlag feature_flag) const = 0;

    virtual const DB::KeeperFeatureFlags * getKeeperFeatureFlags() const { return nullptr; }

    /// Expire session and finish all pending requests
    virtual void finalize(const String & reason) = 0;

    using WatchCallbacks = std::unordered_set<WatchCallbackPtrOrEventPtr>;
    using Watches = std::map<String /* path, relative of root_path */, WatchCallbacks>;

    struct WatchCreateInfo
    {
        std::chrono::system_clock::time_point create_time{};
        XID request_xid{0};
        OpNum op_num{OpNum::Error};
    };

    using WatchesSnapshot = std::unordered_map<String, std::vector<WatchCreateInfo>>;

protected:
    std::unordered_map<String, WatchCallbackPtrOrEventPtr> watches_by_id TSA_GUARDED_BY(watches_mutex);
    mutable std::mutex watches_mutex;
};

}

template <> struct fmt::formatter<Coordination::Error> : fmt::formatter<std::string_view>
{
    constexpr auto format(Coordination::Error code, auto & ctx) const
    {
        return formatter<string_view>::format(Coordination::errorMessage(code), ctx);
    }
};

template <> struct std::hash<Coordination::WatchCallbackPtrOrEventPtr>
{
    size_t operator()(const Coordination::WatchCallbackPtrOrEventPtr & self) const
    {
        return self.hash();
    }
};
