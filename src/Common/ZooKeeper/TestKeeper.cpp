#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/setThreadName.h>
#include <Common/StringUtils.h>
#include <Common/SipHash.h>

#include <base/types.h>

#include <algorithm>
#include <functional>
#include <ranges>
#include <string_view>

#ifdef ZOOKEEPER_IMPL
#  error "TestKeeper must not use ZooKeeper implementation"
#endif

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace Coordination
{

static String parentPath(const String & path)
{
    auto rslash_pos = path.rfind('/');
    if (rslash_pos > 0)
        return path.substr(0, rslash_pos);
    return "/";
}

static String baseName(const String & path)
{
    auto rslash_pos = path.rfind('/');
    return path.substr(rslash_pos + 1);
}

/// Descendants of `path` are exactly the keys starting with this prefix, contiguous in `TestKeeper::Container`.
/// Siblings like `path-1` sort between `path` and its descendants, so a subtree scan starts at the prefix.
static String descendantsPrefix(const String & path)
{
    return path == "/" ? path : path + "/";
}

static bool passesFilter(ListRequestType filter, bool is_ephemeral)
{
    return filter != (is_ephemeral ? ListRequestType::PERSISTENT_ONLY : ListRequestType::EPHEMERAL_ONLY);
}


using Undo = std::function<void()>;


struct TestKeeperRequest : virtual Request
{
    [[nodiscard]] virtual ResponsePtr createResponse() const = 0;
    virtual std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const = 0;
    virtual void processWatches(
        TestKeeper::Watches & /*watches*/,
        TestKeeper::Watches & /*list_watches*/,
        TestKeeper::ListWithDataWatches & /*list_with_data_watches*/) const
    {
    }

    /// Cleared by `process` of a write that succeeds without a change, so a `multi` triggers no watches for it.
    mutable bool changed = true;

    /// `event` is what happened to `path`: CREATED, DELETED or CHANGED.
    static void processWatchesImpl(
        const String & path,
        TestKeeper::Watches & watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches,
        Event event,
        bool is_ephemeral = false);
};


void TestKeeperRequest::processWatchesImpl(
    const String & path,
    TestKeeper::Watches & watches,
    TestKeeper::Watches & list_watches,
    TestKeeper::ListWithDataWatches & list_with_data_watches,
    Event event,
    bool is_ephemeral)
{
    {
        WatchResponse watch_response;
        watch_response.type = event;
        watch_response.state = CONNECTED;
        watch_response.path = path;

        auto it = watches.find(watch_response.path);
        if (it != watches.end())
        {
            for (const auto & event_or_callback : it->second)
            {
                if (event_or_callback)
                    event_or_callback(watch_response);
            }

            watches.erase(it);
        }
    }

    auto trigger_list_watches = [&](const String & watch_path, Event list_event)
    {
        WatchResponse watch_list_response;
        watch_list_response.type = list_event;
        watch_list_response.state = CONNECTED;
        watch_list_response.path = watch_path;

        TestKeeper::WatchCallbacks callbacks;
        if (auto it = list_watches.find(watch_path); it != list_watches.end())
        {
            callbacks = std::move(it->second);
            list_watches.erase(it);
        }
        if (auto it = list_with_data_watches.find(watch_path); it != list_with_data_watches.end())
        {
            callbacks.merge(it->second.callbacks);
            list_with_data_watches.erase(it);
        }

        for (const auto & event_or_callback : callbacks)
        {
            if (event_or_callback)
                event_or_callback(watch_list_response);
        }
    };

    if (event == DELETED)
        trigger_list_watches(path, DELETED);

    /// Keeper keeps one children watch per session and path, and fires it on a child's data change only if it was
    /// set by a list request with children stats or data whose filter passes the child.
    const String parent_path = parentPath(path);
    const auto with_data_it = list_with_data_watches.find(parent_path);
    const bool fires_on_change
        = with_data_it != list_with_data_watches.end() && passesFilter(with_data_it->second.filter, is_ephemeral);
    if (path != "/" && (event != CHANGED || fires_on_change))
        trigger_list_watches(parent_path, CHILD);
}


struct TestKeeperCreateRequest final : CreateRequest, TestKeeperRequest
{
    TestKeeperCreateRequest() = default;
    explicit TestKeeperCreateRequest(const CreateRequest & base) : CreateRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;

    void processWatches(
        TestKeeper::Watches & node_watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches) const override
    {
        processWatchesImpl(getPath(), node_watches, list_watches, list_with_data_watches, CREATED);
    }
};

struct TestKeeperRemoveRequest final : RemoveRequest, TestKeeperRequest
{
    TestKeeperRemoveRequest() = default;
    explicit TestKeeperRemoveRequest(const RemoveRequest & base) : RemoveRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;

    void processWatches(
        TestKeeper::Watches & node_watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches) const override
    {
        processWatchesImpl(getPath(), node_watches, list_watches, list_with_data_watches, DELETED);
    }
};

struct TestKeeperRemoveRecursiveRequest final : RemoveRecursiveRequest, TestKeeperRequest
{
    TestKeeperRemoveRecursiveRequest() = default;
    explicit TestKeeperRemoveRecursiveRequest(const RemoveRecursiveRequest & base) : RemoveRecursiveRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;

    void processWatches(
        TestKeeper::Watches & node_watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches) const override
    {
        /// Sorted, so every node comes after its parent; Keeper removes a child before its parent.
        for (const auto & removed_path : removed_paths | std::views::reverse)
            processWatchesImpl(removed_path, node_watches, list_watches, list_with_data_watches, DELETED);
    }

    mutable std::vector<String> removed_paths;
};

struct TestKeeperListRecursiveRequest final : ListRecursiveRequest, TestKeeperRequest
{
    TestKeeperListRecursiveRequest() = default;
    explicit TestKeeperListRecursiveRequest(const ListRecursiveRequest & base) : ListRecursiveRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperListWithOptionsRequest final : ListWithOptionsRequest, TestKeeperRequest
{
    TestKeeperListWithOptionsRequest() = default;
    explicit TestKeeperListWithOptionsRequest(const ListWithOptionsRequest & base) : ListWithOptionsRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperExistsRequest final : ExistsRequest, TestKeeperRequest
{
    TestKeeperExistsRequest() = default;
    explicit TestKeeperExistsRequest(const ExistsRequest & base) : ExistsRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperGetRequest final : GetRequest, TestKeeperRequest
{
    TestKeeperGetRequest() = default;
    explicit TestKeeperGetRequest(const GetRequest & base) : GetRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperSetRequest final : SetRequest, TestKeeperRequest
{
    TestKeeperSetRequest() = default;
    explicit TestKeeperSetRequest(const SetRequest & base) : SetRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;

    void processWatches(
        TestKeeper::Watches & node_watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches) const override
    {
        processWatchesImpl(getPath(), node_watches, list_watches, list_with_data_watches, CHANGED, is_ephemeral);
    }

    mutable bool is_ephemeral = false;
};

struct TestKeeperListRequest : ListRequest, TestKeeperRequest
{
    TestKeeperListRequest() = default;
    explicit TestKeeperListRequest(const ListRequest & base) : ListRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperCheckRequest final : CheckRequest, TestKeeperRequest
{
    TestKeeperCheckRequest() = default;
    explicit TestKeeperCheckRequest(const CheckRequest & base) : CheckRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperSyncRequest final : SyncRequest, TestKeeperRequest
{
    TestKeeperSyncRequest() = default;
    explicit TestKeeperSyncRequest(const SyncRequest & base) : SyncRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperReconfigRequest final : ReconfigRequest, TestKeeperRequest
{
    TestKeeperReconfigRequest() = default;
    explicit TestKeeperReconfigRequest(const ReconfigRequest & base) : ReconfigRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperGetACLRequest final : GetACLRequest, TestKeeperRequest
{
    TestKeeperGetACLRequest() = default;
    explicit TestKeeperGetACLRequest(const GetACLRequest & base) : GetACLRequest(base) {}
    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
};

struct TestKeeperMultiRequest final : MultiRequest<RequestPtr>, TestKeeperRequest
{
    std::optional<bool> is_multi_read = std::nullopt;
    void validateOrSpecifyRequestType(bool is_read)
    {
        if (!is_multi_read)
            is_multi_read = is_read;

        chassert(is_multi_read.value() == is_read);
    }

    explicit TestKeeperMultiRequest(const Requests & generic_requests)
        : TestKeeperMultiRequest(std::span(generic_requests))
    {}

    explicit TestKeeperMultiRequest(std::span<const RequestPtr> generic_requests)
    {
        requests.reserve(generic_requests.size());

        for (const auto & generic_request : generic_requests)
        {
            if (const auto * concrete_request_create = dynamic_cast<const CreateRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/false);
                requests.push_back(std::make_shared<TestKeeperCreateRequest>(*concrete_request_create));
            }
            else if (const auto * concrete_request_remove = dynamic_cast<const RemoveRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/false);
                requests.push_back(std::make_shared<TestKeeperRemoveRequest>(*concrete_request_remove));
            }
            else if (const auto * concrete_request_remove_recursive = dynamic_cast<const RemoveRecursiveRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/false);
                requests.push_back(std::make_shared<TestKeeperRemoveRecursiveRequest>(*concrete_request_remove_recursive));
            }
            else if (const auto * concrete_request_set = dynamic_cast<const SetRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/false);
                requests.push_back(std::make_shared<TestKeeperSetRequest>(*concrete_request_set));
            }
            else if (const auto * concrete_request_check = dynamic_cast<const CheckRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/false);
                requests.push_back(std::make_shared<TestKeeperCheckRequest>(*concrete_request_check));
            }
            else if (const auto * concrete_request_get = dynamic_cast<const GetRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/true);
                requests.push_back(std::make_shared<TestKeeperGetRequest>(*concrete_request_get));
            }
            else if (const auto * concrete_request_list_recursive = dynamic_cast<const ListRecursiveRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/true);
                requests.push_back(std::make_shared<TestKeeperListRecursiveRequest>(*concrete_request_list_recursive));
            }
            else if (const auto * concrete_request_list_with_options = dynamic_cast<const ListWithOptionsRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/true);
                requests.push_back(std::make_shared<TestKeeperListWithOptionsRequest>(*concrete_request_list_with_options));
            }
            else if (const auto * concrete_request_list = dynamic_cast<const ListRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/true);
                requests.push_back(std::make_shared<TestKeeperListRequest>(*concrete_request_list));
            }
            else if (const auto * concrete_request_exists = dynamic_cast<const ExistsRequest *>(generic_request.get()))
            {
                validateOrSpecifyRequestType(/*is_read=*/true);
                requests.push_back(std::make_shared<TestKeeperExistsRequest>(*concrete_request_exists));
            }
            else
                throw Exception::fromMessage(Error::ZBADARGUMENTS, "Illegal command as part of multi ZooKeeper request");
        }
    }

    void processWatches(
        TestKeeper::Watches & node_watches,
        TestKeeper::Watches & list_watches,
        TestKeeper::ListWithDataWatches & list_with_data_watches) const override
    {
        for (const auto & generic_request : requests)
        {
            const auto & request = dynamic_cast<const TestKeeperRequest &>(*generic_request);
            if (request.changed)
                request.processWatches(node_watches, list_watches, list_with_data_watches);
        }
    }

    [[nodiscard]] ResponsePtr createResponse() const override;
    std::pair<ResponsePtr, Undo> process(TestKeeper::Container & container, int64_t zxid) const override;
    std::pair<ResponsePtr, Undo> processMultiWrite(TestKeeper::Container & container, int64_t zxid) const;
    std::pair<ResponsePtr, Undo> processMultiRead(TestKeeper::Container & container, int64_t zxid) const;
};


std::pair<ResponsePtr, Undo> TestKeeperCreateRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    CreateResponse response;
    response.zxid = zxid;
    Undo undo;

    if (container.contains(path))
    {
        if (not_exists)
            response.error = Error::ZOK;
        else
            response.error = Error::ZNODEEXISTS;
    }
    else
    {
        auto it = container.find(parentPath(path));

        if (it == container.end())
        {
            response.error = Error::ZNONODE;
        }
        else if (it->second.is_ephemeral)
        {
            response.error = Error::ZNOCHILDRENFOREPHEMERALS;
        }
        else
        {
            TestKeeper::Node created_node;
            created_node.seq_num = 0;
            created_node.stat.czxid = zxid;
            created_node.stat.mzxid = zxid;
            created_node.stat.ctime = std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1);
            created_node.stat.mtime = created_node.stat.ctime;
            created_node.stat.numChildren = 0;
            created_node.stat.dataLength = static_cast<int>(data.length());
            created_node.stat.ephemeralOwner = is_ephemeral ? 1 : 0;
            created_node.data = data;
            created_node.is_ephemeral = is_ephemeral;
            created_node.is_sequental = is_sequential;
            created_node.is_ttl = include_ttl;
            created_node.ttl = include_ttl ? ttl : 0;
            std::string path_created = path;

            if (is_sequential)
                path_created += fmt::format("{:0>10}", it->second.seq_num);

            /// Increment sequential number even if node is not sequential
            ++it->second.seq_num;

            response.path_created = path_created;
            container.emplace(path_created, std::move(created_node));

            undo = [&container, path_created, parent_path = it->first]
            {
                container.erase(path_created);
                auto & undo_parent = container.at(parent_path);
                --undo_parent.stat.cversion;
                --undo_parent.stat.numChildren;
                --undo_parent.seq_num;
            };

            ++it->second.stat.cversion;
            ++it->second.stat.numChildren;

            response.error = Error::ZOK;
        }
    }

    changed = static_cast<bool>(undo);
    return { std::make_shared<CreateResponse>(response), undo };
}

std::pair<ResponsePtr, Undo> TestKeeperRemoveRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    RemoveResponse response;
    response.zxid = zxid;
    Undo undo;

    auto it = container.find(path);
    if (it == container.end())
    {
        if (!try_remove)
            response.error = Error::ZNONODE;
    }
    else if (version != -1 && version != it->second.stat.version)
    {
        if (!try_remove)
            response.error = Error::ZBADVERSION;
    }
    else if (it->second.stat.numChildren)
    {
        if (!try_remove)
            response.error = Error::ZNOTEMPTY;
    }
    else
    {
        auto prev_node = it->second;
        container.erase(it);
        auto & parent = container.at(parentPath(path));
        --parent.stat.numChildren;
        ++parent.stat.cversion;
        response.error = Error::ZOK;

        undo = [prev_node, &container, path = path]
        {
            container.emplace(path, prev_node);
            auto & undo_parent = container.at(parentPath(path));
            ++undo_parent.stat.numChildren;
            --undo_parent.stat.cversion;
        };
    }

    changed = static_cast<bool>(undo);
    return { std::make_shared<RemoveResponse>(response), undo };
}

std::pair<ResponsePtr, Undo> TestKeeperRemoveRecursiveRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    RemoveRecursiveResponse response;
    response.zxid = zxid;
    Undo undo;

    auto root_it = container.find(path);
    if (root_it == container.end())
        return { std::make_shared<RemoveRecursiveResponse>(response), undo };

    std::vector<std::pair<std::string, Coordination::TestKeeper::Node>> removed_nodes;
    removed_nodes.emplace_back(root_it->first, root_it->second);

    const String prefix = descendantsPrefix(path);
    for (auto it = container.upper_bound(prefix); it != container.end() && it->first.starts_with(prefix); ++it)
        removed_nodes.emplace_back(it->first, it->second);

    if (removed_nodes.size() > remove_nodes_limit)
    {
        response.error = Error::ZNOTEMPTY;
        return { std::make_shared<RemoveRecursiveResponse>(response), undo };
    }

    auto & parent = container.at(parentPath(path));
    --parent.stat.numChildren;
    ++parent.stat.cversion;

    for (const auto & [child_path, child_node] : removed_nodes)
    {
        auto child_it = container.find(child_path);
        chassert(child_it != container.end());
        container.erase(child_it);
        removed_paths.push_back(child_path);
    }

    response.error = Error::ZOK;
    undo = [&container, dead = std::move(removed_nodes), root_path = path]()
    {
        for (auto && [child_path, child_node] : dead)
            container.emplace(child_path, child_node);

        auto & undo_parent = container.at(parentPath(root_path));
        ++undo_parent.stat.numChildren;
        --undo_parent.stat.cversion;
    };

    return { std::make_shared<RemoveRecursiveResponse>(response), undo };
}

std::pair<ResponsePtr, Undo> TestKeeperExistsRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    ExistsResponse response;
    response.zxid = zxid;

    auto it = container.find(path);
    if (it != container.end())
    {
        response.stat = it->second.stat;
        response.error = Error::ZOK;
    }
    else
    {
        response.error = Error::ZNONODE;
    }

    return { std::make_shared<ExistsResponse>(response), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperGetRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    GetResponse response;
    response.zxid = zxid;

    auto it = container.find(path);
    if (it == container.end())
    {
        response.error = Error::ZNONODE;
    }
    else
    {
        response.stat = it->second.stat;
        response.data = it->second.data;
        response.error = Error::ZOK;
    }

    return { std::make_shared<GetResponse>(response), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperListRecursiveRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    ListRecursiveResponse response;
    response.zxid = zxid;

    auto it = container.find(path);
    if (it == container.end())
    {
        response.error = Error::ZNONODE;
        return { std::make_shared<ListRecursiveResponse>(response), {} };
    }

    const auto path_with_slash = descendantsPrefix(path);
    std::vector<String> children;
    for (auto child_it = container.upper_bound(path_with_slash); child_it != container.end(); ++child_it)
    {
        if (!child_it->first.starts_with(path_with_slash) || children.size() >= children_nodes_limit)
            break;
        children.push_back(child_it->first);
    }

    response.children = std::move(children);
    response.error = Error::ZOK;
    return { std::make_shared<ListRecursiveResponse>(response), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperListWithOptionsRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    ListWithOptionsResponse response;
    response.zxid = zxid;
    response.expected_with_stat = options.with_stat;
    response.expected_with_data = options.with_data;

    if (path.empty() || path[0] != '/')
    {
        response.error = Error::ZMARSHALLINGERROR;
        return { std::make_shared<ListWithOptionsResponse>(response), {} };
    }

    try
    {
        options.validate();
    }
    catch (const Exception &)
    {
        response.error = Error::ZBADARGUMENTS;
        return { std::make_shared<ListWithOptionsResponse>(response), {} };
    }

    if (options.paginates() && (options.shuffle || options.recursive))
    {
        response.error = Error::ZBADARGUMENTS;
        return { std::make_shared<ListWithOptionsResponse>(response), {} };
    }
    const auto root = container.find(path);
    if (root == container.end())
    {
        response.error = Error::ZNONODE;
        return { std::make_shared<ListWithOptionsResponse>(response), {} };
    }

    response.stat = root->second.stat;
    const String prefix = descendantsPrefix(path);
    std::vector<TestKeeper::Container::const_iterator> candidates;
    const bool lexicographic = options.paginates();
    const std::string_view start_after = options.startAfter();
    bool limit_reached = false;
    for (auto it = container.upper_bound(prefix); it != container.end() && it->first.starts_with(prefix); ++it)
    {
        if (!options.recursive && parentPath(it->first) != path)
            continue;

        if (!passesFilter(options.filter, it->second.stat.ephemeralOwner != 0))
            continue;

        if (!options.shuffle && !lexicographic)
        {
            /// One additional matching candidate is enough to determine truncation.
            if (options.max_results != 0 && candidates.size() >= options.max_results)
            {
                limit_reached = true;
                break;
            }
        }

        candidates.push_back(it);
    }
    if (options.shuffle)
    {
        std::ranges::sort(candidates, [&](const auto & lhs, const auto & rhs)
        {
            const std::string_view lhs_relative{lhs->first.data() + prefix.size(), lhs->first.size() - prefix.size()};
            const std::string_view rhs_relative{rhs->first.data() + prefix.size(), rhs->first.size() - prefix.size()};
            const UInt64 lhs_rank = sipHash64Keyed(0, static_cast<UInt64>(zxid), lhs_relative.data(), lhs_relative.size());
            const UInt64 rhs_rank = sipHash64Keyed(0, static_cast<UInt64>(zxid), rhs_relative.data(), rhs_relative.size());
            return std::pair{lhs_rank, lhs_relative} < std::pair{rhs_rank, rhs_relative};
        });
    }
    else if (lexicographic)
    {
        std::ranges::sort(candidates, [&](const auto & lhs, const auto & rhs)
        {
            return lhs->first.substr(prefix.size()) < rhs->first.substr(prefix.size());
        });
    }

    for (const auto & it : candidates)
    {
        const String relative = it->first.substr(prefix.size());
        if (!start_after.empty() && relative <= start_after)
            continue;

        if (options.max_results != 0 && response.names.size() >= options.max_results)
        {
            response.truncated = true;
            break;
        }

        response.names.emplace_back(relative);
        if (options.with_stat)
            response.stats.emplace_back(it->second.stat);
        if (options.with_data)
            response.data.emplace_back(it->second.data);
    }

    response.truncated = response.truncated || limit_reached;
    response.error = Error::ZOK;
    return { std::make_shared<ListWithOptionsResponse>(response), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperSetRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    SetResponse response;
    response.zxid = zxid;
    Undo undo;

    auto it = container.find(path);
    if (it == container.end())
    {
        response.error = Error::ZNONODE;
    }
    else if (version == -1 || version == it->second.stat.version)
    {
        auto prev_node = it->second;
        is_ephemeral = it->second.stat.ephemeralOwner != 0;

        it->second.data = data;
        ++it->second.stat.version;
        it->second.stat.mzxid = zxid;
        it->second.stat.mtime = std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1);
        it->second.data = data;
        ++container.at(parentPath(path)).stat.cversion;
        response.stat = it->second.stat;
        response.error = Error::ZOK;

        undo = [prev_node, &container, path = path]
        {
            container.at(path) = prev_node;
            --container.at(parentPath(path)).stat.cversion;
        };
    }
    else
    {
        response.error = Error::ZBADVERSION;
    }

    return { std::make_shared<SetResponse>(response), undo };
}

std::pair<ResponsePtr, Undo> TestKeeperListRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    ListResponse response;
    response.zxid = zxid;

    auto it = container.find(path);
    if (it == container.end())
    {
        response.error = Error::ZNONODE;
    }
    else
    {
        auto path_prefix = path;
        if (path_prefix.empty())
            throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Logical error: path cannot be empty");

        if (path_prefix.back() != '/')
            path_prefix += '/';

        /// Fairly inefficient.
        for (auto child_it = container.upper_bound(path_prefix);
             child_it != container.end() && startsWith(child_it->first, path_prefix);
            ++child_it)
        {
            using enum ListRequestType;
            if (parentPath(child_it->first) == path)
            {
                const bool should_return = passesFilter(list_request_type.value_or(ALL), child_it->second.stat.ephemeralOwner != 0);

                if (should_return)
                {
                    response.names.emplace_back(baseName(child_it->first));

                    if (with_data.value_or(false))
                        response.data.emplace_back(child_it->second.data);

                    if (with_stat.value_or(false))
                        response.stats.emplace_back(child_it->second.stat);
                }
            }
        }

        response.stat = it->second.stat;
        response.error = Error::ZOK;
    }

    return { std::make_shared<ListResponse>(response), {} };
}

static bool checkNodeStat(const Coordination::Stat & verifiable, const Coordination::Stat & validator)
{
    if (validator.czxid != -1 && validator.czxid != verifiable.czxid)
        return false;
    else if (validator.mzxid != -1 && validator.mzxid != verifiable.mzxid)
        return false;
    else if (validator.ctime != -1 && validator.ctime != verifiable.ctime)
        return false;
    else if (validator.mtime != -1 && validator.mtime != verifiable.mtime)
        return false;
    else if (validator.version != -1 && validator.version != verifiable.version)
        return false;
    else if (validator.cversion != -1 && validator.cversion != verifiable.cversion)
        return false;
    else if (validator.aversion != -1 && validator.aversion != verifiable.aversion)
        return false;
    else if (validator.ephemeralOwner != -1 && validator.ephemeralOwner != verifiable.ephemeralOwner)
        return false;
    else if (validator.dataLength != -1 && validator.dataLength != verifiable.dataLength)
        return false;
    else if (validator.numChildren != -1 && validator.numChildren != verifiable.numChildren)
        return false;
    else if (validator.pzxid != -1 && validator.pzxid != verifiable.pzxid)
        return false;

    return true;
}

std::pair<ResponsePtr, Undo> TestKeeperCheckRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    CheckResponse response;
    response.zxid = zxid;
    auto it = container.find(path);

    if (not_exists)
    {
        if (it != container.end() && (version == -1 || version == it->second.stat.version))
            response.error = Error::ZNODEEXISTS;
        else
            response.error = Error::ZOK;
    }
    else
    {
        if (it == container.end())
            response.error = Error::ZNONODE;
        else if (version != -1 && version != it->second.stat.version)
            response.error = Error::ZBADVERSION;
        else if (stat_to_check && !checkNodeStat(it->second.stat, stat_to_check.value()))
            response.error = Error::ZBADVERSION;
        else
            response.error = Error::ZOK;
    }

    return { std::make_shared<CheckResponse>(response), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperSyncRequest::process(TestKeeper::Container & /*container*/, int64_t zxid) const
{
    SyncResponse response;
    response.path = path;
    response.zxid = zxid;

    return { std::make_shared<SyncResponse>(std::move(response)), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperReconfigRequest::process(TestKeeper::Container &, int64_t) const
{
    // In TestKeeper we assume data is stored on one server, so this is a dummy implementation to
    // satisfy IKeeper interface.
    // We can't even check the validity of input data, neither can we create the /keeper/config znode
    // as we don't know the id of current "server".
    ReconfigResponse response;
    response.error = Error::ZOK;
    return { std::make_shared<ReconfigResponse>(std::move(response)), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperGetACLRequest::process(TestKeeper::Container & /*container*/, int64_t zxid) const
{
    GetACLResponse response;
    response.acl = {};
    response.zxid = zxid;

    return { std::make_shared<GetACLResponse>(std::move(response)), {} };
}

std::pair<ResponsePtr, Undo> TestKeeperMultiRequest::process(TestKeeper::Container & container, int64_t zxid) const
{
    if (is_multi_read.has_value() && is_multi_read.value())
        return processMultiRead(container, zxid);
    else
        return processMultiWrite(container, zxid);
}

std::pair<ResponsePtr, Undo> TestKeeperMultiRequest::processMultiWrite(TestKeeper::Container & container, int64_t zxid) const
{
    MultiResponse response;
    response.zxid = zxid;
    response.responses.reserve(requests.size());
    std::vector<Undo> undo_actions;

    try
    {
        auto request_it = requests.begin();
        response.error = Error::ZOK;
        while (request_it != requests.end())
        {
            const TestKeeperRequest & concrete_request = dynamic_cast<const TestKeeperRequest &>(**request_it);
            ++request_it;
            auto [ cur_response, undo_action ] = concrete_request.process(container, zxid);
            response.responses.emplace_back(cur_response);
            if (cur_response->error != Error::ZOK)
            {
                response.error = cur_response->error;
                break;
            }

            undo_actions.emplace_back(std::move(undo_action));
        }

        if (response.error != Error::ZOK)
        {
            for (auto it = undo_actions.rbegin(); it != undo_actions.rend(); ++it)
                if (*it)
                    (*it)();

            while (request_it != requests.end())
            {
                const TestKeeperRequest & concrete_request = dynamic_cast<const TestKeeperRequest &>(**request_it);
                ++request_it;
                response.responses.emplace_back(concrete_request.createResponse());
                response.responses.back()->error = Error::ZRUNTIMEINCONSISTENCY;
            }
        }

        return { std::make_shared<MultiResponse>(response), {} };
    }
    catch (...)
    {
        for (auto it = undo_actions.rbegin(); it != undo_actions.rend(); ++it)
            if (*it)
                (*it)();
        throw;
    }
}

std::pair<ResponsePtr, Undo> TestKeeperMultiRequest::processMultiRead(TestKeeper::Container & container, int64_t zxid) const
{
    MultiResponse response;
    response.zxid = zxid;
    response.error = Error::ZOK;
    response.responses.reserve(requests.size());

    for (const auto & request : requests)
    {
        const TestKeeperRequest & concrete_request = dynamic_cast<const TestKeeperRequest &>(*request);
        auto [ cur_response, _ ] = concrete_request.process(container, zxid);

        response.responses.emplace_back(cur_response);

        /// Set error for the whole transaction.
        if (response.error == Error::ZOK && cur_response->error != Error::ZOK)
            response.error = cur_response->error;
    }

    return { std::make_shared<MultiResponse>(response), {} };
}

ResponsePtr TestKeeperCreateRequest::createResponse() const { return std::make_shared<CreateResponse>(); }
ResponsePtr TestKeeperRemoveRequest::createResponse() const { return std::make_shared<RemoveResponse>(); }
ResponsePtr TestKeeperRemoveRecursiveRequest::createResponse() const { return std::make_shared<RemoveRecursiveResponse>(); }
ResponsePtr TestKeeperExistsRequest::createResponse() const { return std::make_shared<ExistsResponse>(); }
ResponsePtr TestKeeperGetRequest::createResponse() const { return std::make_shared<GetResponse>(); }
ResponsePtr TestKeeperSetRequest::createResponse() const { return std::make_shared<SetResponse>(); }
ResponsePtr TestKeeperListRequest::createResponse() const { return std::make_shared<ListResponse>(); }
ResponsePtr TestKeeperCheckRequest::createResponse() const { return std::make_shared<CheckResponse>(); }
ResponsePtr TestKeeperSyncRequest::createResponse() const { return std::make_shared<SyncResponse>(); }
ResponsePtr TestKeeperReconfigRequest::createResponse() const { return std::make_shared<ReconfigResponse>(); }
ResponsePtr TestKeeperGetACLRequest::createResponse() const { return std::make_shared<GetACLResponse>(); }
ResponsePtr TestKeeperListRecursiveRequest::createResponse() const { return std::make_shared<ListRecursiveResponse>(); }
ResponsePtr TestKeeperListWithOptionsRequest::createResponse() const { return std::make_shared<ListWithOptionsResponse>(); }

ResponsePtr TestKeeperMultiRequest::createResponse() const
{
    auto response = std::make_shared<MultiResponse>();
    response->responses.reserve(requests.size());
    for (const auto & request : requests)
        response->responses.push_back(dynamic_cast<const TestKeeperRequest &>(*request).createResponse());
    return response;
}


TestKeeper::TestKeeper(const zkutil::ZooKeeperArgs & args_)
    : args(args_)
{
    container.emplace("/", Node());

    if (!args.chroot.empty())
    {
        if (args.chroot.back() == '/')
            args.chroot.pop_back();
    }

    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::FILTERED_LIST);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::MULTI_READ);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::CHECK_NOT_EXISTS);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::REMOVE_RECURSIVE);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::GET_CHILDREN_RECURSIVE);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::CHECK_STAT);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::TRY_REMOVE);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::LIST_WITH_STAT_AND_DATA);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::LIST_WITH_OPTIONS);
    keeper_feature_flags.enableFeatureFlag(KeeperFeatureFlag::LIST_WITH_OPTIONS_V2);

    processing_thread = ThreadFromGlobalPool([this] { processingThread(); });
}


TestKeeper::~TestKeeper()
{
    try
    {
        finalize(__PRETTY_FUNCTION__);
        if (processing_thread.joinable())
            processing_thread.join();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


void TestKeeper::processingThread()
{
    setThreadName(ThreadName::TEST_KEEPER_PROC);

    try
    {
        while (!expired)
        {
            clearExpiredTTLNodes();

            RequestInfo info;

            UInt64 max_wait = static_cast<UInt64>(args.operation_timeout_ms);
            if (requests_queue.tryPop(info, max_wait))
            {
                if (expired)
                {
                    exprireRequest(std::move(info));
                    break;
                }

                ++zxid;

                info.request->addRootPath(args.chroot);
                auto [response, _] = info.request->process(container, zxid);

                if (info.watch)
                {
                    /// To be compatible with real ZooKeeper we add watch if request was successful (i.e. node exists)
                    /// or if it was exists request which allows to add watches for non existing nodes.
                    if (response->error == Error::ZOK)
                    {
                        const auto with_data_filter = [&]() -> std::optional<ListRequestType>
                        {
                            if (const auto * list = dynamic_cast<const ListRequest *>(info.request.get());
                                list && (list->with_stat.value_or(false) || list->with_data.value_or(false)))
                                return list->list_request_type.value_or(ListRequestType::ALL);
                            if (const auto * list = dynamic_cast<const ListWithOptionsRequest *>(info.request.get());
                                list && (list->options.with_stat || list->options.with_data))
                                return list->options.filter;
                            return std::nullopt;
                        }();

                        if (with_data_filter)
                        {
                            auto & watch = list_with_data_watches
                                .try_emplace(info.request->getPath(), ListWithDataWatch{.callbacks = {}, .filter = *with_data_filter})
                                .first->second;
                            if (watch.filter != *with_data_filter)
                                watch.filter = ListRequestType::ALL;
                            watch.callbacks.insert(info.watch);
                        }
                        else
                        {
                            const bool is_list = dynamic_cast<const ListRequest *>(info.request.get())
                                || dynamic_cast<const ListWithOptionsRequest *>(info.request.get());
                            (is_list ? list_watches : watches)[info.request->getPath()].insert(info.watch);
                        }
                    }
                    else if (response->error == Error::ZNONODE && dynamic_cast<const ExistsRequest *>(info.request.get()))
                    {
                        watches[info.request->getPath()].insert(info.watch);
                    }
                }

                if (response->error == Error::ZOK)
                    info.request->processWatches(watches, list_watches, list_with_data_watches);

                response->removeRootPath(args.chroot);
                if (info.callback)
                    info.callback(*response);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        finalize(__PRETTY_FUNCTION__);
    }
}

void TestKeeper::clearExpiredTTLNodes()
{
    const int64_t now_ms = std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1);

    /// This is called on every iteration of the processing thread, i.e. before processing every
    /// request. Scanning the whole container each time would make request processing O(container size),
    /// which is prohibitively slow when there are many nodes (see TestConcurrentUpdatesFromHints).
    /// TTL granularity is coarse anyway, so it is enough to sweep at most once per `TTL_CLEANUP_INTERVAL_MS`.
    static constexpr int64_t TTL_CLEANUP_INTERVAL_MS = 100;
    if (now_ms - last_ttl_cleanup_ms < TTL_CLEANUP_INTERVAL_MS)
        return;
    last_ttl_cleanup_ms = now_ms;

    std::vector<String> expired_paths;
    for (const auto & [path, node] : container)
        if (node.is_ttl && now_ms >= node.stat.mtime + node.ttl)
            expired_paths.push_back(path);

    for (const auto & path : expired_paths)
    {
        auto it = container.find(path);
        if (it == container.end() || it->second.stat.numChildren)
            continue;

        container.erase(it);

        auto parent_it = container.find(parentPath(path));
        if (parent_it != container.end())
        {
            --parent_it->second.stat.numChildren;
            ++parent_it->second.stat.cversion;
        }

        TestKeeperRequest::processWatchesImpl(path, watches, list_watches, list_with_data_watches, DELETED);
    }
}

void TestKeeper::exprireRequest(RequestInfo && request)
{
    if (request.callback)
    {
        ResponsePtr response = request.request->createResponse();
        response->error = Error::ZSESSIONEXPIRED;
        try
        {
            request.callback(*response);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
    if (request.watch)
    {
        WatchResponse response;
        response.type = SESSION;
        response.state = EXPIRED_SESSION;
        response.error = Error::ZSESSIONEXPIRED;
        try
        {
            request.watch(response);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

silk::FiberEvent & TestKeeper::getExpiredEvent()
{
    throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "TestKeeper does not support waiting for the session to expire");
}

void TestKeeper::finalize(const String &)
{
    {
        std::lock_guard lock(push_request_mutex);

        if (expired)
            return;
        expired = true;
    }

    /// Signal request_queue to wake up processing thread without waiting for timeout
    requests_queue.finish();

    processing_thread.join();

    try
    {
        {
            /// A client keeps one bucket of list callbacks per path.
            for (auto & [path, watch] : list_with_data_watches)
                list_watches[path].merge(watch.callbacks);
            list_with_data_watches.clear();

            for (auto * watches_type : {&watches, &list_watches})
            {
                for (auto & path_watch : *watches_type)
                {
                    WatchResponse response;
                    response.type = SESSION;
                    response.state = EXPIRED_SESSION;
                    response.error = Error::ZSESSIONEXPIRED;

                    for (const auto & event_or_callback : path_watch.second)
                    {
                        if (event_or_callback)
                        {
                            try
                            {
                                event_or_callback(response);
                            }
                            catch (...)
                            {
                                tryLogCurrentException(__PRETTY_FUNCTION__);
                            }
                        }
                    }
                }

                watches_type->clear();
            }
        }

        RequestInfo info;
        while (requests_queue.tryPop(info))
        {
            exprireRequest(std::move(info));
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void TestKeeper::pushRequest(RequestInfo && request)
{
    try
    {
        request.time = clock::now();

        /// We must serialize 'pushRequest' and 'finalize' (from processingThread) calls
        ///  to avoid forgotten operations in the queue when session is expired.
        /// Invariant: when expired, no new operations will be pushed to the queue in 'pushRequest'
        ///  and the queue will be drained in 'finalize'.
        std::lock_guard lock(push_request_mutex);

        if (expired)
            throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired");

        if (!requests_queue.tryPush(std::move(request), args.operation_timeout_ms))
            throw Exception::fromMessage(Error::ZOPERATIONTIMEOUT, "Cannot push request to queue within operation timeout");
    }
    catch (...)
    {
        finalize(__PRETTY_FUNCTION__);
        throw;
    }
}

void TestKeeper::create(
    const String & path,
    const String & data,
    bool is_ephemeral,
    bool is_sequential,
    const ACLs &,
    CreateCallback callback)
{
    TestKeeperCreateRequest request;
    request.path = path;
    request.data = data;
    request.is_ephemeral = is_ephemeral;
    request.is_sequential = is_sequential;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperCreateRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const CreateResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::remove(
    const String & path,
    int32_t version,
    RemoveCallback callback)
{
    TestKeeperRemoveRequest request;
    request.path = path;
    request.version = version;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperRemoveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const RemoveResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::removeRecursive(
    const String & path,
    uint32_t remove_nodes_limit,
    RemoveRecursiveCallback callback)
{
    TestKeeperRemoveRecursiveRequest request;
    request.path = path;
    request.remove_nodes_limit = remove_nodes_limit;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperRemoveRecursiveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const RemoveRecursiveResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::listRecursive(
    const String & path,
    uint32_t get_children_recursive_nodes_limit,
    ListRecursiveCallback callback)
{
    TestKeeperListRecursiveRequest request;
    request.path = path;
    request.children_nodes_limit = get_children_recursive_nodes_limit;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperListRecursiveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListRecursiveResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::listWithOptions(
    const String & path,
    const ListOptions & options,
    ListWithOptionsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    options.validate();
    if (options.recursive && watch)
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions does not support recursive watches");

    TestKeeperListWithOptionsRequest request;
    request.path = path;
    if (options.paginates() && !isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_OPTIONS_V2))
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions start_after pagination is not supported by the server");
    request.options = options;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperListWithOptionsRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListWithOptionsResponse &>(response)); };
    request_info.watch = std::move(watch);
    pushRequest(std::move(request_info));
}

void TestKeeper::exists(
    const String & path,
    ExistsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    TestKeeperExistsRequest request;
    request.path = path;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperExistsRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ExistsResponse &>(response)); };
    request_info.watch = watch;
    pushRequest(std::move(request_info));
}

void TestKeeper::get(
    const String & path,
    GetCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    TestKeeperGetRequest request;
    request.path = path;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperGetRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const GetResponse &>(response)); };
    request_info.watch = watch;
    pushRequest(std::move(request_info));
}

void TestKeeper::set(
    const String & path,
    const String & data,
    int32_t version,
    SetCallback callback)
{
    TestKeeperSetRequest request;
    request.path = path;
    request.data = data;
    request.version = version;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperSetRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const SetResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::list(
    const String & path,
    ListRequestType list_request_type,
    ListCallback callback,
    WatchCallbackPtrOrEventPtr watch,
    bool with_stat,
    bool with_data)
{
    TestKeeperListRequest request;
    request.path = path;
    request.list_request_type = list_request_type;
    request.with_stat = with_stat;
    request.with_data = with_data;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperListRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListResponse &>(response)); };
    request_info.watch = watch;
    pushRequest(std::move(request_info));
}

void TestKeeper::check(
    const String & path,
    int32_t version,
    CheckCallback callback)
{
    TestKeeperCheckRequest request;
    request.path = path;
    request.version = version;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperCheckRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const CheckResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::sync(
    const String & path,
    SyncCallback callback)
{
    TestKeeperSyncRequest request;
    request.path = path;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperSyncRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const SyncResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::reconfig(
    std::string_view joining,
    std::string_view leaving,
    std::string_view new_members,
    int32_t version,
    ReconfigCallback callback)
{
    TestKeeperReconfigRequest req;
    req.joining = joining;
    req.leaving = leaving;
    req.new_members = new_members;
    req.version = version;

    pushRequest({
        .request = std::make_shared<TestKeeperReconfigRequest>(std::move(req)),
        .callback = [callback](const Response & response)
        {
            callback(dynamic_cast<const ReconfigResponse &>(response));
        },
        .watch = {},
        .time = {}
    });
}

void TestKeeper::multi(
        const Requests & requests,
        MultiCallback callback)
{
    multi(std::span(requests), std::move(callback));
}

void TestKeeper::multi(
        std::span<const RequestPtr> requests,
        MultiCallback callback)
{
    TestKeeperMultiRequest request(requests);

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperMultiRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const MultiResponse &>(response)); };
    pushRequest(std::move(request_info));
}

void TestKeeper::getACL(const String & path, GetACLCallback  callback)
{
    TestKeeperGetACLRequest request;
    request.path = path;

    RequestInfo request_info;
    request_info.request = std::make_shared<TestKeeperGetACLRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const GetACLResponse &>(response)); };
    pushRequest(std::move(request_info));
}

}
