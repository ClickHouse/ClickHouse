
#include <ranges>
#include <algorithm>
#include <chrono>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/KeeperClientCLI/Commands.h>
#include <Common/ZooKeeper/KeeperClientCLI/KeeperClient.h>
#include <future>
#include <queue>
#include <tuple>
#include <expected>

#include <Common/FieldVisitorConvertToNumber.h>
#include <IO/Operators.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool LSCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return true;

    node->args.push_back(std::move(path));

    String watch_id;
    if (parseKeeperArg(pos, expected, watch_id))
        node->args.push_back(std::move(watch_id));

    return true;
}

namespace
{
template <typename Result, typename Callback>
std::expected<Result, String> withWatch(const String & watch_id, KeeperClientBase * client, Callback && call)
{
    if (client->watches.contains(watch_id))
        return std::unexpected(fmt::format("Watch '{}' already exists", watch_id));

    auto promise = std::make_shared<std::promise<Coordination::WatchResponse>>();
    auto fut = promise->get_future();
    auto res
        = call(std::make_shared<Coordination::WatchCallback>([p = std::move(promise)](const auto & response) { p->set_value(response); }));

    client->watches.emplace(watch_id, std::move(fut));
    return res;
}
}

void LSCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    String path;
    if (!query->args.empty())
        path = client->getAbsolutePath(query->args[0].safeGet<String>());
    else
        path = client->cwd;

    Strings children;
    if (query->args.size() == 2)
    {
        auto watch_id = query->args[1].safeGet<String>();
        auto res = withWatch<Strings>(
            watch_id, client, [&](auto watch) { return client->zookeeper->getChildrenWatch(path, nullptr, std::move(watch)); });

        if (!res)
        {
            client->cerr << res.error() << "\n" << flush;
            return;
        }

        children = res.value();
    }
    else
        children = client->zookeeper->getChildren(path);

    std::sort(children.begin(), children.end());

    bool need_space = false;
    for (const auto & child : children)
    {
        if (std::exchange(need_space, true))
            client->cout << " ";

        client->cout << formatKeeperNodeName(child);
    }

    client->cout << "\n" << flush;
}

bool LSRCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!pos->isEnd() && pos->type != TokenType::Number && parseKeeperPath(pos, expected, path))
        node->args.push_back(std::move(path));

    ASTPtr limit_literal;
    if (ParserUnsignedInteger{}.parse(pos, limit_literal, expected))
        node->args.push_back(limit_literal->as<ASTLiteral &>().value);

    return true;
}

void LSRCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    if (!client->zookeeper->isFeatureEnabled(DB::KeeperFeatureFlag::GET_CHILDREN_RECURSIVE))
    {
        client->cerr << "ListRecursive is not supported by this Keeper cluster.\n" << flush;
        return;
    }

    String path;
    uint32_t children_limit = LSR_DEFAULT_LIMIT;

    if (!query->args.empty() && query->args[0].getType() == Field::Types::String)
    {
        path = client->getAbsolutePath(query->args[0].safeGet<String>());
        if (query->args.size() >= 2)
        {
            UInt64 lim = query->args[1].safeGet<UInt64>();
            if (lim > LSR_DEFAULT_LIMIT)
            {
                client->cerr << "Limit exceeds maximum.\n" << flush;
                return;
            }
            children_limit = static_cast<uint32_t>(lim);
        }
    }
    else
    {
        path = client->cwd;
        if (!query->args.empty())
        {
            UInt64 lim = query->args[0].safeGet<UInt64>();
            if (lim > LSR_DEFAULT_LIMIT)
            {
                client->cerr << "Limit exceeds maximum.\n" << flush;
                return;
            }
            children_limit = static_cast<uint32_t>(lim);
        }
    }

    Strings children;
    auto err = client->zookeeper->tryListRecursive(path, children, children_limit);
    if (err != Coordination::Error::ZOK)
    {
        client->cerr << "Coordination error: " << Coordination::errorMessage(err) << ", path " << path << '\n' << flush;
        return;
    }

    std::sort(children.begin(), children.end());
    for (const auto & child : children)
        client->cout << child << '\n';
    client->cout << flush;
}

bool CDCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return true;

    node->args.push_back(std::move(path));
    return true;
}

void CDCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    if (query->args.empty())
        return;

    auto new_path = client->getAbsolutePath(query->args[0].safeGet<String>());
    if (!client->zookeeper->exists(new_path))
    {
        /// The quotes match what streaming an `fs::path` printed before the Windows port
        /// turned these paths into plain strings; the tests pin this output.
        client->cerr << "Path \"" << new_path << "\" does not exist\n" << flush;
    }
    else
    {
        client->cwd = new_path;
    }
}

bool SetCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    String arg;
    if (!parseKeeperValue(pos, expected, arg))
        return false;
    node->args.push_back(std::move(arg));

    ASTPtr version;
    if (ParserNumber{}.parse(pos, version, expected))
        node->args.push_back(version->as<ASTLiteral &>().value);

    return true;
}

void SetCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    if (query->args.size() == 2)
        client->zookeeper->set(client->getAbsolutePath(query->args[0].safeGet<String>()), query->args[1].safeGet<String>());
    else
        client->zookeeper->set(
            client->getAbsolutePath(query->args[0].safeGet<String>()),
            query->args[1].safeGet<String>(),
            static_cast<Int32>(query->args[2].safeGet<Int32>()));
}

bool CreateCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    String arg;
    if (!parseKeeperValue(pos, expected, arg))
        return false;
    node->args.push_back(std::move(arg));

    int mode = zkutil::CreateMode::Persistent;

    if (ParserKeyword(Keyword::PERSISTENT).ignore(pos, expected))
    {
        ParserToken{TokenType::Whitespace}.ignore(pos);
        if (ParserKeyword(Keyword::SEQUENTIAL).ignore(pos, expected))
            mode = zkutil::CreateMode::PersistentSequential;
        else
            mode = zkutil::CreateMode::Persistent;
    }
    else if (ParserKeyword(Keyword::EPHEMERAL).ignore(pos, expected))
    {
        ParserToken{TokenType::Whitespace}.ignore(pos);
        if (ParserKeyword(Keyword::SEQUENTIAL).ignore(pos, expected))
            mode = zkutil::CreateMode::EphemeralSequential;
        else
            mode = zkutil::CreateMode::Ephemeral;
    }

    node->args.push_back(std::move(mode));

    return true;
}

void CreateCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    client->zookeeper->create(
        client->getAbsolutePath(query->args[0].safeGet<String>()),
        query->args[1].safeGet<String>(),
        static_cast<int>(query->args[2].safeGet<Int64>()));
}

bool TouchCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String arg;
    if (!parseKeeperPath(pos, expected, arg))
        return false;
    node->args.push_back(std::move(arg));

    return true;
}

void TouchCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    client->zookeeper->createIfNotExists(client->getAbsolutePath(query->args[0].safeGet<String>()), "");
}

bool IncrementCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    ASTPtr delta;
    if (ParserUnsignedInteger{}.parse(pos, delta, expected))
    {
        node->args.push_back(delta->as<ASTLiteral &>().value);
        /// The whitespace is a token of this parser, and the parser of a number leaves it.
        ParserToken{TokenType::Whitespace}.ignore(pos);
    }
    else
        node->args.push_back(UInt64(1));

    String placeholder;
    if (!parseKeeperArg(pos, expected, placeholder))
        return true;
    node->args.push_back(std::move(placeholder));

    String path_to_create;
    if (!parseKeeperPath(pos, expected, path_to_create))
        return false;
    node->args.push_back(std::move(path_to_create));

    String value;
    if (parseKeeperValue(pos, expected, value))
        node->args.push_back(std::move(value));

    return true;
}

void IncrementCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    const auto path = client->getAbsolutePath(query->args[0].safeGet<String>());
    const auto delta = static_cast<Int64>(query->args[1].safeGet<UInt64>());

    if (query->args.size() == 2)
    {
        client->cout << client->zookeeper->increment(path, delta) << "\n";
        return;
    }

    /// Keeper closes the session of a request that it does not support, so it is checked here.
    if (!client->zookeeper->isFeatureEnabled(KeeperFeatureFlag::INCREMENT))
        throw Coordination::Exception::fromMessage(
            Coordination::Error::ZUNIMPLEMENTED, "Keeper does not support the Increment request: the feature flag `increment` is not enabled");

    /// The node is created by the same transaction, and Keeper puts the new value into its path and into its value.
    const auto & placeholder = query->args[2].safeGet<String>();
    const auto path_to_create = client->getAbsolutePath(query->args[3].safeGet<String>());
    const auto value = query->args.size() > 4 ? query->args[4].safeGet<String>() : String{};

    Coordination::Requests requests;
    requests.push_back(zkutil::makeIncrementRequest(path, placeholder, delta));
    requests.push_back(zkutil::makeCreateRequest(path_to_create, value, zkutil::CreateMode::Persistent));

    const auto responses = client->zookeeper->multi(requests);
    client->cout << dynamic_cast<const Coordination::IncrementResponse &>(*responses[0]).value << "\n";
}

bool GetCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    String watch_id;
    if (parseKeeperArg(pos, expected, watch_id))
        node->args.push_back(std::move(watch_id));

    return true;
}

void GetCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto path = client->getAbsolutePath(query->args[0].safeGet<String>());
    String value;
    if (query->args.size() == 2)
    {
        auto watch_id = query->args[1].safeGet<String>();
        auto res
            = withWatch<String>(watch_id, client, [&](auto watch) { return client->zookeeper->getWatch(path, nullptr, std::move(watch)); });

        if (!res)
        {
            client->cerr << res.error() << "\n" << flush;
            return;
        }

        value = res.value();
    }
    else
        value = client->zookeeper->get(path);
    client->cout << value << "\n" << flush;
}

bool ExistsCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, DB::Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    String watch_id;
    if (parseKeeperArg(pos, expected, watch_id))
        node->args.push_back(std::move(watch_id));

    return true;
}

void ExistsCommand::execute(const DB::ASTKeeperQuery * query, DB::KeeperClientBase * client) const
{
    auto path = client->getAbsolutePath(query->args[0].safeGet<String>());
    bool result = false;
    if (query->args.size() == 2)
    {
        auto watch_id = query->args[1].safeGet<String>();
        auto res = withWatch<bool>(
            watch_id, client, [&](auto watch) { return client->zookeeper->existsWatch(path, nullptr, std::move(watch)); });

        if (!res)
        {
            client->cerr << res.error() << "\n" << flush;
            return;
        }

        result = res.value();
    }
    else
        result = client->zookeeper->exists(path);
    client->cout << result << "\n" << flush;
}

namespace
{

String watchEventTypeToString(int32_t type)
{
    switch (type)
    {
        case Coordination::CREATED: return "CREATED";
        case Coordination::DELETED: return "DELETED";
        case Coordination::CHANGED: return "CHANGED";
        case Coordination::CHILD: return "CHILD";
        case Coordination::SESSION: return "SESSION";
        case Coordination::NOTWATCHING: return "NOTWATCHING";
        default: return "UNKNOWN(" + std::to_string(type) + ")";
    }
}

}

bool WaitWatchCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String watch_id;
    expected.add(pos, "watch_id");
    if (!parseKeeperArg(pos, expected, watch_id))
        return false;
    node->args.push_back(std::move(watch_id));

    ASTPtr timeout;
    if (ParserNumber{}.parse(pos, timeout, expected))
        node->args.push_back(timeout->as<ASTLiteral &>().value);

    return true;
}

void WaitWatchCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto watch_id = query->args[0].safeGet<String>();
    auto it = client->watches.find(watch_id);
    if (it == client->watches.end())
    {
        client->cerr << "No watch with id '" << watch_id << "'\n" << flush;
        return;
    }

    if (!it->second.valid())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Stale future for watch '{}'", watch_id);

    if (query->args.size() == 2)
    {
        double timeout_seconds = applyVisitor(FieldVisitorConvertToNumber<Float64>(), query->args[1]);
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::duration<double>(timeout_seconds));
        if (it->second.wait_for(duration) == std::future_status::timeout)
        {
            client->cerr << "Watch '" << watch_id << "' timed out\n" << flush;
            return; /// watch stays in the map and can be checked by the command later
        }
    }

    auto fut = std::move(it->second);
    client->watches.erase(it);

    auto response = fut.get();

    client->cout << "path: " << response.path << "\n";
    client->cout << "type: " << watchEventTypeToString(response.type) << "\n" << flush;
}

bool GetStatCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return true;

    node->args.push_back(std::move(path));
    return true;
}

void GetStatCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    Coordination::Stat stat;
    String path;
    if (!query->args.empty())
        path = client->getAbsolutePath(query->args[0].safeGet<String>());
    else
        path = client->cwd;

    client->zookeeper->get(path, &stat);

    client->cout << "cZxid = " << stat.czxid << "\n";
    client->cout << "mZxid = " << stat.mzxid << "\n";
    client->cout << "pZxid = " << stat.pzxid << "\n";
    client->cout << "ctime = " << stat.ctime << "\n";
    client->cout << "mtime = " << stat.mtime << "\n";
    client->cout << "version = " << stat.version << "\n";
    client->cout << "cversion = " << stat.cversion << "\n";
    client->cout << "aversion = " << stat.aversion << "\n";
    client->cout << "ephemeralOwner = " << stat.ephemeralOwner << "\n";
    client->cout << "dataLength = " << stat.dataLength << "\n";
    client->cout << "numChildren = " << stat.numChildren << "\n" << flush;
}

namespace
{

/// Helper class for parallelized tree traversal
template <class UserCtx>
struct TraversalTask : public std::enable_shared_from_this<TraversalTask<UserCtx>>
{
    using TraversalTaskPtr = std::shared_ptr<TraversalTask<UserCtx>>;

    struct Ctx
    {
        std::vector<TraversalTaskPtr> new_tasks; /// Tasks for newly discovered children, that haven't been started yet.
        std::deque<std::function<void(Ctx &)>> in_flight_list_requests;  /// In-flight getChildren requests
        std::deque<std::function<void(Ctx &)>> finish_callbacks;    /// Callbacks to be called
        KeeperClientBase * client;
        UserCtx & user_ctx;

        Ctx(KeeperClientBase * client_, UserCtx & user_ctx_) : client(client_), user_ctx(user_ctx_) {}
    };

private:
    const String path;
    const TraversalTaskPtr parent;

    Int64 child_tasks = 0;
    Int64 nodes_in_subtree = 1;

public:
    TraversalTask(const String & path_, TraversalTaskPtr parent_)
        : path(path_)
        , parent(parent_)
    {
    }

    /// Start traversing the subtree
    void onStart(Ctx & ctx)
    {
        /// tryGetChildren doesn't throw if the node is not found (was deleted in the meantime)
        std::shared_ptr<std::future<Coordination::ListResponse>> list_request =
            std::make_shared<std::future<Coordination::ListResponse>>(ctx.client->zookeeper->asyncTryGetChildren(path));
        ctx.in_flight_list_requests.push_back([task = this->shared_from_this(), list_request](Ctx & ctx_) mutable
        {
            task->onGetChildren(ctx_, list_request->get());
        });
    }

    /// Called when getChildren request returns
    void onGetChildren(Ctx & ctx, const Coordination::ListResponse & response)
    {
        const bool traverse_children = ctx.user_ctx.onListChildren(path, response.names, ctx.client);

        if (traverse_children)
        {
            /// Schedule traversal of each child
            for (const auto & child : response.names)
            {
                auto task = std::make_shared<TraversalTask>(zkutil::joinZooKeeperPath(path, child), this->shared_from_this());
                ctx.new_tasks.push_back(std::move(task));
            }
            child_tasks = response.names.size();
        }

        if (child_tasks == 0)
            finish(ctx);
    }

    /// Called when a child subtree has been traversed
    void onChildTraversalFinished(Ctx & ctx, Int64 child_nodes_in_subtree)
    {
        nodes_in_subtree += child_nodes_in_subtree;

        --child_tasks;

        /// Finish if all children have been traversed
        if (child_tasks == 0)
            finish(ctx);
    }

private:
    /// This node and all its children have been traversed
    void finish(Ctx & ctx)
    {
        ctx.user_ctx.onFinishChildrenTraversal(path, nodes_in_subtree);

        if (!parent)
            return;

        /// Notify the parent that we have finished traversing the subtree
        ctx.finish_callbacks.push_back([p = this->parent, child_nodes_in_subtree = this->nodes_in_subtree](Ctx & ctx_)
        {
            p->onChildTraversalFinished(ctx_, child_nodes_in_subtree);
        });
    }
};

/// Traverses the tree in parallel and calls user callbacks
/// Parallelization is achieved by sending multiple async getChildren requests to Keeper, but all processing is done in a single thread
template <class UserCtx>
void parallelized_traverse(const String & path, KeeperClientBase * client, size_t max_in_flight_requests, UserCtx & ctx_)
{
    typename TraversalTask<UserCtx>::Ctx ctx(client, ctx_);

    auto root_task = std::make_shared<TraversalTask<UserCtx>>(path, nullptr);

    ctx.new_tasks.push_back(root_task);

    /// Until there is something to do
    while (!ctx.new_tasks.empty() || !ctx.in_flight_list_requests.empty() || !ctx.finish_callbacks.empty())
    {
        /// First process all finish callbacks, they don't wait for anything and allow to free memory
        while (!ctx.finish_callbacks.empty())
        {
            auto callback = std::move(ctx.finish_callbacks.front());
            ctx.finish_callbacks.pop_front();
            callback(ctx);
        }

        /// Make new requests if there are less than max in flight, starting with the children of the most recently listed node
        while (!ctx.new_tasks.empty() && ctx.in_flight_list_requests.size() < max_in_flight_requests)
        {
            auto task = std::move(ctx.new_tasks.back());
            ctx.new_tasks.pop_back();
            task->onStart(ctx);
        }

        /// Wait for first request in the queue to finish
        if (!ctx.in_flight_list_requests.empty())
        {
            auto request = std::move(ctx.in_flight_list_requests.front());
            ctx.in_flight_list_requests.pop_front();
            request(ctx);
        }
    }
}

} /// anonymous namespace

bool FindSuperNodes::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    ASTPtr threshold;
    if (!ParserUnsignedInteger{}.parse(pos, threshold, expected))
        return false;

    node->args.push_back(threshold->as<ASTLiteral &>().value);

    ParserToken{TokenType::Whitespace}.ignore(pos);

    String path;
    if (!parseKeeperPath(pos, expected, path))
        path = ".";

    node->args.push_back(std::move(path));
    return true;
}

void FindSuperNodes::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto threshold = query->args[0].safeGet<UInt64>();
    auto path = client->getAbsolutePath(query->args[1].safeGet<String>());

    struct
    {
        bool onListChildren(const String & path, const Strings & children, const KeeperClientBase * client_) const
        {
            if (children.size() >= threshold)
            {
                client_->cout << path << "\t" << children.size() << "\n" << flush;
                /// Do not traverse children of super nodes
                return false;
            }
            return true;
        }

        void onFinishChildrenTraversal(const String &, Int64) const {}

        size_t threshold;
    } ctx {.threshold = threshold };

    parallelized_traverse(path, client, /* max_in_flight_requests */ 50, ctx);
}

bool DeleteStaleBackups::parse(IParser::Pos & /* pos */, boost::intrusive_ptr<ASTKeeperQuery> & /* node */, Expected & /* expected */) const
{
    return true;
}

void DeleteStaleBackups::execute(const ASTKeeperQuery * /* query */, KeeperClientBase * client) const
{
    client->askConfirmation(
        "You are going to delete all inactive backups in /clickhouse/backups.",
        [client]
        {
            String backup_root = "/clickhouse/backups";
            auto backups = client->zookeeper->getChildren(backup_root);
            std::sort(backups.begin(), backups.end());

            for (const auto & child : backups)
            {
                auto backup_path = zkutil::joinZooKeeperPath(backup_root, child);
                /// The quotes match what streaming an `fs::path` printed before the Windows port
                /// turned these paths into plain strings; the tests pin this output.
                client->cout << "Found backup \"" << backup_path << "\", checking if it's active\n" << flush;

                String stage_path = zkutil::joinZooKeeperPath(backup_path, "stage");
                auto stages = client->zookeeper->getChildren(stage_path);

                bool is_active = false;
                for (const auto & stage : stages)
                {
                    if (startsWith(stage, "alive"))
                    {
                        is_active = true;
                        break;
                    }
                }

                if (is_active)
                {
                    client->cout << "Backup \"" << backup_path << "\" is active, not going to delete\n" << flush;
                    continue;
                }

                client->cout << "Backup \"" << backup_path << "\" is not active, deleting it\n" << flush;
                client->zookeeper->removeRecursive(backup_path);
            }
        });
}

bool FindBigFamily::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        path = ".";

    node->args.push_back(std::move(path));

    ASTPtr count;
    if (ParserUnsignedInteger{}.parse(pos, count, expected))
        node->args.push_back(count->as<ASTLiteral &>().value);
    else
        node->args.push_back(UInt64(10));

    return true;
}

void FindBigFamily::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto path = client->getAbsolutePath(query->args[0].safeGet<String>());
    auto n = query->args[1].safeGet<UInt64>();

    using Family = std::pair<Int64, String>; /// (number of nodes in the subtree, path)

    struct
    {
        /// The `limit` biggest families seen so far, the smallest of them is on top.
        std::priority_queue<Family, std::vector<Family>, std::greater<>> biggest;
        size_t limit;

        bool onListChildren(const String &, const Strings &, const KeeperClientBase *) const { return true; }

        void onFinishChildrenTraversal(const String & path, Int64 nodes_in_subtree)
        {
            if (limit == 0)
                return;

            if (biggest.size() == limit)
            {
                const auto & smallest = biggest.top();
                if (std::tie(nodes_in_subtree, path) <= std::tie(smallest.first, smallest.second))
                    return;
                biggest.pop();
            }

            biggest.emplace(nodes_in_subtree, path);
        }
    } ctx {.biggest = {}, .limit = n};

    parallelized_traverse(path, client, /* max_in_flight_requests */ 50, ctx);

    std::vector<Family> result;
    result.reserve(ctx.biggest.size());
    while (!ctx.biggest.empty())
    {
        result.push_back(ctx.biggest.top());
        ctx.biggest.pop();
    }

    /// From the biggest to the smallest
    for (const auto & [nodes_in_subtree, family_path] : result | std::views::reverse)
        client->cout << family_path << "\t" << nodes_in_subtree << "\n";
    client->cout << flush;
}

bool RMCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    ASTPtr version;
    if (ParserNumber{}.parse(pos, version, expected))
        node->args.push_back(version->as<ASTLiteral &>().value);

    return true;
}

void RMCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    Int32 version{-1};
    if (query->args.size() == 2)
        version = static_cast<Int32>(query->args[1].safeGet<Int32>());

    client->zookeeper->remove(client->getAbsolutePath(query->args[0].safeGet<String>()), version);
}

bool RMRCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    ASTPtr remove_nodes_limit;
    if (ParserUnsignedInteger{}.parse(pos, remove_nodes_limit, expected))
        node->args.push_back(remove_nodes_limit->as<ASTLiteral &>().value);
    else
        node->args.push_back(UInt64(100));

    return true;
}

void RMRCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    String path = client->getAbsolutePath(query->args[0].safeGet<String>());
    UInt64 remove_nodes_limit = query->args[1].safeGet<UInt64>();

    client->askConfirmation(
        "You are going to recursively delete path " + path,
        [client, path, remove_nodes_limit] { client->zookeeper->removeRecursive(path, static_cast<UInt32>(remove_nodes_limit)); });
}

bool ReconfigCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, DB::Expected & expected) const
{
    ParserKeyword s_add(Keyword::ADD);
    ParserKeyword s_remove(Keyword::REMOVE);
    ParserKeyword s_set(Keyword::SET);

    ReconfigCommand::Operation operation = {};
    if (s_add.ignore(pos, expected))
        operation = ReconfigCommand::Operation::ADD;
    else if (s_remove.ignore(pos, expected))
        operation = ReconfigCommand::Operation::REMOVE;
    else if (s_set.ignore(pos, expected))
        operation = ReconfigCommand::Operation::SET;
    else
        return false;

    node->args.push_back(operation);
    ParserToken{TokenType::Whitespace}.ignore(pos);

    String arg;
    if (!parseKeeperValue(pos, expected, arg))
        return false;
    node->args.push_back(std::move(arg));

    return true;
}

void ReconfigCommand::execute(const DB::ASTKeeperQuery * query, DB::KeeperClientBase * client) const
{
    String joining;
    String leaving;
    String new_members;

    auto operation = query->args[0].safeGet<UInt8>();
    switch (operation)
    {
        case static_cast<UInt8>(ReconfigCommand::Operation::ADD):
            joining = query->args[1].safeGet<String>();
            break;
        case static_cast<UInt8>(ReconfigCommand::Operation::REMOVE):
            leaving = query->args[1].safeGet<String>();
            break;
        case static_cast<UInt8>(ReconfigCommand::Operation::SET):
            new_members = query->args[1].safeGet<String>();
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected operation: {}", operation);
    }

    auto response = client->zookeeper->reconfig(joining, leaving, new_members);
    client->cout << response.value << '\n' << flush;
}

bool SyncCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, DB::Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        return false;
    node->args.push_back(std::move(path));

    return true;
}

void SyncCommand::execute(const DB::ASTKeeperQuery * query, DB::KeeperClientBase * client) const
{
    client->cout << client->zookeeper->sync(client->getAbsolutePath(query->args[0].safeGet<String>())) << "\n" << flush;
}

bool HelpCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String command_name;
    if (parseKeeperArg(pos, expected, command_name))
        node->args.push_back(std::move(command_name));

    return true;
}

void HelpCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    if (query->args.empty())
    {
        for (const auto & pair : KeeperClientBase::commands)
            client->cout << pair.second->generateHelpString() << "\n";
        client->cout << flush;
        return;
    }

    const auto & command_name = query->args[0].safeGet<String>();
    auto it = KeeperClientBase::commands.find(command_name);
    if (it == KeeperClientBase::commands.end())
    {
        /// Any other word of four letters is sent to Keeper as a four-letter-word command, see `KeeperParser`.
        if (command_name.size() == 4)
            client->cout << "`" << command_name << "` is sent to Keeper as a four-letter-word command, the same as `flwc "
                << command_name << "`\n" << flush;
        else
            client->cerr << "The command `" << command_name << "` is unknown\n" << flush;
        return;
    }

    client->cout << it->second->generateHelpString() << "\n" << flush;
}

bool FourLetterWordCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    expected.add(pos, "four-letter-word command");
    if (pos->type != TokenType::BareWord)
        return false;

    String cmd(pos->begin, pos->end);
    if (cmd.size() != 4)
        return false;

    ++pos;
    node->args.push_back(std::move(cmd));
    return true;
}

void FourLetterWordCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    client->cout << client->executeFourLetterCommand(query->args[0].safeGet<String>()) << "\n" << flush;
}

bool GetDirectChildrenNumberCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        path = ".";

    node->args.push_back(std::move(path));

    return true;
}

void GetDirectChildrenNumberCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto path = client->getAbsolutePath(query->args[0].safeGet<String>());

    Coordination::Stat stat;
    client->zookeeper->get(path, &stat);

    client->cout << stat.numChildren << "\n" << flush;
}

bool GetAllChildrenNumberCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String path;
    if (!parseKeeperPath(pos, expected, path))
        path = ".";

    node->args.push_back(std::move(path));

    return true;
}

void GetAllChildrenNumberCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto path = client->getAbsolutePath(query->args[0].safeGet<String>());

    /// Throws if the node doesn't exist
    client->zookeeper->get(path);

    struct
    {
        UInt64 total_num_children = 0;

        bool onListChildren(const String &, const Strings & children, const KeeperClientBase *)
        {
            total_num_children += children.size();
            return true;
        }

        void onFinishChildrenTraversal(const String &, Int64) const {}
    } ctx;

    parallelized_traverse(path, client, /* max_in_flight_requests */ 50, ctx);

    client->cout << ctx.total_num_children << "\n" << flush;
}

namespace
{

class CPMVOperation
{
    constexpr static UInt64 kTryLimit = 1000;

public:
    CPMVOperation(String src_, String dest_, bool remove_src_, KeeperClientBase * client_)
        : src(std::move(src_)), dest(std::move(dest_)), remove_src(remove_src_), client(client_)
    {
    }

    [[nodiscard]] bool isTryLimitReached() const { return failed_tries_count >= kTryLimit; }

    [[nodiscard]] bool isCompleted() const { return is_completed; }

    void perform()
    {
        Coordination::Stat src_stat;
        String data = client->zookeeper->get(src, &src_stat);

        Coordination::Requests ops{
            zkutil::makeCheckRequest(src, src_stat.version),
            zkutil::makeCreateRequest(dest, data, zkutil::CreateMode::Persistent), // Do we need to copy ACLs here?
        };

        if (remove_src)
            ops.push_back(zkutil::makeRemoveRequest(src, src_stat.version));

        Coordination::Responses responses;
        auto code = client->zookeeper->tryMulti(ops, responses);

        switch (code)
        {
            case Coordination::Error::ZOK: {
                is_completed = true;
                return;
            }
            case Coordination::Error::ZBADVERSION: {
                ++failed_tries_count;

                if (isTryLimitReached())
                    zkutil::KeeperMultiException::check(code, ops, responses);

                return;
            }
            default:
                zkutil::KeeperMultiException::check(code, ops, responses);
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unreachable");
    }

private:
    String src;
    String dest;
    bool remove_src = false;
    KeeperClientBase * client = nullptr;

    bool is_completed = false;
    uint64_t failed_tries_count = 0;
};

class CPMVROperation
{
    constexpr static UInt64 kTryLimit = 1000;

    struct TreeNode
    {
        std::string subpath;
        std::string data;
        int32_t version;
    };

    std::vector<TreeNode> collectSubtree()
    {
        std::vector<TreeNode> subtree_nodes;
        std::queue<std::string> queue;
        queue.push(src);

        while (!queue.empty())
        {
            std::string next_path = std::move(queue.front());
            std::string subpath = next_path.substr(src.size());
            queue.pop();

            for (const auto & child : client->zookeeper->getChildren(next_path))
                queue.emplace(zkutil::joinZooKeeperPath(next_path, child));

            Coordination::Stat stat;
            std::string data = client->zookeeper->get(next_path, &stat);
            subtree_nodes.emplace_back(std::move(subpath), std::move(data), stat.version);
        }

        return subtree_nodes;
    }

public:
    CPMVROperation(String src_, String dest_, bool remove_src_, KeeperClientBase * client_)
        : src(std::move(src_)), dest(std::move(dest_)), remove_src(remove_src_), client(client_)
    {
    }

    [[nodiscard]] bool isTryLimitReached() const { return failed_tries_count >= kTryLimit; }

    [[nodiscard]] bool isCompleted() const { return is_completed; }

    void perform()
    {
        auto subtree_nodes = collectSubtree();
        Coordination::Requests ops;

        for (const auto & [subpath, _, version] : subtree_nodes | std::views::reverse)
        {
            if (remove_src)
                ops.push_back(zkutil::makeRemoveRequest(src + subpath, version));
            else
                ops.push_back(zkutil::makeCheckRequest(src + subpath, version));
        }

        for (const auto & [subpath, data, version] : subtree_nodes)
            ops.push_back(zkutil::makeCreateRequest(dest + subpath, data, zkutil::CreateMode::Persistent));

        Coordination::Responses responses;
        auto code = client->zookeeper->tryMulti(ops, responses);

        switch (code)
        {
            case Coordination::Error::ZOK:
            {
                is_completed = true;
                return;
            }
            case Coordination::Error::ZBADVERSION:
            {
                ++failed_tries_count;

                if (isTryLimitReached())
                    zkutil::KeeperMultiException::check(code, ops, responses);

                return;
            }
            case Coordination::Error::ZNONODE:
            {
                ++failed_tries_count;

                zkutil::KeeperMultiException error(code, ops, responses);
                if (isTryLimitReached() || error.getPathForFirstFailedOp() == src)
                    error.rethrow();

                return;
            }
            default:
                zkutil::KeeperMultiException::check(code, ops, responses);
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unreachable");
    }

private:
    String src;
    String dest;
    bool remove_src = false;
    KeeperClientBase * client = nullptr;

    bool is_completed = false;
    uint64_t failed_tries_count = 0;
};

}

bool CPCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, [[maybe_unused]] Expected & expected) const
{
    String src_path;
    if (!parseKeeperPath(pos, expected, src_path))
        return false;
    node->args.push_back(std::move(src_path));

    String to_path;
    if (!parseKeeperPath(pos, expected, to_path))
        return false;
    node->args.push_back(std::move(to_path));

    return true;
}

void CPCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto src = client->getAbsolutePath(query->args[0].safeGet<String>());
    auto dest = client->getAbsolutePath(query->args[1].safeGet<String>());

    CPMVOperation operation(std::move(src), std::move(dest), /*remove_src_=*/false, /*client_=*/client);

    while (!operation.isTryLimitReached() && !operation.isCompleted())
        operation.perform();
}

bool CPRCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String src_path;
    if (!parseKeeperPath(pos, expected, src_path))
        return false;
    node->args.push_back(std::move(src_path));

    String to_path;
    if (!parseKeeperPath(pos, expected, to_path))
        return false;
    node->args.push_back(std::move(to_path));

    return true;
}

void CPRCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto src = client->getAbsolutePath(query->args[0].safeGet<String>());
    auto dest = client->getAbsolutePath(query->args[1].safeGet<String>());

    CPMVROperation operation(std::move(src), std::move(dest), /*remove_src_=*/false, /*client_=*/client);

    while (!operation.isTryLimitReached() && !operation.isCompleted())
        operation.perform();
}

bool MVCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String src_path;
    if (!parseKeeperPath(pos, expected, src_path))
        return false;
    node->args.push_back(std::move(src_path));

    String to_path;
    if (!parseKeeperPath(pos, expected, to_path))
        return false;
    node->args.push_back(std::move(to_path));

    return true;
}

void MVCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto src = client->getAbsolutePath(query->args[0].safeGet<String>());
    auto dest = client->getAbsolutePath(query->args[1].safeGet<String>());

    CPMVOperation operation(std::move(src), std::move(dest), /*remove_src_=*/true, /*client_=*/client);

    while (!operation.isTryLimitReached() && !operation.isCompleted())
        operation.perform();
}

bool MVRCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String src_path;
    if (!parseKeeperPath(pos, expected, src_path))
        return false;
    node->args.push_back(std::move(src_path));

    String to_path;
    if (!parseKeeperPath(pos, expected, to_path))
        return false;
    node->args.push_back(std::move(to_path));

    return true;
}

void MVRCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    auto src = client->getAbsolutePath(query->args[0].safeGet<String>());
    auto dest = client->getAbsolutePath(query->args[1].safeGet<String>());

    CPMVROperation operation(std::move(src), std::move(dest), /*remove_src_=*/true, /*client_=*/client);

    while (!operation.isTryLimitReached() && !operation.isCompleted())
        operation.perform();
}

bool GetAclCommand::parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const
{
    String src_path;
    if (!parseKeeperPath(pos, expected, src_path))
        return true;

    node->args.push_back(std::move(src_path));
    return true;
}

void GetAclCommand::execute(const ASTKeeperQuery * query, KeeperClientBase * client) const
{
    String path;
    if (!query->args.empty())
        path = client->getAbsolutePath(query->args[0].safeGet<String>());
    else
        path = client->cwd;

    auto acls = client->zookeeper->getACL(path);

    static constexpr std::array<std::pair<int32_t, std::string_view>, 5> perms_map{{
        {Coordination::ACL::Read, "READ"},
        {Coordination::ACL::Write, "WRITE"},
        {Coordination::ACL::Create, "CREATE"},
        {Coordination::ACL::Delete, "DELETE"},
        {Coordination::ACL::Admin, "ADMIN"},
    }};

    for (const auto & acl : acls)
    {
        client->cout << fmt::format("[{}] {} ", acl.scheme, acl.id);
        if (acl.permissions == Coordination::ACL::All)
        {
            client->cout << "ALL";
        }
        else
        {
            bool first = true;
            for (const auto & [perm, name] : perms_map)
            {
                if (acl.permissions & perm)
                {
                    if (!first)
                        client->cout << "|";
                    client->cout << name;
                    first = false;
                }
            }
            if (first)
                client->cout << "NONE";
        }
        client->cout << "\n";
    }
    client->cout << flush;

}

}
