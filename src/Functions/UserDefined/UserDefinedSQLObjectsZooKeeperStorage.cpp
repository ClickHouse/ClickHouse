#include <Functions/UserDefined/UserDefinedSQLObjectsZooKeeperStorage.h>

#include <Functions/UserDefined/UserDefinedSQLObjectType.h>
#include <Interpreters/Context.h>
#include <Parsers/ParserCreateFunctionQuery.h>
#include <Parsers/ParserCreateTypeQuery.h>
#include <Parsers/parseQuery.h>
#include <base/sleep.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <IO/WriteHelpers.h>

namespace ProfileEvents
{
    extern const Event ZooKeeperWatchTriggeredUserDefinedSQLObjects;
}

namespace DB
{
namespace Setting
{
extern const SettingsUInt64 max_parser_backtracks;
extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
    std::string_view getNodePrefix(UserDefinedSQLObjectType object_type)
    {
        switch (object_type)
        {
            case UserDefinedSQLObjectType::Function:
                return "function_";
            case UserDefinedSQLObjectType::Type:
                return "type_";
        }
    }

    constexpr std::string_view sql_extension = ".sql";

    String getNodePath(const String & root_path, UserDefinedSQLObjectType object_type, const String & object_name)
    {
        return root_path + "/" + String{getNodePrefix(object_type)} + escapeForFileName(object_name) + String{sql_extension};
    }

    /// The storages of functions and of types share the ZooKeeper session, and `createWatchFromRawCallback` reuses the
    /// callback registered under the same id, so the id must include the kind of the object: otherwise the changes of
    /// a type would be reported to the storage of a function with the same name, and vice versa.
    String makeWatchIdFromName(const UserDefinedSQLObjectType & type, const String & name)
    {
        return fmt::format("UserDefinedSQLObjectsZooKeeperStorage(type={}, name={})", type, name);
    }

    String makeWatchIdFromType(const UserDefinedSQLObjectType & type)
    {
        return fmt::format("UserDefinedSQLObjectsZooKeeperStorage(type={})", type);
    }
}


UserDefinedSQLObjectsZooKeeperStorage::UserDefinedSQLObjectsZooKeeperStorage(
    const ContextPtr & global_context_, UserDefinedSQLObjectType object_type, const String & zookeeper_path_)
    : UserDefinedSQLObjectsStorageBase(global_context_, object_type)
    , zookeeper_getter{[global_context_]() { return global_context_->getZooKeeper(); }}
    , zookeeper_path{zookeeper_path_}
    , watch_queue{std::make_shared<ConcurrentBoundedQueue<std::pair<UserDefinedSQLObjectType, String>>>(std::numeric_limits<size_t>::max())}
    , log{getLogger("UserDefinedSQLObjectsLoaderFromZooKeeper")}
{
    zookeeper_path = zkutil::normalizeZooKeeperPath(zookeeper_path_, /* check_starts_with_slash */ false);
    if (zookeeper_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ZooKeeper path must not be empty or '/', got '{}'", zookeeper_path_);
}

UserDefinedSQLObjectsZooKeeperStorage::~UserDefinedSQLObjectsZooKeeperStorage()
{
    SCOPE_EXIT_SAFE(stopWatchingThread());
}

void UserDefinedSQLObjectsZooKeeperStorage::startWatchingThread()
{
    if (!watching_flag.exchange(true))
    {
        watching_thread = ThreadFromGlobalPool(&UserDefinedSQLObjectsZooKeeperStorage::processWatchQueue, this);
    }
}

void UserDefinedSQLObjectsZooKeeperStorage::stopWatchingThread()
{
    if (watching_flag.exchange(false))
    {
        watch_queue->finish();
        if (watching_thread.joinable())
            watching_thread.join();
    }
}

zkutil::ZooKeeperPtr UserDefinedSQLObjectsZooKeeperStorage::getZooKeeper()
{
    auto [zookeeper, session_status] = zookeeper_getter.getZooKeeper();

    if (session_status == zkutil::ZooKeeperCachingGetter::SessionStatus::New)
    {
        /// It's possible that we connected to different [Zoo]Keeper instance
        /// so we may read a bit stale state.
        zookeeper->sync(zookeeper_path);

        createRootNodes(zookeeper);
        refreshAllObjects(zookeeper);
    }

    return zookeeper;
}

void UserDefinedSQLObjectsZooKeeperStorage::initZooKeeperIfNeeded()
{
    getZooKeeper();
}

void UserDefinedSQLObjectsZooKeeperStorage::resetAfterError()
{
    zookeeper_getter.resetCache();
}


void UserDefinedSQLObjectsZooKeeperStorage::loadObjects()
{
    /// loadObjects() is called at start from Server::main(), so it's better not to stop here on no connection to ZooKeeper or any other error.
    /// However the watching thread must be started anyway in case the connection will be established later.
    if (!objects_loaded)
    {
        try
        {
            reloadObjects();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to load user-defined objects");
        }
    }
    startWatchingThread();
}


void UserDefinedSQLObjectsZooKeeperStorage::processWatchQueue()
{
    LOG_DEBUG(log, "Started watching thread");
    DB::setThreadName(ThreadName::USER_DEFINED_WATCH);

    auto component_guard = Coordination::setCurrentComponent("UserDefinedSQLObjectsZooKeeperStorage::processWatchQueue");
    while (watching_flag)
    {
        try
        {
            UserDefinedSQLObjectTypeAndName watched_object;

            /// Re-initialize ZooKeeper session if expired and refresh objects
            initZooKeeperIfNeeded();

            if (!watch_queue->tryPop(watched_object, /* timeout_ms: */ 10000))
                continue;

            auto zookeeper = getZooKeeper();
            const auto & [object_type, object_name] = watched_object;

            if (object_name.empty())
                syncObjects(zookeeper, object_type);
            else
                refreshObject(zookeeper, object_type, object_name);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Will try to restart watching thread after error");
            resetAfterError();
            sleepForSeconds(5);
        }
    }

    LOG_DEBUG(log, "Stopped watching thread");
}


void UserDefinedSQLObjectsZooKeeperStorage::stopWatching()
{
    stopWatchingThread();
}


void UserDefinedSQLObjectsZooKeeperStorage::reloadObjects()
{
    auto component_guard = Coordination::setCurrentComponent("UserDefinedSQLObjectsZooKeeperStorage::reloadObjects");
    auto zookeeper = getZooKeeper();
    refreshAllObjects(zookeeper);
    startWatchingThread();
}


void UserDefinedSQLObjectsZooKeeperStorage::reloadObject(UserDefinedSQLObjectType object_type, const String & object_name)
{
    auto component_guard = Coordination::setCurrentComponent("UserDefinedSQLObjectsZooKeeperStorage::reloadObject");
    auto zookeeper = getZooKeeper();
    refreshObject(zookeeper, object_type, object_name);
}


void UserDefinedSQLObjectsZooKeeperStorage::createRootNodes(const zkutil::ZooKeeperPtr & zookeeper)
{
    zookeeper->createAncestors(zookeeper_path);
    zookeeper->createIfNotExists(zookeeper_path, "");
}

bool UserDefinedSQLObjectsZooKeeperStorage::storeObjectImpl(
    const ContextPtr & /*current_context*/,
    UserDefinedSQLObjectType object_type,
    const String & object_name,
    ASTPtr create_object_query,
    bool throw_if_exists,
    bool replace_if_exists,
    const Settings &)
{
    auto component_guard = Coordination::setCurrentComponent("UserDefinedSQLObjectsZooKeeperStorage::storeObjectImpl");
    String path = getNodePath(zookeeper_path, object_type, object_name);
    LOG_DEBUG(log, "Storing user-defined object {} at zk path {}", backQuote(object_name), path);

    WriteBufferFromOwnString create_statement_buf;
    IAST::FormatSettings format_settings(/*one_line=*/false);
    create_object_query->format(create_statement_buf, format_settings);
    writeChar('\n', create_statement_buf);
    String create_statement = create_statement_buf.str();

    auto zookeeper = getZooKeeper();

    size_t num_attempts = 10;
    while (true)
    {
        auto code = zookeeper->tryCreate(path, create_statement, zkutil::CreateMode::Persistent);
        if ((code != Coordination::Error::ZOK) && (code != Coordination::Error::ZNODEEXISTS))
            throw zkutil::KeeperException::fromPath(code, path);

        if (code == Coordination::Error::ZNODEEXISTS)
        {
            if (throw_if_exists)
                throw Exception(getUserDefinedSQLObjectAlreadyExistsErrorCode(object_type),
                    "User-defined {} '{}' already exists", getUserDefinedSQLObjectTypeName(object_type), object_name);
            if (!replace_if_exists)
                return false;

            code = zookeeper->trySet(path, create_statement);
            if ((code != Coordination::Error::ZOK) && (code != Coordination::Error::ZNONODE))
                throw zkutil::KeeperException::fromPath(code, path);
        }

        if (code == Coordination::Error::ZOK)
            break;

        --num_attempts;
        if (!num_attempts)
            throw zkutil::KeeperException::fromPath(code, path);
    }
    LOG_DEBUG(log, "Object {} stored", backQuote(object_name));

    /// Refresh object and set watch for it. Because it can be replaced by another node after creation.
    /// The write is already acknowledged, so a failure here must not fail the statement: the object is persisted, and
    /// `storeObject` must register it in the live registry. Instead, drop the cached session so that the next access
    /// (at the latest by the watching thread) re-reads all objects and sets the watches again.
    /// `refreshObject` is not used here, because it removes the entry when the object cannot be loaded: `tryLoadObject`
    /// returns null not only when the node is gone, but also when reading or parsing it fails (e.g. on an allocation failure).
    /// Removing the entry would drop the placeholder that `storeObject` allocated before the write, and `storeObject` would
    /// have to allocate a new entry after the write is committed. So the entry is kept, and everything is reloaded instead.
    try
    {
        if (auto ast = tryLoadObject(zookeeper, object_type, object_name))
        {
            setObject(object_name, *ast);
        }
        else
        {
            LOG_WARNING(log, "Cannot load the stored user-defined object {} back, all objects will be reloaded", backQuote(object_name));
            resetAfterError();
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("while refreshing the stored user-defined object {}, all objects will be reloaded", backQuote(object_name)));
        resetAfterError();
    }

    return true;
}


bool UserDefinedSQLObjectsZooKeeperStorage::removeObjectImpl(
    const ContextPtr & /*current_context*/,
    UserDefinedSQLObjectType object_type,
    const String & object_name,
    bool throw_if_not_exists)
{
    auto component_guard = Coordination::setCurrentComponent("UserDefinedSQLObjectsZooKeeperStorage::removeObjectImpl");
    String path = getNodePath(zookeeper_path, object_type, object_name);
    LOG_DEBUG(log, "Removing user-defined object {} at zk path {}", backQuote(object_name), path);

    auto zookeeper = getZooKeeper();

    auto code = zookeeper->tryRemove(path);
    if ((code != Coordination::Error::ZOK) && (code != Coordination::Error::ZNONODE))
        throw zkutil::KeeperException::fromPath(code, path);

    if (code == Coordination::Error::ZNONODE)
    {
        if (throw_if_not_exists)
            throw Exception(getUnknownUserDefinedSQLObjectErrorCode(object_type),
                "User-defined {} '{}' doesn't exist", getUserDefinedSQLObjectTypeName(object_type), object_name);
        return false;
    }

    LOG_DEBUG(log, "Object {} removed", backQuote(object_name));
    return true;
}

bool UserDefinedSQLObjectsZooKeeperStorage::getObjectDataAndSetWatch(
    const zkutil::ZooKeeperPtr & zookeeper,
    String & data,
    const String & path,
    UserDefinedSQLObjectType object_type,
    const String & object_name)
{
    auto object_watcher = zookeeper->createWatchFromRawCallback(makeWatchIdFromName(object_type, object_name), [&] -> Coordination::WatchCallback
    {
        return [my_watch_queue = watch_queue, object_type, object_name](const Coordination::WatchResponse & response)
        {
            if (response.type == Coordination::Event::CHANGED)
            {
                [[maybe_unused]] bool inserted = my_watch_queue->emplace(object_type, object_name);
                /// `inserted` can be false if `watch_queue` was already finalized (which happens when stopWatching() is called).
            }
            /// Event::DELETED is processed as child event by getChildren watch
        };
    });
    object_watcher.setTriggeredEvent(ProfileEvents::ZooKeeperWatchTriggeredUserDefinedSQLObjects);

    Coordination::Stat entity_stat;
    return zookeeper->tryGetWatch(path, data, &entity_stat, object_watcher);
}

ASTPtr UserDefinedSQLObjectsZooKeeperStorage::parseObjectData(const String & object_data, UserDefinedSQLObjectType object_type)
{
    auto context = getContext();
    auto parse = [&](IParser & parser)
    {
        return parseQuery(
            parser,
            object_data.data(),
            object_data.data() + object_data.size(),
            "",
            0,
            context->getSettingsRef()[Setting::max_parser_depth],
            context->getSettingsRef()[Setting::max_parser_backtracks]);
    };

    switch (object_type)
    {
        case UserDefinedSQLObjectType::Function:
        {
            ParserCreateFunctionQuery parser;
            return parse(parser);
        }
        case UserDefinedSQLObjectType::Type:
        {
            ParserCreateTypeQuery parser;
            return parse(parser);
        }
    }
}

ASTPtr UserDefinedSQLObjectsZooKeeperStorage::tryLoadObject(
    const zkutil::ZooKeeperPtr & zookeeper, UserDefinedSQLObjectType object_type, const String & object_name)
{
    String path = getNodePath(zookeeper_path, object_type, object_name);
    LOG_DEBUG(log, "Loading user defined object {} from zk path {}", backQuote(object_name), path);

    try
    {
        String object_data;
        bool exists = getObjectDataAndSetWatch(zookeeper, object_data, path, object_type, object_name);

        if (!exists)
        {
            LOG_INFO(log, "User-defined object '{}' can't be loaded from path {}, because it doesn't exist", backQuote(object_name), path);
            return nullptr;
        }

        return parseObjectData(object_data, object_type);
    }
    catch (const zkutil::KeeperException & e)
    {
        if (Coordination::isHardwareError(e.code))
        {
            LOG_WARNING(log, "Keeper hardware error while loading user defined SQL object {}: {}",
                backQuote(object_name), e.message());
            throw; /// Re-throw hardware errors so the caller can handle them properly
        }
        tryLogCurrentException(log, fmt::format("while loading user defined SQL object {}", backQuote(object_name)));
        return nullptr; /// Non-hardware Keeper errors — treat as missing
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("while loading user defined SQL object {}", backQuote(object_name)));
        return nullptr; /// Failed to load this sql object, will ignore it
    }
}

Strings UserDefinedSQLObjectsZooKeeperStorage::getObjectNamesAndSetWatch(
    const zkutil::ZooKeeperPtr & zookeeper, UserDefinedSQLObjectType object_type)
{
    auto object_list_watcher = zookeeper->createWatchFromRawCallback(makeWatchIdFromType(object_type), [&] -> Coordination::WatchCallback
    {
        return [my_watch_queue = watch_queue, object_type](const Coordination::WatchResponse &)
        {
            [[maybe_unused]] bool inserted = my_watch_queue->emplace(object_type, "");
            /// `inserted` can be false if `watch_queue` was already finalized (which happens when stopWatching() is called).
        };
    });
    object_list_watcher.setTriggeredEvent(ProfileEvents::ZooKeeperWatchTriggeredUserDefinedSQLObjects);

    Coordination::Stat stat;
    const auto node_names = zookeeper->getChildrenWatch(zookeeper_path, &stat, object_list_watcher);
    const auto prefix = getNodePrefix(object_type);

    Strings object_names;
    object_names.reserve(node_names.size());
    for (const auto & node_name : node_names)
    {
        if (node_name.starts_with(prefix) && node_name.ends_with(sql_extension))
        {
            String object_name = unescapeForFileName(node_name.substr(prefix.length(), node_name.length() - prefix.length() - sql_extension.length()));
            if (!object_name.empty())
                object_names.push_back(std::move(object_name));
        }
    }

    return object_names;
}

void UserDefinedSQLObjectsZooKeeperStorage::refreshAllObjects(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// It doesn't make sense to keep the old watch events because we will reread everything in this function.
    watch_queue->clear();

    refreshObjects(zookeeper, storage_object_type);
    objects_loaded = true;
}

void UserDefinedSQLObjectsZooKeeperStorage::refreshObjects(const zkutil::ZooKeeperPtr & zookeeper, UserDefinedSQLObjectType object_type)
{
    LOG_DEBUG(log, "Refreshing all user-defined {} objects", object_type);

    /// Read & parse all SQL objects from ZooKeeper.
    /// tryLoadObject re-throws Keeper hardware errors, which ZooKeeperRetriesControl
    /// catches and retries automatically.  On retry we obtain a fresh session via
    /// zookeeper_getter (the provided handle may point to an expired session) and
    /// re-fetch the object list, so that watches are set on the live session.
    /// If retries are exhausted the exception propagates to the caller, so we never
    /// reach setAllObjects with a partial set.
    static constexpr UInt64 max_retries = 5;
    static constexpr UInt64 initial_backoff_ms = 200;
    static constexpr UInt64 max_backoff_ms = 5000;

    VectorWithMemoryTracking<std::pair<String, ASTPtr>> object_names_and_asts;
    zkutil::ZooKeeperPtr current_zookeeper = zookeeper;

    ZooKeeperRetriesControl retries_ctl(
        "refreshObjects",
        log,
        ZooKeeperRetriesInfo{max_retries, initial_backoff_ms, max_backoff_ms, /*query_status=*/nullptr});

    retries_ctl.retryLoop([&]
    {
        /// Renew the session on retry — the previous one may have expired.
        if (retries_ctl.isRetry())
            current_zookeeper = zookeeper_getter.getZooKeeper().first;

        Strings object_names = getObjectNamesAndSetWatch(current_zookeeper, object_type);

        object_names_and_asts.clear();
        for (const auto & object_name : object_names)
        {
            if (auto ast = tryLoadObject(current_zookeeper, object_type, object_name))
                object_names_and_asts.emplace_back(object_name, ast);
        }
    });

    setAllObjects(object_names_and_asts);

    LOG_DEBUG(log, "All user-defined {} objects refreshed", object_type);
}

void UserDefinedSQLObjectsZooKeeperStorage::syncObjects(const zkutil::ZooKeeperPtr & zookeeper, UserDefinedSQLObjectType object_type)
{
    LOG_DEBUG(log, "Syncing user-defined {} objects", object_type);
    Strings object_names = getObjectNamesAndSetWatch(zookeeper, object_type);

    auto lock = getLock();

    /// Remove stale objects
    removeAllObjectsExcept(object_names);
    /// Read & parse only new SQL objects from ZooKeeper
    for (const auto & object_name : object_names)
    {
        if (!has(object_name))
            refreshObject(zookeeper, object_type, object_name);
    }

    LOG_DEBUG(log, "User-defined {} objects synced", object_type);
}

void UserDefinedSQLObjectsZooKeeperStorage::refreshObject(
    const zkutil::ZooKeeperPtr & zookeeper, UserDefinedSQLObjectType object_type, const String & object_name)
{
    auto ast = tryLoadObject(zookeeper, object_type, object_name);

    if (ast)
        setObject(object_name, *ast);
    else
        removeObject(object_name);
}

}
