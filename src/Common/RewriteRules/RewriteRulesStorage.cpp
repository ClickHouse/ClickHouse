#include <algorithm>
#include <filesystem>
#include <optional>
#include <Core/Settings.h>
#include <IO/FileEncryptionCommon.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Parsers/ParserCreateRewriteRuleQuery.h>
#include <Parsers/parseQuery.h>
#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <boost/algorithm/hex.hpp>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/FailPoint.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/timespanFromSeconds.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/RewriteRules/RewriteRulesStorage.h>


namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsBool fsync_metadata;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int REWRITE_RULE_DOESNT_EXIST;
    extern const int REWRITE_RULE_ALREADY_EXISTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
    extern const int KEEPER_EXCEPTION;
}

namespace FailPoints
{
    extern const char rewrite_rules_reload_fail_after_list[];
}

/// Not `query_rules_storage`: SQL-defined HTTP handlers already read a section of that name
/// (`SQLDefinedHandlersMetadataStorage`), and two subsystems must not share one storage section —
/// they would otherwise be pointed at the same local directory or ZooKeeper path and mix their
/// metadata.
static const std::string rewrite_rules_storage_config_path = "rewrite_rules_storage";

namespace
{
    std::string getFileName(const std::string & rule_name)
    {
        return escapeForFileName(rule_name) + ".sql";
    }

    /// Parses the stored text of a rule. This is the only way the text is ever read back: at server
    /// startup, on a background reload, in `ALTER RULE` and in `system.query_rules`.
    ///
    /// The text is parsed with unlimited depth and backtracks (`0` disables the limit) and not with
    /// the reader's session or default `max_parser_depth` / `max_parser_backtracks`, mirroring
    /// `SQLDefinedHandlersMetadataStorage::readHandler`: a rule created in a session with raised
    /// limits must stay readable, where the reader would otherwise impose a stricter limit and
    /// reject a statement that the server accepted. The rule templates were bounded by
    /// `max_ast_depth` / `max_ast_elements` at `CREATE RULE` time, and `parseQuery` still guards
    /// against stack overflow via `checkStackSize`.
    ///
    /// Every other parser setting has its default value here, whatever the session that created
    /// the rule had: see `RewriteRulesStorage::checkReadsBack`, the only caller that passes
    /// `allow_settings_after_format_in_insert`.
    ASTPtr parseStoredCreateQuery(
        const std::string & query, const std::string & description, bool allow_settings_after_format_in_insert = false)
    {
        ParserCreateRewriteRuleQuery parser(query.data() + query.size(), allow_settings_after_format_in_insert);
        return parseQuery(parser, query.data(), query.data() + query.size(), description, 0, 0, 0);
    }

    bool isSameTemplate(const ASTPtr & lhs, const ASTPtr & rhs)
    {
        if (!lhs || !rhs)
            return !lhs && !rhs;
        return lhs->getTreeHash(/*ignore_aliases=*/ false) == rhs->getTreeHash(/*ignore_aliases=*/ false);
    }
}

class RewriteRulesStorage::IRewriteRulesStorage
{
public:
    virtual ~IRewriteRulesStorage() = default;

    [[nodiscard]] virtual bool exists(const std::string & path) const = 0;

    [[nodiscard]] virtual std::vector<std::string> list() const = 0;

    [[nodiscard]] virtual std::string read(const std::string & path) const = 0;

    virtual void write(const std::string & path, const std::string & data, bool replace) = 0;

    virtual void remove(const std::string & path) = 0;

    virtual bool removeIfExists(const std::string & path) = 0;

    [[nodiscard]] virtual bool isReplicated() const = 0;

    virtual bool waitUpdate(size_t /* timeout */) { return false; }

    /// Called once the snapshot the last `list` returned has actually been read and published
    /// in memory. Until then `waitUpdate` must keep reporting the update as outstanding, so
    /// that a reload which failed halfway is retried instead of being taken for done.
    virtual void commitUpdate() {}

    /// Whether the storage is still in the state the last `list` observed. `getAll` reads the
    /// rules one at a time after listing them, so the rules it has read form a real snapshot only
    /// if nothing changed in between. A local storage is changed only under `RewriteRules::mutex`,
    /// which the reload holds, so it is always current.
    [[nodiscard]] virtual bool isListedSnapshotCurrent() const { return true; }
};


class RewriteRulesStorage::LocalStorage : public IRewriteRulesStorage, protected WithContext
{
public:
    LocalStorage(ContextPtr context_, const std::string & path_)
        : WithContext(context_)
        , root_path(pathFromString(path_))
    {
        if (fs::exists(root_path))
            cleanup();
    }

    ~LocalStorage() override = default;

    [[nodiscard]] bool isReplicated() const override { return false; }

    [[nodiscard]] std::vector<std::string> list() const override
    {
        if (!fs::exists(root_path))
            return {};

        std::vector<std::string> elements;
        for (fs::directory_iterator it{root_path}; it != fs::directory_iterator{}; ++it)
        {
            const auto & current_path = it->path();
            if (current_path.extension() == ".sql")
            {
                /// A `/`-separated UTF-8 string on every platform: `listRules` takes the rule
                /// name out of it as a string.
                elements.push_back(pathToGenericString(current_path));
            }
            else
            {
                LOG_WARNING(
                    getLogger("LocalStorage"),
                    "Unexpected file {} in query rule directory",
                    pathToString(current_path.filename())
                );
            }
        }

        /// The application order of rules is determined by the `query_rules` setting, not by
        /// the order in which the rules were created, so the storage does not preserve any
        /// creation order. Sort by path only so that listing (e.g. `system.query_rules`) is
        /// deterministic across restarts.
        std::sort(elements.begin(), elements.end());
        return elements;
    }

    [[nodiscard]] bool exists(const std::string & file_name) const override
    {
        return fs::exists(getPath(file_name));
    }

    [[nodiscard]] std::string read(const std::string & file_name) const override
    {
        ReadBufferFromFile in(pathToString(getPath(file_name)));
        std::string data;
        readStringUntilEOF(data, in);
        return data;
    }

    void write(const std::string & file_name, const std::string & data, bool replace) override
    {
        const auto target_path = getPath(file_name);

        if (fs::exists(target_path))
        {
            if (!replace)
            {
                throw Exception(
                    ErrorCodes::REWRITE_RULE_ALREADY_EXISTS,
                    "File {} for query rule already exists",
                    file_name
                );
            }
        }
        else if (replace)
        {
            /// `ALTER RULE` must only update an existing rule, never (re)create one.
            throw Exception(
                ErrorCodes::REWRITE_RULE_DOESNT_EXIST,
                "File {} for query rule doesn't exist",
                file_name
            );
        }

        fs::create_directories(root_path);

        auto tmp_path = getPath(file_name + ".tmp");
        WriteBufferFromFile out(pathToString(tmp_path), data.size(), O_WRONLY | O_CREAT | O_EXCL);

        /// Remove the temporary file if any step below fails; otherwise every retry for the same rule
        /// would fail on `O_EXCL` until the stale file is cleaned up at the next server start.
        bool renamed = false;
        SCOPE_EXIT({
            if (!renamed)
            {
                std::error_code ec;
                fs::remove(tmp_path, ec);
            }
        });

        writeString(data, out);

        out.next();
        if (getContext()->getSettingsRef()[Setting::fsync_metadata])
            out.sync();
        out.close();

        fs::rename(tmp_path, target_path);
        renamed = true;
    }

    void remove(const std::string & file_name) override
    {
        if (!removeIfExists(file_name))
        {
            throw Exception(
                ErrorCodes::REWRITE_RULE_DOESNT_EXIST,
                "Cannot remove `{}`, because it doesn't exist", file_name);
        }
    }

    bool removeIfExists(const std::string & file_name) override
    {
        return fs::remove(getPath(file_name));
    }

protected:
    /// A `std::filesystem::path` and not a string: it does not convert to and from `std::string`
    /// implicitly on every platform (`path::value_type` is `wchar_t` on Windows), so the
    /// conversions are spelled out with `pathFromString` / `pathToString` where a string is needed.
    fs::path root_path;

    [[nodiscard]] fs::path getPath(const std::string & file_name) const
    {
        const auto file_name_as_path = pathFromString(file_name);
        if (file_name_as_path.is_absolute())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Filename {} cannot be an absolute path", file_name);

        return root_path / file_name_as_path;
    }

private:
    void cleanup()
    {
        std::vector<fs::path> files_to_remove;
        for (fs::directory_iterator it{root_path}; it != fs::directory_iterator{}; ++it)
        {
            const auto & current_path = it->path();
            if (current_path.extension() == ".tmp")
                files_to_remove.push_back(current_path);
        }
        for (const auto & file : files_to_remove)
            fs::remove(file);
    }
};

class RewriteRulesStorage::ZooKeeperStorage : public IRewriteRulesStorage, protected WithContext
{
private:
    std::string root_path;
    /// Serializes access to the mutable members below (`zookeeper_client`, `wait_event`,
    /// `collections_node_cversion`, `max_child_mzxid`). The background watcher calls
    /// `waitUpdate` without holding `RewriteRules::mutex`, while `CREATE`/`ALTER`/`DROP
    /// RULE` reach `write`/`remove`/`list` on the same instance. Without this lock both
    /// paths could enter `getClient` and read/reset `zookeeper_client` concurrently when
    /// the Keeper session expires. `RewriteRules::mutex` is always acquired before this
    /// one (DDL and reload paths), and `waitUpdate` takes only this one, so the lock
    /// order is consistent and cannot deadlock.
    mutable std::mutex zk_mutex;
    mutable zkutil::ZooKeeperPtr zookeeper_client{nullptr};
    mutable Coordination::EventPtr wait_event;
    /// The Keeper state of the rule set this replica currently serves, and the state of the
    /// snapshot the last `list` observed. They are separate because `list` only starts a
    /// reload: the rules are read one znode at a time afterwards, and that can fail. Were
    /// `list` to advance the served state directly, a reload that threw halfway would leave
    /// `waitUpdate` comparing against a state this replica never loaded, see no delta, and
    /// stop retrying - so the replica would keep applying the stale rule set until the next
    /// `CREATE`/`ALTER`/`DROP RULE` moved Keeper again. `commitUpdate` promotes `armed_*`
    /// into `loaded_*`, and is called only once the new rules are published in memory.
    mutable Int32 loaded_node_cversion = 0;
    mutable Int32 armed_node_cversion = 0;
    /// zxid of the most recent data modification across rule znodes, as observed by
    /// the last `list`. `ALTER RULE` changes only the data of a child znode, which
    /// does not affect the parent's `cversion`, so it has to be tracked separately.
    mutable Int64 loaded_max_child_mzxid = 0;
    mutable Int64 armed_max_child_mzxid = 0;

public:
    ZooKeeperStorage(ContextPtr context_, const std::string & path_)
        : WithContext(context_)
        , root_path(path_)
    {
        if (root_path.empty())
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Collections path cannot be empty");

        if (root_path != "/" && root_path.back() == '/')
            root_path.resize(root_path.size() - 1);
        if (root_path.front() != '/')
            root_path = "/" + root_path;

        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::ZooKeeperStorage");
        std::lock_guard lock(zk_mutex);
        auto client = getClient(lock);
        if (root_path != "/" && !client->exists(root_path))
        {
            client->createAncestors(root_path);
            client->createIfNotExists(root_path, "");
        }
    }

    ~ZooKeeperStorage() override = default;

    bool isReplicated() const override { return true; }

    bool waitUpdate(size_t timeout) override
    {
        Coordination::EventPtr event;
        {
            std::lock_guard lock(zk_mutex);
            event = wait_event;
        }

        /// `list` has not run yet (nothing loaded), so report an update to trigger
        /// the initial load.
        if (!event)
        {
            return true;
        }

        /// Block for the watch WITHOUT holding `zk_mutex`. Holding it here would stall
        /// concurrent `CREATE`/`ALTER`/`DROP RULE` storage operations for the whole
        /// timeout. `Poco::Event::tryWait` is itself thread-safe.
        if (event->tryWait(toPocoMilliseconds(timeout)))
        {
            return true;
        }

        /// Timed out: the child-list watch did not fire, but a data-only `ALTER RULE`
        /// on another replica modifies only a child znode's data (no parent watch).
        /// Re-acquire `zk_mutex` to inspect Keeper and read the shared members.
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::waitUpdate");
        return !isInState(lock, loaded_node_cversion, loaded_max_child_mzxid);
    }

    bool isListedSnapshotCurrent() const override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::isListedSnapshotCurrent");
        return isInState(lock, armed_node_cversion, armed_max_child_mzxid);
    }

    void commitUpdate() override
    {
        std::lock_guard lock(zk_mutex);
        loaded_node_cversion = armed_node_cversion;
        loaded_max_child_mzxid = armed_max_child_mzxid;
    }

    /// Whether Keeper is still in the state described by `node_cversion` and `max_child_mzxid`.
    /// Creating or removing a rule changes the parent's `cversion`. `ALTER RULE` changes only the
    /// data of a rule znode, which keeps the parent's `cversion` intact, but it gives that znode an
    /// `mzxid` greater than any seen before, so it changes the maximum `mzxid` across the rules.
    bool isInState(std::lock_guard<std::mutex> & lock, Int32 node_cversion, Int64 max_child_mzxid) const
    {
        std::string res;
        Coordination::Stat stat;
        auto client = getClient(lock);

        if (!client->tryGet(root_path, res, &stat))
        {
            chassert(false);
            return true;
        }

        if (stat.cversion != node_cversion)
            return false;

        Int64 current_max_mzxid = 0;
        for (const auto & child : client->getChildren(root_path))
        {
            Coordination::Stat child_stat;
            if (client->exists(getPath(child), &child_stat))
                current_max_mzxid = std::max(current_max_mzxid, child_stat.mzxid);
        }
        return current_max_mzxid == max_child_mzxid;
    }

    std::vector<std::string> list() const override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::list");
        if (!wait_event)
            wait_event = std::make_shared<Poco::Event>();

        Coordination::Stat stat;
        auto client = getClient(lock);
        auto children = client->getChildren(root_path, &stat, wait_event);
        armed_node_cversion = stat.cversion;

        Int64 current_max_mzxid = 0;
        std::vector<std::string> result;
        result.reserve(children.size());
        for (const auto & child : children)
        {
            Coordination::Stat child_stat;
            /// Watch each rule znode as well: `ALTER RULE` on another replica changes
            /// only the data of a child, which fires no watch on the parent.
            if (client->exists(getPath(child), &child_stat, wait_event))
            {
                result.push_back(child);
                current_max_mzxid = std::max(current_max_mzxid, child_stat.mzxid);
            }
        }
        armed_max_child_mzxid = current_max_mzxid;

        /// The application order of rules is determined by the `query_rules` setting, not by
        /// the order in which the rules were created, so do not order by the znode `czxid`.
        /// Sort by name only so that listing (e.g. `system.query_rules`) is deterministic.
        std::sort(result.begin(), result.end());
        return result;
    }

    bool exists(const std::string & file_name) const override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::exists");
        return getClient(lock)->exists(getPath(file_name));
    }

    std::string read(const std::string & file_name) const override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::read");
        return getClient(lock)->get(getPath(file_name));
    }

    void write(const std::string & file_name, const std::string & data, bool replace) override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::write");
        if (replace)
        {
            /// `ALTER RULE` must only update an existing rule, never (re)create one.
            /// `RewriteRules::updateRule` checks only the (possibly stale) local cache
            /// before reaching this point, so a concurrent `DROP RULE` on one replica
            /// followed by `ALTER RULE` on another would, with `createOrUpdate`,
            /// resurrect the dropped znode and diverge the replicated state from the
            /// user's intent. Update the existing node and fail if it is gone instead.
            auto code = getClient(lock)->trySet(getPath(file_name), data);

            if (code == Coordination::Error::ZNONODE)
            {
                throw Exception(
                    ErrorCodes::REWRITE_RULE_DOESNT_EXIST,
                    "File {} for query rule doesn't exist",
                    file_name
                );
            }

            if (code != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(code, getPath(file_name));
        }
        else
        {
            auto code = getClient(lock)->tryCreate(getPath(file_name), data, zkutil::CreateMode::Persistent);

            if (code == Coordination::Error::ZNODEEXISTS)
            {
                throw Exception(
                    ErrorCodes::REWRITE_RULE_ALREADY_EXISTS,
                    "File {} for query rule already exists",
                    file_name
                );
            }

            /// Require successful persistence. Any other code (e.g. ZNONODE if the
            /// root znode disappeared) must not be ignored, otherwise the rule would
            /// be added to local memory while missing in Keeper, diverging across
            /// replicas and after reload.
            if (code != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(code, getPath(file_name));
        }
    }

    void remove(const std::string & file_name) override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::remove");
        getClient(lock)->remove(getPath(file_name));
    }

    bool removeIfExists(const std::string & file_name) override
    {
        std::lock_guard lock(zk_mutex);
        auto component_guard = Coordination::setCurrentComponent("RewriteRulesStorage::removeIfExists");
        auto code = getClient(lock)->tryRemove(getPath(file_name));
        if (code == Coordination::Error::ZOK)
            return true;
        if (code == Coordination::Error::ZNONODE)
            return false;
        throw Coordination::Exception::fromPath(code, getPath(file_name));
    }

private:
    /// Requires `zk_mutex` to be held: it reads and may reset `zookeeper_client`.
    zkutil::ZooKeeperPtr getClient(std::lock_guard<std::mutex> & /*zk_lock*/) const
    {
        if (!zookeeper_client || zookeeper_client->expired())
        {
            zookeeper_client = getContext()->getZooKeeper();
            zookeeper_client->sync(root_path);
        }
        return zookeeper_client;
    }

    std::string getPath(const std::string & file_name) const
    {
        /// A znode path, not a filesystem path, so it is joined as a string: `std::filesystem`
        /// would append the host's separator (a backslash on Windows, an ordinary character in
        /// a znode name) and would not call a path with a leading `/` absolute there.
        if (file_name.starts_with('/'))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Filename {} cannot be an absolute path", file_name);

        return zkutil::joinZooKeeperPath(root_path, file_name);
    }
};

RewriteRulesStorage::RewriteRulesStorage(
    std::shared_ptr<IRewriteRulesStorage> storage_,
    ContextPtr context_)
    : WithContext(context_)
    , impl_storage(std::move(storage_))
{
}

MutableRewriteRuleObjectPtr RewriteRulesStorage::get(const std::string & rule_name) const
{
    const auto query = readCreateQuery(rule_name);
    return RewriteRuleObject::create(query);
}

RewriteRuleObjectsList RewriteRulesStorage::getAll() const
{
    /// Listing fixes only the set of rule names: the rules are read one at a time afterwards. Were
    /// `ALTER RULE r1` and `ALTER RULE r2` committed (possibly on different replicas) between the
    /// reads of `r1` and `r2`, the result would hold the old `r1` and the new `r2` - a rule set that
    /// never existed in the storage. Retry until the storage is unchanged across the reads, so that
    /// the result is a real snapshot of one state.
    static constexpr size_t max_snapshot_read_attempts = 10;
    for (size_t attempt = 0; attempt < max_snapshot_read_attempts; ++attempt)
    {
        auto result = readRules(listRules());
        if (impl_storage->isListedSnapshotCurrent())
            return result;
    }

    throw Exception(
        ErrorCodes::KEEPER_EXCEPTION,
        "Cannot read a consistent snapshot of rewrite rules: the rules kept changing during {} attempts",
        max_snapshot_read_attempts);
}

RewriteRuleObjectsList RewriteRulesStorage::readRules(const std::vector<std::string> & rule_names) const
{
    RewriteRuleObjectsList result;

    /// The reload has listed the rules but read none of them yet. This is the window in which a
    /// replicated reload can still fail after `list` has observed a new Keeper snapshot, which is
    /// what `commitUpdate` exists for; the fault makes that window reachable from a test.
    fiu_do_on(FailPoints::rewrite_rules_reload_fail_after_list,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault after listing the rewrite rules");
    });

    for (const auto & rule_name : rule_names)
    {
        const bool already_present = std::any_of(
            result.begin(), result.end(),
            [&](const auto & entry) { return entry.first == rule_name; });
        if (already_present)
        {
            throw Exception(
                ErrorCodes::REWRITE_RULE_ALREADY_EXISTS,
                "Found duplicate rewrite rule `{}`",
                rule_name);
        }
        try
        {
            result.emplace_back(rule_name, get(rule_name));
        }
        catch (const Coordination::Exception & e)
        {
            /// A concurrent `DROP RULE` on another replica may have removed the rule
            /// znode between listing and reading it. This is expected in a replicated
            /// setup - the next reload cycle will reflect the converged state.
            if (e.code == Coordination::Error::ZNONODE)
            {
                LOG_DEBUG(
                    getLogger("RewriteRulesStorage"),
                    "Rewrite rule `{}` was removed while reading, skipping",
                    rule_name);
                continue;
            }
            throw;
        }
    }
    return result;
}

void RewriteRulesStorage::create(const RewriteRuleObjectPtr & create_query)
{
    writeCreateQuery(create_query->getCreateQuery().rule_name, create_query->getCreateQuery().whole_query);
}

void RewriteRulesStorage::remove(const std::string & rule_name)
{
    const auto file_name = getFileName(rule_name);
    impl_storage->remove(file_name);
    LOG_INFO(
        getLogger("RewriteRulesStorage"),
        "Removed rewrite rule `{}` ({} `{}`) from {} storage",
        rule_name,
        isReplicated() ? "znode" : "file",
        file_name,
        isReplicated() ? "ZooKeeper/Keeper" : "local");
}

bool RewriteRulesStorage::removeIfExists(const std::string & rule_name)
{
    const auto file_name = getFileName(rule_name);
    const bool removed = impl_storage->removeIfExists(file_name);
    if (removed)
        LOG_INFO(
            getLogger("RewriteRulesStorage"),
            "Removed rewrite rule `{}` ({} `{}`) from {} storage",
            rule_name,
            isReplicated() ? "znode" : "file",
            file_name,
            isReplicated() ? "ZooKeeper/Keeper" : "local");
    return removed;
}

void RewriteRulesStorage::update(const RewriteRuleObjectPtr & update_query)
{
    writeCreateQuery(
        update_query->getCreateQuery().rule_name,
        update_query->getCreateQuery().whole_query,
        true
    );
}

std::vector<std::string> RewriteRulesStorage::listRules() const
{
    auto paths = impl_storage->list();
    std::vector<std::string> rules;
    rules.reserve(paths.size());
    for (const auto & path : paths)
    {
        /// `path` is a `/`-separated UTF-8 path in both backends: a file of `LocalStorage` read
        /// back generically, or a child of the Keeper node of `ZooKeeperStorage`. So its stem is
        /// taken as a string and not through `std::filesystem`, which on Windows would decode the
        /// name through the active code page and split it at `\` as well.
        const size_t last_slash = path.rfind('/');
        std::string_view file_name = path;
        if (last_slash != std::string::npos)
            file_name.remove_prefix(last_slash + 1);
        /// As in `std::filesystem::path::stem`, a leading dot does not start an extension.
        const size_t last_dot = file_name.rfind('.');
        if (last_dot != std::string_view::npos && last_dot != 0)
            file_name = file_name.substr(0, last_dot);
        rules.push_back(unescapeForFileName(std::string(file_name)));
    }
    return rules;
}

ASTCreateRewriteRuleQuery RewriteRulesStorage::readCreateQuery(const std::string & rule_name) const
{
    const auto path = getFileName(rule_name);
    auto query = impl_storage->read(path);

    /// The stored statement was parsed and validated when the rule was created, and
    /// `checkReadsBack` has checked there that it reads back as the same rule here.
    auto ast = parseStoredCreateQuery(query, "in file " + path);
    const auto & create_query = ast->as<const ASTCreateRewriteRuleQuery &>();
    return create_query;
}

void RewriteRulesStorage::checkReadsBack(const ASTCreateRewriteRuleQuery & query, bool allow_settings_after_format_in_insert)
{
    /// The session that runs `CREATE RULE` / `ALTER RULE` may parse the statement in a way the
    /// reader does not: with `allow_settings_after_format_in_insert` a template can have `SETTINGS`
    /// after the `FORMAT` of an `INSERT`, which the default parser either does not accept at all
    /// (`INSERT INTO t SELECT 1 FORMAT TSV SETTINGS ...`), or gives to another part of the query
    /// (`EXPLAIN SYNTAX INSERT INTO t SELECT 1 FORMAT TSV SETTINGS ...`: to the `EXPLAIN`). A rule
    /// stored like that would be accepted now and then fail every later read - at the next server
    /// startup as well, where it would stop the server from starting - or be silently replaced by a
    /// different rule at the next reload. So such a statement is refused before it is stored.
    const auto description = "in the definition of rewrite rule " + backQuote(query.rule_name);

    ASTPtr read_back;
    try
    {
        read_back = parseStoredCreateQuery(query.whole_query, description);
    }
    catch (Exception & e)
    {
        if (allow_settings_after_format_in_insert)
            e.addMessage(
                "The definition of a rewrite rule is stored as text and is parsed with the default settings when it is "
                "read back, so it must not depend on `allow_settings_after_format_in_insert`, which is enabled in this session");
        throw;
    }

    if (!allow_settings_after_format_in_insert)
        return;

    /// Both sides are parsed from the stored text, so that only the setting differs between them. The
    /// templates of `query` are not comparable to it node by node: they were parsed from the text as the
    /// user wrote it, and the type of a placeholder keeps the whitespace before its closing brace
    /// (`{x:Int}` is stored as `{ x : Int }` and reads back with the type `Int `, which the rules trim).
    const auto in_session = parseStoredCreateQuery(query.whole_query, description, /*allow_settings_after_format_in_insert=*/ true);

    const auto & lhs = in_session->as<const ASTCreateRewriteRuleQuery &>();
    const auto & rhs = read_back->as<const ASTCreateRewriteRuleQuery &>();
    if (lhs.rule_name != rhs.rule_name
        || lhs.is_reject != rhs.is_reject
        || lhs.reject_message != rhs.reject_message
        || !isSameTemplate(lhs.source_query, rhs.source_query)
        || !isSameTemplate(lhs.resulting_query, rhs.resulting_query))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Rewrite rule `{}` cannot be stored: its definition is stored as text and is parsed with the default "
            "settings when it is read back, and parsed like that it is a different rule. The definition must not "
            "depend on `allow_settings_after_format_in_insert`, which is enabled in this session",
            query.rule_name);
}

void RewriteRulesStorage::writeCreateQuery(const String & rule_name, const String & create_query, bool replace)
{
    impl_storage->write(getFileName(rule_name), create_query, replace);
}

bool RewriteRulesStorage::isReplicated() const
{
    return impl_storage->isReplicated();
}

void RewriteRulesStorage::commitUpdate()
{
    impl_storage->commitUpdate();
}

bool RewriteRulesStorage::waitUpdate()
{
    if (!impl_storage->isReplicated())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Periodic updates are not supported");
    }

    const auto & config = Context::getGlobalContextInstance()->getConfigRefSlow();
    const size_t timeout = config.getUInt(rewrite_rules_storage_config_path + ".update_timeout_ms", 5000);

    return impl_storage->waitUpdate(timeout);
}

std::unique_ptr<RewriteRulesStorage> RewriteRulesStorage::create(const ContextPtr & context_)
{
    const auto & config = context_->getConfigRefSlow();
    const auto storage_type = config.getString(rewrite_rules_storage_config_path + ".type", "local");

    if (storage_type == "local")
    {
        const auto path = config.getString(
            rewrite_rules_storage_config_path + ".path",
            pathToGenericString(pathFromString(context_->getPath()) / "query_rules"));

        LOG_TRACE(getLogger("RewriteRulesStorage"),
                  "Using local storage for rewrite rules at path: {}", path);

        auto local_storage = std::make_unique<RewriteRulesStorage::LocalStorage>(context_, path);

        return std::unique_ptr<RewriteRulesStorage>(
            new RewriteRulesStorage(std::move(local_storage), context_));
    } else if (storage_type == "zookeeper" || storage_type == "keeper")
    {
        const auto path = config.getString(rewrite_rules_storage_config_path + ".path");

        LOG_TRACE(getLogger("RewriteRulesStorage"),
                  "Using ZooKeeper storage for rewrite rules at path: {}", path);

        auto zk_storage = std::make_unique<RewriteRulesStorage::ZooKeeperStorage>(context_, path);

        return std::unique_ptr<RewriteRulesStorage>(
            new RewriteRulesStorage(std::move(zk_storage), context_));
    }

    throw Exception(
        ErrorCodes::INVALID_CONFIG_PARAMETER,
        "Unknown storage for rewrite rules: {}", storage_type);
}

}
