#include <base/pathToString.h>
#include <Access/AccessControl.h>
#include <Access/Role.h>
#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Access/User.h>
#include <Core/ProtocolDefines.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/NetException.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <base/sort.h>
#include <Poco/Net/NetException.h>
#include <Common/DNSResolver.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/config_version.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/isLocalAddress.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif


namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsUInt64 distributed_ddl_entry_format_version;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    }

namespace ServerSetting
{
    extern const ServerSettingsBool distributed_ddl_use_initial_user_and_roles;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_TYPE_OF_QUERY;
    extern const int INCONSISTENT_CLUSTER_DEFINITION;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_IS_PROHIBITED;
    extern const int DNS_ERROR;
    extern const int UNKNOWN_USER;
    extern const int UNKNOWN_ROLE;
    extern const int NOT_IMPLEMENTED;
}


String HostID::readableString() const
{
    return host_name + ":" + DB::toString(port);
}

HostID HostID::fromString(const String & host_port_str)
{
    HostID res;
    std::tie(res.host_name, res.port) = Cluster::Address::fromString(host_port_str);
    return res;
}


String HostID::bracketIPv6Host(const String & host)
{
    if (host.contains(':') && !host.starts_with('['))
        return '[' + host + ']';
    return host;
}

bool HostID::isLocalAddress(UInt16 clickhouse_port) const
{
    auto address = DNSResolver::instance().resolveAddress(host_name, port);
    return DB::isLocalAddress(address, clickhouse_port);
}

bool HostID::isLoopbackHost() const
{
    try
    {
        auto address = DNSResolver::instance().resolveAddress(host_name, port);
        return address.host().isLoopback();
    }
    catch (const DB::NetException &)
    {
        /// Avoid "Host not found" exceptions
        return false;
    }
    catch (const Poco::Net::NetException &)
    {
        /// Avoid "Host not found" exceptions
        return false;
    }
}

void DDLLogEntry::assertVersion() const
{
    /// Older servers write version-1 empty entries to a `Replicated` database log; drop this when no supported release does.
    bool is_old_empty_entry = version > 0 && version < NORMALIZE_CREATE_ON_INITIATOR_VERSION && query.empty();
    if ((version < NORMALIZE_CREATE_ON_INITIATOR_VERSION && !is_old_empty_entry) || version > DDL_ENTRY_FORMAT_MAX_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported DDLLogEntry format version: {}. "
                                                            "Supported versions are from {} to {}",
                        version, NORMALIZE_CREATE_ON_INITIATOR_VERSION, DDL_ENTRY_FORMAT_MAX_VERSION);
}

void DDLLogEntry::setSettingsIfRequired(ContextPtr context)
{
    version = context->getSettingsRef()[Setting::distributed_ddl_entry_format_version];
    if (version < NORMALIZE_CREATE_ON_INITIATOR_VERSION || version > DDL_ENTRY_FORMAT_MAX_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported distributed_ddl_entry_format_version: {}. "
                                                            "Supported versions are from {} to {}",
                        version, NORMALIZE_CREATE_ON_INITIATOR_VERSION, DDL_ENTRY_FORMAT_MAX_VERSION);

    /// Older servers reject entry version 3, because they wrote the setting value 3 as version 2.
    version = std::max(version, OPENTELEMETRY_ENABLED_VERSION);

    parent_table_uuid = context->getParentTable();
    if (parent_table_uuid.has_value())
        version = std::max(version, PARENT_TABLE_UUID_VERSION);

    settings.emplace(context->getSettingsRef().changes());

    /// These settings are interpreted only at the initiator: they shape the final query
    /// (`select`, `order`, `sort`, `filter`, `limit`, `offset`, `page`, `additional_result_filter`),
    /// shape how data is parsed from / serialised to the client (`format`, `input_format`,
    /// `output_format`, `default_format`, `compression`), select the initiator's default database
    /// (`database`, the equivalent of `USE`), or drive the HTTP query-construction / path routing on
    /// the initiator only (`http_allow_database_as_path`, `http_allow_table_as_file`,
    /// `http_allow_filters_as_path`, `http_allow_filters_as_unrecognized_url_parameters`,
    /// `implicit_table_at_top_level`). Forwarding them to the hosts that pick up this DDL entry is at
    /// best meaningless for a DDL query and at worst harmful — `database` in particular makes the
    /// executing host `USE` the initiator's database, which may not exist there and aborts the task,
    /// leaving `ON CLUSTER` queries hanging until `distributed_ddl_task_timeout`; and a new setting
    /// name reaches an older worker during a rolling upgrade as `UNKNOWN_SETTING`. Strip them here,
    /// mirroring `ClusterProxy::stripInitiatorOnlySettings`.
    static constexpr std::array initiator_only_settings = {
        "database", "select", "order", "sort", "filter", "additional_result_filter",
        "limit", "offset", "page", "format", "input_format", "output_format", "default_format", "compression",
        "http_allow_database_as_path", "http_allow_table_as_file", "http_allow_filters_as_path",
        "http_allow_filters_as_unrecognized_url_parameters", "implicit_table_at_top_level"};
    for (const auto * name : initiator_only_settings)
        settings->removeSetting(name);
}

void DDLLogEntry::setInitiatorUserIfRequired(ContextPtr context)
{
    if (!context->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles] || !context->getUserID())
        return;

    auto user_name = context->getUserName();
    /// `toString` writes the name as is, and `parse` reads it up to a tab or a line feed.
    if (user_name.find_first_of("\t\n") != String::npos)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot run a distributed DDL query as user {} with distributed_ddl_use_initial_user_and_roles: the name contains a tab or a line feed",
            backQuote(user_name));

    version = std::max(version, INITIATOR_USER_VERSION);
    initiator_user = std::move(user_name);
    initiator_user_roles = context->getAccessControl().tryReadNames(context->getCurrentRoles());
}

String DDLLogEntry::toString() const
{
    WriteBufferFromOwnString wb;

    wb << "version: " << version << "\n";
    wb << "query: " << escape << query << "\n";

    if (!hosts.empty())
    {
        Strings host_id_strings(hosts.size());
        std::transform(hosts.begin(), hosts.end(), host_id_strings.begin(), HostID::applyToString);
        wb << "hosts: " << host_id_strings << "\n";
    }

    wb << "initiator: " << initiator << "\n";

    if (settings && !settings->empty())
    {
        ASTSetQuery ast;
        ast.is_standalone = false;
        ast.changes = *settings;
        wb << "settings: " << ast.formatWithSecretsOneLine() << "\n";
    }

    if (version >= OPENTELEMETRY_ENABLED_VERSION)
        wb << "tracing: " << this->tracing_context;
    /// NOTE: OPENTELEMETRY_ENABLED_VERSION has new line in TracingContext::serialize(), so no need to add one more

    if (version >= PRESERVE_INITIAL_QUERY_ID_VERSION)
    {
        writeString("initial_query_id: ", wb);
        writeEscapedString(initial_query_id, wb);
        writeChar('\n', wb);
    }

    if (version >= BACKUP_RESTORE_FLAG_IN_ZK_VERSION)
        wb << "is_backup_restore: " << is_backup_restore << "\n";

    if (version >= PARENT_TABLE_UUID_VERSION)
    {
        wb << "parent: ";
        if (parent_table_uuid.has_value())
            wb << parent_table_uuid.value();
        else
            wb << "-";
        wb << "\n";
    }

    if (version >= INITIATOR_USER_VERSION)
    {
        wb << "initiator_user: " << initiator_user << "\n";
        wb << "initiator_roles: " << initiator_user_roles << "\n";
    }

    return wb.str();
}

void DDLLogEntry::parse(const String & data)
{
    ReadBufferFromString rb(data);

    rb >> "version: " >> version >> "\n";
    rb >> "query: " >> escape >> query >> "\n";

    if (version > 0 && version < NORMALIZE_CREATE_ON_INITIATOR_VERSION && !query.empty())
    {
        /// Only to report the rejection under the host ID the initiator waits for; the entry is still rejected below.
        Strings legacy_host_id_strings;
        if (!rb.eof() && *rb.position() == 'h')
            rb >> "hosts: " >> legacy_host_id_strings >> "\n";
        hosts.resize(legacy_host_id_strings.size());
        std::transform(legacy_host_id_strings.begin(), legacy_host_id_strings.end(), hosts.begin(), HostID::fromString);
    }

    assertVersion();

    Strings host_id_strings;
    if (!rb.eof() && *rb.position() == 'h')
        rb >> "hosts: " >> host_id_strings >> "\n";
    if (!rb.eof() && *rb.position() == 'i')
        rb >> "initiator: " >> initiator >> "\n";
    if (!rb.eof() && *rb.position() == 's')
    {
        String settings_str;
        rb >> "settings: " >> settings_str >> "\n";
        ParserSetQuery parser{true};
        constexpr UInt64 max_depth = 16;
        constexpr UInt64 max_backtracks = DBMS_DEFAULT_MAX_PARSER_BACKTRACKS;
        ASTPtr settings_ast = parseQuery(
            parser, settings_str, Context::getGlobalContextInstance()->getSettingsRef()[Setting::max_query_size], max_depth, max_backtracks);
        settings.emplace(std::move(settings_ast->as<ASTSetQuery>()->changes));
    }

    if (version >= OPENTELEMETRY_ENABLED_VERSION)
    {
        if (!rb.eof() && *rb.position() == 't')
            rb >> "tracing: " >> this->tracing_context;
    }

    if (version >= PRESERVE_INITIAL_QUERY_ID_VERSION)
    {
        checkString("initial_query_id: ", rb);
        readEscapedString(initial_query_id, rb);
        checkChar('\n', rb);
    }

    if (version >= BACKUP_RESTORE_FLAG_IN_ZK_VERSION)
    {
        checkString("is_backup_restore: ", rb);
        readBoolText(is_backup_restore, rb);
        checkChar('\n', rb);
    }

    if (version >= PARENT_TABLE_UUID_VERSION)
    {
        rb >> "parent: ";
        if (!checkChar('-', rb))
        {
            UUID uuid;
            rb >> uuid;
            parent_table_uuid = uuid;
        }
        rb >> "\n";
    }

    if (version >= INITIATOR_USER_VERSION)
    {
        rb >> "initiator_user: " >> initiator_user >> "\n";
        rb >> "initiator_roles: " >> initiator_user_roles >> "\n";
    }

    assertEOF(rb);

    if (!host_id_strings.empty())
    {
        hosts.resize(host_id_strings.size());
        std::transform(host_id_strings.begin(), host_id_strings.end(), hosts.begin(), HostID::fromString);
    }
}


std::optional<std::pair<UUID, std::vector<UUID>>> DDLTaskBase::resolveInitiatorUserAndRoles(ContextPtr from_context, bool throw_if_not_found) const
{
    const bool preserve_user = from_context->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles];
    if (!preserve_user || entry.initiator_user.empty())
        return {};

    const auto & access_control = from_context->getAccessControl();

    /// Find the user by name
    auto user_id = access_control.find<User>(entry.initiator_user);
    if (!user_id)
    {
        if (throw_if_not_found)
            throw Exception(ErrorCodes::UNKNOWN_USER, "User '{}' required for executing distributed DDL query is not found on this instance", entry.initiator_user);
        return {};
    }

    /// Find all roles by name
    std::vector<UUID> role_ids;
    role_ids.reserve(entry.initiator_user_roles.size());
    for (const auto & role_name : entry.initiator_user_roles)
    {
        auto role_id = access_control.find<Role>(role_name);
        if (!role_id)
        {
            if (throw_if_not_found)
                throw Exception(ErrorCodes::UNKNOWN_ROLE, "Role '{}' required for executing distributed DDL query is not found on this instance", role_name);
            return {};
        }
        role_ids.push_back(*role_id);
    }

    return std::make_pair(*user_id, std::move(role_ids));
}


void DDLTaskBase::parseQueryFromEntry(ContextPtr context)
{
    const char * begin = entry.query.data();
    const char * end = begin + entry.query.size();

    /// The profile that applies to the entry is the one of the user that will actually execute it: with
    /// `distributed_ddl_use_initial_user_and_roles`, `makeQueryContext` installs the initiator's user and
    /// roles before clamping `entry.settings`. Resolve them here as well, so that this pre-parse uses the
    /// same settings and constraints as execution instead of the worker's own profile. A user or a role
    /// missing on this host is not reported here - the query cannot execute anyway and `makeQueryContext`
    /// throws `UNKNOWN_USER` / `UNKNOWN_ROLE` for it right after.
    ContextPtr settings_context = context;
    if (auto initiator_user_and_roles = resolveInitiatorUserAndRoles(context, /* throw_if_not_found= */ false))
    {
        auto initiator_user_context = Context::createCopy(context);
        initiator_user_context->setUser(initiator_user_and_roles->first, initiator_user_and_roles->second);
        settings_context = initiator_user_context;
    }

    const auto & settings = settings_context->getSettingsRef();

    UInt64 max_parser_depth = settings[Setting::max_parser_depth];
    UInt64 max_parser_backtracks = settings[Setting::max_parser_backtracks];

    /// The initiator's changed settings travel with the entry, and `makeQueryContext` applies them to the
    /// execution context clamped to this host's constraints. Parse the entry text under the same parser
    /// limits: a server-owned handler query lifts them by sending `max_parser_depth = 0` /
    /// `max_parser_backtracks = 0` in the entry (see `executeQueryImpl`), which lets an `ON CLUSTER` query
    /// issued by a handler (whose stored text may be nested deeper than this host's defaults allow)
    /// execute on every host of the cluster, while a host that pins the parser limits with constraints
    /// keeps them pinned - for ordinary distributed DDL as well as for handler-issued one.
    if (entry.settings)
    {
        SettingsChanges parser_limit_changes;
        for (const auto & change : *entry.settings)
        {
            if (change.name == "max_parser_depth" || change.name == "max_parser_backtracks")
                parser_limit_changes.push_back(change);
        }

        if (!parser_limit_changes.empty())
        {
            Settings entry_settings = settings_context->getSettingsCopy();
            if (const auto constraints_and_profiles = settings_context->getSettingsConstraintsAndCurrentProfiles())
                constraints_and_profiles->constraints.clamp(entry_settings, parser_limit_changes, SettingSource::QUERY);
            entry_settings.applyChanges(parser_limit_changes);
            max_parser_depth = entry_settings[Setting::max_parser_depth];
            max_parser_backtracks = entry_settings[Setting::max_parser_backtracks];
        }
    }

    ParserQuery parser_query(end, settings[Setting::allow_settings_after_format_in_insert]);
    String description;
    /// The entry text size is not limited: it is the AST the initiator parsed and validated, formatted back to SQL.
    query = parseQuery(parser_query, begin, end, description, 0, max_parser_depth, max_parser_backtracks);
}

void DDLTaskBase::formatRewrittenQuery(ContextPtr context)
{
    /// Convert rewritten AST back to string.
    query_str = query->formatWithSecretsOneLine();
    query_for_logging = query->formatForLogging(context->getSettingsRef()[Setting::log_queries_cut_to_length]);
}

namespace
{

/// `setUser` sets only the access identity. A nested remote query authenticates `initial_user` at `initial_address`
/// against the user's allowed hosts, and the replay is produced by this server.
void setUserNamesOfReplay(const ContextMutablePtr & context, const String & user_name)
{
    context->setCurrentUserName(user_name);
    context->setInitialUserName(user_name);
    context->setAuthenticatedUserName(user_name);
    const auto & initial_address = context->getClientInfo().initial_address;
    if (!initial_address || initial_address->host().isWildcard())
        context->setInitialAddress(Poco::Net::SocketAddress(Poco::Net::IPAddress("127.0.0.1"), 0));
}

}

ContextMutablePtr DDLTaskBase::makeQueryContext(ContextPtr from_context, const ZooKeeperPtr & /*zookeeper*/)
{
    auto query_context = Context::createCopy(from_context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(""); // generate random query_id
    query_context->setDDLOrOnClusterInternal(true);

    /// This host (re-)initiates the DDL query, so any distributed sub-query spawned during its
    /// execution (e.g. the `SELECT` of a `CREATE TABLE ... AS SELECT` reading a `Distributed` table)
    /// treats this host as the initiator. Fill the client version with this server's version;
    /// otherwise it stays 0.0.0 and remote shards apply legacy version compatibility downgrades -
    /// in particular disabling the analyzer for supposedly pre-23.3 initiators (see `TCPHandler`).
    /// That makes the initiator and the shards use different query interpreters, so column names
    /// diverge (identifier `__table1.x` vs result name `x`) and distributed execution fails with
    /// `NOT_FOUND_COLUMN_IN_BLOCK`.
    query_context->setClientVersion(VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH, DBMS_TCP_PROTOCOL_VERSION);

    query_context->setQueryExecutionStartedCallback(query_execution_started_callback);

    if (submitting_user_context)
    {
        /// Give the query the access rights of the submitting session, as `AsynchronousInsertQueue` does. The current roles
        /// include the external roles, which are not granted locally, so set the current roles without the grant check.
        query_context->setUser(
            *submitting_user_context->getUserID(),
            submitting_user_context->getExternalRoles(),
            submitting_user_context->getAuthenticationGrants(),
            submitting_user_context->getAuthenticationValidUntil());
        query_context->setCurrentRoles(submitting_user_context->getCurrentRoles(), /* check_grants = */ false);
        if (!entry.initiator_user.empty())
            setUserNamesOfReplay(query_context, entry.initiator_user);
    }
    else if (auto initiator_user_and_roles = resolveInitiatorUserAndRoles(from_context, /* throw_if_not_found= */ true))
    {
        query_context->setUser(initiator_user_and_roles->first, initiator_user_and_roles->second);
        setUserNamesOfReplay(query_context, entry.initiator_user);
    }

    if (entry.settings)
    {
        /// Clamp settings to the constraints of the local node, similar to how
        /// TCPHandler handles secondary queries. Without this, settings from the
        /// initiator node could bypass stricter constraints on worker nodes.
        /// Work on a copy to avoid mutating the entry, which may be read later
        /// (e.g. by DatabaseReplicatedTask::createSyncedNodeIfNeed) or retried.
        auto settings_changes = *entry.settings;
        query_context->clampToSettingsConstraints(settings_changes, SettingSource::QUERY);
        query_context->applySettingsChanges(settings_changes);

        /// `BACKUP`/`RESTORE ON CLUSTER` runs a per-host continuation on every replica through this DDL
        /// queue, and those hosts derive their S3 credentials from `s3_allow_server_credentials_in_user_queries`.
        /// The initiator's value travels in the entry, but the clamp above silently drops it on a host whose
        /// (default, no-user) profile pins the setting `readonly`, so an on-cluster backup started by a trusted
        /// profile fails. The initiator has already opened the same backup destination under its own, properly
        /// constrained, settings, so honor its decision here rather than re-clamping it. Restricted to backup
        /// and restore because they are the only on-cluster operations whose worker side re-resolves S3
        /// credentials from the session setting; every other DDL keeps the strict clamp. An untrusted initiator
        /// cannot smuggle a `1` in: its own `readonly` constraint keeps the entry value at `0`.
        if (query && query->as<ASTBackupQuery>())
        {
            if (const auto * value = entry.settings->tryGet("s3_allow_server_credentials_in_user_queries"))
                query_context->setSetting("s3_allow_server_credentials_in_user_queries", *value);
        }
    }

    /// `entry.query` (and the `task.query_str` re-formatted from it) is SQL that *this server* produced with
    /// `formatWithSecretsOneLine`, not text the user typed, so the language it is written in is not the
    /// caller's to choose. The initiator's changed settings travel with the entry, though, and `dialect` would
    /// otherwise be applied to the replay parse in `DDLWorker::tryExecuteQuery`: a session that issues
    /// `... ON CLUSTER ...` under `clickhouse_json` (or any other alternative dialect, e.g. through an HTTP
    /// handler whose stored query is executed as ClickHouse SQL regardless of the request `dialect`) would
    /// make every host feed the formatted ClickHouse SQL to the wrong parser. This mirrors
    /// `prepareSecondaryQuerySettings`, which does the same for the interserver path.
    ///
    /// The same reasoning applies to the length of the entry text, but `max_query_size` is NOT reset here:
    /// besides bounding the parse it also bounds the size of the table metadata an `ALTER` may produce
    /// (`checkMetadataDoesNotExceedMaxQuerySize`, which re-validates the resulting definition as well), and
    /// a zero there would silently disable that check on every worker. The replay parse alone is lifted with
    /// `QueryFlags::parse_server_formatted_query_text` in `DDLWorker::tryExecuteQuery`, the same way
    /// `DDLTaskBase::parseQueryFromEntry` parses the entry with no size limit. The parser *depth* /
    /// *backtracks* limits are deliberately NOT lifted either: they bound the work the worker does on behalf
    /// of the initiator, so they keep coming from the entry clamped to this host's constraints
    /// (see `parseQueryFromEntry`).
    query_context->setSetting("dialect", String("clickhouse"));

    return query_context;
}


bool DDLTask::findCurrentHostID(ContextPtr global_context, LoggerPtr log, const ZooKeeperPtr & zookeeper, const std::optional<std::string> & config_host_name)
{
    bool host_in_hostlist = false;
    std::exception_ptr first_exception = nullptr;

    const auto maybe_secure_port = global_context->getTCPPortSecure();
    const auto port = global_context->getTCPPort();

    if (config_host_name)
    {
        if (!isSelfHostname(log, *config_host_name, maybe_secure_port, port))
            throw Exception(
                ErrorCodes::DNS_ERROR,
                "{} is not a local address. Check parameter 'host_name' in the configuration",
                *config_host_name);
    }

    /// The cluster of a Replicated DB lists a bare IPv6 literal in brackets, while `host_name`, `replica_host` and
    /// the hosts of a cluster from the configuration may have either form. Compare the names in one form,
    /// otherwise `host_name` = `::1` does not match the entry host `[::1]` and the task is skipped.
    String self_host_name;
    if (config_host_name)
        self_host_name = HostID::bracketIPv6Host(*config_host_name);

    /// `replica_host` replaces the interserver IO host in the host IDs that Replicated DBs publish, so the cluster
    /// of a Replicated DB lists this server under that name and not under `host_name`. Accept it as a configured
    /// self-name too.
    String advertised_replica_host;
    if (config_host_name && global_context->hasReplicaHost())
        advertised_replica_host = HostID::bracketIPv6Host(global_context->getReplicaHost());

    for (const HostID & host : entry.hosts)
    {
        if (config_host_name)
        {
            const String entry_host_name = HostID::bracketIPv6Host(host.host_name);
            if (self_host_name != entry_host_name && advertised_replica_host != entry_host_name)
                continue;

            if (maybe_secure_port != host.port && port != host.port)
                continue;

            host_in_hostlist = true;
            host_id = host;
            host_id_str = host.toString();
            break;
        }

        try
        {
            if (!isSelfHostID(log, host, maybe_secure_port, port))
                continue;

            if (host.isLoopbackHost())
            {
                String current_host_id_str = host.toString();
                String active_id = toString(ServerUUID::get());
                String active_path = zkutil::joinZooKeeperPath(global_context->getDDLWorker().getReplicasDir(), current_host_id_str, "active");
                String content;
                Coordination::Stat stat;
                if (!zookeeper->tryGet(active_path, content, &stat))
                {
                    LOG_TRACE(log, "HostID {} is a loopback host which has not been claimed by any replica", current_host_id_str);
                    continue;
                }

                if (content != active_id)
                {
                    LOG_TRACE(log, "HostID {} is a loopback host which is claimed by another replica {}", current_host_id_str, content);
                    continue;
                }
            }
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::DNS_ERROR)
                throw;

            if (!first_exception)
                first_exception = std::current_exception();

            /// Ignore unknown hosts (in case DNS record was removed)
            /// We will rethrow exception if we don't find local host in the list.
            continue;
        }

        if (host_in_hostlist)
        {
            /// This check could be slow a little bit
            LOG_WARNING(log, "There are two the same ClickHouse instances in task {}: {} and {}. Will use the first one only.",
                             entry_name, host_id.readableString(), host.readableString());
        }
        else
        {
            host_in_hostlist = true;
            host_id = host;
            host_id_str = host.toString();
        }
    }

    if (!host_in_hostlist && first_exception)
    {
        if (zookeeper->exists(getFinishedNodePath()))
        {
            LOG_WARNING(log, "Failed to find current host ID, but assuming that {} is finished because {} exists. Skipping the task. Error: {}",
                        entry_name, getFinishedNodePath(), getExceptionMessage(first_exception, /*with_stacktrace*/ true));
            return false;
        }

        size_t finished_nodes_count = zookeeper->getChildren(zkutil::joinZooKeeperPath(entry_path, "finished")).size();
        if (entry.hosts.size() == finished_nodes_count)
        {
            LOG_WARNING(log, "Failed to find current host ID, but assuming that {} is finished because the number of finished nodes ({}) "
                        "equals to the number of hosts in list. Skipping the task. Error: {}",
                        entry_name, finished_nodes_count, getExceptionMessage(first_exception, /*with_stacktrace*/ true));
            return false;
        }

        /// We don't know for sure if we should process task or not
        std::rethrow_exception(first_exception);
    }

    return host_in_hostlist;
}

void DDLTask::setClusterInfo(ContextPtr context, LoggerPtr log)
{
    auto * query_on_cluster = dynamic_cast<ASTQueryWithOnCluster *>(query.get());
    if (!query_on_cluster)
        throw Exception(ErrorCodes::UNKNOWN_TYPE_OF_QUERY, "Received unknown DDL query");

    cluster_name = query_on_cluster->cluster;
    cluster = context->tryGetCluster(cluster_name);

    if (!cluster)
        throw Exception(ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION,
                        "DDL task {} contains current host {} in cluster {}, but there is no such cluster here.",
                        entry_name, host_id.readableString(), cluster_name);

    /// Try to find host from task host list in cluster
    /// At the first, try find exact match (host name and ports should be literally equal)
    /// If the attempt fails, try find it resolving host name of each instance

    if (!tryFindHostInCluster())
    {
        LOG_WARNING(log, "Not found the exact match of host {} from task {} in cluster {} definition. Will try to find it using host name resolving.",
                         host_id.readableString(), entry_name, cluster_name);

        if (!tryFindHostInClusterViaResolving(context))
            throw Exception(ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION, "Not found host {} in definition of cluster {}",
                                                                 host_id.readableString(), cluster_name);

        LOG_INFO(log, "Resolved host {} from task {} as host {} in definition of cluster {}",
                 host_id.readableString(), entry_name, address_in_cluster.readableString(), cluster_name);
    }

    /// Rewrite AST without ON CLUSTER.
    WithoutOnClusterASTRewriteParams params;
    params.default_database = address_in_cluster.default_database;
    params.host_id = address_in_cluster.toString();
    query = query_on_cluster->getRewrittenASTWithoutOnCluster(params);
    query_on_cluster = nullptr;
}

bool DDLTask::tryFindHostInCluster()
{
    const auto & shards = cluster->getShardsAddresses();
    bool found_exact_match = false;
    String default_database;

    for (size_t shard_num = 0; shard_num < shards.size(); ++shard_num)
    {
        for (size_t replica_num = 0; replica_num < shards[shard_num].size(); ++replica_num)
        {
            const Cluster::Address & address = shards[shard_num][replica_num];

            if (address.host_name == host_id.host_name && address.port == host_id.port)
            {
                if (found_exact_match)
                {
                    if (default_database == address.default_database)
                    {
                        throw Exception(ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION,
                                        "There are two exactly the same ClickHouse instances {} in cluster {}",
                                        address.readableString(), cluster_name);
                    }

                    /* Circular replication is used.
                         * It is when every physical node contains
                         * replicas of different shards of the same table.
                         * To distinguish one replica from another on the same node,
                         * every shard is placed into separate database.
                         * */
                    is_circular_replicated = true;
                    auto * query_with_table = dynamic_cast<ASTQueryWithTableAndOutput *>(query.get());

                    /// For other DDLs like CREATE USER, there is no database name and should be executed successfully.
                    if (query_with_table)
                    {
                        if (!query_with_table->database)
                            throw Exception(
                                ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION,
                                "For a distributed DDL on circular replicated cluster its table name "
                                "must be qualified by database name.");

                        if (default_database == query_with_table->getDatabase())
                            return true;
                    }
                }
                found_exact_match = true;
                host_shard_num = shard_num;
                host_replica_num = replica_num;
                address_in_cluster = address;
                default_database = address.default_database;
            }
        }
    }

    return found_exact_match;
}

bool DDLTask::tryFindHostInClusterViaResolving(ContextPtr context)
{
    const auto & shards = cluster->getShardsAddresses();
    bool found_via_resolving = false;

    for (size_t shard_num = 0; shard_num < shards.size(); ++shard_num)
    {
        for (size_t replica_num = 0; replica_num < shards[shard_num].size(); ++replica_num)
        {
            const Cluster::Address & address = shards[shard_num][replica_num];

            if (auto resolved = address.getResolvedAddress(); resolved
                && (isLocalAddress(*resolved, context->getTCPPort())
                    || (context->getTCPPortSecure() && isLocalAddress(*resolved, *context->getTCPPortSecure()))))
            {
                if (found_via_resolving)
                {
                    throw Exception(ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION,
                                    "There are two the same ClickHouse instances in cluster {} : {} and {}",
                                    cluster_name, address_in_cluster.readableString(), address.readableString());
                }

                found_via_resolving = true;
                host_shard_num = shard_num;
                host_replica_num = replica_num;
                address_in_cluster = address;
            }
        }
    }

    return found_via_resolving;
}

String DDLTask::getShardID() const
{
    /// Generate unique name for shard node, it will be used to execute the query by only single host
    /// Shard node name has format 'replica_name1,replica_name2,...,replica_nameN'
    /// Where replica_name is 'replica_config_host_name:replica_port'

    auto shard_addresses = cluster->getShardsAddresses().at(host_shard_num);

    Strings replica_names;
    for (const Cluster::Address & address : shard_addresses)
        replica_names.emplace_back(address.readableString());
    ::sort(replica_names.begin(), replica_names.end());

    String res;
    for (auto it = replica_names.begin(); it != replica_names.end(); ++it)
        res += *it + (std::next(it) != replica_names.end() ? "," : "");

    return res;
}

bool DDLTask::isSelfHostID(LoggerPtr log, const HostID & checking_host_id, std::optional<UInt16> maybe_self_secure_port, UInt16 self_port)
{
    try
    {
        return (maybe_self_secure_port && checking_host_id.isLocalAddress(*maybe_self_secure_port))
            || checking_host_id.isLocalAddress(self_port);
    }
    catch (const DB::NetException & e)
    {
        /// Avoid "Host not found" exceptions
        LOG_WARNING(log, "Unable to check if host {} is a local address, exception: {}", checking_host_id.host_name, e.displayText());
        return false;
    }
    catch (const Poco::Net::NetException & e)
    {
        /// Avoid "Host not found" exceptions
        LOG_WARNING(log, "Unable to check if host {} is a local address, exception: {}", checking_host_id.host_name, e.displayText());
        return false;
    }
}

bool DDLTask::isSelfHostname(
    LoggerPtr log, const String & checking_host_name, std::optional<UInt16> maybe_self_secure_port, UInt16 self_port)
{
    try
    {
        return (maybe_self_secure_port && HostID(checking_host_name, *maybe_self_secure_port).isLocalAddress(*maybe_self_secure_port))
            || HostID(checking_host_name, self_port).isLocalAddress(self_port);
    }
    catch (const DB::NetException & e)
    {
        /// Avoid "Host not found" exceptions
        LOG_WARNING(log, "Unable to check if host {} is a local address, exception: {}", checking_host_name, e.displayText());
        return false;
    }
    catch (const Poco::Net::NetException & e)
    {
        /// Avoid "Host not found" exceptions
        LOG_WARNING(log, "Unable to check if host {} is a local address, exception: {}", checking_host_name, e.displayText());
        return false;
    }
}

DatabaseReplicatedTask::DatabaseReplicatedTask(const String & name, const String & path, DatabaseReplicated * database_)
    : DDLTaskBase(name, path)
    , database(database_)
{
    host_id_str = database->getFullReplicaName();
}

String DatabaseReplicatedTask::getShardID() const
{
    return database->shard_name;
}

void DatabaseReplicatedTask::parseQueryFromEntry(ContextPtr context)
{
    DDLTaskBase::parseQueryFromEntry(context);
    if (auto * ddl_query = dynamic_cast<ASTQueryWithTableAndOutput *>(query.get()))
    {
        /// Update database name with actual name of local database
        chassert(!ddl_query->database);
        ddl_query->setDatabase(database->getDatabaseName());
    }
    else if (auto * rename = query->as<ASTRenameQuery>(); rename && !rename->database)
    {
        /// The entry may still name the initiator's local database.
        rename->resetDatabases();
        rename->setDatabaseIfNotExists(database->getDatabaseName());
    }
    formatRewrittenQuery(context);
}

ContextMutablePtr DatabaseReplicatedTask::makeQueryContext(ContextPtr from_context, const ZooKeeperPtr & zookeeper)
{
    auto query_context = DDLTaskBase::makeQueryContext(from_context, zookeeper);
    query_context->setDDLOrOnClusterInternal(true);
    query_context->setQueryKindReplicatedDatabaseInternal();
    query_context->setCurrentDatabase(database->getDatabaseName());
    if (entry.parent_table_uuid)
        query_context->setParentTable(*entry.parent_table_uuid);

    auto txn = std::make_shared<ZooKeeperMetadataTransaction>(zookeeper, database->zookeeper_path, is_initial_query, entry_path);
    query_context->initZooKeeperMetadataTransaction(txn);

    if (is_initial_query)
    {
        txn->addOp(zkutil::makeRemoveRequest(entry_path + "/try", -1));
        txn->addOp(zkutil::makeCreateRequest(entry_path + "/committed", host_id_str, zkutil::CreateMode::Persistent));
        txn->addOp(zkutil::makeSetRequest(database->zookeeper_path + "/max_log_ptr", toString(getLogEntryNumber(entry_name)), -1));

        /// Make sure that we did not disable replicated DDL queries. The in-memory flag rejects the entries
        /// that are processed after `SYSTEM STOP REPLICATED DDL QUERIES`, and the flag in Keeper makes the commit
        /// fail for the entries that passed this check before the stop.
        if (!DatabaseCatalog::instance().canPerformReplicatedDDLQueries())
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Replicated DDL queries are disabled");

        String stop_flag_path = getStopReplicatedDDLQueriesFlagPath(*database);
        txn->addOp(zkutil::makeCreateRequest(stop_flag_path, "", zkutil::CreateMode::Persistent));
        txn->addOp(zkutil::makeRemoveRequest(stop_flag_path, -1));
    }

    txn->addOp(getOpToUpdateLogPointer());

    for (auto & op : ops)
        txn->addOp(std::move(op));
    ops.clear();

    return query_context;
}

String DatabaseReplicatedTask::getStopReplicatedDDLQueriesFlagPath(const DatabaseReplicated & database)
{
    /// The ephemeral flag of a killed server stays in Keeper until its session expires, so the path identifies
    /// the current process to not mistake that flag for the flag of this process after a restart.
    static const String process_id = toString(UUIDHelpers::generateV4());
    return fmt::format("{}/stop_replicated_ddl_queries_{}", database.replica_path, process_id);
}

Coordination::RequestPtr DatabaseReplicatedTask::getOpToUpdateLogPointer()
{
    return zkutil::makeSetRequest(database->replica_path + "/log_ptr", toString(getLogEntryNumber(entry_name)), -1);
}

void DatabaseReplicatedTask::createSyncedNodeIfNeed(const ZooKeeperPtr & zookeeper)
{
    chassert(!completely_processed);
    if (!entry.settings)
        return;

    Field value;
    if (!entry.settings->tryGet("database_replicated_enforce_synchronous_settings", value))
        return;

    /// Bool type is really weird, sometimes it's Bool and sometimes it's UInt64...
    chassert(value.getType() == Field::Types::Bool || value.getType() == Field::Types::UInt64);
    if (!value.safeGet<UInt64>())
        return;

    zookeeper->createIfNotExists(getSyncedNodePath(), "");
}

String DDLTaskBase::getLogEntryName(UInt32 log_entry_number)
{
    return zkutil::getSequentialNodeName("query-", log_entry_number);
}

UInt32 DDLTaskBase::getLogEntryNumber(const String & log_entry_name)
{
    constexpr const char * name = "query-";
    chassert(startsWith(log_entry_name, name));
    UInt32 num = parse<UInt32>(log_entry_name.substr(strlen(name)));
    chassert(num < std::numeric_limits<Int32>::max());
    return num;
}

void ZooKeeperMetadataTransaction::commit()
{
    if (state != CREATED)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect state ({}), it's a bug", state);
    state = FAILED;
    current_zookeeper->multi(ops, /* check_session_valid */ true);
    state = COMMITTED;

    if (finalizer)
    {
        finalizer();
        finalizer = FinalizerCallback();
    }
}

bool isSecondaryDDLReplay(const ContextPtr & context)
{
    const auto txn = context->getZooKeeperMetadataTransaction();
    if (txn && !txn->isInitialQuery())
        return true;
#if CLICKHOUSE_CLOUD
    return context->getClientInfo().is_shared_catalog_internal && !SharedDatabaseCatalog::isInitialQuery(context);
#else
    return false;
#endif
}

ClusterPtr tryGetReplicatedDatabaseCluster(const String & cluster_name)
{
    String name = cluster_name;
    bool all_groups = false;
    if (name.starts_with(DatabaseReplicated::ALL_GROUPS_CLUSTER_PREFIX))
    {
        name = name.substr(strlen(DatabaseReplicated::ALL_GROUPS_CLUSTER_PREFIX));
        all_groups = true;
    }

    if (name.empty())
        return {};

    /// Hold the database during the call. Otherwise a concurrent `DROP DATABASE` could destroy it.
    auto database = DatabaseCatalog::instance().tryGetDatabase(name);
    if (const auto * replicated_db = dynamic_cast<const DatabaseReplicated *>(database.get()))
    {
        if (all_groups)
            return replicated_db->tryGetAllGroupsCluster();
        return replicated_db->tryGetCluster();
    }
    return {};
}

}
