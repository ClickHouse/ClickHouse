#include <Core/MongoDB/Client.h>

#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Formats/BSONTypes.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <Poco/Exception.h>

#include <algorithm>
#include <deque>
#include <random>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_READ_FROM_SOCKET;
    extern const int CANNOT_WRITE_TO_SOCKET;
    extern const int DNS_ERROR;
    extern const int INCORRECT_DATA;
    extern const int MONGODB_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int OPENSSL_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int UNACCEPTABLE_URL;
}

}

namespace DB::MongoDB
{

namespace
{

/// The pause between the attempts to find a server, when the connection string asks to keep trying.
constexpr UInt64 min_heartbeat_frequency_ms = 500;

/// A smaller bound on the staleness cannot be checked reliably: an idle primary writes once in ten seconds.
constexpr Int32 smallest_max_staleness_seconds = 90;
constexpr Int32 idle_write_period_ms = 10000;

/// The code of the server for a collection that does not exist.
constexpr Int64 error_code_namespace_not_found = 26;

/// How many servers a search for a suitable one contacts at most. A replica set has up to 50 members.
/// The members name each other, so without a limit a hostile server could keep the search going forever.
constexpr size_t max_contacted_servers = 100;

/// A name of a collection with its database is at most 255 bytes long.
constexpr size_t max_namespace_size = 1024;

/// The failures after which another server can still be suitable.
bool isServerFailure(int code)
{
    return code == ErrorCodes::NETWORK_ERROR || code == ErrorCodes::SOCKET_TIMEOUT || code == ErrorCodes::DNS_ERROR
        || code == ErrorCodes::CANNOT_READ_FROM_SOCKET || code == ErrorCodes::CANNOT_WRITE_TO_SOCKET
        || code == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF || code == ErrorCodes::CANNOT_READ_ALL_DATA
        || code == ErrorCodes::MONGODB_ERROR || code == ErrorCodes::INCORRECT_DATA || code == ErrorCodes::UNACCEPTABLE_URL
        || code == ErrorCodes::OPENSSL_ERROR;
}

bool hasTags(const TagSet & server_tags, const TagSet & wanted_tags)
{
    return std::all_of(wanted_tags.begin(), wanted_tags.end(), [&](const auto & tag)
    {
        return std::find(server_tags.begin(), server_tags.end(), tag) != server_tags.end();
    });
}

/// Keeps the servers that have all tags of the first tag set that any server matches.
void filterByTags(std::vector<Connection *> & servers, const std::vector<TagSet> & tag_sets)
{
    if (tag_sets.empty())
        return;

    for (const auto & tag_set : tag_sets)
    {
        std::vector<Connection *> matching;
        for (auto * server : servers)
            if (hasTags(server->getDescription().tags, tag_set))
                matching.push_back(server);

        if (!matching.empty())
        {
            servers = std::move(matching);
            return;
        }
    }

    servers.clear();
}

/// Removes the secondaries that lag behind the primary (or behind the freshest secondary, if there is no primary)
/// for longer than allowed.
///
/// The estimate includes the heartbeat interval, as the server selection specification prescribes: this is how
/// old the knowledge about a server is allowed to be. Here the servers are asked right before the choice, so the
/// term only makes the choice more cautious, which is what the official driver did as well.
void filterByStaleness(std::vector<Connection *> & secondaries, const Connection * primary, Int64 max_staleness_ms, Int64 heartbeat_frequency_ms)
{
    std::erase_if(secondaries, [](const Connection * secondary) { return !secondary->getDescription().last_write_date; });

    if (primary && primary->getDescription().last_write_date)
    {
        const auto & primary_description = primary->getDescription();
        std::erase_if(secondaries, [&](const Connection * secondary)
        {
            /// The servers were asked at different moments, so the difference of the write times is corrected by it.
            const auto & description = secondary->getDescription();
            /// The dates are bounded when the reply is parsed, so the arithmetic does not overflow.
            const Int64 asked_later_ms
                = std::chrono::duration_cast<std::chrono::milliseconds>(description.update_time - primary_description.update_time).count();
            const Int64 staleness_ms
                = asked_later_ms + (*primary_description.last_write_date - *description.last_write_date) + heartbeat_frequency_ms;
            return staleness_ms > max_staleness_ms;
        });
    }
    else if (!secondaries.empty())
    {
        Int64 freshest_write_date = std::numeric_limits<Int64>::min();
        for (const auto * secondary : secondaries)
            freshest_write_date = std::max(freshest_write_date, *secondary->getDescription().last_write_date);

        std::erase_if(secondaries, [&](const Connection * secondary)
        {
            return freshest_write_date - *secondary->getDescription().last_write_date + heartbeat_frequency_ms > max_staleness_ms;
        });
    }
}

/// More than one member can say that it is the primary: a former primary does not know for a while that
/// another member was elected. The current primary is told by the identifier of its election and by the version
/// of the configuration of the replica set, with the rules of the server discovery specification:
/// https://github.com/mongodb/specifications/blob/master/source/server-discovery-and-monitoring/server-discovery-and-monitoring.md#using-electionid-and-setversion-to-detect-stale-primaries
/// The members are in the order they were asked. Returns the position of the current primary, if there is any.
std::optional<size_t> findCurrentPrimary(const std::vector<std::unique_ptr<Connection>> & primaries)
{
    /// MongoDB 6.0 and newer: the elections are compared first, then the versions of the configuration.
    static constexpr Int32 wire_version_with_election_first = 17;

    std::optional<Int64> max_set_version;
    std::optional<BSON::ObjectId> max_election_id;
    std::optional<size_t> current;

    for (size_t i = 0; i < primaries.size(); ++i)
    {
        const auto & description = primaries[i]->getDescription();

        if (description.max_wire_version >= wire_version_with_election_first)
        {
            /// A missing value is less than any value, which is how `std::optional` compares.
            if (description.election_id > max_election_id
                || (description.election_id == max_election_id && description.set_version >= max_set_version))
            {
                max_election_id = description.election_id;
                max_set_version = description.set_version;
            }
            else
                continue;
        }
        else
        {
            if (description.set_version && description.election_id)
            {
                if (max_set_version && max_election_id
                    && (*max_set_version > *description.set_version
                        || (*max_set_version == *description.set_version && *max_election_id > *description.election_id)))
                    continue;
                max_election_id = description.election_id;
            }

            if (description.set_version && (!max_set_version || *description.set_version > *max_set_version))
                max_set_version = description.set_version;
        }

        /// A member that passes the check replaces the one that was thought to be the primary.
        current = i;
    }

    return current;
}

/// The identifier of a new logical session: `{id: <random UUID>}`.
BSON::Document makeSessionId()
{
    char uuid[16];
    const UInt64 halves[2] = {thread_local_rng(), thread_local_rng()};
    memcpy(uuid, halves, sizeof(uuid));

    /// The version 4 (random) and the variant of RFC 4122.
    uuid[6] = static_cast<char>((uuid[6] & 0x0F) | 0x40);
    uuid[8] = static_cast<char>((uuid[8] & 0x3F) | 0x80);

    return BSON::DocumentBuilder()
        .addBinary("id", std::string_view(uuid, sizeof(uuid)), static_cast<UInt8>(BSONBinarySubtype::UUID))
        .build();
}

/// The bound on the staleness of a secondary makes sense for a replica set only: a router gets it with
/// the read preference and checks it itself, and a server that is addressed directly is read as it is.
/// So the bound is checked when the servers turn out to be a replica set, as in the official driver.
void checkMaxStaleness(const URI & uri)
{
    if (uri.max_staleness_seconds == -1)
        return;

    if (uri.max_staleness_seconds < smallest_max_staleness_seconds)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The option maxStalenessSeconds of the MongoDB connection string is {}, it must be at least {} seconds",
            uri.max_staleness_seconds, smallest_max_staleness_seconds);

    if (static_cast<Int64>(uri.max_staleness_seconds) * 1000 < static_cast<Int64>(uri.heartbeat_frequency_ms) + idle_write_period_ms)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The option maxStalenessSeconds of the MongoDB connection string is {}, it must be at least "
            "heartbeatFrequencyMS ({}) plus the idle write period of a server ({} ms)",
            uri.max_staleness_seconds, uri.heartbeat_frequency_ms, idle_write_period_ms);
}

/// A write can be applied and still fail: the server tells separately that it was not acknowledged
/// as the write concern requires, for example, that it was not replicated in time.
void checkWriteConcern(const BSON::Document & reply, std::string_view command_name)
{
    const auto error = reply.find("writeConcernError");
    if (!error)
        return;

    String message = "no details";
    if (error->type() == BSONType::DOCUMENT)
        if (const auto errmsg = error->getDocument().find("errmsg"); errmsg && errmsg->type() == BSONType::STRING)
            message = Connection::shortenMessage(errmsg->getString());

    throw Exception(
        ErrorCodes::MONGODB_ERROR, "MongoDB server has not acknowledged the command '{}' as the write concern requires: {}",
        command_name, message);
}

template <typename... Args>
[[noreturn]] void throwInvalidReply(fmt::format_string<std::type_identity_t<Args>...> format, Args &&... args)
{
    throw Exception(ErrorCodes::MONGODB_ERROR, "Invalid server reply: {}", fmt::format(format, std::forward<Args>(args)...));
}

}


Client::Client(std::shared_ptr<const URI> uri_, const RemoteHostFilter * remote_host_filter_)
    : uri(std::move(uri_)), remote_host_filter(remote_host_filter_), log(getLogger("MongoDBClient"))
{
}

Client::~Client()
{
    /// Let the server forget the session now instead of keeping it until it expires.
    if (!session || !connection || !connection->isUsable())
        return;

    try
    {
        /// A server that stopped responding should not delay the end of the query for long.
        connection->setSocketTimeout(std::min(uri->socket_timeout_ms, uri->connect_timeout_ms));

        BSON::DocumentBuilder command;
        command.addArray("endSessions", BSON::ArrayBuilder().addDocument(*session).build());
        if (read_preference)
            command.addDocument("$readPreference", *read_preference);

        /// Nothing depends on the reply.
        connection->runCommand("admin", command.build(), /* check_ok= */ false);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot end a MongoDB session");
    }
}

bool Client::isSingleServerTopology() const
{
    if (uri->direct_connection)
        return *uri->direct_connection;
    return uri->replica_set.empty() && uri->hosts.size() == 1;
}

void Client::connect()
{
    if (connection && connection->isUsable())
        return;

    /// The previous connection has failed, if there was any. What belonged to it is gone with it.
    connection.reset();
    read_preference.reset();
    session.reset();

    if (uri->is_srv)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "MongoDB connection strings with the DNS seed list (`mongodb+srv://`) are not supported, "
            "list the servers in a `mongodb://` connection string instead");

    /// An unescaped '@' in the password ends the user information early, and the rest of the password becomes
    /// a part of the host name. Such a name is never resolved, so that it does not get into messages.
    for (const auto & host : uri->hosts)
        if (host.host.contains('@'))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "A host name in the MongoDB connection string contains '@': the user name or the password "
                "has unescaped characters, percent-encode them according to RFC 3986");

    Stopwatch watch;
    String errors;
    while (true)
    {
        errors.clear();
        if (auto selected = trySelectServer(errors, watch))
        {
            selected->authenticate();
            read_preference = makeReadPreference(selected->getDescription());
            /// A load balancer does not tell that it has sessions, and it always has them.
            if (selected->getDescription().has_sessions || selected->getDescription().type == ServerType::LoadBalancer)
                session = makeSessionId();
            connection = std::move(selected);
            ++connection_number;
            return;
        }

        if (uri->server_selection_try_once)
            break;

        /// The deployment can be in the middle of an election, which takes seconds, so the search is repeated
        /// after a pause. A search does not begin when the time for the selection has passed.
        if (watch.elapsedMilliseconds() + min_heartbeat_frequency_ms >= static_cast<UInt64>(uri->server_selection_timeout_ms))
            break;
        sleepForMilliseconds(min_heartbeat_frequency_ms);
    }

    throw Exception(
        ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
        "No suitable servers found for the MongoDB connection string{}: {}",
        isSingleServerTopology() || uri->load_balanced ? "" : fmt::format(" and the read preference '{}'", toString(uri->read_mode)),
        errors);
}

std::unique_ptr<Connection> Client::trySelectServer(String & errors, const Stopwatch & watch)
{
    auto add_error = [&](const HostAndPort & host, std::string_view message)
    {
        if (!errors.empty())
            errors += "; ";

        /// Most messages of a connection name the server already.
        const String host_name = host.toString();
        if (!message.contains(host_name))
        {
            errors += host_name;
            errors += ": ";
        }
        errors += message;
    };

    auto try_connect = [&](const HostAndPort & host) -> std::unique_ptr<Connection>
    {
        try
        {
            if (remote_host_filter)
                remote_host_filter->checkHostAndPort(host.host, std::to_string(host.port));

            /// The TLS settings are the same for all servers, so they are prepared once.
            if (uri->tls && !tls_context)
                tls_context = makeTLSContext(*uri);

            return std::make_unique<Connection>(host, *uri, tls_context);
        }
        catch (const Exception & e)
        {
            if (!isServerFailure(e.code()))
                throw;
            add_error(host, e.message());
        }
        catch (const Poco::Exception & e)
        {
            add_error(host, e.displayText());
        }
        return nullptr;
    };

    if (uri->load_balanced || isSingleServerTopology())
    {
        const auto & host = uri->hosts.front();
        auto server = try_connect(host);
        if (!server)
            return nullptr;

        if (!uri->replica_set.empty() && server->getDescription().set_name != uri->replica_set)
        {
            add_error(host, fmt::format("the server is not a member of the replica set '{}'", uri->replica_set));
            return nullptr;
        }
        return server;
    }

    const ReadMode mode = uri->read_mode;
    const bool prefers_primary = mode == ReadMode::Primary || mode == ReadMode::PrimaryPreferred;

    /// The name of the replica set is taken from the first member, if the connection string does not have it.
    String set_name = uri->replica_set;

    /// The servers to ask: the ones of the connection string, and the members that the servers name.
    struct Candidate
    {
        HostAndPort host;
        bool is_from_connection_string = false;
    };

    std::deque<Candidate> queue;
    for (const auto & host : uri->hosts)
        queue.push_back({host, true});

    std::vector<HostAndPort> visited;
    auto is_visited = [&](const HostAndPort & host) { return std::find(visited.begin(), visited.end(), host) != visited.end(); };

    /// The members that say that they are the primary, in the order they were asked.
    std::vector<std::unique_ptr<Connection>> primaries;
    std::vector<std::unique_ptr<Connection>> secondaries;
    bool is_out_of_time = false;

    /// All members are asked, even if the wanted one is found: a former primary still says that it is
    /// the primary, and only another member can tell that it is not.
    while (!queue.empty())
    {
        const Candidate candidate = std::move(queue.front());
        queue.pop_front();
        const HostAndPort & host = candidate.host;
        if (is_visited(host))
            continue;

        /// The search is bounded in the number of servers, whatever the servers say about each other.
        if (visited.size() >= max_contacted_servers)
        {
            add_error(host, fmt::format("the search is stopped after {} servers", max_contacted_servers));
            break;
        }

        /// Every server of the connection string is asked once, however long the previous ones took: the time
        /// for connecting to each of them is bounded already. The members that the servers name are asked
        /// only while there is time for the search.
        if (!candidate.is_from_connection_string
            && watch.elapsedMilliseconds() >= static_cast<UInt64>(uri->server_selection_timeout_ms))
        {
            if (!is_out_of_time)
                add_error(host, fmt::format(
                    "the members that are not in the connection string are not asked after {} ms (serverSelectionTimeoutMS)",
                    uri->server_selection_timeout_ms));
            is_out_of_time = true;
            continue;
        }
        visited.push_back(host);

        auto server = try_connect(host);
        if (!server)
            continue;
        const auto & description = server->getDescription();

        if (description.type == ServerType::Mongos)
        {
            if (!set_name.empty())
            {
                add_error(host, fmt::format("the server is a mongos router, not a member of the replica set '{}'", set_name));
                continue;
            }
            /// Every router of a sharded cluster is as good as the others, and it applies the read preference itself.
            return server;
        }

        if (description.set_name.empty())
        {
            /// A standalone server that is the only one given is what the user asked for.
            if (description.type == ServerType::Standalone && uri->hosts.size() == 1 && set_name.empty())
                return server;

            add_error(host, fmt::format("the server is a {}, which cannot be used in a list of servers", toString(description.type)));
            continue;
        }

        if (set_name.empty())
        {
            set_name = description.set_name;
        }
        else if (description.set_name != set_name)
        {
            add_error(host, fmt::format("the server is a member of the replica set '{}' instead of '{}'", description.set_name, set_name));
            continue;
        }

        /// The same member under its name in the configuration of the replica set.
        if (description.me && !is_visited(*description.me))
            visited.push_back(*description.me);

        /// The members tell about each other, so it is enough to reach one of them.
        for (const auto & member : description.hosts)
            if (!is_visited(member))
                queue.push_back({member, false});

        if (description.type == ServerType::RSPrimary)
        {
            primaries.push_back(std::move(server));
        }
        else if (description.type == ServerType::RSSecondary)
        {
            /// Go straight to the primary, if it is what is wanted.
            if (prefers_primary && description.primary && !is_visited(*description.primary))
                queue.push_front({*description.primary, false});

            if (mode == ReadMode::Primary)
                add_error(host, "the server is a secondary");
            else
                secondaries.push_back(std::move(server));
        }
        else
        {
            add_error(host, fmt::format("the server is a {}", toString(description.type)));
        }
    }

    /// The servers are members of a replica set.
    if (!primaries.empty() || !secondaries.empty())
        checkMaxStaleness(*uri);

    std::unique_ptr<Connection> primary;
    if (const auto current = findCurrentPrimary(primaries))
    {
        for (size_t i = 0; i < primaries.size(); ++i)
            if (i != *current)
                add_error(
                    primaries[i]->getDescription().address,
                    "the server is a former primary: another member has won a later election");
        primary = std::move(primaries[*current]);
    }

    if (prefers_primary && primary)
        return primary;

    if (mode == ReadMode::Primary)
        return nullptr;

    /// The primary knows the configuration of the replica set. A member that it does not list was removed
    /// from the replica set, and what it has can be arbitrarily old, even if it still says that it is a secondary
    /// of this replica set. Such a member is not read from.
    if (primary && !primary->getDescription().hosts.empty())
    {
        const auto & members = primary->getDescription().hosts;
        std::erase_if(secondaries, [&](const std::unique_ptr<Connection> & secondary)
        {
            const auto & description = secondary->getDescription();
            const HostAndPort & name = description.me ? *description.me : description.address;
            if (std::find(members.begin(), members.end(), name) != members.end())
                return false;

            add_error(description.address, "the server is not in the configuration of the replica set that the primary has");
            return true;
        });
    }

    std::vector<Connection *> suitable;
    for (const auto & secondary : secondaries)
        suitable.push_back(secondary.get());

    if (uri->max_staleness_seconds > 0)
        filterByStaleness(suitable, primary.get(), static_cast<Int64>(uri->max_staleness_seconds) * 1000, uri->heartbeat_frequency_ms);

    if (mode == ReadMode::Nearest && primary)
        suitable.push_back(primary.get());

    filterByTags(suitable, uri->read_tag_sets);

    if (suitable.empty())
    {
        /// The primary is the last resort regardless of the tags.
        if (mode == ReadMode::SecondaryPreferred && primary)
            return primary;

        if (errors.empty())
            errors = "no member of the replica set matches the read preference";
        return nullptr;
    }

    /// Among the suitable servers, one of the closest is chosen at random to spread the load.
    auto round_trip_time = [](const Connection * server) { return server->getDescription().round_trip_time; };
    const auto fastest = round_trip_time(*std::min_element(
        suitable.begin(), suitable.end(), [&](const Connection * a, const Connection * b) { return round_trip_time(a) < round_trip_time(b); }));
    const auto threshold = fastest + std::chrono::milliseconds(uri->local_threshold_ms);
    std::erase_if(suitable, [&](const Connection * server) { return round_trip_time(server) > threshold; });

    const Connection * chosen = suitable[std::uniform_int_distribution<size_t>(0, suitable.size() - 1)(thread_local_rng)];
    if (chosen == primary.get())
        return primary;
    for (auto & secondary : secondaries)
        if (secondary.get() == chosen)
            return std::move(secondary);

    UNREACHABLE();
}

std::optional<BSON::Document> Client::makeReadPreference(const ServerDescription & server) const
{
    ReadMode mode = uri->read_mode;
    bool with_details = true;

    switch (server.type)
    {
        case ServerType::Standalone:
            return {};
        case ServerType::Mongos:
        case ServerType::LoadBalancer:
            /// The primary is the default.
            if (mode == ReadMode::Primary)
                return {};
            break;
        case ServerType::RSPrimary:
        case ServerType::RSSecondary:
        case ServerType::RSArbiter:
        case ServerType::RSOther:
        case ServerType::RSGhost:
            if (mode == ReadMode::Primary)
            {
                if (!isSingleServerTopology())
                    return {};
                /// The server was chosen by the user, not by its role, so let it answer even if it is a secondary.
                mode = ReadMode::PrimaryPreferred;
                with_details = false;
            }
            break;
    }

    BSON::DocumentBuilder res;
    res.addString("mode", toString(mode));

    if (with_details && !uri->read_tag_sets.empty())
    {
        BSON::ArrayBuilder tag_sets;
        for (const auto & tag_set : uri->read_tag_sets)
        {
            BSON::DocumentBuilder tags;
            for (const auto & [name, value] : tag_set)
                tags.addString(name, value);
            tag_sets.addDocument(tags.build());
        }
        res.addArray("tags", tag_sets.build());
    }

    if (with_details && uri->max_staleness_seconds > 0)
        res.addInt64("maxStalenessSeconds", uri->max_staleness_seconds);

    return res.build();
}

BSON::Document Client::runCommand(std::string_view database, const BSON::DocumentView & command, bool check_ok)
{
    connect();

    if (!session && !read_preference)
        return connection->runCommand(database, command, check_ok);

    BSON::DocumentBuilder full_command;
    full_command.addElements(command);
    if (session)
        full_command.addDocument("lsid", *session);
    if (read_preference)
        full_command.addDocument("$readPreference", *read_preference);
    return connection->runCommand(database, full_command.build(), check_ok);
}

std::unique_ptr<Cursor> Client::find(
    const String & database, const String & collection, const BSON::DocumentView & filter, const FindOptions & options)
{
    if (database.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MongoDB connection string does not have the database to read from");
    if (collection.empty() || collection.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "MongoDB collection name must be non-empty and must not contain NUL characters");

    BSON::DocumentBuilder command;
    command.addString("find", collection);
    command.addDocument("filter", filter);
    if (!options.projection.empty())
        command.addDocument("projection", options.projection);
    if (!options.sort.empty())
        command.addDocument("sort", options.sort);
    if (options.limit > 0)
        command.addInt64("limit", options.limit);
    if (!uri->read_concern_level.empty())
        command.addDocument("readConcern", BSON::DocumentBuilder().addString("level", uri->read_concern_level).build());

    BSON::Document reply = runCommand(database, command.build());
    return std::unique_ptr<Cursor>(new Cursor(*this, database, collection, std::move(reply)));
}

Strings Client::listDatabaseNames()
{
    const BSON::Document reply
        = runCommand("admin", BSON::DocumentBuilder().addInt32("listDatabases", 1).addBool("nameOnly", true).build());

    Strings res;
    for (const auto & database : reply.at("databases").getArray())
        res.emplace_back(database.getDocument().at("name").getString());
    return res;
}

void Client::dropDatabase(const String & database)
{
    const BSON::Document reply = runCommand(database, BSON::DocumentBuilder().addInt32("dropDatabase", 1).build());
    checkWriteConcern(reply, "dropDatabase");
}

void Client::dropCollection(const String & database, const String & collection)
{
    const BSON::Document reply = runCommand(database, BSON::DocumentBuilder().addString("drop", collection).build(), /* check_ok= */ false);

    const auto code = reply.find("code");
    if (code && code->isNumber() && code->getNumberAsInt64() == error_code_namespace_not_found)
        return;

    connection->checkReply(reply, "drop");
    checkWriteConcern(reply, "drop");
}

void Client::insertMany(const String & database, const String & collection, const std::vector<BSON::Document> & documents)
{
    connect();
    const auto & limits = connection->getDescription();

    /// The size of the name of an element of the array, with a margin.
    static constexpr size_t array_element_overhead = 16;

    size_t pos = 0;
    while (pos < documents.size())
    {
        BSON::ArrayBuilder batch;
        size_t batch_bytes = 0;
        while (pos < documents.size() && batch.size() < static_cast<size_t>(limits.max_write_batch_size))
        {
            const size_t document_bytes = documents[pos].data().size() + array_element_overhead;
            if (!batch.empty() && batch_bytes + document_bytes > static_cast<size_t>(limits.max_bson_object_size))
                break;
            batch.addDocument(documents[pos]);
            batch_bytes += document_bytes;
            ++pos;
        }

        const BSON::Document reply = runCommand(
            database, BSON::DocumentBuilder().addString("insert", collection).addArray("documents", batch.build()).addBool("ordered", true).build());

        /// The command succeeds as a whole even if the documents are rejected.
        if (const auto errors = reply.find("writeErrors"); errors && errors->type() == BSONType::ARRAY)
        {
            const BSON::DocumentView errors_array = errors->getArray();
            if (const auto first_error = errors_array.begin(); first_error != errors_array.end())
            {
                String message = "no details";
                if (first_error->type() == BSONType::DOCUMENT)
                    if (const auto errmsg = first_error->getDocument().find("errmsg"); errmsg && errmsg->type() == BSONType::STRING)
                        message = Connection::shortenMessage(errmsg->getString());
                throw Exception(ErrorCodes::MONGODB_ERROR, "MongoDB server failed to insert into the collection '{}': {}", collection, message);
            }
        }

        checkWriteConcern(reply, "insert");
    }
}


Cursor::Cursor(Client & client_, const String & database_, const String & collection_, BSON::Document && reply)
    : client(client_), connection_number(client_.connection_number), database(database_), collection(collection_)
{
    setBatch(std::move(reply), "firstBatch");
}

bool Cursor::isConnectionUsable() const
{
    return client.connection && client.connection->isUsable() && client.connection_number == connection_number;
}

Cursor::~Cursor()
{
    /// Release the cursor on the server, if the connection is still good for it.
    if (cursor_id == 0 || !isConnectionUsable())
        return;

    try
    {
        const auto & uri = client.getURI();
        /// A server that stopped responding should not delay the end of the query for long.
        client.connection->setSocketTimeout(std::min(uri.socket_timeout_ms, uri.connect_timeout_ms));
        SCOPE_EXIT({ client.connection->setSocketTimeout(uri.socket_timeout_ms); });

        client.runCommand(
            database,
            BSON::DocumentBuilder().addString("killCursors", collection).addArray("cursors", BSON::ArrayBuilder().addInt64(cursor_id).build()).build());
    }
    catch (...)
    {
        tryLogCurrentException(client.log, "Cannot close a MongoDB cursor");
    }
}

void Cursor::setBatch(BSON::Document && reply, std::string_view batch_name)
{
    /// The previous batch is not needed anymore. Until the new one is validated, the cursor has no documents,
    /// and it keeps its identifier, so that it is closed on the server if the reply turns out to be wrong.
    batch_iterator = {};
    batch_end = {};
    batch_owner = std::move(reply);

    try
    {
        const auto cursor = batch_owner.find("cursor");
        if (!cursor || cursor->type() != BSONType::DOCUMENT)
            throwInvalidReply("no cursor");

        Int64 new_cursor_id = 0;
        String new_collection = collection;
        std::optional<BSON::DocumentView> batch;
        for (const auto & element : cursor->getDocument())
        {
            if (element.name() == "id")
            {
                new_cursor_id = element.getNumberAsInt64();
            }
            else if (element.name() == "ns" && element.type() == BSONType::STRING)
            {
                /// `<database>.<collection>`: the collection that the cursor reads, which the next batches are asked from.
                const std::string_view full_name = element.getString();
                if (full_name.size() > max_namespace_size)
                    throwInvalidReply("the name of the collection of a cursor is {} bytes long", full_name.size());
                if (const size_t dot = full_name.find('.'); dot != std::string_view::npos && dot + 1 < full_name.size())
                    new_collection = full_name.substr(dot + 1);
            }
            else if (element.name() == batch_name)
            {
                if (element.type() != BSONType::ARRAY)
                    throwInvalidReply("the batch of a cursor is not an array");
                batch = element.getArray();
            }
        }

        if (!batch)
            throwInvalidReply("the cursor has no batch");

        BSON::DocumentView::Iterator new_iterator;
        try
        {
            new_iterator = batch->begin();
        }
        catch (const Exception & e)
        {
            throwInvalidReply("element of cursor batch is a malformed document: {}", e.message());
        }

        cursor_id = new_cursor_id;
        collection = std::move(new_collection);
        batch_iterator = new_iterator;
        batch_end = batch->end();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::INCORRECT_DATA)
            throw;
        throwInvalidReply("{}", e.message());
    }
}

std::optional<BSON::DocumentView> Cursor::next()
{
    bool fetched = false;
    while (true)
    {
        if (batch_iterator != batch_end)
        {
            if (batch_iterator->type() != BSONType::DOCUMENT)
                throwInvalidReply("element of cursor batch is not a document");

            const BSON::DocumentView document = batch_iterator->getDocument();
            try
            {
                ++batch_iterator;
            }
            catch (const Exception & e)
            {
                throwInvalidReply("element of cursor batch is a malformed document: {}", e.message());
            }
            return document;
        }

        /// An open cursor that returns an empty batch has nothing more for now. Only a tailable cursor
        /// would get something later, and this client does not create them.
        if (cursor_id == 0 || fetched)
            return {};

        /// The cursor lives on the server that it was opened on, in the session of that connection.
        if (!isConnectionUsable())
            throw Exception(ErrorCodes::MONGODB_ERROR, "The connection to MongoDB that the cursor was opened on is lost");

        /// The documents of the previous batch are not needed anymore: a document is valid until the next call.
        /// The batch is released before the next one is received, so that the two are not in memory together.
        batch_iterator = {};
        batch_end = {};
        batch_owner = BSON::Document();

        BSON::Document reply = client.runCommand(
            database, BSON::DocumentBuilder().addInt64("getMore", cursor_id).addString("collection", collection).build());
        setBatch(std::move(reply), "nextBatch");
        fetched = true;
    }
}

}
