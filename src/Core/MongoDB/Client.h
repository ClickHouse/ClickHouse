#pragma once

#include <Core/MongoDB/BSON.h>
#include <Core/MongoDB/Connection.h>
#include <Core/MongoDB/URI.h>

#include <Common/Logger.h>
#include <Common/Stopwatch.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{
class RemoteHostFilter;
}

namespace DB::MongoDB
{

class Cursor;

struct FindOptions
{
    /// Which fields to return: `{name: 1, ...}`. All of them if empty.
    BSON::Document projection;
    /// The order of the results: `{name: 1 or -1, ...}`. Unspecified if empty.
    BSON::Document sort;
    /// The maximum number of documents to return. Zero means no limit.
    Int64 limit = 0;
};

/** A client of a MongoDB deployment, described by a connection string.
  *
  * The first command finds the server to work with and authenticates on it:
  * - the given server, if the connection string has one host and no replica set name, or asks for a direct connection;
  * - a member of a replica set according to the read preference of the connection string. The members are
  *   discovered from the given ones, so it is enough to give a few of them. All of them are asked, because
  *   the primary can only be told from a former primary by comparing them;
  * - any of the given `mongos` routers of a sharded cluster;
  * - the given load balancer.
  * See https://github.com/mongodb/specifications/tree/master/source/server-selection
  *
  * Everything is done synchronously in the calling thread: there are no monitoring threads and no connection pool.
  * A client is a conversation with one server at a time. When the connection fails, the command fails, and
  * the next command finds a server and authenticates anew; the cursors of the failed connection cannot be continued.
  * It is not thread-safe.
  */
class Client
{
public:
    /// The filter, if given, is applied to every server before connecting to it, including the members
    /// of a replica set that are discovered from other members. It must outlive the client.
    explicit Client(std::shared_ptr<const URI> uri_, const RemoteHostFilter * remote_host_filter_ = nullptr);
    ~Client();

    Client(const Client &) = delete;
    Client & operator=(const Client &) = delete;

    [[nodiscard]] const URI & getURI() const { return *uri; }

    /// Finds the server and authenticates, if it is not done yet.
    void connect();

    /// Runs a command on the database and returns the reply.
    /// Throws `MONGODB_ERROR` if the server reports that the command has failed, unless `check_ok` is false.
    BSON::Document runCommand(std::string_view database, const BSON::DocumentView & command, bool check_ok = true);

    /// Starts a query to a collection: the documents that match the filter (all of them if it is empty).
    std::unique_ptr<Cursor> find(
        const String & database, const String & collection, const BSON::DocumentView & filter, const FindOptions & options = {});

    Strings listDatabaseNames();
    void dropDatabase(const String & database);
    /// Does nothing if there is no such collection.
    void dropCollection(const String & database, const String & collection);
    void insertMany(const String & database, const String & collection, const std::vector<BSON::Document> & documents);

private:
    friend class Cursor;

    /// Returns null and describes in `errors` why every server was unsuitable or unreachable.
    /// The stopwatch measures the time since the search has begun: every server of the connection string is
    /// asked once, and the members that the servers name are asked until `serverSelectionTimeoutMS` passes.
    std::unique_ptr<Connection> trySelectServer(String & errors, const Stopwatch & watch);

    /// Whether the connection string names one server to talk to, whatever it is.
    [[nodiscard]] bool isSingleServerTopology() const;

    /// What tells the server that the query is allowed to run on it, and tells a router where to send it.
    [[nodiscard]] std::optional<BSON::Document> makeReadPreference(const ServerDescription & server) const;

    std::shared_ptr<const URI> uri;
    const RemoteHostFilter * remote_host_filter;

    std::shared_ptr<TLSContext> tls_context;
    std::unique_ptr<Connection> connection;
    /// How many times the client has connected: tells the cursors of a previous connection from the ones of the current.
    UInt64 connection_number = 0;
    /// The element `$readPreference` for the commands, if it is needed for the chosen server.
    std::optional<BSON::Document> read_preference;
    /// The identifier of the logical session of this client, `{id: <UUID>}`, if the chosen server has sessions.
    /// It is the element `lsid` of every command. A cursor that is opened in a session lives as long as
    /// the session, which the server keeps for 30 minutes after its last command by default, while a cursor
    /// outside of a session is closed after 10 minutes without a request for the next batch.
    std::optional<BSON::Document> session;

    LoggerPtr log;
};

/** The results of a query, which the server returns in batches.
  * The client must outlive the cursor, and must not be used for other commands while a batch is being fetched.
  */
class Cursor
{
public:
    ~Cursor();

    Cursor(const Cursor &) = delete;
    Cursor & operator=(const Cursor &) = delete;

    /// The next document, or nothing after the last one. The document is valid until the next call.
    std::optional<BSON::DocumentView> next();

private:
    friend class Client;

    Cursor(Client & client_, const String & database_, const String & collection_, BSON::Document && reply);

    void setBatch(BSON::Document && reply, std::string_view batch_name);

    /// Whether the connection that the cursor was opened on is still the one of the client, and it works.
    [[nodiscard]] bool isConnectionUsable() const;

    Client & client;
    /// The connection of the client that the cursor belongs to, see `Client::connection_number`.
    UInt64 connection_number;
    String database;
    String collection;

    /// Zero when the server has no more batches.
    Int64 cursor_id = 0;
    /// The reply that holds the current batch.
    BSON::Document batch_owner;
    BSON::DocumentView::Iterator batch_iterator;
    BSON::DocumentView::Iterator batch_end;
};

}
