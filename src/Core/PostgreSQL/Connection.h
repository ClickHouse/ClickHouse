#pragma once

#include "config.h"

#if USE_LIBPQXX

#include <pqxx/pqxx>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <boost/noncopyable.hpp>

#include <memory>
#include <mutex>

/** Methods to work with PostgreSQL connection object.
 * Should only be used in case there has to be a single connection object, which
 * is long-lived and there are no concurrent connection queries.
 */

namespace Poco { class Logger; }

namespace DB { class TemporarySecretFile; }

namespace pqxx
{
    using ConnectionPtr = std::unique_ptr<pqxx::connection>;
}

namespace postgres
{

struct ConnectionInfo
{
    String connection_string;
    String host_port; /// For logs.

    /// Temporary files holding TLS credentials that were given as literal contents rather than
    /// paths. `connection_string` embeds their paths and libpq re-reads the files on every
    /// (re)connect, so they must live exactly as long as the connection info they belong to.
    DB::VectorWithMemoryTracking<std::shared_ptr<DB::TemporarySecretFile>> tls_secret_files;
};

class Connection;

/// Lets another thread wake the connections registered with it from a libpq call that waits for PostgreSQL,
/// and refuses to open new ones from then on.
class ConnectionInterrupter : private boost::noncopyable
{
public:
    ~ConnectionInterrupter();

    void interrupt();

    void throwIfInterrupted() const;

private:
    friend class Connection;

    void add(const Connection * connection, int socket);
    void remove(const Connection * connection) noexcept;
    void release(const Connection * connection);
    void removeLocked(const Connection * connection) noexcept TSA_REQUIRES(mutex);

    mutable std::mutex mutex;
    bool interrupted TSA_GUARDED_BY(mutex) = false;
    /// Our own duplicates of the sockets: shutting one down wakes a call waiting on the original.
    DB::UnorderedMapWithMemoryTracking<const Connection *, int> sockets TSA_GUARDED_BY(mutex);
};

using ConnectionInterrupterPtr = std::shared_ptr<ConnectionInterrupter>;

class Connection : private boost::noncopyable
{
public:
    explicit Connection(
        const ConnectionInfo & connection_info_,
        bool replication_ = false,
        ConnectionInterrupterPtr interrupter_ = nullptr,
        size_t num_tries = 3);

    ~Connection();

    void execWithRetry(const std::function<void(pqxx::nontransaction &)> & exec);

    pqxx::connection & getRef();

    void connect();

    void updateConnection();

    void tryUpdateConnection();

    /// Takes this connection out of its interrupter. Throws if the interrupter was already interrupted.
    void makeUninterruptible();

    [[nodiscard]] bool isConnected() const { return connection != nullptr && connection->is_open(); }

    const ConnectionInfo & getConnectionInfo() { return connection_info; }

    [[nodiscard]] String getInfoForLog() const { return connection_info.host_port; }

private:

    pqxx::ConnectionPtr connection;
    ConnectionInfo connection_info;

    bool replication;
    ConnectionInterrupterPtr interrupter;
    size_t num_tries;

    LoggerPtr log;
};

using ConnectionPtr = std::unique_ptr<Connection>;

}

#endif
