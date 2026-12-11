#pragma once

#include <Core/Oracle/Connection.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <mutex>

namespace DB::Oracle
{

/** Keeps idle connections to an Oracle server for reuse.
  *
  * The number of connections in use is not limited: a query that finds no idle connection opens a new one.
  * A connection is returned for reuse only if its last call has completed and the server has not closed it.
  */
class ConnectionPool : public std::enable_shared_from_this<ConnectionPool>
{
public:
    /// A connection taken from the pool. It is returned to the pool when the entry is destroyed.
    class Entry : private boost::noncopyable
    {
    public:
        Entry(std::shared_ptr<ConnectionPool> pool_, ConnectionPtr connection_);
        ~Entry();

        Connection * operator->() { return connection.get(); }
        Connection & operator*() { return *connection; }

    private:
        std::shared_ptr<ConnectionPool> pool;
        ConnectionPtr connection;
    };

    using EntryPtr = std::shared_ptr<Entry>;

    ConnectionPool(ConnectionSettings settings_, size_t max_idle_connections_);

    EntryPtr get();

private:
    void release(ConnectionPtr connection);

    const ConnectionSettings settings;
    const size_t max_idle_connections;
    LoggerPtr log;

    std::mutex mutex;
    VectorWithMemoryTracking<ConnectionPtr> idle_connections;
};

using ConnectionPoolPtr = std::shared_ptr<ConnectionPool>;

}
