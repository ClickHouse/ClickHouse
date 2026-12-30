#include <Core/Oracle/ConnectionPool.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB::Oracle
{

ConnectionPool::Entry::Entry(std::shared_ptr<ConnectionPool> pool_, ConnectionPtr connection_)
    : pool(std::move(pool_)), connection(std::move(connection_))
{
}

ConnectionPool::Entry::~Entry()
{
    try
    {
        /// A query that was not read to the end is closed along with the next call on the connection.
        connection->closeQuery();
        pool->release(std::move(connection));
    }
    catch (...)
    {
        tryLogCurrentException(pool->log, "Cannot return a connection to the pool");
    }
}

ConnectionPool::ConnectionPool(ConnectionSettings settings_, size_t max_idle_connections_)
    : settings(std::move(settings_))
    , max_idle_connections(max_idle_connections_)
    , log(getLogger("OracleConnectionPool"))
{
}

ConnectionPool::EntryPtr ConnectionPool::get()
{
    while (true)
    {
        ConnectionPtr connection;
        {
            std::lock_guard lock(mutex);
            if (idle_connections.empty())
                break;
            connection = std::move(idle_connections.back());
            idle_connections.pop_back();
        }

        /// The server may have closed an idle connection, for example, by a timeout or on restart.
        if (connection->isReusable())
            return std::make_shared<Entry>(shared_from_this(), std::move(connection));

        LOG_TRACE(log, "Dropping a stale idle connection to the Oracle server");
    }

    return std::make_shared<Entry>(shared_from_this(), std::make_unique<Connection>(settings));
}

void ConnectionPool::release(ConnectionPtr connection)
{
    if (!connection->isReusable())
        return;

    std::lock_guard lock(mutex);
    if (idle_connections.size() < max_idle_connections)
        idle_connections.push_back(std::move(connection));
}

}
