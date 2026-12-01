#include <Core/MSSQL/ConnectionPool.h>

#include <Common/logger_useful.h>


namespace DB::MSSQL
{

namespace
{

/// SQL Server itself keeps idle connections, but what is between us and it (a load balancer, the gateway of Azure SQL)
/// drops them silently after a few minutes, so that the next request would wait for a timeout.
constexpr UInt64 MAX_IDLE_SECONDS = 60;

}

ConnectionPool::ConnectionPool(
    ConnectionParameters parameters_, HostChecker host_checker_, size_t max_connections, UInt64 wait_timeout_milliseconds_)
    : PoolBase<Connection>(static_cast<unsigned>(max_connections), getLogger("MSSQLConnectionPool"), /* pool_outlives_query_= */ true)
    , parameters(std::move(parameters_))
    , host_checker(std::move(host_checker_))
    , wait_timeout_milliseconds(wait_timeout_milliseconds_)
{
}

ConnectionPool::ObjectPtr ConnectionPool::allocObject()
{
    return std::make_shared<Connection>(parameters, host_checker);
}

ConnectionPool::Entry ConnectionPool::get()
{
    /// Zero means to wait for a free connection without a limit.
    Entry entry = PoolBase<Connection>::get(wait_timeout_milliseconds ? static_cast<Poco::Timespan::TimeDiff>(wait_timeout_milliseconds) : -1);

    if (!entry->isUsable() || entry->getIdleSeconds() >= MAX_IDLE_SECONDS)
        entry->reconnect();

    return entry;
}

}
