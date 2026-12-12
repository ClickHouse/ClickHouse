#pragma once

#include <Core/MSSQL/Connection.h>

#include <Common/PoolBase.h>


namespace DB::MSSQL
{

/// A pool of connections to one SQL Server with the same login.
class ConnectionPool final : private PoolBase<Connection>
{
public:
    using Entry = PoolBase<Connection>::Entry;

    ConnectionPool(ConnectionParameters parameters_, HostChecker host_checker_, size_t max_connections, UInt64 wait_timeout_milliseconds_);

    /// Returns a connection that is ready for a request. Waits for a free one if all of them are in use.
    Entry get();

    /// Returns a connection that may be not connected: `Connection::ensureConnected` has to be called before a request.
    /// It is for a caller that can interrupt the connection from another thread (`Connection::cancel`): it makes
    /// the connection reachable for that first, and connects it then.
    Entry getNotConnected();

    [[nodiscard]] const ConnectionParameters & getParameters() const { return parameters; }

private:
    ObjectPtr allocObject() override;

    ConnectionParameters parameters;
    HostChecker host_checker;
    UInt64 wait_timeout_milliseconds;
};

using ConnectionPoolPtr = std::shared_ptr<ConnectionPool>;

}
