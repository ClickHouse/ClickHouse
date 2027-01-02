#include <Core/PostgreSQL/Connection.h>

#if USE_LIBPQXX
#include <Common/ErrnoException.h>
#include <Common/logger_useful.h>

#include <cerrno>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>


namespace DB::ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
}

namespace postgres
{

ConnectionInterrupter::~ConnectionInterrupter()
{
    std::lock_guard lock(mutex);
    chassert(sockets.empty());
    for (const auto & [_, fd] : sockets)
    {
        [[maybe_unused]] int err = ::close(fd);
        chassert(!err || errno == EINTR);
    }
}

void ConnectionInterrupter::interrupt()
{
    std::lock_guard lock(mutex);
    if (interrupted)
        return;

    interrupted = true;
    /// `shutdown` and not `close`: the owner thread still uses the original descriptor.
    for (const auto & [_, fd] : sockets)
        ::shutdown(fd, SHUT_RDWR);
}

void ConnectionInterrupter::throwIfInterrupted() const
{
    std::lock_guard lock(mutex);
    if (interrupted)
        throw pqxx::broken_connection("The connection to PostgreSQL is not opened, because the replication is being stopped");
}

void ConnectionInterrupter::add(const Connection * connection, int socket)
{
    std::lock_guard lock(mutex);
    if (interrupted)
        throw pqxx::broken_connection("The connection to PostgreSQL is not opened, because the replication is being stopped");

    int fd = ::fcntl(socket, F_DUPFD_CLOEXEC, 0);
    if (fd < 0)
        throw DB::ErrnoException(DB::ErrorCodes::CANNOT_OPEN_FILE, "Cannot duplicate the socket of the PostgreSQL connection");

    try
    {
        [[maybe_unused]] auto [_, inserted] = sockets.emplace(connection, fd);
        chassert(inserted);
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(fd);
        chassert(!err || errno == EINTR);
        throw;
    }
}

void ConnectionInterrupter::remove(const Connection * connection) noexcept
{
    std::lock_guard lock(mutex);
    removeLocked(connection);
}

void ConnectionInterrupter::release(const Connection * connection)
{
    std::lock_guard lock(mutex);
    if (interrupted)
        throw pqxx::broken_connection("The initial synchronization with PostgreSQL is not started, because the replication is being stopped");
    removeLocked(connection);
}

void ConnectionInterrupter::removeLocked(const Connection * connection) noexcept
{
    auto it = sockets.find(connection);
    if (it == sockets.end())
        return;

    [[maybe_unused]] int err = ::close(it->second);
    chassert(!err || errno == EINTR);
    sockets.erase(it);
}

Connection::Connection(const ConnectionInfo & connection_info_, bool replication_, ConnectionInterrupterPtr interrupter_, size_t num_tries_)
    : connection_info(connection_info_), replication(replication_), interrupter(std::move(interrupter_)), num_tries(num_tries_)
    , log(getLogger("PostgreSQLReplicaConnection"))
{
    /// Amended in place to keep `tls_secret_files` alive: the temporary credential files must
    /// live as long as the connection string that references them.
    if (replication)
        connection_info.connection_string = fmt::format("{} replication=database", connection_info.connection_string);
}

Connection::~Connection()
{
    if (interrupter)
        interrupter->remove(this);
}

void Connection::execWithRetry(const std::function<void(pqxx::nontransaction &)> & exec)
{
    for (size_t try_no = 0; try_no < num_tries; ++try_no)
    {
        try
        {
            pqxx::nontransaction tx(getRef());
            exec(tx);
            break;
        }
        catch (const pqxx::broken_connection & e)
        {
            LOG_DEBUG(log, "Cannot execute query due to connection failure, attempt: {}/{}. (Message: {})",
                      try_no, num_tries, e.what());

            if (try_no + 1 == num_tries)
                throw;
        }
    }
}

pqxx::connection & Connection::getRef()
{
    connect();
    return *connection;
}

void Connection::tryUpdateConnection()
{
    try
    {
        updateConnection();
    }
    catch (const pqxx::broken_connection & e)
    {
        LOG_ERROR(log, "Unable to update connection: {}", e.what());
    }
}

void Connection::updateConnection()
{
    if (connection)
    {
        if (interrupter)
            interrupter->remove(this);
        connection->close();
    }

    if (interrupter)
        interrupter->throwIfInterrupted();

    /// Always throws if there is no connection.
    connection = std::make_unique<pqxx::connection>(connection_info.connection_string);

    if (interrupter)
    {
        try
        {
            interrupter->add(this, connection->sock());
        }
        catch (...)
        {
            connection.reset();
            throw;
        }
    }

    if (replication)
        connection->set_variable("default_transaction_isolation", "'repeatable read'");

    LOG_DEBUG(getLogger("PostgreSQLConnection"), "New connection to {}", connection_info.host_port);
}

void Connection::connect()
{
    if (!connection || !connection->is_open())
        updateConnection();
}

void Connection::makeUninterruptible()
{
    if (!interrupter)
        return;

    interrupter->release(this);
    interrupter.reset();
}

}

#endif
