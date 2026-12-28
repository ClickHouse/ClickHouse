#include <mysqlxx/Connection.h>
#include <mysqlxx/Query.h>
#include <mysqlxx/UseQueryResult.h>

#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>
#include <base/unit.h>

#include <cerrno>
#include <cstddef>
#include <cstring>
#include <exception>
#include <string>
#include <thread>

#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>


/** The input is everything that a MySQL server sends to the client in one session, after a byte of options.
  * The client connects to a fake server of this process, which sends the input and reads whatever the client sends.
  * The client opens the connection (the handshake, the authentication with its switches and extra rounds,
  * `SET NAMES` and the check of `sql_mode`), runs a query, reads all rows and every value of them, and pings.
  *
  * The bits of the first byte:
  * 1 - the client asks for the compressed protocol;
  * 2 - the client connects over TCP, otherwise over a Unix socket (then `caching_sha2_password` sends the password itself);
  * 4 - the password is empty.
  */
extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

struct Listeners
{
    int tcp_fd = -1;
    UInt16 tcp_port = 0;
    int unix_fd = -1;
    /// In the abstract namespace of Linux: no file is left behind.
    std::string unix_name;
};

[[noreturn]] void fail(const char * what)
{
    throw DB::ErrnoException(DB::ErrorCodes::LOGICAL_ERROR, "mysql_client_fuzzer: cannot {}", what);
}

Listeners createListeners()
{
    Listeners res;

    res.tcp_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (res.tcp_fd == -1)
        fail("create a TCP socket");
    sockaddr_in tcp_address{};
    tcp_address.sin_family = AF_INET;
    tcp_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t tcp_address_size = sizeof(tcp_address);
    if (::bind(res.tcp_fd, reinterpret_cast<const sockaddr *>(&tcp_address), tcp_address_size) == -1
        || ::listen(res.tcp_fd, 16) == -1
        || ::getsockname(res.tcp_fd, reinterpret_cast<sockaddr *>(&tcp_address), &tcp_address_size) == -1)
        fail("listen on TCP");
    res.tcp_port = ntohs(tcp_address.sin_port);

    res.unix_name = fmt::format("@clickhouse_mysql_client_fuzzer_{}", ::getpid());
    res.unix_fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (res.unix_fd == -1)
        fail("create a Unix socket");
    sockaddr_un unix_address{};
    unix_address.sun_family = AF_UNIX;
    memcpy(unix_address.sun_path, res.unix_name.data(), res.unix_name.size());
    unix_address.sun_path[0] = '\0';
    const auto unix_address_size = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + res.unix_name.size());
    if (::bind(res.unix_fd, reinterpret_cast<const sockaddr *>(&unix_address), unix_address_size) == -1
        || ::listen(res.unix_fd, 16) == -1)
        fail("listen on a Unix socket");

    return res;
}

const Listeners & getListeners()
{
    static const Listeners listeners = createListeners();
    return listeners;
}

/// Accepts the connection of the client, sends it the input and reads what it sends, until the client closes
/// the connection or `stop_fd` becomes readable. Both directions are served at once, so that neither side
/// waits for the other one with a full socket buffer.
void serve(int listen_fd, int stop_fd, const std::string & input)
{
    int fd = -1;
    while (fd == -1)
    {
        pollfd fds[2] = {{.fd = listen_fd, .events = POLLIN, .revents = 0}, {.fd = stop_fd, .events = POLLIN, .revents = 0}};
        if (::poll(fds, 2, -1) == -1)
        {
            if (errno == EINTR)
                continue;
            return;
        }
        if (fds[1].revents)
            break;
        fd = ::accept4(listen_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd == -1 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR && errno != ECONNABORTED)
            return;
    }

    size_t written = 0;
    bool is_write_finished = false;
    char sink[65536];
    while (fd != -1)
    {
        if (!is_write_finished && written == input.size())
        {
            ::shutdown(fd, SHUT_WR);
            is_write_finished = true;
        }

        const auto events = static_cast<short>(POLLIN | (is_write_finished ? 0 : POLLOUT));
        pollfd fds[2] = {{.fd = fd, .events = events, .revents = 0}, {.fd = stop_fd, .events = POLLIN, .revents = 0}};
        if (::poll(fds, 2, -1) == -1)
        {
            if (errno == EINTR)
                continue;
            break;
        }
        if (fds[1].revents)
            break;

        if (fds[0].revents & (POLLIN | POLLHUP | POLLERR))
        {
            const ssize_t res = ::recv(fd, sink, sizeof(sink), 0);
            if (res == 0 || (res == -1 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
                break;
        }

        if (!is_write_finished && (fds[0].revents & POLLOUT))
        {
            const ssize_t res = ::send(fd, input.data() + written, input.size() - written, MSG_NOSIGNAL);
            if (res > 0)
                written += static_cast<size_t>(res);
            else if (res == -1 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
                is_write_finished = true;
        }
    }

    if (fd != -1)
    {
        [[maybe_unused]] const int err = ::close(fd);
    }
}

/// Drops the connections which nobody has accepted, so that they do not get to the next input.
void dropPendingConnections(int listen_fd)
{
    while (true)
    {
        const int fd = ::accept4(listen_fd, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd == -1)
            break;
        [[maybe_unused]] const int err = ::close(fd);
    }
}

void readValue(const mysqlxx::Value & value)
{
    if (value.isNull())
        return;

    /// The values are text, and a getter that cannot parse it throws.
    auto call = [](auto && getter)
    {
        try
        {
            getter();
        }
        catch (const DB::Exception & e)
        {
            if (e.code() == DB::ErrorCodes::LOGICAL_ERROR)
                throw;
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: a value that is not a number or a date is not an error of the client.
        }
    };

    call([&] { (void)value.getString(); });
    call([&] { (void)value.getBool(); });
    call([&] { (void)value.getUInt(); });
    call([&] { (void)value.getInt(); });
    call([&] { (void)value.getDouble(); });
    call([&] { (void)value.getDate(); });
    call([&] { (void)value.getDateTime(); });
}

void runSession(const Listeners & listeners, UInt8 options)
{
    const bool enable_compression = options & 1;
    const bool use_tcp = options & 2;
    const char * password = (options & 4) ? "" : "secret";

    /// The fake server never makes the client wait, the timeouts are only for a mistake in it.
    static constexpr unsigned timeout = 10;

    mysqlxx::Connection connection;
    if (use_tcp)
        connection.connect("db", "127.0.0.1", "user", password, listeners.tcp_port, "", {}, timeout, timeout, false, enable_compression);
    else
        connection.connect("db", "localhost", "user", password, 0, listeners.unix_name.c_str(), {}, timeout, timeout, false, enable_compression);

    {
        mysqlxx::Query query = connection.query("SELECT * FROM t");
        mysqlxx::UseQueryResult result = query.use();
        for (size_t i = 0; i < result.getNumFields(); ++i)
            (void)result.getFieldName(i);

        while (mysqlxx::Row row = result.fetch())
        {
            for (size_t i = 0; i < row.size(); ++i)
            {
                (void)row.getFieldType(i);
                readValue(row[i]);
            }
        }
    }

    (void)connection.ping();
    connection.disconnect();
}

}

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    DB::MainThreadStatus::getInstance();
    getListeners();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    using namespace DB;

    if (size < 1)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const Listeners & listeners = getListeners();
    const UInt8 options = data[0];
    const int listen_fd = (options & 2) ? listeners.tcp_fd : listeners.unix_fd;

    int stop_pipe[2];
    if (::pipe2(stop_pipe, O_CLOEXEC) == -1)
        fail("create a pipe");

    /// Everything that the server thread uses is owned by it or outlives the join below.
    std::thread server([listen_fd, stop_fd = stop_pipe[0], input = std::string(reinterpret_cast<const char *>(data) + 1, size - 1)]
    {
        serve(listen_fd, stop_fd, input);
    });

    std::exception_ptr exception;
    try
    {
        runSession(listeners, options);
    }
    catch (const DB::Exception & e)
    {
        /// Malformed packets are rejected with exceptions, but an exception about a broken invariant is a finding.
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            exception = std::current_exception();
    }
    catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
    {
        /// The exceptions of `mysqlxx` carry the error numbers of MySQL, which a server can choose.
    }
    catch (...)
    {
        /// Any other exception is unexpected. It is rethrown after the server thread is joined.
        exception = std::current_exception();
    }

    /// The client has closed its connection by now: the server thread ends after it reads the end of the stream,
    /// or if the client did not connect at all, once it is told to stop.
    const char stop = 0;
    [[maybe_unused]] const ssize_t res = ::write(stop_pipe[1], &stop, 1);
    server.join();
    dropPendingConnections(listen_fd);
    [[maybe_unused]] const int err_read = ::close(stop_pipe[0]);
    [[maybe_unused]] const int err_write = ::close(stop_pipe[1]);

    if (exception)
        std::rethrow_exception(exception);
    return 0;
}
