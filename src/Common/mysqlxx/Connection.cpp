#if __has_include(<mysql.h>)
#include <errmsg.h>
#include <mysql.h>
#else
#include <mysql/errmsg.h>
#include <mysql/mysql.h>
#endif

#include <mysqlxx/Connection.h>
#include <mysqlxx/Exception.h>

#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <ctime>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <poll.h>

static inline const char* ifNotEmpty(const char* s)
{
    return s && *s ? s : nullptr;
}

namespace
{

/// Installed as MARIADB_OPT_IO_WAIT: `timeout` is in milliseconds and <= 0 waits indefinitely;
/// returns 1 when the socket is ready and a value below 1 on failure.
int cancellationAwareIoWait(my_socket handle, my_bool is_read, int timeout) noexcept
{
    static constexpr int slice_ms = 200;

    try
    {
        pollfd poll_fd{};
        poll_fd.fd = handle;
        poll_fd.events = is_read ? POLLIN : POLLOUT;

        const bool bounded = timeout > 0;
        timespec start{};
        if (bounded)
            clock_gettime(CLOCK_MONOTONIC, &start);

        int remaining = timeout;
        while (true)
        {
            const int rc = poll(&poll_fd, 1, bounded ? std::min(remaining, slice_ms) : slice_ms);

            if (rc != 0 && !(rc == -1 && errno == EINTR))
                return rc;

            if (DB::CurrentThread::isInitialized() && DB::CurrentThread::get().isQueryCanceled())
                return 0;

            if (bounded)
            {
                timespec now{};
                clock_gettime(CLOCK_MONOTONIC, &now);
                const int64_t elapsed_ms
                    = (now.tv_sec - start.tv_sec) * 1000 + (now.tv_nsec - start.tv_nsec) / 1000000;
                remaining = timeout - static_cast<int>(elapsed_ms);
                if (remaining <= 0)
                {
                    errno = ETIMEDOUT;
                    return 0;
                }
            }
        }
    }
    /// Ok: called from the connector's C frames, so nothing may escape; 0 is the failure it already handles.
    catch (...)
    {
        return 0;
    }
}

struct ScopedCancellationAwareIoWait
{
    MYSQL * driver;
    /// The connection is interruptible as a whole (see `Connection::setInterruptible`): the callback stays installed.
    bool keep;

    explicit ScopedCancellationAwareIoWait(MYSQL * driver_, bool keep_) : driver(driver_), keep(keep_)
    {
        mysql_options(driver, MARIADB_OPT_IO_WAIT, reinterpret_cast<const void *>(&cancellationAwareIoWait));
    }

    /// A failed connect leaves `options.extension` null if reallocating it fails, and the
    /// connector dereferences it unconditionally.
    ~ScopedCancellationAwareIoWait()
    {
        if (!keep && driver->options.extension)
            mysql_options(driver, MARIADB_OPT_IO_WAIT, nullptr);
    }
};

}

namespace mysqlxx
{

namespace
{

/// An error of the client library, like a lost connection, rather than an error the server answered with.
bool isClientError(MYSQL * driver)
{
    const unsigned code = mysql_errno(driver);
    return (code >= CR_MIN_ERROR && code <= CR_MAX_ERROR) || (code >= CER_MIN_ERROR && code <= CER_MAX_ERROR);
}

std::string toUpper(std::string value)
{
    std::ranges::transform(value, value.begin(), [](unsigned char c) { return std::toupper(c); });
    return value;
}

/// The value of the result of `query` with one row and one column, or nothing if the server answered with an error or
/// with something else. A client-side error is thrown. The rows are read one by one, so a large answer is not buffered.
std::optional<std::string> querySingleValue(MYSQL * driver, const std::string & query)
{
    if (mysql_real_query(driver, query.data(), query.size()))
    {
        if (isClientError(driver))
            throw ConnectionFailed(errorMessage(driver), mysql_errno(driver));
        return {};
    }

    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> result(mysql_use_result(driver), &mysql_free_result);
    if (!result)
    {
        if (isClientError(driver))
            throw ConnectionFailed(errorMessage(driver), mysql_errno(driver));
        return {};
    }
    if (mysql_num_fields(result.get()) != 1)
        return {};

    MYSQL_ROW row = mysql_fetch_row(result.get());
    if (!row)
    {
        if (isClientError(driver))
            throw ConnectionFailed(errorMessage(driver), mysql_errno(driver));
        return {};
    }
    const auto * lengths = mysql_fetch_lengths(result.get());
    std::string value = row[0] ? std::string(row[0], lengths[0]) : std::string();

    if (mysql_fetch_row(result.get()))
        return {};
    if (isClientError(driver))
        throw ConnectionFailed(errorMessage(driver), mysql_errno(driver));
    return value;
}

/// Generated queries escape string literals with backslashes, so the session must not use `NO_BACKSLASH_ESCAPES`:
/// with it, a quote escaped as `\'` ends the literal, and the rest of the value is read as SQL. This runs on every
/// connection, because the mode of a new session can differ from the previous one.
///
/// The mode is read and written back as a plain literal, without an expression, to support servers which speak the
/// MySQL protocol but are not MySQL, like StarRocks, Doris and Manticore: they reject `SET` with an expression, and
/// some MySQL-like servers have no system variables at all. Such a server is accepted only if its session does not use
/// `NO_BACKSLASH_ESCAPES`, as far as the session tells.
void disableNoBackslashEscapes(MYSQL * driver)
{
    static constexpr std::string_view no_backslash_escapes = "NO_BACKSLASH_ESCAPES";
    const std::string error_message = "Cannot turn off NO_BACKSLASH_ESCAPES in sql_mode of the MySQL session";
    const auto reports_no_backslash_escapes = [&] { return (driver->server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES) != 0; };

    std::optional<std::string> mode = querySingleValue(driver, "SELECT @@sql_mode");
    if (!mode)
    {
        if (reports_no_backslash_escapes())
            throw ConnectionFailed(error_message + ": cannot read sql_mode", 0);
        return;
    }

    mode = toUpper(*mode);
    if (!mode->contains(no_backslash_escapes) && !reports_no_backslash_escapes())
        return;

    /// Only names of modes can be written into the literal as they are.
    if (!std::ranges::all_of(*mode, [](unsigned char c) { return std::isalnum(c) || c == '_' || c == ','; }))
        throw ConnectionFailed(error_message + ": unexpected sql_mode '" + *mode + "'", 0);

    std::string new_mode;
    for (auto name : *mode | std::views::split(','))
    {
        std::string_view name_view(name.begin(), name.end());
        if (name_view.empty() || name_view == no_backslash_escapes)
            continue;
        if (!new_mode.empty())
            new_mode += ',';
        new_mode += name_view;
    }

    const std::string set_query = "SET sql_mode = '" + new_mode + "'";
    if (mysql_real_query(driver, set_query.data(), set_query.size()))
        throw ConnectionFailed(error_message + ": " + errorMessage(driver), mysql_errno(driver));

    std::optional<std::string> new_session_mode = querySingleValue(driver, "SELECT @@sql_mode");
    if (!new_session_mode || toUpper(*new_session_mode).contains(no_backslash_escapes) || reports_no_backslash_escapes())
        throw ConnectionFailed(error_message, 0);
}

}

LibrarySingleton::LibrarySingleton()
{
    if (mysql_library_init(0, nullptr, nullptr))
        throw Exception("Cannot initialize MySQL library.");
}

LibrarySingleton::~LibrarySingleton()
{
    mysql_library_end();
}

auto & LibrarySingleton::instance()
{
    static LibrarySingleton instance;
    return instance;
}

Connection::Connection()
    : driver(std::make_unique<MYSQL>())
{
    /// MySQL library initialization.
    LibrarySingleton::instance();
}

Connection::Connection(
    const char* db,
    const char* server,
    const char* user,
    const char* password,
    unsigned port,
    const char * socket,
    const char* ssl_ca,
    const char* ssl_cert,
    const char* ssl_key,
    unsigned timeout,
    unsigned rw_timeout,
    bool enable_local_infile,
    bool opt_reconnect,
    bool enable_compression,
    const char * ssl_key_passphrase)
    : Connection()
{
    connect(db, server, user, password, port, socket, ssl_ca, ssl_cert, ssl_key, timeout, rw_timeout, enable_local_infile, opt_reconnect, enable_compression, ssl_key_passphrase);
}

Connection::Connection(const std::string & config_name)
    : Connection()
{
    connect(config_name);
}

Connection::~Connection()
{
    disconnect();
    mysql_thread_end();
}

void Connection::connect(const char* db,
    const char * server,
    const char * user,
    const char * password,
    unsigned port,
    const char * socket,
    const char * ssl_ca,
    const char * ssl_cert,
    const char * ssl_key,
    unsigned timeout,
    unsigned rw_timeout,
    bool enable_local_infile,
    [[maybe_unused]] bool opt_reconnect,
    bool enable_compression,
    const char * ssl_key_passphrase)
{
    if (is_connected)
        disconnect();

    if (!mysql_init(driver.get()))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
    is_initialized = true;

    /// Set timeouts.
    if (mysql_options(driver.get(), MYSQL_OPT_CONNECT_TIMEOUT, &timeout))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    if (mysql_options(driver.get(), MYSQL_OPT_READ_TIMEOUT, &rw_timeout))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    if (mysql_options(driver.get(), MYSQL_OPT_WRITE_TIMEOUT, &rw_timeout))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    /// Disable LOAD DATA LOCAL INFILE because it is insecure if necessary.
    unsigned enable_local_infile_arg = static_cast<unsigned>(enable_local_infile);
    if (mysql_options(driver.get(), MYSQL_OPT_LOCAL_INFILE, &enable_local_infile_arg))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    /// The library must not reconnect by itself: a session it opens is not checked by `disableNoBackslashEscapes`.
    /// A lost connection is opened again with `connect` instead, by `Pool` when the ping before its use fails.
    my_bool reconnect = 0;
    if (mysql_options(driver.get(), MYSQL_OPT_RECONNECT, &reconnect))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    /// Enable classic MySQL protocol compression if requested.
    if (enable_compression && mysql_options(driver.get(), MYSQL_OPT_COMPRESS, nullptr))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    /// Specifies particular ssl key and certificate if it needs
    if (mysql_ssl_set(driver.get(), ifNotEmpty(ssl_key), ifNotEmpty(ssl_cert), ifNotEmpty(ssl_ca), nullptr, nullptr))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    /// With a CA the server certificate is verified anyway. This also makes the library refuse a server that does not
    /// offer TLS before it sends the credentials, instead of going on without TLS.
    if (ifNotEmpty(ssl_ca))
    {
        my_bool verify_server_cert = 1;
        if (mysql_options(driver.get(), MYSQL_OPT_SSL_VERIFY_SERVER_CERT, &verify_server_cert))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
    }

    /// mariadb-connector-c hands this to OpenSSL when the private key is encrypted
    /// (`BEGIN ENCRYPTED PRIVATE KEY`). Without it the client library cannot load such a key.
    if (ifNotEmpty(ssl_key_passphrase))
    {
        if (!ifNotEmpty(ssl_key))
            throw ConnectionFailed("ssl_key_passphrase is set but no client key was given", 0);

        if (mysql_options(driver.get(), MARIADB_OPT_TLS_PASSPHRASE, ssl_key_passphrase))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
    }

    /// Without an explicit socket, use TCP to the given port: otherwise `localhost` goes to the library's default socket.
    if (!ifNotEmpty(socket))
    {
        unsigned protocol = MYSQL_PROTOCOL_TCP;
        if (mysql_options(driver.get(), MYSQL_OPT_PROTOCOL, &protocol))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
    }

    {
        ScopedCancellationAwareIoWait io_wait_guard(driver.get(), is_interruptible);

        if (!mysql_real_connect(driver.get(), server, user, password, db, port, ifNotEmpty(socket), driver->client_flag))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

        /// Sets UTF-8 as default encoding. See https://mariadb.com/kb/en/mysql_set_character_set/
        if (mysql_set_character_set(driver.get(), "utf8mb4"))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

        disableNoBackslashEscapes(driver.get());
    }

    is_connected = true;
}

bool Connection::connected() const
{
    return is_connected;
}

void Connection::disconnect()
{
    if (!is_initialized)
        return;

    // If driver->free_me, then mysql_close will deallocate memory by calling 'free' function.
    chassert(driver && !driver->free_me);
    mysql_close(driver.get());
    memset(driver.get(), 0, sizeof(*driver));

    is_initialized = false;
    is_connected = false;
}

bool Connection::ping()
{
    if (!is_connected)
        return false;

    /// A ping can wait for the network like a connect.
    ScopedCancellationAwareIoWait io_wait_guard(driver.get(), is_interruptible);
    return !mysql_ping(driver.get());
}

Query Connection::query(const std::string & str)
{
    return Query(this, str);
}

MYSQL * Connection::getDriver()
{
    return driver.get();
}

uint64_t Connection::getDriverThreadID()
{
    return mysql_thread_id(driver.get());
}

void Connection::sendCommand(unsigned char command, std::string_view payload)
{
    if (!is_connected)
        throw ConnectionLost("Cannot send a command: not connected to the MySQL server");

    ScopedCancellationAwareIoWait io_wait_guard(driver.get(), is_interruptible);

    /// The response, if there is one, is read by the caller with `readPacket`.
    if (ma_simple_command(driver.get(), static_cast<enum_server_command>(command), payload.data(), payload.size(), /*skipp_check=*/ 1, nullptr))
    {
        const unsigned error_number = mysql_errno(driver.get());
        const std::string message = errorMessage(driver.get());
        /// The library has closed the socket already.
        is_connected = driver->net.pvio != nullptr;
        if (!is_connected)
            throw ConnectionLost(message, error_number);
        throw Exception(message, error_number);
    }
}

std::string_view Connection::readPacket()
{
    if (!is_connected)
        throw ConnectionLost("Cannot read a packet: not connected to the MySQL server");

    ScopedCancellationAwareIoWait io_wait_guard(driver.get(), is_interruptible);

    const size_t length = ma_net_safe_read(driver.get());
    if (length == packet_error)
    {
        const unsigned error_number = mysql_errno(driver.get());
        const std::string message = errorMessage(driver.get());
        /// On a network error the library closes the socket; after an error packet the connection stays usable.
        is_connected = driver->net.pvio != nullptr;
        if (!is_connected)
            throw ConnectionLost(message, error_number);
        throw Exception(message, error_number);
    }

    return {reinterpret_cast<const char *>(driver->net.read_pos), length};
}

void Connection::setInterruptible()
{
    is_interruptible = true;
    if (is_initialized)
        mysql_options(driver.get(), MARIADB_OPT_IO_WAIT, reinterpret_cast<const void *>(&cancellationAwareIoWait));
}

}
