#pragma once

#include "config.h"

#if USE_SSH

#include <Common/Logger.h>
#include <Common/SecretString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <base/types.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>


namespace DB
{

class BackgroundSchedulePool;
using BackgroundSchedulePoolPtr = std::shared_ptr<BackgroundSchedulePool>;

/// Everything that is needed to open an authenticated connection to an SFTP server.
struct SFTPConnectionParameters
{
    String host;
    UInt16 port = 22;
    /// Whether the port is given explicitly. If it is not, the configuration files of `ssh` can tell another one,
    /// where they are read (see `use_local_ssh_configuration`).
    bool port_is_explicit = false;
    String user;

    /// Credentials. A private key is the content of the key file (in the OpenSSH or the PEM format), not a path.
    /// They are kept in memory that is excluded from core dumps.
    SecretString password;
    SecretString private_key;
    SecretString private_key_passphrase;

    /// The expected host key of the server: either its fingerprint (`SHA256:...`) or the public key
    /// in the format of the `known_hosts` and `.pub` files (`ssh-ed25519 AAAA...`).
    /// If it is empty, the host key is looked up in the known hosts file.
    String host_key;

    /// A file in the format of the OpenSSH `known_hosts`. It is used if `host_key` is empty.
    String known_hosts_file;

    /// If false, a server whose host key is neither given by `host_key` nor found in the known hosts file is accepted.
    bool strict_host_key_checking = true;

    /// The strict checking is not the choice of a query (the `sftp_strict_host_key_checking` setting) here:
    /// the connections of a table are always checked. It only changes what the error message advises.
    bool strict_host_key_checking_is_forced = false;

    /// Connect the way the `ssh` program of the current OS user would: read its configuration files
    /// (`~/.ssh/config` and `/etc/ssh/ssh_config`), and use the `ssh-agent`, the identity files and the known hosts file
    /// in the `.ssh` directory of the home directory of the user, which is taken from the passwd database,
    /// the same as `ssh` does. It is for `clickhouse-local` only: a server must not authenticate queries of its users
    /// with the keys of its own OS account, and the files of that account must not tell where its queries connect.
    bool use_local_ssh_configuration = false;

    /// `user@host:port`, for messages. It never contains credentials.
    [[nodiscard]] String getDescription() const;
};

/// What does not tell where and how to connect, but how long to wait and how many connections to have.
/// The client of a table is shared by the queries that read the table, and every query brings its own values.
struct SFTPClientSettings
{
    UInt64 connect_timeout_ms = 10000;
    UInt64 request_timeout_ms = 30000;
    size_t max_connections = 8;
};

struct SFTPFileAttributes
{
    enum class Type : uint8_t
    {
        File,
        Directory,
        /// A symbolic link that leads to a directory. Only in the entries of a listing: `stat` follows links.
        LinkToDirectory,
        Other,
        /// The server has not told what it is.
        Unknown,
    };

    /// The last component of the path. It is empty in the result of `stat`.
    String name;

    /// Every attribute is optional in the protocol, and a server may leave any of them out.
    /// What it has left out is not known, which is not the same as a zero.
    Type type = Type::Unknown;
    std::optional<UInt64> size;
    /// Seconds since the epoch, the only precision that the version 3 of the SFTP protocol (the one of OpenSSH) has.
    std::optional<Int64> modification_time;
};

using SFTPDirectoryEntries = VectorWithMemoryTracking<SFTPFileAttributes>;

class SFTPFile;

/** A client of one SFTP server on top of libssh.
  *
  * A libssh session can be used by one thread at a time, and one SSH connection transfers data sequentially,
  * so the client keeps a small set of connections (at most `max_connections`), opens them on demand,
  * and every operation takes the least busy one for its own duration only. Nothing holds a connection
  * between operations: a reader that is not reading at the moment does not block the others,
  * which is why the number of readers is not limited by the number of connections.
  *
  * A connection that failed is closed and opened again on the next use. If it fails in the middle
  * of an operation, the operation is repeated once: all the operations here are idempotent.
  * Connections that are not used for a while are closed in background.
  *
  * Paths are as the server sees them: an absolute path starts with `/`,
  * and a relative one is resolved by the server, normally against the home directory of the user.
  */
class SFTPClient : public std::enable_shared_from_this<SFTPClient>
{
public:
    SFTPClient(SFTPConnectionParameters parameters_, const SFTPClientSettings & settings, BackgroundSchedulePoolPtr schedule_pool);
    ~SFTPClient();

    /// The operations that start after the call use the new timeouts and the new limit of connections.
    /// The connections above a lowered limit finish what they are doing and are closed when they become idle.
    void applySettings(const SFTPClientSettings & settings);

    /// Attributes of a file or a directory. Symbolic links are followed.
    /// `tryStat` returns `nullopt` if there is no such path.
    SFTPFileAttributes stat(const String & path);
    std::optional<SFTPFileAttributes> tryStat(const String & path);

    /// The entries of a directory, without `.` and `..`, in no particular order.
    /// A symbolic link to a file is returned as a file with the attributes of its target.
    /// A symbolic link to a directory is returned with the type `LinkToDirectory`, not `Directory`: a walk
    /// of the whole tree must not go through it, or it would loop, or leave the tree it was asked for.
    /// A symbolic link whose target cannot be found or accessed is returned as a file with unknown size,
    /// so that reading it fails the same way as reading it by its full path does.
    /// A directory is listed with many requests. `check_cancelled` is called before each of them, and the listing stops
    /// with the exception that it throws: the query that waits for the listing may have been cancelled.
    SFTPDirectoryEntries listDirectory(const String & path, const std::function<void()> & check_cancelled = {});

    /// The file is opened on the first read. If `size` is not known, it is requested from the server.
    std::unique_ptr<SFTPFile> openFile(const String & path, std::optional<UInt64> size);

    [[nodiscard]] const SFTPConnectionParameters & getParameters() const { return parameters; }

private:
    friend class SFTPFile;

    class Connection;

    /// How long a connection may stay open without use.
    static constexpr UInt64 idle_connection_timeout_ms = 30000;

    /// Runs `operation` on the least busy connection, connecting it if needed.
    /// `preferred_connections` is a bit mask of the connections to prefer when several are equally busy.
    template <typename Operation>
    auto execute(UInt64 preferred_connections, Operation && operation);

    Connection & chooseConnection(UInt64 preferred_connections);
    void closeIdleConnections();

    /// The file with identifier `file_id` is not needed anymore on the connections of the `opened_on` bit mask.
    void closeFile(UInt64 file_id, UInt64 opened_on) noexcept;

    const SFTPConnectionParameters parameters;
    const LoggerPtr log;

    /// See `SFTPClientSettings`.
    std::atomic<UInt64> connect_timeout_ms;
    std::atomic<UInt64> request_timeout_ms;
    std::atomic<size_t> max_connections;

    /// All the connections that the client may ever have: the first `max_connections` of them are the ones in use.
    /// A connection that is not connected is only a few fields.
    std::vector<std::unique_ptr<Connection>> connections;

    /// Handshakes are made one at a time: SSH servers limit the number of connections
    /// that are not authenticated yet (`MaxStartups` in OpenSSH) and drop the ones above the limit.
    std::mutex handshake_mutex;

    /// The threads that were waiting for their turn to connect while a handshake has failed do not repeat it
    /// one after another, each for the duration of the timeout: they fail with the same error.
    /// The error is protected by `handshake_mutex`.
    std::atomic<UInt64> failed_handshakes{0};
    int last_handshake_error_code = 0;
    String last_handshake_error_message;

    std::atomic<UInt64> last_file_id{0};

    /// It is declared last to be destroyed first: the task uses the fields above.
    BackgroundSchedulePoolTaskHolder idle_connections_task;
};

using SFTPClientPtr = std::shared_ptr<SFTPClient>;


/// A remote file opened for reading. It can be read by several threads at once:
/// every read specifies its own offset, and concurrent reads go to different connections when possible.
class SFTPFile
{
public:
    SFTPFile(SFTPClientPtr client_, String path_, std::optional<UInt64> size_);
    ~SFTPFile();

    [[nodiscard]] const String & getPath() const { return path; }

    /// The size the file had when it was opened. Reads never go past it.
    /// It is empty if the server does not tell the size: then the file is read until the server tells that it has ended.
    std::optional<UInt64> tryGetSize();

    /// Reads up to `size` bytes at `offset`. Returns less than `size` only at the end of the file, or when `progress_callback`
    /// stops the read. A large read is made with many requests: `progress_callback` is called after every batch of them with
    /// the number of bytes read so far, and the read stops when it returns true, for example when the query is cancelled.
    size_t readAt(char * to, size_t size, UInt64 offset, const std::function<bool(size_t)> & progress_callback = {});

private:
    const SFTPClientPtr client;
    const String path;
    const UInt64 file_id;

    std::mutex size_mutex;
    std::optional<UInt64> file_size;
    /// The server was asked about the size. It is asked once, even if it has not told the size.
    bool is_size_requested = false;

    /// A bit mask of the connections that have (or had) an open handle of this file.
    std::atomic<UInt64> opened_on{0};
};

}

#endif
