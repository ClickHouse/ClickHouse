#pragma once

#include "config.h"

#if USE_SSH

#include <base/defines.h>
#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <mutex>
#include <optional>
#include <vector>

struct ssh_session_struct;
struct sftp_session_struct;
struct sftp_file_struct;

namespace DB
{

struct SFTPConnectionParameters
{
    String host;
    UInt16 port = 22;
    /// If empty, `libssh` uses the name of the operating system user of the server.
    String user;
    /// If empty, the public key authentication is used, with the keys of the ssh-agent
    /// and the default identity files of the operating system user of the server.
    String password;
    /// The timeout of the connection and of every operation, in seconds.
    UInt64 timeout_sec = 30;

    /// `user@host:port`, without the password.
    [[nodiscard]] String getDescription() const;
};

struct SFTPFileInfo
{
    /// The name of the file inside its directory (only for the results of `listDirectory`).
    String name;
    bool is_directory = false;
    /// The entry of `listDirectory` is a symbolic link (its other fields describe the target).
    bool is_symlink = false;
    /// Not set when the server does not report it.
    std::optional<UInt64> size;
    std::optional<time_t> modification_time;
};

/// One SSH connection with an SFTP channel.
/// It is not thread-safe: `libssh` allows only one thread to use a session at a time.
class SFTPSession
{
public:
    explicit SFTPSession(const SFTPConnectionParameters & parameters_);
    ~SFTPSession();

    SFTPSession(const SFTPSession &) = delete;
    SFTPSession & operator=(const SFTPSession &) = delete;

    /// Follows symbolic links. Returns `std::nullopt` if the path does not exist.
    std::optional<SFTPFileInfo> tryStat(const String & path);

    /// Returns `std::nullopt` if the directory does not exist. The entries `.` and `..` are skipped.
    /// Symbolic links are followed. Throws if the server returns a name with a slash.
    std::optional<VectorWithMemoryTracking<SFTPFileInfo>> tryListDirectory(const String & path);

    /// A session that got an error is not reused, because its state is not known.
    [[nodiscard]] bool isBroken() const { return broken; }

    /// False if the connection is known to be closed, e.g. by the server after a period of inactivity.
    [[nodiscard]] bool isConnected() const;

    [[nodiscard]] const SFTPConnectionParameters & getParameters() const { return parameters; }

private:
    friend class SFTPFile;

    /// Marks the session as broken and throws an exception with the details of the last error.
    [[noreturn]] void throwError(const String & message);

    SFTPConnectionParameters parameters;
    ssh_session_struct * ssh = nullptr;
    sftp_session_struct * sftp = nullptr;
    bool broken = false;
};

using SFTPSessionPtr = std::shared_ptr<SFTPSession>;

/// A file opened for reading. Keeps its session, so the session is not used by anyone else while the file is open.
class SFTPFile
{
public:
    SFTPFile(SFTPSessionPtr session_, const String & path_);
    ~SFTPFile();

    SFTPFile(const SFTPFile &) = delete;
    SFTPFile & operator=(const SFTPFile &) = delete;

    /// Reads at most `size` bytes. Returns 0 at the end of the file.
    size_t read(char * to, size_t size);

    void seek(UInt64 offset);

    /// The size of the file, if the server reports it.
    std::optional<UInt64> tryGetSize();

private:
    SFTPSessionPtr session;
    String path;
    sftp_file_struct * file = nullptr;
};

/// Keeps the idle sessions to one server, so the queries do not pay for the SSH handshake and the authentication every time.
class SFTPSessionPool : public std::enable_shared_from_this<SFTPSessionPool>
{
public:
    static std::shared_ptr<SFTPSessionPool> create(const SFTPConnectionParameters & parameters);

    /// Returns an idle session or creates a new one. The session returns to the pool when the last reference to it is released.
    SFTPSessionPtr get();

    [[nodiscard]] const SFTPConnectionParameters & getParameters() const { return parameters; }

private:
    explicit SFTPSessionPool(const SFTPConnectionParameters & parameters_);

    static constexpr size_t max_idle_sessions = 16;

    const SFTPConnectionParameters parameters;
    /// New sessions are created one at a time: SSH servers drop the connections that are not authenticated yet
    /// when there are too many of them (`MaxStartups` of OpenSSH, 10 by default), e.g. when many files are read in parallel.
    std::mutex connect_mutex;
    std::mutex mutex;
    /// The capacity is reserved in advance, so returning a session to the pool does not allocate.
    VectorWithMemoryTracking<std::unique_ptr<SFTPSession>> idle_sessions TSA_GUARDED_BY(mutex);
};

using SFTPSessionPoolPtr = std::shared_ptr<SFTPSessionPool>;

}

#endif
