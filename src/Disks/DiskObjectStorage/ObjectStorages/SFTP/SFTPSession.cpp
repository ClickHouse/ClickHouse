#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPSession.h>

#if USE_SSH

#include <Common/Exception.h>
#include <Common/LibSSHInitializer.h>
#include <Common/clibssh.h>

#include <fcntl.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#pragma clang diagnostic ignored "-Wreserved-identifier"
#pragma clang diagnostic ignored "-Wdocumentation"
#include <libssh/sftp.h>
#pragma clang diagnostic pop

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SSH_EXCEPTION;
    extern const int CANNOT_OPEN_FILE;
    extern const int FILE_DOESNT_EXIST;
}

namespace
{

/// The SSH session which is closed when an exception is thrown from the constructor of `SFTPSession`.
struct SSHSessionDeleter
{
    void operator()(ssh_session session) const
    {
        ssh_disconnect(session);
        ssh_free(session);
    }
};

struct SFTPSessionDeleter
{
    void operator()(sftp_session session) const { sftp_free(session); }
};

struct SFTPAttributesDeleter
{
    void operator()(sftp_attributes attributes) const { sftp_attributes_free(attributes); }
};

struct SFTPDirDeleter
{
    void operator()(sftp_dir dir) const { sftp_closedir(dir); }
};

using SFTPAttributesPtr = std::unique_ptr<sftp_attributes_struct, SFTPAttributesDeleter>;
using SFTPDirPtr = std::unique_ptr<sftp_dir_struct, SFTPDirDeleter>;

/// All attributes of a file are optional in the SFTP protocol, and `libssh` leaves zeros in the absent ones,
/// so an absent size or modification time must be reported as unknown rather than as an empty file or the epoch.
/// The version 3 of the protocol has no field for the type of a file, and `libssh` derives it from the permissions,
/// which are optional as well, so the type is not known when a server does not send them.
bool hasKnownType(const sftp_attributes_struct & attributes)
{
    return attributes.type == SSH_FILEXFER_TYPE_REGULAR
        || attributes.type == SSH_FILEXFER_TYPE_DIRECTORY
        || attributes.type == SSH_FILEXFER_TYPE_SYMLINK
        || attributes.type == SSH_FILEXFER_TYPE_SPECIAL;
}

SFTPFileInfo makeFileInfo(const sftp_attributes_struct & attributes, int protocol_version)
{
    SFTPFileInfo info;
    if (attributes.name)
        info.name = attributes.name;
    info.is_directory = attributes.type == SSH_FILEXFER_TYPE_DIRECTORY;
    if (attributes.flags & SSH_FILEXFER_ATTR_SIZE)
        info.size = attributes.size;
    /// The version 3 of the protocol sends the access and the modification times together (`SSH_FILEXFER_ATTR_ACMODTIME`),
    /// while the version 4 sends them separately, and the same bit means only the access time there.
    if (protocol_version <= 3 ? (attributes.flags & SSH_FILEXFER_ATTR_ACMODTIME) : (attributes.flags & SSH_FILEXFER_ATTR_MODIFYTIME))
        info.modification_time = static_cast<time_t>(protocol_version <= 3 ? attributes.mtime : attributes.mtime64);
    return info;
}

String joinPath(const String & directory, const String & name)
{
    if (directory.ends_with('/'))
        return directory + name;
    return directory + "/" + name;
}

}

String SFTPConnectionParameters::getDescription() const
{
    if (user.empty())
        return fmt::format("{}:{}", host, port);
    return fmt::format("{}@{}:{}", user, host, port);
}

SFTPSession::SFTPSession(const SFTPConnectionParameters & parameters_)
    : parameters(parameters_)
{
    ::ssh::LibSSHInitializer::instance();

    std::unique_ptr<ssh_session_struct, SSHSessionDeleter> ssh_holder(ssh_new());
    if (!ssh_holder)
        throw Exception(ErrorCodes::SSH_EXCEPTION, "Cannot create an SSH session for {}", parameters.getDescription());

    ssh_session session = ssh_holder.get();
    auto throw_session_error = [&](const String & message)
    {
        /// `libssh` does not set the error message for some failures, e.g. when the server rejects all public keys.
        std::string_view error = ssh_get_error(session);
        if (error.empty())
            throw Exception(ErrorCodes::SSH_EXCEPTION, "{} for SFTP server {}", message, parameters.getDescription());
        throw Exception(ErrorCodes::SSH_EXCEPTION, "{} for SFTP server {}: {}", message, parameters.getDescription(), error);
    };

    unsigned int port = parameters.port;
    long timeout = static_cast<long>(parameters.timeout_sec); /// NOLINT(google-runtime-int): `SSH_OPTIONS_TIMEOUT` takes a pointer to `long`
    /// The configuration files of `ssh` on the server must not affect the connections: they can contain e.g. `ProxyCommand`.
    bool process_config = false;

    if (ssh_options_set(session, SSH_OPTIONS_HOST, parameters.host.c_str()) != SSH_OK
        || ssh_options_set(session, SSH_OPTIONS_PORT, &port) != SSH_OK
        || ssh_options_set(session, SSH_OPTIONS_TIMEOUT, &timeout) != SSH_OK
        || ssh_options_set(session, SSH_OPTIONS_PROCESS_CONFIG, &process_config) != SSH_OK
        || (!parameters.user.empty() && ssh_options_set(session, SSH_OPTIONS_USER, parameters.user.c_str()) != SSH_OK))
        throw_session_error("Cannot set the options of the SSH session");

    if (ssh_connect(session) != SSH_OK)
        throw_session_error("Cannot connect");

    /// The host key is checked against the `known_hosts` files of the operating system user of the server, if they have it.
    /// A host that is not there is accepted, but a host with another key is not, because it can be a man-in-the-middle attack.
    switch (ssh_session_is_known_server(session))
    {
        case SSH_KNOWN_HOSTS_OK:
        case SSH_KNOWN_HOSTS_UNKNOWN:
        case SSH_KNOWN_HOSTS_NOT_FOUND:
            break;
        case SSH_KNOWN_HOSTS_CHANGED:
        case SSH_KNOWN_HOSTS_OTHER:
            throw Exception(ErrorCodes::SSH_EXCEPTION,
                "The host key of SFTP server {} does not match the key in the known_hosts file", parameters.getDescription());
        case SSH_KNOWN_HOSTS_ERROR:
            throw_session_error("Cannot check the host key");
    }

    int auth_result = parameters.password.empty()
        ? ssh_userauth_publickey_auto(session, nullptr, nullptr)
        : ssh_userauth_password(session, nullptr, parameters.password.c_str());
    if (auth_result != SSH_AUTH_SUCCESS)
        throw_session_error("Authentication failed");

    std::unique_ptr<sftp_session_struct, SFTPSessionDeleter> sftp_holder(sftp_new(session));
    if (!sftp_holder)
        throw_session_error("Cannot open an SFTP channel");

    if (sftp_init(sftp_holder.get()) != SSH_OK)
        throw Exception(ErrorCodes::SSH_EXCEPTION, "Cannot initialize the SFTP subsystem of {}: {} (SFTP error code {})",
            parameters.getDescription(), ssh_get_error(session), sftp_get_error(sftp_holder.get()));

    sftp = sftp_holder.release();
    ssh = ssh_holder.release();
}

SFTPSession::~SFTPSession()
{
    sftp_free(sftp);
    ssh_disconnect(ssh);
    ssh_free(ssh);
}

bool SFTPSession::isConnected() const
{
    return ssh_is_connected(ssh) != 0;
}

bool SFTPSession::isAlive()
{
    /// `isConnected` reads only a flag of `libssh`, which is reset after an I/O error, so a request is sent.
    /// A path that cannot be canonicalized is a valid answer as well: it is the connection that is checked.
    sftp->errnum = SSH_FX_OK;
    char * canonical_path = sftp_canonicalize_path(sftp, ".");
    if (canonical_path)
    {
        ssh_string_free_char(canonical_path);
        return true;
    }
    return lastErrorIsStatus();
}

bool SFTPSession::lastErrorIsStatus() const
{
    /// The status codes are set only by the replies of the server, so the connection is usable after them,
    /// while a timeout or a lost connection leaves the code that was reset before the request.
    if (!isConnected())
        return false;
    /// `libssh` also sets `SSH_FX_FAILURE` locally, e.g. when a reply of the server cannot be parsed
    /// (then together with `SSH_FATAL` or `SSH_ERROR` on the session), while a status reply of the server
    /// always comes with `SSH_REQUEST_DENIED`. A reply that cannot be parsed must not be taken for an answer.
    if (ssh_get_error_code(ssh) != SSH_REQUEST_DENIED)
        return false;
    switch (sftp_get_error(sftp))
    {
        case SSH_FX_NO_SUCH_FILE:
        case SSH_FX_PERMISSION_DENIED:
        case SSH_FX_FAILURE:
        case SSH_FX_OP_UNSUPPORTED:
        case SSH_FX_NO_SUCH_PATH:
            return true;
        default:
            return false;
    }
}

bool SFTPSession::isDirectory(const String & path)
{
    sftp->errnum = SSH_FX_OK;
    SFTPDirPtr dir(sftp_opendir(sftp, path.c_str()));
    if (dir)
        return true;
    if (lastErrorIsStatus())
        return false;
    throwError(fmt::format("Cannot check whether {} is a directory", path));
}

bool SFTPSession::isSymlink(const String & path)
{
    sftp->errnum = SSH_FX_OK;
    char * target = sftp_readlink(sftp, path.c_str());
    if (target)
    {
        ssh_string_free_char(target);
        return true;
    }
    if (lastErrorIsStatus())
        return false;
    throwError(fmt::format("Cannot check whether {} is a symbolic link", path));
}

void SFTPSession::throwError(const String & message)
{
    broken = true;
    int sftp_error = sftp_get_error(sftp);
    if (sftp_error == SSH_FX_NO_SUCH_FILE)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "{} on SFTP server {}: no such file", message, parameters.getDescription());
    throw Exception(ErrorCodes::SSH_EXCEPTION, "{} on SFTP server {}: {} (SFTP error code {})",
        message, parameters.getDescription(), ssh_get_error(ssh), sftp_error);
}

std::optional<SFTPFileInfo> SFTPSession::tryStat(const String & path)
{
    sftp->errnum = SSH_FX_OK;
    SFTPAttributesPtr attributes(sftp_stat(sftp, path.c_str()));
    if (!attributes)
    {
        if (sftp_get_error(sftp) == SSH_FX_NO_SUCH_FILE)
            return std::nullopt;
        throwError(fmt::format("Cannot get the information about {}", path));
    }
    auto info = makeFileInfo(*attributes, sftp->version);
    if (!hasKnownType(*attributes))
        info.is_directory = isDirectory(path);
    return info;
}

std::optional<VectorWithMemoryTracking<SFTPFileInfo>> SFTPSession::tryListDirectory(const String & path)
{
    sftp->errnum = SSH_FX_OK;
    SFTPDirPtr dir(sftp_opendir(sftp, path.c_str()));
    if (!dir)
    {
        if (sftp_get_error(sftp) == SSH_FX_NO_SUCH_FILE)
            return std::nullopt;
        throwError(fmt::format("Cannot list directory {}", path));
    }

    VectorWithMemoryTracking<SFTPFileInfo> result;
    while (true)
    {
        SFTPAttributesPtr attributes(sftp_readdir(sftp, dir.get()));
        if (!attributes)
        {
            if (sftp_dir_eof(dir.get()))
                break;
            throwError(fmt::format("Cannot list directory {}", path));
        }

        String name = attributes->name ? attributes->name : "";
        if (name.empty() || name == "." || name == "..")
            continue;

        /// A name with a slash would point outside of the directory (e.g. `/` would list the root again and again).
        if (name.contains('/'))
            throw Exception(ErrorCodes::SSH_EXCEPTION, "Cannot list directory {} on SFTP server {}: the server returned an invalid name '{}'",
                path, parameters.getDescription(), name);

        String entry_path = joinPath(path, name);
        bool known_type = hasKnownType(*attributes);
        if (attributes->type == SSH_FILEXFER_TYPE_SYMLINK || (!known_type && isSymlink(entry_path)))
        {
            /// A link whose target cannot be accessed (it does not exist, it is a loop, or it is not permitted)
            /// is skipped, because it is not a readable file, and the other entries of the directory are listed.
            sftp->errnum = SSH_FX_OK;
            SFTPAttributesPtr target_attributes(sftp_stat(sftp, entry_path.c_str()));
            if (!target_attributes)
            {
                if (lastErrorIsStatus())
                    continue;
                throwError(fmt::format("Cannot get the information about {}", entry_path));
            }
            auto target = makeFileInfo(*target_attributes, sftp->version);
            if (!hasKnownType(*target_attributes))
                target.is_directory = isDirectory(entry_path);
            target.name = name;
            target.is_symlink = true;
            result.push_back(std::move(target));
        }
        else
        {
            auto info = makeFileInfo(*attributes, sftp->version);
            if (!known_type)
                info.is_directory = isDirectory(entry_path);
            result.push_back(std::move(info));
        }
    }
    return result;
}


SFTPFile::SFTPFile(SFTPSessionPtr session_, const String & path_)
    : session(std::move(session_))
    , path(path_)
{
    file = sftp_open(session->sftp, path.c_str(), O_RDONLY, 0);
    if (!file)
    {
        if (sftp_get_error(session->sftp) == SSH_FX_NO_SUCH_FILE)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on SFTP server {}",
                path, session->parameters.getDescription());
        session->broken = true;
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open file {} on SFTP server {}: {} (SFTP error code {})",
            path, session->parameters.getDescription(), ssh_get_error(session->ssh), sftp_get_error(session->sftp));
    }
}

SFTPFile::~SFTPFile()
{
    sftp_close(file);
}

size_t SFTPFile::read(char * to, size_t size)
{
    ssize_t bytes_read = sftp_read(file, to, size);
    if (bytes_read < 0)
        session->throwError(fmt::format("Cannot read file {}", path));
    return static_cast<size_t>(bytes_read);
}

void SFTPFile::seek(UInt64 offset)
{
    if (sftp_seek64(file, offset) != 0)
        session->throwError(fmt::format("Cannot seek in file {}", path));
}

std::optional<UInt64> SFTPFile::tryGetSize()
{
    SFTPAttributesPtr attributes(sftp_fstat(file));
    if (!attributes)
        session->throwError(fmt::format("Cannot get the size of file {}", path));
    if (!(attributes->flags & SSH_FILEXFER_ATTR_SIZE))
        return std::nullopt;
    return attributes->size;
}


SFTPSessionPool::SFTPSessionPool(const SFTPConnectionParameters & parameters_)
    : parameters(parameters_)
{
    std::lock_guard lock(mutex);
    idle_sessions.reserve(max_idle_sessions);
}

std::shared_ptr<SFTPSessionPool> SFTPSessionPool::create(const SFTPConnectionParameters & parameters)
{
    return std::shared_ptr<SFTPSessionPool>(new SFTPSessionPool(parameters));
}

std::unique_ptr<SFTPSession> SFTPSessionPool::tryGetIdle()
{
    while (true)
    {
        IdleSession idle;
        {
            std::lock_guard lock(mutex);
            if (idle_sessions.empty())
                return nullptr;
            idle = std::move(idle_sessions.back());
            idle_sessions.pop_back();
        }

        if (!idle.session->isConnected())
            continue;

        /// The server could close a connection that was idle for a while, and `isConnected` does not notice it
        /// until the next request, so such a connection is checked here rather than failing the query that uses it.
        if (std::chrono::steady_clock::now() - idle.last_used > check_idle_session_after && !idle.session->isAlive())
            continue;

        return std::move(idle.session);
    }
}

SFTPSessionPtr SFTPSessionPool::get()
{
    std::unique_ptr<SFTPSession> session = tryGetIdle();

    if (!session)
    {
        UInt64 failures_before = 0;
        {
            std::lock_guard lock(mutex);
            failures_before = connect_failures;
        }

        std::lock_guard connect_lock(connect_mutex);

        /// Another thread could return a session to the pool while this one was waiting.
        session = tryGetIdle();
        if (!session)
        {
            /// If a connection failed while this thread was waiting, the server is likely unreachable, and the threads waiting
            /// one after another would delay the error of the query by the timeout of the connection for each of them.
            /// A new exception is thrown, because an exception object must not be shared by the threads.
            {
                std::lock_guard lock(mutex);
                if (connect_failures != failures_before)
                    throw Exception(ErrorCodes::SSH_EXCEPTION, "Cannot connect to SFTP server {}, because the previous attempt failed: {}",
                        parameters.getDescription(), last_connect_error);
            }

            try
            {
                session = std::make_unique<SFTPSession>(parameters);
            }
            catch (...)
            {
                String error = getCurrentExceptionMessage(false);
                std::lock_guard lock(mutex);
                ++connect_failures;
                last_connect_error = std::move(error);
                throw;
            }
        }
    }

    std::weak_ptr<SFTPSessionPool> weak_pool = weak_from_this();
    return SFTPSessionPtr(session.release(), [weak_pool](SFTPSession * released_session)
    {
        std::unique_ptr<SFTPSession> holder(released_session);
        if (holder->isBroken())
            return;

        auto pool = weak_pool.lock();
        if (!pool)
            return;

        std::lock_guard lock(pool->mutex);
        /// Does not allocate, because the capacity is reserved.
        if (pool->idle_sessions.size() < max_idle_sessions)
            pool->idle_sessions.push_back(IdleSession{std::move(holder), std::chrono::steady_clock::now()});
    });
}

}

#endif
