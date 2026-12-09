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
    SFTPAttributesPtr attributes(sftp_stat(sftp, path.c_str()));
    if (!attributes)
    {
        if (sftp_get_error(sftp) == SSH_FX_NO_SUCH_FILE)
            return std::nullopt;
        throwError(fmt::format("Cannot get the information about {}", path));
    }
    return makeFileInfo(*attributes, sftp->version);
}

std::optional<VectorWithMemoryTracking<SFTPFileInfo>> SFTPSession::tryListDirectory(const String & path)
{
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

        if (attributes->type == SSH_FILEXFER_TYPE_SYMLINK)
        {
            /// A link that points nowhere is skipped, like `ls -L` does not list it as a file.
            auto target = tryStat(joinPath(path, name));
            if (!target)
                continue;
            target->name = name;
            target->is_symlink = true;
            result.push_back(std::move(*target));
        }
        else
        {
            result.push_back(makeFileInfo(*attributes, sftp->version));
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

SFTPSessionPtr SFTPSessionPool::get()
{
    std::unique_ptr<SFTPSession> session;
    {
        std::lock_guard lock(mutex);
        while (!session && !idle_sessions.empty())
        {
            session = std::move(idle_sessions.back());
            idle_sessions.pop_back();
            if (!session->isConnected())
                session.reset();
        }
    }

    if (!session)
    {
        std::lock_guard connect_lock(connect_mutex);
        session = std::make_unique<SFTPSession>(parameters);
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
            pool->idle_sessions.push_back(std::move(holder));
    });
}

}

#endif
