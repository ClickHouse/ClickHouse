#include <Storages/ObjectStorage/SFTP/SFTPClient.h>

#if USE_SSH

#include <Common/Exception.h>
#include <Common/LibSSHInitializer.h>
#include <Common/NoDumpAllocator.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/clibssh.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/StorageID.h>
#include <base/scope_guard.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <array>
#include <chrono>
#include <fcntl.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#pragma clang diagnostic ignored "-Wreserved-identifier"
#pragma clang diagnostic ignored "-Wdocumentation"
#include <libssh/sftp.h>
#pragma clang diagnostic pop


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int PATH_ACCESS_DENIED;
    extern const int SFTP_ERROR;
    extern const int UNEXPECTED_END_OF_FILE;
}

namespace
{

/// The bit mask of connections is 64 bits wide.
constexpr size_t MAX_CONNECTIONS = 64;

/// How many read requests are sent before the answer to the first one is awaited.
/// Without it, every block of at most a few hundred kilobytes would cost a network round trip.
constexpr size_t MAX_READ_REQUESTS_IN_FLIGHT = 64;

/// libssh caps the length of a read request by the limit of the server anyway, see `sftp_aio_begin_read`.
constexpr size_t MAX_READ_REQUEST_SIZE = 4 * 1024 * 1024;
/// What every server has to accept according to the protocol. It is also the limit that is assumed
/// for a server that does not tell its limits.
constexpr size_t MIN_READ_REQUEST_SIZE = 32768;

/// libssh keeps the status of the last answer of the server in `sftp_session_struct::errnum` and does not reset it
/// when the next request gets no answer at all, for example because of a timeout. So it is set to this value,
/// which is not a status of the protocol, before every request.
constexpr int NO_STATUS = -1;

/// The requests that close handles and channels are a courtesy to the server, their answers are not waited for long.
constexpr UInt64 GRACEFUL_CLOSE_TIMEOUT_MS = 1000;
constexpr UInt64 BROKEN_CONNECTION_CLOSE_TIMEOUT_MS = 1;

constexpr std::string_view SHA256_FINGERPRINT_PREFIX = "SHA256:";

/// libssh takes C strings, and a `SecretString` is not terminated with zero.
/// The terminated copy is excluded from core dumps as well.
using SecretCString = std::vector<char, NoDumpAllocator<char>>;

SecretCString toCString(const SecretString & secret)
{
    SecretCString result;
    result.reserve(secret.size() + 1);
    result.assign(secret.data(), secret.data() + secret.size());
    result.push_back('\0');
    return result;
}

String joinPath(const String & directory, std::string_view name)
{
    String result = directory;
    if (!result.ends_with('/'))
        result += '/';
    result += name;
    return result;
}

String authenticationMethodsToString(int methods)
{
    String result;
    auto add = [&](int method, std::string_view name)
    {
        if (!(methods & method))
            return;
        if (!result.empty())
            result += ", ";
        result += name;
    };
    add(SSH_AUTH_METHOD_NONE, "none");
    add(SSH_AUTH_METHOD_PUBLICKEY, "publickey");
    add(SSH_AUTH_METHOD_PASSWORD, "password");
    add(SSH_AUTH_METHOD_INTERACTIVE, "keyboard-interactive");
    add(SSH_AUTH_METHOD_HOSTBASED, "hostbased");
    add(SSH_AUTH_METHOD_GSSAPI_MIC, "gssapi-with-mic");
    return result.empty() ? "nothing" : result;
}

/// Every attribute is optional in the protocol: `flags` tells which ones the server has sent.
/// libssh leaves zeros in the fields of the others, and a zero must not be taken for what the server has told:
/// a file of an unknown size is not an empty file, and a file with an unknown modification time
/// is not a file that has not changed since 1970.
SFTPFileAttributes convertAttributes(const sftp_attributes_struct & attributes, int protocol_version)
{
    SFTPFileAttributes result;

    /// libssh takes the type out of the permissions.
    if (attributes.flags & SSH_FILEXFER_ATTR_PERMISSIONS)
    {
        switch (attributes.type)
        {
            case SSH_FILEXFER_TYPE_REGULAR:
                result.type = SFTPFileAttributes::Type::File;
                break;
            case SSH_FILEXFER_TYPE_DIRECTORY:
                result.type = SFTPFileAttributes::Type::Directory;
                break;
            case SSH_FILEXFER_TYPE_UNKNOWN:
                /// The permissions are there, but without the bits of the type.
                break;
            default:
                result.type = SFTPFileAttributes::Type::Other;
                break;
        }
    }

    if (attributes.flags & SSH_FILEXFER_ATTR_SIZE)
        result.size = attributes.size;

    /// The version 3 has the access and the modification times together, in seconds.
    /// The later versions have a flag and a 64-bit field for each of the times.
    if (protocol_version <= 3)
    {
        if (attributes.flags & SSH_FILEXFER_ATTR_ACMODTIME)
            result.modification_time = static_cast<Int64>(attributes.mtime);
    }
    else if (attributes.flags & SSH_FILEXFER_ATTR_MODIFYTIME)
    {
        result.modification_time = static_cast<Int64>(attributes.mtime64);
    }

    return result;
}

/// `user@host:port`
String describeEndpoint(const String & user, const String & host, UInt16 port)
{
    String result;
    if (!user.empty())
        result += user + "@";
    result += host.contains(':') ? "[" + host + "]" : host;
    result += ":" + std::to_string(port);
    return result;
}

}


String SFTPConnectionParameters::getDescription() const
{
    return describeEndpoint(user, host, port);
}


/// One SSH connection with an SFTP channel in it.
/// Everything except the atomic fields and the list of files to close is protected by `mutex`,
/// which is taken by `SFTPClient` for the duration of an operation.
class SFTPClient::Connection
{
public:
    Connection(SFTPClient & client_, size_t index_)
        : client(client_)
        , parameters(client_.parameters)
        , log(client_.log)
        , index(index_)
        , description(client_.parameters.getDescription())
    {
    }

    ~Connection()
    {
        disconnect(/* graceful = */ true);
    }

    std::mutex mutex;

    /// The number of operations that use the connection or wait for it.
    std::atomic<size_t> operations{0};
    std::atomic<bool> connected{false};
    std::chrono::steady_clock::time_point last_used;

    UInt64 getMask() const { return UInt64(1) << index; }
    bool isBroken() const { return broken; }

    /// Returns true if a new connection has been opened.
    bool ensureConnected()
    {
        if (sftp && !broken)
            return false;
        disconnect(/* graceful = */ false);
        connect();
        return true;
    }

    /// Returns false if the server has not answered the close of a handle: then it is not worth waiting for it on the
    /// other connections either.
    bool disconnect(bool graceful) noexcept
    {
        connected = false;
        {
            std::lock_guard lock(files_to_close_mutex);
            files_to_close.clear();
        }

        if (!session)
            return true;

        bool server_has_answered = true;
        if (sftp)
        {
            setTimeout(graceful && !broken ? std::min(getRequestTimeout(), GRACEFUL_CLOSE_TIMEOUT_MS) : BROKEN_CONNECTION_CLOSE_TIMEOUT_MS);

            /// The handles belong to the SFTP session, they have to be freed before it.
            for (const auto & [_, file] : open_files)
            {
                beginRequest();
                /// If the server does not answer, the rest of the handles are only freed, without waiting for it.
                if (sftp_close(file) != SSH_NO_ERROR && !hasServerStatus())
                {
                    setTimeout(BROKEN_CONNECTION_CLOSE_TIMEOUT_MS);
                    server_has_answered = false;
                }
            }
            open_files.clear();

            /// The channel is freed along with the SFTP session, and `ssh_disconnect` frees the channels
            /// of the session as well, so the order matters here.
            sftp_free(sftp);
            sftp = nullptr;
        }

        ssh_disconnect(session);
        ssh_free(session);
        session = nullptr;
        broken = false;
        return server_has_answered;
    }

    SFTPFileAttributes stat(const String & path)
    {
        auto attributes = tryStat(path);
        if (!attributes)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "There is no '{}' on SFTP server {}", path, description);
        return *attributes;
    }

    std::optional<SFTPFileAttributes> tryStat(const String & path)
    {
        beginRequest();
        sftp_attributes attributes = sftp_stat(sftp, path.c_str());
        if (!attributes)
        {
            if (isNotFound(sftp_get_error(sftp)))
                return std::nullopt;
            throwRequestFailed("get the attributes of", path);
        }
        SCOPE_EXIT({ sftp_attributes_free(attributes); });
        return convertAttributes(*attributes, sftp->version);
    }

    SFTPDirectoryEntries listDirectory(const String & path, const std::function<void()> & check_cancelled)
    {
        /// A directory may take many requests: for the next part of the listing, and for every entry that the listing
        /// does not tell enough about. The server answers each of them in time, so the timeout of a request does not
        /// bound the listing, and whether the query is cancelled is checked before each request.
        auto begin_cancellable_request = [&]
        {
            if (check_cancelled)
                check_cancelled();
            beginRequest();
        };

        beginRequest();
        sftp_dir directory = sftp_opendir(sftp, path.c_str());
        if (!directory)
            throwRequestFailed("list the directory", path);
        SCOPE_EXIT({ sftp_closedir(directory); });

        SFTPDirectoryEntries entries;
        while (true)
        {
            /// It is done for every entry, also when the entry comes from a part of the listing that is already received.
            begin_cancellable_request();
            sftp_attributes attributes = sftp_readdir(sftp, directory);
            if (!attributes)
                break;
            SCOPE_EXIT({ sftp_attributes_free(attributes); });

            if (!attributes->name)
                continue;
            const std::string_view name = attributes->name;
            if (name.empty() || name == "." || name == "..")
                continue;

            /// A name is one component of a path. With a separator in it, the entry would be a file of another directory.
            if (name.contains('/'))
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "SFTP server {} has returned the name '{}' in the listing of the directory '{}': "
                    "the name of a file cannot have a slash",
                    description, name, path);

            SFTPFileAttributes entry = convertAttributes(*attributes, sftp->version);
            entry.name = name;

            const String entry_path = joinPath(path, name);
            bool is_link = entry.type == SFTPFileAttributes::Type::Other && attributes->type == SSH_FILEXFER_TYPE_SYMLINK;

            /// A server may tell less about a file in a listing than in the answer to a question about this file.
            /// Without the type it is not known whether to read the entry or to list it, and the size is needed to read it.
            /// The question is about the entry itself, the same as the listing: if it is a link, it is dealt with below.
            if (entry.type == SFTPFileAttributes::Type::Unknown || (entry.type == SFTPFileAttributes::Type::File && !entry.size))
            {
                begin_cancellable_request();
                sftp_attributes own = sftp_lstat(sftp, entry_path.c_str());
                if (own)
                {
                    SCOPE_EXIT({ sftp_attributes_free(own); });
                    SFTPFileAttributes own_attributes = convertAttributes(*own, sftp->version);
                    if (entry.type == SFTPFileAttributes::Type::Unknown)
                    {
                        entry.type = own_attributes.type;
                        is_link = entry.type == SFTPFileAttributes::Type::Other && own->type == SSH_FILEXFER_TYPE_SYMLINK;
                    }
                    if (!entry.size)
                        entry.size = own_attributes.size;
                    if (!entry.modification_time)
                        entry.modification_time = own_attributes.modification_time;
                }
                else if (!hasServerStatus())
                {
                    throwRequestFailed("get the attributes of", entry_path);
                }
                else if (isNotFound(sftp_get_error(sftp)))
                {
                    /// It has been removed since the directory was listed.
                    continue;
                }
                /// Otherwise the server refuses to tell more about the entry: it stays as the listing has described it.
            }

            if (is_link)
            {
                /// The listing describes the link itself. What matters is what it points to.
                begin_cancellable_request();
                sftp_attributes target = sftp_stat(sftp, entry_path.c_str());
                if (target)
                {
                    SCOPE_EXIT({ sftp_attributes_free(target); });
                    SFTPFileAttributes target_attributes = convertAttributes(*target, sftp->version);
                    if (target_attributes.type == SFTPFileAttributes::Type::Unknown)
                    {
                        /// It may be a file to read: the entry must not be passed over in silence.
                        entry.type = SFTPFileAttributes::Type::Unknown;
                    }
                    else if (target_attributes.type == SFTPFileAttributes::Type::File)
                    {
                        entry.type = SFTPFileAttributes::Type::File;
                        entry.size = target_attributes.size;
                        entry.modification_time = target_attributes.modification_time;
                    }
                    else if (target_attributes.type == SFTPFileAttributes::Type::Directory)
                    {
                        entry.type = SFTPFileAttributes::Type::LinkToDirectory;
                    }
                }
                else if (!hasServerStatus())
                {
                    throwRequestFailed("get the attributes of", entry_path);
                }
                else
                {
                    /// It is a link that leads nowhere, or somewhere the user has no access to. It is returned as a file
                    /// with unknown attributes: if a path with wildcards matches it, reading it fails the same way
                    /// as reading it by its full path does, instead of the link being passed over in silence.
                    /// The attributes from the listing are those of the link itself, not of a file to read.
                    entry.type = SFTPFileAttributes::Type::File;
                    entry.size.reset();
                    entry.modification_time.reset();
                }
            }

            entries.push_back(std::move(entry));
        }

        if (!sftp_dir_eof(directory))
            throwRequestFailed("list the directory", path);

        return entries;
    }

    /// Reads a contiguous range of the file that starts at `offset` into `to` and returns its length,
    /// which is less than `size` if the request is too large to be made at once (the caller repeats it for the rest),
    /// or if the file has ended, in which case `end_of_file` is set.
    size_t read(UInt64 file_id, const String & path, char * to, size_t size, UInt64 offset, bool & end_of_file)
    {
        sftp_file file = getFile(file_id, path);

        struct Request
        {
            sftp_aio handle = nullptr;
            size_t position = 0;
            size_t length = 0;
        };
        std::array<Request, MAX_READ_REQUESTS_IN_FLIGHT> requests;
        size_t num_requests = 0;
        size_t num_answers = 0;

        /// Only if something goes wrong: libssh frees the handle of a request when it returns the answer.
        SCOPE_EXIT({
            for (size_t i = num_answers; i < num_requests; ++i)
                sftp_aio_free(requests[i].handle);
        });

        /// Send the requests one after another without waiting for the answers. The server answers them in the same way,
        /// so the data flows continuously, and the SSH flow control limits how much of it is buffered here.
        size_t requested = 0;
        while (requested < size && num_requests < requests.size())
        {
            /// libssh keeps the offset of the next request in the handle and adjusts it by guesswork
            /// when a previous one is answered, so it is set explicitly. It does not involve the server.
            if (sftp_seek64(file, offset + requested) != SSH_OK)
                throwReadFailed(path);

            Request & request = requests[num_requests];
            beginRequest();
            const ssize_t length = sftp_aio_begin_read(file, std::min(size - requested, read_request_size), &request.handle);
            if (length < 0)
                throwReadFailed(path);

            /// From now on the request is in flight, and its handle is freed by the guard above.
            ++num_requests;

            /// It cannot be: neither the length that was asked for nor the limit of the server is zero, see `connect`.
            /// But if it is, the connection has an answer that nothing waits for.
            if (length == 0)
            {
                markBroken();
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "Cannot read '{}' from SFTP server {}: a read request of zero length was made",
                    path, description);
            }

            request.position = requested;
            request.length = static_cast<size_t>(length);
            requested += request.length;
        }

        size_t bytes_read = 0;
        bool is_contiguous = true;
        while (num_answers < num_requests)
        {
            Request & request = requests[num_answers];
            beginRequest();
            const ssize_t length = sftp_aio_wait_read(&request.handle, to + request.position, request.length);
            ++num_answers;
            if (length < 0)
                throwReadFailed(path);

            /// After a short answer the rest of the answers are only taken off the connection:
            /// their data does not continue what has been read. The caller will ask for that range again.
            if (!is_contiguous)
                continue;

            if (length == 0)
            {
                end_of_file = true;
                is_contiguous = false;
                continue;
            }

            bytes_read += static_cast<size_t>(length);

            if (static_cast<size_t>(length) < request.length)
            {
                /// The server returns less than it is asked for: its limit is lower than libssh thinks.
                /// Ask for as much as it gives from now on, the same as the `sftp` program of OpenSSH does.
                read_request_size = std::max(static_cast<size_t>(length), MIN_READ_REQUEST_SIZE);
                is_contiguous = false;
            }
        }

        return bytes_read;
    }

    void scheduleFileClose(UInt64 file_id)
    {
        std::lock_guard lock(files_to_close_mutex);
        files_to_close.push_back(file_id);
    }

    /// Closes the handles of the files whose readers are gone. It is called before an operation, never by a reader
    /// that is being destroyed: closing a handle is a request to the server, and a destructor must not wait for it.
    void closeScheduledFiles() noexcept
    {
        std::vector<UInt64> file_ids;
        {
            std::lock_guard lock(files_to_close_mutex);
            file_ids.swap(files_to_close);
        }

        if (file_ids.empty() || !sftp || broken)
            return;

        /// These requests are a courtesy to the server. If it does not answer one of them soon,
        /// it will not answer the operation either, and the connection is replaced.
        setTimeout(std::min(getRequestTimeout(), GRACEFUL_CLOSE_TIMEOUT_MS));

        for (UInt64 file_id : file_ids)
        {
            auto it = open_files.find(file_id);
            if (it == open_files.end())
                continue;

            sftp_file file = it->second;
            open_files.erase(it);

            beginRequest();
            if (sftp_close(file) != SSH_NO_ERROR && !hasServerStatus())
            {
                /// The rest of the handles are freed along with the connection.
                markBroken();
                return;
            }
        }

        setRequestTimeout();
    }

    /// The timeout of the requests of an operation. The setting can change while the connection is open.
    void setRequestTimeout() noexcept
    {
        setTimeout(getRequestTimeout());
    }

private:
    UInt64 getRequestTimeout() const noexcept
    {
        return client.request_timeout_ms.load(std::memory_order_relaxed);
    }

    SFTPClient & client;
    const SFTPConnectionParameters & parameters;
    const LoggerPtr log;
    const size_t index;

    /// How the server is named in messages: `user@host:port`. If the configuration files of `ssh` are read
    /// and they lead to another host, port or user, it tells them as well. See `processSSHConfiguration`.
    String description;

    ssh_session session = nullptr;
    sftp_session sftp = nullptr;

    /// The connection cannot be used anymore: an answer did not arrive in time, or it was not what the protocol allows.
    /// Whatever is the reason, the stream of answers is not in a known state.
    bool broken = false;

    /// The handles of the files that are being read through this connection, by the identifier of `SFTPFile`.
    UnorderedMapWithMemoryTracking<UInt64, sftp_file> open_files;
    size_t read_request_size = MAX_READ_REQUEST_SIZE;

    /// A reader that is destroyed leaves the identifier of its file here, see `closeScheduledFiles`.
    std::mutex files_to_close_mutex;
    std::vector<UInt64> files_to_close;

    static bool isNotFound(int status)
    {
        return status == SSH_FX_NO_SUCH_FILE || status == SSH_FX_NO_SUCH_PATH;
    }

    /// It is called before every request, see `NO_STATUS`.
    void beginRequest() noexcept
    {
        sftp->errnum = NO_STATUS;
    }

    /// A request has failed. Returns true if it is the server that has answered it with an error,
    /// which means that the connection itself is in order. `beginRequest` has to be called before the request.
    bool hasServerStatus() const noexcept
    {
        switch (sftp_get_error(sftp))
        {
            case NO_STATUS:    /// There was no answer: a timeout, or the connection was closed.
            case SSH_FX_OK:
            case SSH_FX_NO_CONNECTION:
            case SSH_FX_CONNECTION_LOST:
                return false;

            case SSH_FX_EOF:
            case SSH_FX_FAILURE:
            case SSH_FX_BAD_MESSAGE:
            {
                /// libssh sets these by itself as well, when it cannot send a request or does not understand the answer.
                /// If it is an answer of the server, the error of the session is the message of the server
                /// (the two forms of the prefix and the message for `sftp_readdir` are what libssh has).
                if (!ssh_is_connected(session) || !ssh_channel_is_open(sftp->channel) || ssh_channel_is_eof(sftp->channel))
                    return false;
                const std::string_view message = ssh_get_error(session);
                return message.starts_with("SFTP server: ") || message.starts_with("SFTP server : ")
                    || message.starts_with("Unknown error status: ");
            }

            /// The other statuses, like "no such file" and "permission denied", are never set by libssh itself.
            default:
                return true;
        }
    }

    void markBroken() noexcept
    {
        broken = true;
        /// Nothing waits for this connection anymore, and what is still sent to it is only the cleanup.
        setTimeout(BROKEN_CONNECTION_CLOSE_TIMEOUT_MS);
    }

    [[noreturn]] void throwRequestFailed(std::string_view action, const String & path)
    {
        const int status = sftp_get_error(sftp);
        const String message = ssh_get_error(session);

        if (!hasServerStatus())
        {
            markBroken();
            throw Exception(ErrorCodes::NETWORK_ERROR,
                "Cannot {} '{}' on SFTP server {}: the connection has failed: {}",
                action, path, description, message);
        }

        if (isNotFound(status))
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
                "Cannot {} '{}' on SFTP server {}: no such file or directory",
                action, path, description);

        if (status == SSH_FX_PERMISSION_DENIED)
            throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                "Cannot {} '{}' on SFTP server {}: permission denied",
                action, path, description);

        throw Exception(ErrorCodes::SFTP_ERROR,
            "Cannot {} '{}' on SFTP server {}: {}",
            action, path, description, message);
    }

    /// The other read requests that were sent along with the failed one will be answered too,
    /// and there is no telling these answers from the answers to later requests but by reading them all.
    /// A new connection is simpler than that, and a read error is rare enough.
    [[noreturn]] void throwReadFailed(const String & path)
    {
        const bool has_server_status = hasServerStatus();
        const String message = ssh_get_error(session);
        markBroken();

        throw Exception(has_server_status ? ErrorCodes::SFTP_ERROR : ErrorCodes::NETWORK_ERROR,
            "Cannot read '{}' from SFTP server {}: {}{}",
            path, description, has_server_status ? "" : "the connection has failed: ", message);
    }

    sftp_file getFile(UInt64 file_id, const String & path)
    {
        if (auto it = open_files.find(file_id); it != open_files.end())
            return it->second;

        beginRequest();
        sftp_file file = sftp_open(sftp, path.c_str(), O_RDONLY, 0);
        if (!file)
            throwRequestFailed("open", path);

        try
        {
            open_files.emplace(file_id, file);
        }
        catch (...)
        {
            sftp_close(file);
            throw;
        }
        return file;
    }

    void setTimeout(UInt64 milliseconds) noexcept
    {
        /// Zero would mean "no timeout" to some parts of libssh and "ten seconds" to the others.
        milliseconds = std::max<UInt64>(milliseconds, 1);
        long seconds = static_cast<long>(milliseconds / 1000); /// NOLINT(google-runtime-int)
        long microseconds = static_cast<long>(milliseconds % 1000 * 1000); /// NOLINT(google-runtime-int)
        ssh_options_set(session, SSH_OPTIONS_TIMEOUT, &seconds);
        ssh_options_set(session, SSH_OPTIONS_TIMEOUT_USEC, &microseconds);
    }

    void setOption(ssh_options_e option, const void * value, std::string_view name)
    {
        if (ssh_options_set(session, option, value) != SSH_OK)
            throw Exception(ErrorCodes::SFTP_ERROR,
                "Cannot set the {} of the connection to SFTP server {}: {}",
                name, description, ssh_get_error(session));
    }

    void connect()
    {
        const UInt64 failed_handshakes_before = client.failed_handshakes.load();
        std::lock_guard handshake_lock(client.handshake_mutex);

        /// The server has just refused a connection with the same parameters, or has not answered in time.
        if (client.failed_handshakes.load() != failed_handshakes_before)
            throw Exception(client.last_handshake_error_code, "{}", client.last_handshake_error_message);

        ssh::LibSSHInitializer::instance();

        session = ssh_new();
        if (!session)
            throw Exception(ErrorCodes::SFTP_ERROR, "Cannot allocate an SSH session");

        try
        {
            setOptions();

            if (ssh_connect(session) != SSH_OK)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "Cannot connect to SFTP server {}: {}", description, ssh_get_error(session));

            verifyHostKey();
            authenticate();

            sftp = sftp_new(session);
            if (!sftp)
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "Cannot open a channel to SFTP server {}: {}", description, ssh_get_error(session));

            if (sftp_init(sftp) != SSH_OK)
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "Cannot start an SFTP session on {}: {}. The server may not provide SFTP access to this user",
                    description, ssh_get_error(session));

            /// A server that has no limit for the length of a read request tells zero.
            /// libssh takes it for the limit and asks for nothing, so the minimum of the protocol is put instead.
            if (sftp->limits && sftp->limits->max_read_length == 0)
                sftp->limits->max_read_length = MIN_READ_REQUEST_SIZE;

            setRequestTimeout();
        }
        catch (const Exception & e)
        {
            disconnect(/* graceful = */ false);

            /// Only what the server has said, or has not said in time, is what the other threads would get as well.
            /// An error like the memory limit of a query belongs to this thread alone.
            if (e.code() == ErrorCodes::NETWORK_ERROR || e.code() == ErrorCodes::SFTP_ERROR)
            {
                client.last_handshake_error_code = e.code();
                client.last_handshake_error_message = e.message();
                ++client.failed_handshakes;
            }
            throw;
        }
        catch (...)
        {
            disconnect(/* graceful = */ false);
            throw;
        }

        read_request_size = MAX_READ_REQUEST_SIZE;
        last_used = std::chrono::steady_clock::now();
        connected = true;

        LOG_DEBUG(log, "Opened connection {} to SFTP server {}", index, description);
    }

    /// The value of an option that is a string, if the option is set.
    std::optional<String> getOption(ssh_options_e option)
    {
        char * value = nullptr;
        if (ssh_options_get(session, option, &value) != SSH_OK || !value)
            return {};
        SCOPE_EXIT({ ssh_string_free_char(value); });
        return String(value);
    }

    void setOptions()
    {
        description = parameters.getDescription();

        if (!parameters.use_local_ssh_configuration)
        {
            /// libssh reads `~/.ssh/config` and `/etc/ssh/ssh_config` by default. On a server, these are the files
            /// of the OS account of the server. They can redirect the connection to another host and tell the keys
            /// to authenticate with, which is not what a query may get from there.
            bool process_config = false;
            setOption(SSH_OPTIONS_PROCESS_CONFIG, &process_config, "configuration processing");
        }

        setOption(SSH_OPTIONS_HOST, parameters.host.c_str(), "host");

        /// Where the configuration files of `ssh` are read, libssh takes from them only what has not been set,
        /// so everything that is set here stays. A port that is not in the URL is not set: the files can tell one.
        if (parameters.port_is_explicit || !parameters.use_local_ssh_configuration)
        {
            unsigned int port = parameters.port;
            setOption(SSH_OPTIONS_PORT, &port, "port");
        }
        if (!parameters.user.empty())
            setOption(SSH_OPTIONS_USER, parameters.user.c_str(), "user name");

        int no_delay = 1;
        setOption(SSH_OPTIONS_NODELAY, &no_delay, "TCP_NODELAY option");

        setTimeout(client.connect_timeout_ms.load(std::memory_order_relaxed));

        /// Never let libssh look into the files that were not asked for:
        /// the default ones are the files of the OS user that runs the process.
        if (!parameters.known_hosts_file.empty())
        {
            setOption(SSH_OPTIONS_KNOWNHOSTS, escapeFormatString(parameters.known_hosts_file).c_str(), "known hosts file");
            setOption(SSH_OPTIONS_GLOBAL_KNOWNHOSTS, "/dev/null", "global known hosts file");
        }
        else if (!parameters.use_local_ssh_configuration)
        {
            setOption(SSH_OPTIONS_KNOWNHOSTS, "/dev/null", "known hosts file");
            setOption(SSH_OPTIONS_GLOBAL_KNOWNHOSTS, "/dev/null", "global known hosts file");
        }

        /// A server usually has host keys of several types, and it presents the one whose type the client prefers.
        /// If the expected key is given along with its type, this is the type to ask for.
        if (auto expected = parseExpectedPublicKey())
        {
            /// `ssh-rsa` is the type of an RSA key, and also the name of the oldest of the algorithms that such a key
            /// signs with: the one with SHA-1, which is the only one that the servers older than OpenSSH 7.2 have.
            /// Asking for it alone would make every server sign with SHA-1, and would refuse the servers that
            /// no longer have it. So the algorithms with SHA-2 go first, and `ssh-rsa` is the last one: the server
            /// takes the first algorithm of this list that it has. libssh does not ask for `ssh-rsa` unless it is
            /// told to, as here, where the key that has to make the signature is known, and never in the FIPS mode.
            const String & type = expected->first;
            const String algorithms = type == "ssh-rsa" ? "rsa-sha2-512,rsa-sha2-256,ssh-rsa" : type;
            setOption(SSH_OPTIONS_HOSTKEYS, algorithms.c_str(), "host key algorithms");
        }

        if (parameters.use_local_ssh_configuration)
            processSSHConfiguration();

        /// The same about an RSA key of the user. libssh signs with SHA-2 for a server that tells that it takes such
        /// signatures, as the current servers do. For the others it wants `ssh-rsa`, but its default list of algorithms
        /// does not have it, so it would not even try the key: an old server would take no RSA key at all.
        /// `+` adds to the default list, and in the FIPS mode it adds nothing.
        /// If the configuration files of `ssh` tell the algorithms (`PubkeyAcceptedAlgorithms`), the list is theirs.
        if (!getOption(SSH_OPTIONS_PUBLICKEY_ACCEPTED_TYPES))
            setOption(SSH_OPTIONS_PUBLICKEY_ACCEPTED_TYPES, "+ssh-rsa", "public key algorithms");
    }

    /// `clickhouse-local` connects the way the `ssh` program of its user does, so it reads the files that `ssh` reads:
    /// `~/.ssh/config` and `/etc/ssh/ssh_config`. They give names to servers (`Host`, `HostName`) and tell the port
    /// and the user name for them, the keys to authenticate with (`IdentityFile`, `IdentityAgent`, `CertificateFile`),
    /// the known hosts files and the algorithms. What the query tells explicitly has been set before, and it stays.
    /// The programs that the files can name (`ProxyCommand`, `Match exec`) are never run: libssh is built without it.
    void processSSHConfiguration()
    {
        /// Whether a server with an unknown key is accepted is told by the `sftp_strict_host_key_checking` setting,
        /// see `verifyHostKey`. With `StrictHostKeyChecking no` in the files, libssh would report such a server
        /// as a known one. The option is set here, so the files do not change it.
        int strict_host_key_checking = 1;
        setOption(SSH_OPTIONS_STRICTHOSTKEYCHECK, &strict_host_key_checking, "host key checking");

        /// `LogLevel` of the files is about the messages of `ssh`. libssh takes it for the level of its own messages,
        /// the ones of the session and the ones of this thread, and it writes them to the standard error stream
        /// unless the thread has a callback for them. So the level is put back when the files are read,
        /// and the messages about the rest of the files go to a callback that drops them. libssh has no way
        /// to take a callback back, and there is no need to: the level of the thread is what it was.
        int log_level = ssh_get_log_level();
        if (!ssh_get_log_callback())
            ssh_set_log_callback([](int, const char *, const char *, void *) {});
        const int result = ssh_options_parse_config(session, nullptr);
        setOption(SSH_OPTIONS_LOG_VERBOSITY, &log_level, "log level");

        if (result != SSH_OK)
        {
            const char * reason = ssh_get_error(session);
            throw Exception(ErrorCodes::SFTP_ERROR,
                "Cannot read the configuration files of `ssh` (`~/.ssh/config` and `/etc/ssh/ssh_config`) for SFTP server {}: {}",
                description, reason && *reason ? reason : "libssh does not tell the reason");
        }

        /// libssh makes a connection through a jump host in a thread of its own, and it has one flag for all
        /// the sessions of the process that tells these threads to stop: closing any session would break
        /// the connections of all the others. And a proxy command is a program to run.
        if (const auto proxy_jump = getOption(SSH_OPTIONS_PROXYJUMP))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The configuration files of `ssh` tell to connect to SFTP server {} through another host (`ProxyJump {}`), "
                "which is not supported", description, *proxy_jump);
        if (getOption(SSH_OPTIONS_PROXYCOMMAND))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The configuration files of `ssh` tell to connect to SFTP server {} through a program (`ProxyCommand`), "
                "which is not supported", description);

        /// The files can lead to another host and port (`HostName`, `Port`) and tell the user name (`User`).
        const String host = getOption(SSH_OPTIONS_HOST).value_or(parameters.host);
        unsigned int port = 0;
        if (ssh_options_get_port(session, &port) != SSH_OK)
            throw Exception(ErrorCodes::SFTP_ERROR,
                "Cannot get the port of the connection to SFTP server {}: {}", description, ssh_get_error(session));
        const String user = getOption(SSH_OPTIONS_USER).value_or(parameters.user);

        const String resolved = describeEndpoint(user, host, static_cast<UInt16>(port));
        if (resolved != description)
            description = fmt::format("{} ({} according to the configuration files of `ssh`)", description, resolved);
    }

    /// The file names are format strings for libssh, with `%`-sequences that expand to various directories.
    static String escapeFormatString(const String & value)
    {
        return boost::replace_all_copy(value, "%", "%%");
    }

    /// If `host_key` is a public key rather than a fingerprint, returns its type and its base64 representation.
    std::optional<std::pair<String, String>> parseExpectedPublicKey() const
    {
        const String host_key = boost::trim_copy(parameters.host_key);
        if (host_key.empty() || host_key.starts_with(SHA256_FINGERPRINT_PREFIX))
            return std::nullopt;

        /// The format of the `.pub` files is `type key [comment]`, and the one of the known hosts files is `hosts type key [comment]`.
        std::vector<String> tokens;
        boost::split(tokens, host_key, boost::is_any_of(" \t"), boost::token_compress_on);
        for (size_t i = 0; i + 1 < tokens.size(); ++i)
            if (ssh_key_type_from_name(tokens[i].c_str()) != SSH_KEYTYPE_UNKNOWN)
                return std::pair{tokens[i], tokens[i + 1]};

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The host key of an SFTP server must be either a fingerprint in the form of 'SHA256:...' "
            "or a public key in the form of 'ssh-ed25519 AAAA...', as in the known hosts file");
    }

    void verifyHostKey()
    {
        ssh_key server_key = nullptr;
        if (ssh_get_server_publickey(session, &server_key) != SSH_OK || !server_key)
            throw Exception(ErrorCodes::SFTP_ERROR,
                "Cannot get the host key of SFTP server {}: {}", description, ssh_get_error(session));
        SCOPE_EXIT({ ssh_key_free(server_key); });

        const String type = ssh_key_type_to_char(ssh_key_type(server_key));

        String fingerprint;
        {
            unsigned char * hash = nullptr;
            size_t hash_size = 0;
            if (ssh_get_publickey_hash(server_key, SSH_PUBLICKEY_HASH_SHA256, &hash, &hash_size) != SSH_OK)
                throw Exception(ErrorCodes::SFTP_ERROR, "Cannot calculate the fingerprint of the host key of SFTP server {}", description);
            SCOPE_EXIT({ ssh_clean_pubkey_hash(&hash); });

            char * printable = ssh_get_fingerprint_hash(SSH_PUBLICKEY_HASH_SHA256, hash, hash_size);
            if (!printable)
                throw Exception(ErrorCodes::SFTP_ERROR, "Cannot calculate the fingerprint of the host key of SFTP server {}", description);
            SCOPE_EXIT({ ssh_string_free_char(printable); });
            fingerprint = printable;
        }

        if (!parameters.host_key.empty())
        {
            bool matches = false;
            if (auto expected = parseExpectedPublicKey())
            {
                char * server_key_base64 = nullptr;
                if (ssh_pki_export_pubkey_base64(server_key, &server_key_base64) != SSH_OK || !server_key_base64)
                    throw Exception(ErrorCodes::SFTP_ERROR, "Cannot export the host key of SFTP server {}", description);
                SCOPE_EXIT({ ssh_string_free_char(server_key_base64); });
                matches = expected->first == type && expected->second == server_key_base64;
            }
            else
            {
                /// The fingerprint is base64 without padding, but it is easy to have it with padding from another tool.
                matches = boost::trim_right_copy_if(boost::trim_copy(parameters.host_key), boost::is_any_of("=")) == fingerprint;
            }

            if (!matches)
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "The host key of SFTP server {} is not the expected one: the server has presented the {} key with the fingerprint {}. "
                    "Either it is not the server it is taken for, or its key has changed, or the server has keys of several types "
                    "and the expected key is of another type",
                    description, type, fingerprint);
            return;
        }

        const bool has_known_hosts = !parameters.known_hosts_file.empty() || parameters.use_local_ssh_configuration;
        const String how_to_trust = fmt::format(
            "To trust this key, check the fingerprint and pass `host_key = '{}'` to the `sftp` table function or to the `SFTP` table engine{}",
            fingerprint,
            has_known_hosts ? ", or put the key into the known hosts file" : ", or let the server administrator set up the known hosts file (`sftp_known_hosts_file`)");

        /// A key that contradicts the known hosts file is refused even without the strict checking:
        /// the setting is about the servers that are not known, and here the server is known to be another one.
        if (has_known_hosts)
        {
            switch (ssh_session_is_known_server(session))
            {
                case SSH_KNOWN_HOSTS_OK:
                    return;
                case SSH_KNOWN_HOSTS_CHANGED:
                    throw Exception(ErrorCodes::SFTP_ERROR,
                        "The host key of SFTP server {} has changed: the known hosts file has another {} key for it, "
                        "and the server has presented the one with the fingerprint {}. It can be an attack. {}",
                        description, type, fingerprint, how_to_trust);
                case SSH_KNOWN_HOSTS_OTHER:
                    throw Exception(ErrorCodes::SFTP_ERROR,
                        "The known hosts file has a key of another type for SFTP server {}, "
                        "and the server has presented the {} key with the fingerprint {}. It can be an attack. {}",
                        description, type, fingerprint, how_to_trust);
                case SSH_KNOWN_HOSTS_ERROR:
                    throw Exception(ErrorCodes::SFTP_ERROR,
                        "Cannot check the host key of SFTP server {} against the known hosts file: {}",
                        description, ssh_get_error(session));
                case SSH_KNOWN_HOSTS_NOT_FOUND:
                case SSH_KNOWN_HOSTS_UNKNOWN:
                    break;
            }
        }

        if (!parameters.strict_host_key_checking)
        {
            LOG_DEBUG(log, "The {} host key of SFTP server {} with the fingerprint {} is accepted without verification",
                type, description, fingerprint);
            return;
        }

        throw Exception(ErrorCodes::SFTP_ERROR,
            "The host key of SFTP server {} is not known: the server has presented the {} key with the fingerprint {}. {}. {}",
            description, type, fingerprint, how_to_trust,
            parameters.strict_host_key_checking_is_forced
                ? "A table always verifies the host key: the `sftp_strict_host_key_checking` setting is only for the table functions "
                  "that are called in a query"
                : "To connect without the verification, which lets anyone in the network path read and replace the data, "
                  "set `sftp_strict_host_key_checking` to 0");
    }

    void authenticate()
    {
        /// It is how the list of the methods that the server accepts is requested. And some servers let everyone in.
        int result = ssh_userauth_none(session, nullptr);
        String tried;
        auto check = [&](std::string_view method)
        {
            if (result == SSH_AUTH_ERROR)
                throw Exception(ErrorCodes::SFTP_ERROR,
                    "Cannot authenticate to SFTP server {} with the method '{}': {}",
                    description, method, ssh_get_error(session));

            /// It is what libssh returns when the answer has not arrived in time. The request is still pending,
            /// so another method cannot be tried on this connection.
            if (result == SSH_AUTH_AGAIN)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "SFTP server {} has not answered the authentication request with the method '{}' in time",
                    description, method);
            if (!tried.empty())
                tried += ", ";
            tried += method;
            return result == SSH_AUTH_SUCCESS;
        };
        if (check("none"))
            return;

        const bool has_private_key = !parameters.private_key.empty();
        const bool has_password = !parameters.password.empty();
        bool public_key_tried = false;
        bool password_tried = false;
        bool keyboard_interactive_tried = false;

        /// A server may require several methods one after another, in the order it wants
        /// (`AuthenticationMethods publickey,password` of OpenSSH). Then it accepts a method partially
        /// and tells the methods that can continue. So the methods are tried, each one once,
        /// while the server names one that there are credentials for.
        while (true)
        {
            const int methods = ssh_userauth_list(session, nullptr);
            auto can_continue = [&](int method)
            {
                /// A server that has not told the methods is asked about every one.
                return methods == 0 || (methods & method);
            };

            if (has_private_key && !public_key_tried && can_continue(SSH_AUTH_METHOD_PUBLICKEY))
            {
                public_key_tried = true;

                ssh_key private_key = nullptr;
                const SecretCString key_content = toCString(parameters.private_key);
                const SecretCString passphrase = toCString(parameters.private_key_passphrase);
                if (ssh_pki_import_privkey_base64(
                        key_content.data(), parameters.private_key_passphrase.empty() ? nullptr : passphrase.data(),
                        nullptr, nullptr, &private_key) != SSH_OK || !private_key)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot read the private key for SFTP server {}: it must be the content of a private key file "
                        "in the OpenSSH or the PEM format, and if the key is encrypted, the passphrase must be correct",
                        description);
                SCOPE_EXIT({ ssh_key_free(private_key); });

                result = ssh_userauth_publickey(session, nullptr, private_key);
                if (check("publickey"))
                    return;
                continue;
            }

            const bool can_try_password = has_password && !password_tried && can_continue(SSH_AUTH_METHOD_PASSWORD);
            const bool can_try_keyboard_interactive
                = has_password && !keyboard_interactive_tried && can_continue(SSH_AUTH_METHOD_INTERACTIVE);

            /// The keys of the current user (`clickhouse-local`). If there is a password and the server takes it
            /// at this point, the password goes first: every key that the server refuses is a failed attempt,
            /// and a server closes the connection after a few of them.
            if (parameters.use_local_ssh_configuration && !has_private_key && !public_key_tried
                && can_continue(SSH_AUTH_METHOD_PUBLICKEY) && !can_try_password && !can_try_keyboard_interactive)
            {
                public_key_tried = true;

                const SecretCString passphrase = toCString(parameters.private_key_passphrase);
                result = ssh_userauth_publickey_auto(
                    session, nullptr, parameters.private_key_passphrase.empty() ? nullptr : passphrase.data());
                if (check("publickey (the keys of ssh-agent, of the ssh configuration and of the ~/.ssh directory)"))
                    return;
                continue;
            }

            if (can_try_password)
            {
                password_tried = true;

                const SecretCString password = toCString(parameters.password);
                result = ssh_userauth_password(session, nullptr, password.data());
                if (check("password"))
                    return;
                continue;
            }

            /// Servers that authenticate with PAM often ask for the password this way only.
            if (can_try_keyboard_interactive)
            {
                keyboard_interactive_tried = true;

                const SecretCString password = toCString(parameters.password);
                result = ssh_userauth_kbdint(session, nullptr, nullptr);
                for (size_t round = 0; result == SSH_AUTH_INFO && round < 8; ++round)
                {
                    const int num_prompts = ssh_userauth_kbdint_getnprompts(session);
                    for (int i = 0; i < num_prompts; ++i)
                        if (ssh_userauth_kbdint_setanswer(session, static_cast<unsigned int>(i), password.data()) < 0)
                            throw Exception(ErrorCodes::SFTP_ERROR,
                                "Cannot answer the authentication request of SFTP server {}: {}",
                                description, ssh_get_error(session));
                    result = ssh_userauth_kbdint(session, nullptr, nullptr);
                }
                if (check("keyboard-interactive"))
                    return;
                continue;
            }

            break;
        }

        throw Exception(ErrorCodes::SFTP_ERROR,
            "SFTP server {} has rejected the authentication: tried {}, and the server accepts {}",
            description, tried, authenticationMethodsToString(ssh_userauth_list(session, nullptr)));
    }
};


SFTPClient::SFTPClient(SFTPConnectionParameters parameters_, const SFTPClientSettings & settings, BackgroundSchedulePoolPtr schedule_pool)
    : parameters(std::move(parameters_))
    , log(getLogger("SFTPClient"))
    , connect_timeout_ms(settings.connect_timeout_ms)
    , request_timeout_ms(settings.request_timeout_ms)
    , max_connections(std::clamp<size_t>(settings.max_connections, 1, MAX_CONNECTIONS))
{
    connections.reserve(MAX_CONNECTIONS);
    for (size_t i = 0; i < MAX_CONNECTIONS; ++i)
        connections.push_back(std::make_unique<Connection>(*this, i));

    idle_connections_task = schedule_pool->createTask(StorageID::createEmpty(), "SFTPIdleConnections", [this] { closeIdleConnections(); });
    idle_connections_task->activate();
}

SFTPClient::~SFTPClient()
{
    idle_connections_task->deactivate();

    /// The handles that are still open are closed with a request to the server. If it does not answer, it will not answer
    /// on the other connections either, and the client may be destroyed in a query thread, so the wait is bounded by
    /// the wait for one answer, not for one answer on each connection.
    bool graceful = true;
    for (const auto & connection : connections)
    {
        if (!connection->disconnect(graceful))
            graceful = false;
    }
}

void SFTPClient::applySettings(const SFTPClientSettings & settings)
{
    connect_timeout_ms.store(settings.connect_timeout_ms, std::memory_order_relaxed);
    request_timeout_ms.store(settings.request_timeout_ms, std::memory_order_relaxed);
    max_connections.store(std::clamp<size_t>(settings.max_connections, 1, MAX_CONNECTIONS), std::memory_order_relaxed);
}

SFTPClient::Connection & SFTPClient::chooseConnection(UInt64 preferred_connections)
{
    /// The least busy one. Among the equally busy: the preferred, then the connected, then the first.
    /// It reads the state of the connections without locks, and the choice may not be the best. It is fine.
    Connection * best = nullptr;
    std::tuple<size_t, bool, bool> best_rank;
    const size_t limit = max_connections.load(std::memory_order_relaxed);
    for (size_t i = 0; i < limit; ++i)
    {
        const auto & connection = connections[i];
        std::tuple<size_t, bool, bool> rank{
            connection->operations.load(std::memory_order_relaxed),
            !(preferred_connections & connection->getMask()),
            !connection->connected.load(std::memory_order_relaxed)};

        if (!best || rank < best_rank)
        {
            best = connection.get();
            best_rank = rank;
        }
    }

    if (!best)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There are no connections in the SFTP client");

    ++best->operations;
    return *best;
}

template <typename Operation>
auto SFTPClient::execute(UInt64 preferred_connections, Operation && operation)
{
    Connection & connection = chooseConnection(preferred_connections);
    SCOPE_EXIT({ --connection.operations; });

    std::lock_guard lock(connection.mutex);
    connection.closeScheduledFiles();

    for (size_t attempt = 0;; ++attempt)
    {
        /// An error of connecting is not retried: the server was just asked and has answered.
        if (connection.ensureConnected())
            idle_connections_task->scheduleAfter(idle_connection_timeout_ms);
        else
            connection.setRequestTimeout();

        try
        {
            auto result = operation(connection);
            connection.last_used = std::chrono::steady_clock::now();
            return result;
        }
        catch (...)
        {
            /// A connection that was idle for a while may have been closed by the server or by something in between,
            /// which becomes known only when it is used. All operations are idempotent, so the operation is repeated.
            if (!connection.isBroken() || attempt > 0)
                throw;

            LOG_DEBUG(log, "A connection to SFTP server {} has failed, will reconnect and repeat the operation: {}",
                parameters.getDescription(), getCurrentExceptionMessage(/* with_stacktrace = */ false));
        }
    }
}

void SFTPClient::closeIdleConnections()
{
    const auto now = std::chrono::steady_clock::now();
    const auto timeout = std::chrono::milliseconds(idle_connection_timeout_ms);

    /// When to look at the connections again: when the one that was used the longest time ago becomes idle.
    std::optional<std::chrono::milliseconds> next_check;
    auto check_after = [&](std::chrono::milliseconds delay)
    {
        if (!next_check || delay < *next_check)
            next_check = delay;
    };

    for (const auto & connection : connections)
    {
        std::unique_lock lock(connection->mutex, std::try_to_lock);
        if (!lock.owns_lock())
        {
            /// It is being used right now.
            check_after(timeout);
            continue;
        }

        if (!connection->connected)
            continue;

        const auto unused_for = std::chrono::duration_cast<std::chrono::milliseconds>(now - connection->last_used);
        if (connection->operations == 0 && unused_for >= timeout)
        {
            connection->disconnect(/* graceful = */ true);
            LOG_DEBUG(log, "Closed an idle connection to SFTP server {}", parameters.getDescription());
        }
        else
        {
            check_after(unused_for < timeout ? timeout - unused_for : timeout);
        }
    }

    if (next_check)
        idle_connections_task->scheduleAfter(std::max<Int64>(next_check->count(), 1));
}

void SFTPClient::closeFile(UInt64 file_id, UInt64 opened_on) noexcept
{
    for (const auto & connection : connections)
    {
        if (!(opened_on & connection->getMask()))
            continue;

        /// The handle is closed before the next operation of the connection, or along with the connection
        /// when it becomes idle. It is not closed here: it would be a request to the server from a destructor.
        try
        {
            connection->scheduleFileClose(file_id);
        }
        catch (...)
        {
            /// The handle stays open until the connection is closed.
            tryLogCurrentException(log);
        }
    }
}

SFTPFileAttributes SFTPClient::stat(const String & path)
{
    return execute(0, [&](Connection & connection) { return connection.stat(path); });
}

std::optional<SFTPFileAttributes> SFTPClient::tryStat(const String & path)
{
    return execute(0, [&](Connection & connection) { return connection.tryStat(path); });
}

SFTPDirectoryEntries SFTPClient::listDirectory(const String & path, const std::function<void()> & check_cancelled)
{
    return execute(0, [&](Connection & connection) { return connection.listDirectory(path, check_cancelled); });
}

std::unique_ptr<SFTPFile> SFTPClient::openFile(const String & path, std::optional<UInt64> size)
{
    return std::make_unique<SFTPFile>(shared_from_this(), path, size);
}


SFTPFile::SFTPFile(SFTPClientPtr client_, String path_, std::optional<UInt64> size_)
    : client(std::move(client_))
    , path(std::move(path_))
    , file_id(++client->last_file_id)
    , file_size(size_)
{
}

SFTPFile::~SFTPFile()
{
    client->closeFile(file_id, opened_on.load());
}

std::optional<UInt64> SFTPFile::tryGetSize()
{
    std::lock_guard lock(size_mutex);
    if (!file_size && !is_size_requested)
    {
        file_size = client->stat(path).size;
        is_size_requested = true;
    }
    return file_size;
}

size_t SFTPFile::readAt(char * to, size_t size, UInt64 offset, const std::function<bool(size_t)> & progress_callback)
{
    /// If the server has not told the size, the file is read until the server tells that it has ended.
    const std::optional<UInt64> total_size = tryGetSize();
    if (total_size)
    {
        if (offset >= *total_size)
            return 0;
        size = static_cast<size_t>(std::min<UInt64>(size, *total_size - offset));
    }

    size_t bytes_read = 0;
    while (bytes_read < size)
    {
        bool end_of_file = false;
        const size_t bytes_read_at_once = client->execute(opened_on.load(), [&](SFTPClient::Connection & connection)
        {
            end_of_file = false;
            /// Before the file is opened there, so that the handle is not left behind whatever happens next.
            opened_on.fetch_or(connection.getMask());
            return connection.read(file_id, path, to + bytes_read, size - bytes_read, offset + bytes_read, end_of_file);
        });
        bytes_read += bytes_read_at_once;

        if (end_of_file)
        {
            if (!total_size)
                break;

            throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE,
                "File '{}' on SFTP server {} has become shorter while it was being read: it had {} bytes, and now it ends at {}",
                path, client->getParameters().getDescription(), *total_size, offset + bytes_read);
        }

        if (!bytes_read_at_once)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Nothing was read from '{}' at offset {} and it is not the end of the file", path, offset + bytes_read);

        if (bytes_read < size && progress_callback && progress_callback(bytes_read))
            break;
    }

    return bytes_read;
}

}

#endif
