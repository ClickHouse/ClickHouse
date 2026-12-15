#include <Storages/ObjectStorage/HDFS/Client/Client.h>
#include <Storages/ObjectStorage/HDFS/Client/ErasureCoding.h>

#include <Common/Exception.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>

#include <Common/StringUtils.h>
#include <fmt/ranges.h>

#include <iterator>
#include <limits>
#include <unistd.h>


/// `DFSClient`, `DFSInputStream`, `DFSStripedInputStream` and `LeaseRenewer` in Hadoop.
namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int HDFS_ERROR;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int UNACCEPTABLE_URL;
}

namespace HDFS
{

namespace
{

/// The interval of the renewal of the leases: the soft limit of a lease is one minute.
/// The same as `LeaseRenewer.renewal` in Hadoop: `HdfsConstants.LEASE_SOFTLIMIT_PERIOD / 2`.
constexpr auto LEASE_RENEWAL_INTERVAL = std::chrono::seconds(30);
/// The lengths and offsets are `long` in Hadoop.
constexpr UInt64 MAX_LENGTH = std::numeric_limits<Int64>::max();

/// Similar to `DFSClient.clientName` in Hadoop.
String generateClientName()
{
    return fmt::format("DFSClient_ClickHouse_{:016x}_{}", thread_local_rng(), getpid());
}

bool isErasureCoded(const std::optional<ErasureCodingPolicy> & policy)
{
    return policy && policy->isErasureCoded();
}

}


std::shared_ptr<Client> Client::create(
    const String & host, UInt16 port, Credentials credentials, const Configuration & configuration, DatanodeHostFilter datanode_host_filter)
{
    auto settings = std::make_shared<const ClientSettings>(configuration, std::move(datanode_host_filter));

    VectorWithMemoryTracking<std::pair<String, UInt16>> namenodes;
    if (port != 0)
    {
        namenodes.emplace_back(host, port);
    }
    else
    {
        for (const auto & address : settings->getNameNodesOfNameService(host))
        {
            auto [namenode_host, namenode_port] = parseAddress(address, /* default_port= */ 0);
            /// `parseAddress` keeps the brackets of an IPv6 address.
            if (namenode_host.size() >= 2 && namenode_host.front() == '[' && namenode_host.back() == ']')
                namenode_host = namenode_host.substr(1, namenode_host.size() - 2);
            namenodes.emplace_back(std::move(namenode_host), namenode_port);
        }
        if (namenodes.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The HDFS URI has no port, and '{}' is not a nameservice of the namenode HA "
                "(there is no dfs.ha.namenodes.{} in the configuration file hdfs.libhdfs3_conf)", host, host);
    }

    return std::shared_ptr<Client>(new Client(namenodes, std::move(credentials), std::move(settings)));
}

Client::Client(const VectorWithMemoryTracking<std::pair<String, UInt16>> & namenodes, Credentials credentials_, std::shared_ptr<const ClientSettings> settings_)
    : credentials(std::move(credentials_))
    , settings(std::move(settings_))
    , client_name(generateClientName())
    , namenode(namenodes, credentials, settings)
    , log(getLogger("HDFSClient"))
{
    namenode.setOnIdleConnection([this] { onIdleConnection(); });
}

Client::~Client()
{
    {
        std::lock_guard lock(background_mutex);
        shutdown = true;
    }
    background_condition.notify_all();
    if (tasks_thread.thread)
        tasks_thread.thread->join();
    if (lease_renewal_thread.thread)
        lease_renewal_thread.thread->join();
}

/// Under `background_mutex`.
void Client::startBackgroundThread(BackgroundThread & background, void (Client::*function)())
{
    if (background.running || shutdown)
        return;
    /// The previous thread finished when it had nothing to do, and it no longer needs the mutex.
    if (background.thread)
        background.thread->join();
    background.thread.reset();
    background.thread = std::make_unique<ThreadFromGlobalPool>([this, function] { (this->*function)(); });
    background.running = true;
}

void Client::registerOutputStream(OutputStream & stream)
{
    std::lock_guard lock(background_mutex);
    startBackgroundThread(tasks_thread, &Client::runBackgroundTasks);
    startBackgroundThread(lease_renewal_thread, &Client::runLeaseRenewal);
    output_streams.insert(&stream);
}

void Client::onIdleConnection()
{
    try
    {
        std::lock_guard lock(background_mutex);
        startBackgroundThread(tasks_thread, &Client::runBackgroundTasks);
    }
    catch (...)
    {
        /// The call succeeded. The idle connection is closed when it is used next after `rpc.client.max.idle`.
        tryLogCurrentException(log, "Cannot start the thread that closes the idle HDFS connections");
    }
}

void Client::unregisterOutputStream(OutputStream & stream)
{
    std::lock_guard lock(background_mutex);
    output_streams.erase(&stream);
}

/// The heartbeats of the pipelines are sent by `DataStreamer.run` in Hadoop.
void Client::runBackgroundTasks()
{
    setThreadName(ThreadName::HDFS_CLIENT_TASKS);
    const auto heartbeat_interval = std::chrono::milliseconds(settings->heartbeat_interval.totalMilliseconds());
    const auto tick = std::max(heartbeat_interval / 2, std::chrono::milliseconds(100));

    std::unique_lock lock(background_mutex);
    while (!background_condition.wait_for(lock, tick, [this] { return shutdown; }))
    {
        /// The same as the cleaner of the idle connections of libhdfs3.
        const bool has_idle_connections = namenode.closeIdleConnections();

        /// The thread does not stay in the pool while it has nothing to do.
        if (output_streams.empty())
        {
            if (has_idle_connections)
                continue;
            tasks_thread.running = false;
            return;
        }

        /// Under the mutex: a stream unregisters before it is destroyed.
        for (auto * stream : output_streams)
            stream->sendHeartbeats(heartbeat_interval);
    }
}

/// See `LeaseRenewer.run` in Hadoop.
void Client::runLeaseRenewal()
{
    setThreadName(ThreadName::HDFS_LEASE_RENEWER);

    std::unique_lock lock(background_mutex);
    while (!background_condition.wait_for(lock, LEASE_RENEWAL_INTERVAL, [this] { return shutdown; }))
    {
        /// The thread does not stay in the pool while it has nothing to do.
        if (output_streams.empty())
        {
            lease_renewal_thread.running = false;
            return;
        }

        VectorWithMemoryTracking<String> holders;
        try
        {
            for (auto * stream : output_streams)
                holders.push_back(stream->getClientName());
        }
        catch (...)
        {
            /// The thread must not stop, as the streams need it: the leases are renewed at the next tick.
            tryLogCurrentException(log, "Cannot renew the leases of the HDFS files being written");
            continue;
        }

        /// The calls to the namenode are made without the mutex, so the streams can register and unregister meanwhile.
        lock.unlock();
        for (const auto & holder : holders)
        {
            try
            {
                namenode.renewLease(holder);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot renew the lease of an HDFS file being written");
            }
        }
        lock.lock();
    }
}

String Client::normalizePath(const String & path) const
{
    /// The home directory has the first component of a principal, the same as `KerberosName.getName` in libhdfs3.
    std::string_view home_user = credentials.user;
    if (home_user.contains('@'))
        home_user = home_user.substr(0, home_user.find_first_of("/@"));
    String absolute = path.starts_with('/') ? path : fmt::format("/user/{}/{}", home_user, path);

    VectorWithMemoryTracking<String> parts;
    VectorWithMemoryTracking<String> components;
    splitByPredicate(parts, absolute, [](char c) { return c == '/'; });
    for (auto & part : parts)
    {
        if (part.empty() || part == ".")
            continue;
        if (part == "..")
        {
            if (!components.empty())
                components.pop_back();
            continue;
        }
        components.push_back(std::move(part));
    }
    return "/" + fmt::format("{}", fmt::join(components, "/"));
}

std::optional<FileStatus> Client::getFileInfo(const String & path)
{
    return namenode.getFileInfo(normalizePath(path));
}

std::optional<VectorWithMemoryTracking<FileStatus>> Client::listDirectory(const String & path)
{
    const String directory = normalizePath(path);
    VectorWithMemoryTracking<FileStatus> entries;
    try
    {
        entries = namenode.getListing(directory);
    }
    catch (const RemoteException & e)
    {
        if (e.is("FileNotFoundException"))
            return {};
        throw;
    }
    for (auto & entry : entries)
        entry.path = directory == "/" ? "/" + entry.path : directory + "/" + entry.path;
    return entries;
}

void Client::createDirectory(const String & path)
{
    const String directory = normalizePath(path);
    if (!namenode.mkdirs(directory, 0755, /* create_parent= */ true))
        throw Exception(ErrorCodes::HDFS_ERROR, "Cannot create the HDFS directory {}", directory);
}

bool Client::remove(const String & path, bool recursive)
{
    return namenode.remove(normalizePath(path), recursive);
}

std::unique_ptr<InputStream> Client::open(const String & path)
{
    return std::make_unique<InputStream>(shared_from_this(), normalizePath(path));
}

std::unique_ptr<OutputStream> Client::create(const String & path, bool overwrite, UInt32 replication)
{
    const String file = normalizePath(path);
    const String stream_client_name = generateClientName();
    /// The namenode removes the file to overwrite before the client learns that it is encrypted, so it is checked first.
    if (overwrite)
    {
        if (auto existing = namenode.getFileInfo(file); existing && existing->encrypted)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write the HDFS file {}: encryption zones are not supported", file);
    }
    const UInt32 flags = CREATE_FLAG_CREATE | (overwrite ? CREATE_FLAG_OVERWRITE : 0);
    /// The permissions are the same as with libhdfs3, without the umask.
    FileStatus status = namenode.create(file, 0777, stream_client_name, flags, /* create_parent= */ false,
        replication ? replication : settings->default_replication, settings->default_block_size);
    try
    {
        /// The namenode reports the encryption zone only in the status of the created file.
        if (status.encrypted)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write the HDFS file {}: encryption zones are not supported", file);
        return createOutputStream(shared_from_this(), file, stream_client_name, status, {});
    }
    catch (...)
    {
        /// Ok: the empty file is completed, which releases its lease, then removed, and the exception is rethrown, so that a failed
        /// write does not leave an empty file behind. It is not removed by its path, as another writer may have replaced it:
        /// `complete` refers to this file by its id, and the removal uses the reserved path of its inode, `/.reserved/.inodes/<id>`.
        try
        {
            namenode.complete(file, stream_client_name, /* last= */ std::nullopt, status.file_id);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot close the HDFS file {} after its stream failed to open", file));
        }
        if (status.file_id)
        {
            try
            {
                namenode.remove(fmt::format("/.reserved/.inodes/{}", status.file_id), /* recursive= */ false);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Cannot remove the HDFS file {} after its stream failed to open", file));
            }
        }
        throw;
    }
}

std::unique_ptr<OutputStream> Client::append(const String & path)
{
    const String file = normalizePath(path);
    const String stream_client_name = generateClientName();
    auto status = namenode.getFileInfo(file);
    if (!status)
        return create(file, /* overwrite= */ false, 0);
    if (status->encrypted)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot append to the HDFS file {}: encryption zones are not supported", file);

    /// The erasure-coded files are appended in a new block group.
    UInt32 flags = CREATE_FLAG_APPEND;
    if (isErasureCoded(status->ec_policy))
        flags |= CREATE_FLAG_NEW_BLOCK;
    AppendResult result = namenode.append(file, stream_client_name, flags);
    if (!result.status.ec_policy)
        result.status.ec_policy = status->ec_policy;
    return createOutputStream(shared_from_this(), file, stream_client_name, result.status, std::move(result.last_block));
}


/// The internal block of a block group.
struct InternalBlock
{
    bool present = false;
    DatanodeInfo datanode;
    ExtendedBlock block;
    Token token;
};

struct InputStream::ReadState
{
    /// Whether the readers are kept open to continue reading from the same position.
    bool sequential = false;

    /// A replicated block.
    UInt64 block_id = 0;
    BlockReaderPtr reader;
    UInt64 reader_position = 0;

    /// The internal blocks of a block group.
    UInt64 group_id = 0;
    struct Unit
    {
        BlockReaderPtr reader;
        UInt64 position = 0;
        bool failed = false;
        /// It failed because `remote_url_allow_hosts` does not allow its datanode.
        bool not_allowed = false;
    };
    VectorWithMemoryTracking<Unit> units;
};


/// See `DFSInputStream.openInfo` in Hadoop.
InputStream::InputStream(ClientPtr client_, const String & path_)
    : client(std::move(client_))
    , path(path_)
    , sequential_state(std::make_unique<ReadState>())
    , log(getLogger("HDFSInputStream"))
{
    sequential_state->sequential = true;

    const auto & settings = client->getSettings();
    LocatedBlocks located;
    for (size_t attempt = 0;; ++attempt)
    {
        located = client->getNameNode().getBlockLocations(path, 0, settings.prefetch_size * settings.default_block_size);
        if (located.encrypted)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot read the HDFS file {}: encryption zones are not supported", path);

        length = located.file_length;
        if (length > MAX_LENGTH)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length {} of the HDFS file {}", length, path);
        if (isErasureCoded(located.ec_policy))
        {
            ec_policy = located.ec_policy;
            checkErasureCodingPolicy(*ec_policy);
        }

        /// The namenode does not know the length of the last block while it is being written, the datanodes do.
        /// The same as in Hadoop, also for a block group, whose first internal block has the same id.
        being_written = !located.is_last_block_complete;
        if (!being_written || !located.last_block)
            break;
        try
        {
            const UInt64 last_length = readLastBlockLength(*located.last_block);
            if (last_length > MAX_LENGTH - length)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length {} of the last block of the HDFS file {}", last_length, path);
            last_block_being_written.emplace(located.last_block->block.block_id, last_length);
            length += last_length;
            break;
        }
        catch (const Exception & e)
        {
            /// The same as in Hadoop: the locations of the last block may be not reported yet, for example, after a restart.
            if (e.code() != ErrorCodes::ALL_CONNECTION_TRIES_FAILED || attempt + 1 >= settings.read_block_info_attempts)
                throw;
            LOG_INFO(log, "Cannot get the length of the last block of the HDFS file {}, retrying: {}", path, e.message());
            sleepForSeconds(4); /// The default of `dfs.client.retry.interval-ms.get-last-block-length` in Hadoop.
        }
    }

    setBlocks(std::move(located));
}

InputStream::~InputStream() = default;

/// The same as `DFSInputStream.readBlockLength` in Hadoop.
UInt64 InputStream::readLastBlockLength(const LocatedBlock & block) const
{
    if (block.locations.empty())
    {
        /// The block was allocated, but nothing was written to it yet.
        if (block.block.num_bytes == 0)
            return 0;
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "The last block of the HDFS file {}, which is being written, has no locations", path);
    }

    String errors;
    size_t replicas_not_found = 0;
    size_t not_allowed = 0;
    for (const auto & datanode : block.locations)
    {
        try
        {
            return getReplicaVisibleLength(client->getBlockReaderContext(), datanode, block.block, block.token);
        }
        catch (const RemoteException & e)
        {
            if (e.is("ReplicaNotFoundException"))
                ++replicas_not_found;
            errors += fmt::format("{}: {}; ", datanode.toString(), e.message());
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::UNACCEPTABLE_URL)
                ++not_allowed;
            errors += fmt::format("{}: {}; ", datanode.toString(), e.message());
        }
    }

    /// The block was allocated, but nothing was written to it yet.
    if (replicas_not_found == block.locations.size())
        return 0;
    /// Not retried: the namenode would return the same datanodes again.
    if (not_allowed == block.locations.size())
        throw Exception(ErrorCodes::UNACCEPTABLE_URL,
            "Cannot get the length of the last block of the HDFS file {}, which is being written: none of its {} datanodes is allowed: {}",
            path, block.locations.size(), errors);
    throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "Cannot get the length of the last block of the HDFS file {}, which is being written: {}", path, errors);
}

void InputStream::fetchBlocks(UInt64 offset) const
{
    const auto & settings = client->getSettings();
    setBlocks(client->getNameNode().getBlockLocations(path, offset, settings.prefetch_size * settings.default_block_size));
}

void InputStream::setBlocks(LocatedBlocks located) const
{
    /// The last block that is being written may be only in `last_block`.
    if (located.last_block && !located.is_last_block_complete)
    {
        bool found = false;
        for (const auto & block : located.blocks)
            found = found || block.block.block_id == located.last_block->block.block_id;
        if (!found)
            located.blocks.push_back(*located.last_block);
    }
    for (auto & block : located.blocks)
    {
        if (last_block_being_written && block.block.block_id == last_block_being_written->first)
            block.block.num_bytes = last_block_being_written->second;
        /// So the arithmetic on the lengths does not overflow.
        if (block.offset > MAX_LENGTH || block.block.num_bytes > MAX_LENGTH - block.offset)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid block of the HDFS file {}: offset {}, length {}",
                path, block.offset, block.block.num_bytes);
    }
    if (located.blocks.empty())
        return;

    /// The new blocks replace the cached ones in their range, the same as `LocatedBlocks.insertRange` in Hadoop,
    /// so the positioned reads of different parts of the file do not request their locations again.
    const UInt64 begin = located.blocks.front().offset;
    const UInt64 end = located.blocks.back().offset + located.blocks.back().block.num_bytes;
    std::erase_if(blocks, [&](const LocatedBlock & block)
    {
        /// Also an empty last block of a file that is being written.
        return (block.offset < end && block.offset + block.block.num_bytes > begin) || (block.offset >= begin && block.offset <= end && block.block.num_bytes == 0);
    });
    blocks.insert(blocks.end(), std::make_move_iterator(located.blocks.begin()), std::make_move_iterator(located.blocks.end()));
    std::sort(blocks.begin(), blocks.end(), [](const LocatedBlock & a, const LocatedBlock & b) { return a.offset < b.offset; });
}

LocatedBlock InputStream::findBlock(UInt64 offset, bool refresh) const
{
    std::lock_guard lock(mutex);
    /// The blocks are sorted by their offsets.
    auto find = [&]() -> const LocatedBlock *
    {
        auto it = std::upper_bound(blocks.begin(), blocks.end(), offset, [](UInt64 value, const LocatedBlock & block) { return value < block.offset; });
        if (it == blocks.begin())
            return nullptr;
        --it;
        return offset < it->offset + it->block.num_bytes ? &*it : nullptr;
    };

    const LocatedBlock * block = refresh ? nullptr : find();
    if (!block)
    {
        fetchBlocks(offset);
        block = find();
    }
    if (!block)
        throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode returned no block at the offset {} of the file {} of length {}", offset, path, length);
    return *block;
}

size_t InputStream::read(char * to, size_t size)
{
    if (size == 0 || position >= length)
        return 0;
    size_t bytes = readInBlock(*sequential_state, to, std::min<UInt64>(size, length - position), position);
    position += bytes;
    return bytes;
}

void InputStream::seek(UInt64 new_position)
{
    if (new_position > length)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Cannot seek to {} beyond the end of the HDFS file {} of length {}", new_position, path, length);
    position = new_position;
}

size_t InputStream::pread(char * to, size_t size, UInt64 offset) const
{
    if (offset >= length)
        return 0;
    size = std::min<UInt64>(size, length - offset);

    ReadState state;
    size_t done = 0;
    while (done < size)
    {
        const size_t bytes = readInBlock(state, to + done, size - done, offset + done);
        if (bytes == 0)
            break;
        done += bytes;
    }
    return done;
}

size_t InputStream::readInBlock(ReadState & state, char * to, size_t size, UInt64 offset) const
{
    const auto & settings = client->getSettings();
    bool token_refetched = false;
    for (size_t attempt = 0;; ++attempt)
    {
        LocatedBlock block = findBlock(offset, /* refresh= */ attempt > 0);
        try
        {
            if (ec_policy)
                return readStriped(state, block, to, size, offset - block.offset);
            return readReplicated(state, block, to, size, offset - block.offset);
        }
        catch (const Exception & e)
        {
            /// The block token expired: the new locations have a new one. The same as `DFSInputStream.refetchToken` in Hadoop.
            if (e.code() == ErrorCodes::ACCESS_DENIED && !token_refetched)
            {
                token_refetched = true;
                LOG_INFO(log, "The block token of the HDFS file {} at the offset {} is not valid, requesting a new one: {}", path, offset, e.message());
                state.reader.reset();
                state.units.clear();
                continue;
            }
            /// All datanodes failed: the locations may be outdated, request them again.
            if (e.code() != ErrorCodes::ALL_CONNECTION_TRIES_FAILED || attempt + 1 >= settings.read_max_attempts)
                throw;
            LOG_INFO(log, "Cannot read the HDFS file {} at the offset {}, retrying with the new locations of the block: {}", path, offset, e.message());
            state.reader.reset();
            state.units.clear();
            sleepForSeconds(1);
        }
    }
}

/// See `DFSInputStream.blockSeekTo` and `DFSInputStream.fetchBlockByteRange` in Hadoop.
size_t InputStream::readReplicated(ReadState & state, const LocatedBlock & block, char * to, size_t size, UInt64 offset_in_block) const
{
    size = std::min<UInt64>(size, block.block.num_bytes - offset_in_block);
    if (size == 0)
        return 0;

    /// Continue with the open reader.
    if (state.reader && state.block_id == block.block.block_id && state.reader_position == offset_in_block)
    {
        try
        {
            const size_t bytes = state.reader->read(to, size);
            if (bytes)
            {
                state.reader_position += bytes;
                return bytes;
            }
        }
        catch (...)
        {
            LOG_INFO(log, "Cannot continue reading the HDFS file {}: {}", path, getCurrentExceptionMessage(false));
        }
    }
    state.reader.reset();

    const auto & settings = client->getSettings();
    String errors;
    size_t not_allowed = 0;
    for (const auto & datanode : block.locations)
    {
        try
        {
            if (state.sequential)
            {
                auto reader = openBlockReader(client->getBlockReaderContext(), datanode, block.block, block.token,
                    offset_in_block, block.block.num_bytes - offset_in_block, !being_written);
                const size_t bytes = reader->read(to, size);
                if (bytes == 0)
                    throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected end of the block");
                state.reader = std::move(reader);
                state.block_id = block.block.block_id;
                state.reader_position = offset_in_block + bytes;
                return bytes;
            }

            auto reader = openBlockReader(client->getBlockReaderContext(), datanode, block.block, block.token, offset_in_block, size, !being_written);
            readFully(*reader, to, size, "the block");
            return size;
        }
        catch (...)
        {
            if (settings.not_retry_another_node && getCurrentExceptionCode() != ErrorCodes::CHECKSUM_DOESNT_MATCH)
                throw;
            if (getCurrentExceptionCode() == ErrorCodes::UNACCEPTABLE_URL)
                ++not_allowed;
            errors += fmt::format("{}: {}; ", datanode.toString(), getCurrentExceptionMessage(false));
        }
        LOG_INFO(log, "Cannot read the block {} of the HDFS file {} from {}", block.block.block_id, path, datanode.toString());
    }
    /// Not retried with new locations: the namenode that returned these would return them again.
    if (not_allowed && not_allowed == block.locations.size())
        throw Exception(ErrorCodes::UNACCEPTABLE_URL, "Cannot read the block {} of the HDFS file {}: none of its {} datanodes is allowed: {}",
            block.block.block_id, path, block.locations.size(), errors);
    throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "Cannot read the block {} of the HDFS file {} from any of its {} datanodes: {}",
        block.block.block_id, path, block.locations.size(), errors);
}

/// See `DFSStripedInputStream`, `StatefulStripeReader` and `PositionStripeReader` in Hadoop.
size_t InputStream::readStriped(ReadState & state, const LocatedBlock & group, char * to, size_t size, UInt64 offset_in_group) const
{
    const ErasureCodingPolicy & policy = *ec_policy;
    const size_t data_units = policy.data_units;
    const size_t all_units = policy.data_units + policy.parity_units;
    const UInt64 cell_size = policy.cell_size;
    const UInt64 stripe_size = cell_size * data_units;
    const UInt64 group_length = group.block.num_bytes;

    /// A `pread` keeps its readers for its next stripes, but they read only up to the stripe of its end.
    const UInt64 stripes_to_read = state.sequential ? std::numeric_limits<UInt64>::max()
        : (std::min<UInt64>(group_length, offset_in_group + size) + stripe_size - 1) / stripe_size;

    /// Read within one stripe.
    const UInt64 stripe = offset_in_group / stripe_size;
    size = std::min<UInt64>({size, group_length - offset_in_group, (stripe + 1) * stripe_size - offset_in_group});
    if (size == 0)
        return 0;

    if (state.group_id != group.block.block_id || state.units.size() != all_units)
    {
        state.group_id = group.block.block_id;
        state.units.clear();
        state.units.resize(all_units);
    }

    VectorWithMemoryTracking<InternalBlock> internal(all_units);
    for (size_t i = 0; i < group.locations.size() && i < group.block_indices.size(); ++i)
    {
        const size_t index = group.block_indices[i];
        if (index >= all_units || internal[index].present)
            continue;
        auto & unit = internal[index];
        unit.present = true;
        unit.datanode = group.locations[i];
        unit.block = group.block;
        unit.block.block_id = group.block.block_id + index; /// `StripedBlockUtil.constructInternalBlock`
        unit.block.num_bytes = getInternalBlockLength(group_length, cell_size, data_units, index);
        unit.token = i < group.block_tokens.size() ? group.block_tokens[i] : group.token;
    }

    /// Reads a range of an internal block, continuing with its open reader.
    auto read_unit = [&](size_t index, UInt64 offset, size_t bytes, char * out)
    {
        auto & unit = state.units[index];
        const auto & block = internal[index];
        if (!unit.reader || unit.position != offset)
        {
            unit.reader.reset();
            const UInt64 end = stripes_to_read > block.block.num_bytes / cell_size
                ? block.block.num_bytes : stripes_to_read * cell_size;
            unit.reader = openBlockReader(client->getBlockReaderContext(), block.datanode, block.block, block.token,
                offset, end - offset, /* allow_local= */ !being_written);
            unit.position = offset;
        }
        readFully(*unit.reader, out, bytes, fmt::format("the internal block {}", block.block.block_id));
        unit.position += bytes;
    };

    auto try_read_unit = [&](size_t index, UInt64 offset, size_t bytes, char * out)
    {
        auto & unit = state.units[index];
        if (unit.failed || !internal[index].present)
            return false;
        try
        {
            read_unit(index, offset, bytes, out);
            return true;
        }
        catch (...)
        {
            if (getCurrentExceptionCode() == ErrorCodes::UNACCEPTABLE_URL)
                unit.not_allowed = true;
            LOG_INFO(log, "Cannot read the internal block {} of the HDFS file {} from {}: {}",
                internal[index].block.block_id, path, internal[index].datanode.toString(), getCurrentExceptionMessage(false));
        }
        unit.failed = true;
        unit.reader.reset();
        return false;
    };

    /// The parts of the cells of the data units in the requested range.
    struct Piece
    {
        size_t unit;
        UInt64 offset_in_cell;
        size_t size;
        char * out;
    };
    VectorWithMemoryTracking<Piece> missing;
    for (size_t i = 0; i < data_units; ++i)
    {
        const UInt64 cell_start = stripe * stripe_size + i * cell_size;
        const UInt64 begin = std::max(offset_in_group, cell_start);
        const UInt64 end = std::min(offset_in_group + size, cell_start + cell_size);
        if (begin >= end)
            continue;
        Piece piece{i, begin - cell_start, static_cast<size_t>(end - begin), to + (begin - offset_in_group)};
        if (!try_read_unit(i, stripe * cell_size + piece.offset_in_cell, piece.size, piece.out))
            missing.push_back(piece);
    }
    if (missing.empty())
        return size;

    /// Reconstruct the missing data from the same range of the other units.
    UInt64 range_begin = cell_size;
    UInt64 range_end = 0;
    VectorWithMemoryTracking<size_t> erased;
    for (const auto & piece : missing)
    {
        range_begin = std::min(range_begin, piece.offset_in_cell);
        range_end = std::max(range_end, piece.offset_in_cell + piece.size);
        erased.push_back(piece.unit);
    }
    const size_t range_size = range_end - range_begin;

    VectorWithMemoryTracking<StringWithMemoryTracking> buffers(all_units);
    VectorWithMemoryTracking<const UInt8 *> inputs(all_units, nullptr);
    size_t available = 0;
    for (size_t index = 0; index < all_units && available < data_units; ++index)
    {
        if (std::find(erased.begin(), erased.end(), index) != erased.end())
            continue;
        /// A unit is shorter than the others in the last stripe, it is padded with zeros for the coding.
        /// The length is the expected one, also for a unit without a location.
        buffers[index].assign(range_size, '\0');
        const UInt64 offset = stripe * cell_size + range_begin;
        const UInt64 unit_length = getInternalBlockLength(group_length, cell_size, data_units, index);
        const size_t bytes = offset < unit_length ? static_cast<size_t>(std::min<UInt64>(range_size, unit_length - offset)) : 0;
        if (bytes == 0)
        {
            /// The unit has no data in this range, its content is zeros, whether it is available or not.
            if (index < data_units)
            {
                inputs[index] = reinterpret_cast<const UInt8 *>(buffers[index].data());
                ++available;
            }
            continue;
        }
        if (try_read_unit(index, offset, bytes, buffers[index].data()))
        {
            inputs[index] = reinterpret_cast<const UInt8 *>(buffers[index].data());
            ++available;
        }
    }
    if (available < data_units)
    {
        /// Not retried with new locations if the units at the datanodes that are allowed are not enough:
        /// the namenode that returned the other datanodes would return them again.
        size_t not_allowed = 0;
        for (const auto & unit : state.units)
            not_allowed += unit.not_allowed;
        if (not_allowed && all_units - not_allowed < data_units)
            throw Exception(ErrorCodes::UNACCEPTABLE_URL,
                "Cannot read the block group {} of the HDFS file {}: {} of its {} units are at datanodes that are not allowed, "
                "at least {} units are needed",
                group.block.block_id, path, not_allowed, all_units, data_units);
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
            "Cannot read the block group {} of the HDFS file {}: only {} of its {} units are available, at least {} are needed",
            group.block.block_id, path, available, all_units, data_units);
    }

    VectorWithMemoryTracking<StringWithMemoryTracking> decoded(erased.size(), StringWithMemoryTracking(range_size, '\0'));
    VectorWithMemoryTracking<UInt8 *> outputs;
    for (auto & buffer : decoded)
        outputs.push_back(reinterpret_cast<UInt8 *>(buffer.data()));
    /// Created on the first decode, so the files of the unsupported codecs are readable while healthy.
    const ErasureCoder * erasure_coder = nullptr;
    {
        std::lock_guard lock(coder_mutex);
        if (!coder)
            coder = createErasureCoder(*ec_policy);
        erasure_coder = coder.get();
    }
    erasure_coder->decode(inputs, erased, outputs, range_size);

    for (size_t i = 0; i < missing.size(); ++i)
        memcpy(missing[i].out, decoded[i].data() + (missing[i].offset_in_cell - range_begin), missing[i].size);

    /// The failed units are tried again in the next block group.
    return size;
}

}

}
