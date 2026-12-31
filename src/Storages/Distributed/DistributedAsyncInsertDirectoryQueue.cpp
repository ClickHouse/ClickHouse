#include <base/pathToString.h>
#include <Storages/Distributed/DistributedAsyncInsertBatch.h>
#include <Storages/Distributed/DistributedAsyncInsertHeader.h>
#include <Storages/Distributed/DistributedAsyncInsertHelpers.h>
#include <Storages/Distributed/DistributedAsyncInsertDirectoryQueue.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Storages/StorageDistributed.h>
#include <QueryPipeline/RemoteInserter.h>
#include <Formats/NativeReader.h>
#include <Processors/ISource.h>
#include <Interpreters/Context.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/ConnectionTimeouts.h>
#include <Compression/CompressedReadBuffer.h>
#include <Core/Settings.h>
#include <Disks/IDisk.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <Common/ProfileEvents.h>
#include <Common/ActionBlocker.h>
#include <Common/formatReadable.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>
#include <Compression/CheckingCompressedReadBuffer.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <filesystem>


namespace CurrentMetrics
{
    extern const Metric DistributedSend;
    extern const Metric DistributedFilesToInsert;
    extern const Metric BrokenDistributedFilesToInsert;
    extern const Metric DistributedBytesToInsert;
    extern const Metric BrokenDistributedBytesToInsert;
}

namespace ProfileEvents
{
    extern const Event DistributedAsyncInsertionFailures;
}

namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsBool distributed_insert_skip_read_only_replicas;
    extern const SettingsSeconds distributed_replica_error_half_life;
    extern const SettingsUInt64 distributed_replica_error_cap;
    extern const SettingsLoadBalancing load_balancing;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
}

namespace DistributedSetting
{
    extern const DistributedSettingsUInt64 background_insert_batch;
    extern const DistributedSettingsMilliseconds background_insert_max_sleep_time_ms;
    extern const DistributedSettingsUInt64 background_insert_max_retries;
    extern const DistributedSettingsMilliseconds background_insert_sleep_time_ms;
    extern const DistributedSettingsUInt64 background_insert_split_batch_on_failure;
    extern const DistributedSettingsBool fsync_directories;
}

namespace FailPoints
{
    extern const char distributed_async_insert_queue_pause_in_create_pool[];
}

namespace ErrorCodes
{
    extern const int INCORRECT_FILE_NAME;
    extern const int LOGICAL_ERROR;
}


namespace
{

template <typename PoolFactory>
ConnectionPoolPtrs createPoolsForAddresses(const Cluster::Addresses & addresses, PoolFactory && factory, LoggerPtr log)
{
    ConnectionPoolPtrs pools;

    auto make_connection = [&](const Cluster::Address & address)
    {
        try
        {
            pools.emplace_back(factory(address));
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::INCORRECT_FILE_NAME)
            {
                tryLogCurrentException(log);
                return;
            }
            throw;
        }
    };

    for (const auto & address : addresses)
        make_connection(address);

    return pools;
}

uint64_t doubleToUInt64(double d)
{
    if (d >= static_cast<double>(std::numeric_limits<uint64_t>::max()))
        return std::numeric_limits<uint64_t>::max();
    return static_cast<uint64_t>(d);
}

}


DistributedAsyncInsertDirectoryQueue::DistributedAsyncInsertDirectoryQueue(
    StorageDistributed & storage_,
    const DiskPtr & disk_,
    const std::string & relative_path_,
    const std::string & name_,
    Cluster::Addresses addresses_,
    size_t clusters_version_,
    ConnectionPoolWithFailoverPtr pool_,
    ActionBlocker & monitor_blocker_,
    const BackgroundSchedulePoolPtr & bg_pool)
    : storage(storage_)
    , name(name_)
    , addresses(std::move(addresses_))
    , clusters_version(clusters_version_)
    , pool(std::move(pool_))
    , disk(disk_)
    , relative_path(relative_path_)
    , path(pathToGenericString(pathFromString(disk->getPath()) / pathFromString(relative_path) / ""))
    , broken_relative_path(pathToGenericString(pathFromString(relative_path) / "broken"))
    , broken_path(pathToGenericString(pathFromString(path) / "broken" / ""))
    , should_batch_inserts(storage.getDistributedSettingsRef()[DistributedSetting::background_insert_batch])
    , split_batch_on_failure(storage.getDistributedSettingsRef()[DistributedSetting::background_insert_split_batch_on_failure])
    , dir_fsync(storage.getDistributedSettingsRef()[DistributedSetting::fsync_directories])
    , min_batched_block_size_rows(storage.getContext()->getSettingsRef()[Setting::min_insert_block_size_rows])
    , min_batched_block_size_bytes(storage.getContext()->getSettingsRef()[Setting::min_insert_block_size_bytes])
    , current_batch_file_path(path + "current_batch.txt")
    , pending_files(std::numeric_limits<size_t>::max())
    , default_sleep_time(storage.getDistributedSettingsRef()[DistributedSetting::background_insert_sleep_time_ms].totalMilliseconds())
    , sleep_time(default_sleep_time)
    , max_sleep_time(storage.getDistributedSettingsRef()[DistributedSetting::background_insert_max_sleep_time_ms].totalMilliseconds())
    , max_retries(storage.getDistributedSettingsRef()[DistributedSetting::background_insert_max_retries])
    , log(getLogger(getLoggerName()))
    , monitor_blocker(monitor_blocker_)
    , metric_pending_bytes(CurrentMetrics::DistributedBytesToInsert, 0)
    , metric_pending_files(CurrentMetrics::DistributedFilesToInsert, 0)
    , metric_broken_bytes(CurrentMetrics::BrokenDistributedBytesToInsert, 0)
    , metric_broken_files(CurrentMetrics::BrokenDistributedFilesToInsert, 0)
{
    fs::create_directory(pathFromString(broken_path));

    initializeFilesFromDisk();

    task_handle = bg_pool->createTask(storage.getStorageID(), getLoggerName() + "/Bg", [this]{ run(); });
    task_handle->activateAndSchedule();
}


DistributedAsyncInsertDirectoryQueue::~DistributedAsyncInsertDirectoryQueue()
{
    if (!pending_files.isFinished())
    {
        pending_files.clearAndFinish();
        task_handle->deactivate();
    }
}

namespace
{

/// `Address::operator==` identifies a replica (host, port, user, ...). The queue's connection pool
/// also snapshots the inter-server secret, compression, priority, chunked protocol and quota key
/// (`ConnectionPoolFactory::Key`). A change to only those fields must still replace the pool:
/// `PoolWithFailoverBase` copies `priority` once, at construction.
bool addressesChanged(const Cluster::Addresses & lhs, const Cluster::Addresses & rhs)
{
    if (lhs != rhs)
        return true;
    for (size_t i = 0; i < lhs.size(); ++i)
    {
        const auto & left = lhs[i];
        const auto & right = rhs[i];
        if (left.cluster != right.cluster
            || left.cluster_secret != right.cluster_secret
            || left.compression != right.compression
            || left.priority.value != right.priority.value
            || left.proto_send_chunked != right.proto_send_chunked
            || left.proto_recv_chunked != right.proto_recv_chunked
            || left.quota_key != right.quota_key)
            return true;
    }
    return false;
}

}

void DistributedAsyncInsertDirectoryQueue::refreshPoolIfClustersChanged()
{
    std::lock_guard refresh_lock{refresh_mutex};

    /// Sample the version before the topology: an `ALTER CLUSTER` between the two then leaves the recorded
    /// version behind the addresses, and the next call refreshes the pool again. Recording it afterwards could
    /// store the new version with the old addresses, after which every call would skip the refresh.
    const auto current_clusters_version = storage.getContext()->getClustersVersion();
    if (current_clusters_version <= clusters_version)
        return;

    /// One cluster object for the addresses and the pool. A later `getCluster` could already be the next
    /// `ALTER CLUSTER` and would lend that generation's pool to this generation's addresses.
    /// A dropped cluster has no new topology: the files already queued keep the pool they have. The version
    /// is not recorded, so a cluster created again under the same name is picked up.
    const auto cluster = storage.tryGetCluster();
    if (!cluster)
        return;

    auto new_addresses = storage.parseAddresses(name, *cluster);

    /// The shard or the replica of this directory is no longer in the cluster (e.g. `ALTER CLUSTER` or a config
    /// reload removed it). There is no new endpoint for the files already queued, so they keep the pool they have,
    /// as for a dropped cluster: a pool with no nested pools could never send them. If the shard or the replica is
    /// added back, the clusters version changes again, and the pool is refreshed then.
    if (new_addresses.empty())
    {
        clusters_version = current_clusters_version;
        return;
    }

    if (addressesChanged(addresses, new_addresses))
    {
        /// Build the replacement pool before publishing the addresses. If `createPool` throws, neither changes,
        /// and the next call retries.
        auto new_pool = createPool(new_addresses, *cluster, storage);
        addresses = std::move(new_addresses);
        std::lock_guard pool_lock{pool_mutex};
        pool = std::move(new_pool);
    }
    clusters_version = current_clusters_version;
}

ConnectionPoolWithFailoverPtr DistributedAsyncInsertDirectoryQueue::getPool()
{
    refreshPoolIfClustersChanged();
    std::lock_guard lock{pool_mutex};
    return pool;
}

void DistributedAsyncInsertDirectoryQueue::flushAllData(const SettingsChanges & settings_changes)
{
    if (pending_files.isFinished())
        return;

    std::lock_guard lock{mutex};
    if (!hasPendingFiles())
        return;
    processFiles(/*force=*/true, settings_changes);
}

void DistributedAsyncInsertDirectoryQueue::shutdownAndDropAllData()
{
    if (!pending_files.isFinished())
    {
        pending_files.clearAndFinish();
        task_handle->deactivate();
    }

    auto dir_sync_guard = getDirectorySyncGuard(relative_path);
    fs::remove_all(pathFromString(path));
}

void DistributedAsyncInsertDirectoryQueue::shutdownWithoutFlush()
{
    /// It's incompatible with should_batch_inserts
    /// because processFilesWithBatching may push to the queue after shutdown
    chassert(!should_batch_inserts);
    pending_files.finish();
    task_handle->deactivate();
}

std::chrono::milliseconds DistributedAsyncInsertDirectoryQueue::calculateSleepTime(
    std::chrono::milliseconds default_sleep_time,
    std::chrono::milliseconds max_sleep_time,
    size_t error_count)
{
    if (default_sleep_time.count() <= 0)
        return std::min(default_sleep_time, max_sleep_time);

    const UInt64 q = doubleToUInt64(std::exp2(error_count));
    /// Clamp before multiplying: default_sleep_time * q can overflow for large error_count.
    if (q > static_cast<UInt64>(max_sleep_time.count() / default_sleep_time.count()))
        return max_sleep_time;

    return std::min(std::chrono::milliseconds(default_sleep_time.count() * static_cast<Int64>(q)), max_sleep_time);
}

void DistributedAsyncInsertDirectoryQueue::updateSleepTime()
{
    size_t error_count = 0;
    {
        std::lock_guard status_lock(status_mutex);
        error_count = status.error_count;
    }
    sleep_time = calculateSleepTime(default_sleep_time, max_sleep_time, error_count);
}


void DistributedAsyncInsertDirectoryQueue::run()
{
    constexpr const std::chrono::minutes decrease_error_count_period{5};

    std::lock_guard lock{mutex};

    bool do_sleep = false;
    bool had_error = false;
    while (!pending_files.isFinished())
    {
        do_sleep = true;

        if (!hasPendingFiles())
            break;

        if (!monitor_blocker.isCancelled())
        {
            try
            {
                processFiles(/*force=*/false);
                /// No errors while processing existing files.
                /// Let's see maybe there are more files to process.
                do_sleep = false;
            }
            catch (...)
            {
                tryLogCurrentException(getLoggerName().data());
                had_error = true;
                do_sleep = true;
            }
        }
        else
            LOG_TEST(LogFrequencyLimiter(log, 30), "Skipping send data over distributed table.");

        if (do_sleep)
            break;
    }

    /// Decay error_count on a non-failing, unblocked run so the backoff relaxes after recovery.
    /// Skip on error (keep growing during an outage) and while sends are stopped (preserve backoff).
    if (!had_error && !monitor_blocker.isCancelled())
    {
        const auto now = std::chrono::system_clock::now();
        std::lock_guard status_lock(status_mutex);
        if (now - last_decrease_time > decrease_error_count_period)
        {
            status.error_count /= 2;
            last_decrease_time = now;
        }
    }

    /// Recompute the backoff here, the only place sleep_time is used, so it tracks error_count up and down.
    if (!pending_files.isFinished() && do_sleep)
    {
        updateSleepTime();
        task_handle->scheduleAfter(sleep_time.count());
    }
}


ConnectionPoolWithFailoverPtr DistributedAsyncInsertDirectoryQueue::createPool(
    const Cluster::Addresses & addresses, const Cluster & cluster, const StorageDistributed & storage)
{
    const auto & shards_info = cluster.getShardsInfo();
    const auto & shards_addresses = cluster.getShardsAddresses();

    const auto pool_factory = [&] (const Cluster::Address & address) -> ConnectionPoolPtr
    {
        /// The cluster snapshot is already fixed. An `ALTER CLUSTER` while this is paused must not
        /// make the queue store that snapshot's addresses and another generation's pool.
        FailPointInjection::pauseFailPoint(FailPoints::distributed_async_insert_queue_pause_in_create_pool);

        /// Existing connections pool have a higher priority.
        for (size_t shard_index = 0; shard_index < shards_info.size(); ++shard_index)
        {
            const Cluster::Addresses & replicas_addresses = shards_addresses[shard_index];

            for (size_t replica_index = 0; replica_index < replicas_addresses.size(); ++replica_index)
            {
                const Cluster::Address & replica_address = replicas_addresses[replica_index];

                if (address.user == replica_address.user &&
                    address.password == replica_address.password &&
                    address.host_name == replica_address.host_name &&
                    address.port == replica_address.port &&
                    address.default_database == replica_address.default_database &&
                    address.secure == replica_address.secure &&
                    address.bind_host == replica_address.bind_host &&
                    address.cluster == replica_address.cluster &&
                    address.cluster_secret == replica_address.cluster_secret &&
                    address.compression == replica_address.compression &&
                    address.priority.value == replica_address.priority.value &&
                    address.proto_send_chunked == replica_address.proto_send_chunked &&
                    address.proto_recv_chunked == replica_address.proto_recv_chunked &&
                    address.quota_key == replica_address.quota_key)
                {
                    return shards_info[shard_index].per_replica_pools[replica_index];
                }
            }
        }

        return std::make_shared<ConnectionPool>(
            1, /* max_connections */
            address.host_name,
            address.port,
            address.default_database,
            address.user,
            address.password,
            address.proto_send_chunked,
            address.proto_recv_chunked,
            address.quota_key,
            address.cluster,
            address.cluster_secret,
            storage.getName() + '_' + address.user, /* client */
            Protocol::Compression::Enable,
            address.secure,
            address.bind_host);
    };

    auto pools = createPoolsForAddresses(addresses, pool_factory, storage.log);

    const auto & settings = storage.getContext()->getSettingsRef();
    return std::make_shared<ConnectionPoolWithFailover>(
        std::move(pools),
        settings[Setting::load_balancing],
        settings[Setting::distributed_replica_error_half_life].totalSeconds(),
        settings[Setting::distributed_replica_error_cap]);
}

bool DistributedAsyncInsertDirectoryQueue::hasPendingFiles() const
{
    return fs::exists(pathFromString(current_batch_file_path)) || !current_file.empty() || !pending_files.empty();
}

void DistributedAsyncInsertDirectoryQueue::initializeFilesFromDisk()
{
    /// NOTE: This method does not requires to hold status_mutex (because this
    /// object is not in the list that the caller may iterate over), hence, no
    /// TSA annotations in the header file.

    fs::directory_iterator end;

    /// Initialize pending files
    {
        size_t bytes_count = 0;

        for (fs::directory_iterator it{pathFromString(path)}; it != end; ++it)
        {
            const auto & file_path = it->path();
            const String base_name = pathToGenericString(file_path.stem());
            if (!it->is_directory() && startsWith(pathToGenericString(file_path.extension()), ".bin") && parse<UInt64>(base_name))
            {
                if (!pending_files.push(pathToGenericString(fs::absolute(file_path))))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot schedule a file '{}'", pathToGenericString(file_path));
                bytes_count += fs::file_size(file_path);
            }
            else if (base_name != "tmp" && base_name != "broken")
            {
                /// It is OK to log current_batch.txt here too (useful for debugging).
                LOG_WARNING(log, "Unexpected file {} in {}", pathToGenericString(file_path), path);
            }
        }

        LOG_TRACE(log, "Files set to {}", pending_files.size());
        LOG_TRACE(log, "Bytes set to {}", bytes_count);

        metric_pending_bytes.changeTo(bytes_count);
        metric_pending_files.changeTo(pending_files.size());
        status.files_count = pending_files.size();
        status.bytes_count = bytes_count;
    }

    /// Initialize broken files
    {
        size_t broken_bytes_count = 0;
        size_t broken_files = 0;

        for (fs::directory_iterator it{pathFromString(broken_path)}; it != end; ++it)
        {
            const auto & file_path = it->path();
            if (!it->is_directory() && startsWith(pathToGenericString(file_path.extension()), ".bin") && parse<UInt64>(pathToGenericString(file_path.stem())))
            {
                broken_bytes_count += fs::file_size(file_path);
                broken_files++;
            }
            else
                LOG_WARNING(log, "Unexpected file {} in {}", pathToGenericString(file_path), broken_path);
        }

        LOG_TRACE(log, "Broken files set to {}", broken_files);
        LOG_TRACE(log, "Broken bytes set to {}", broken_bytes_count);

        metric_broken_files.changeTo(broken_files);
        metric_broken_bytes.changeTo(broken_bytes_count);
        status.broken_files_count = broken_files;
        status.broken_bytes_count = broken_bytes_count;
    }
}

std::string DistributedAsyncInsertDirectoryQueue::getFailedAttemptsKey(const std::string & file_path)
{
    /// The same file may be referenced by different paths (e.g. the paths restored from `current_batch.txt`
    /// contain a double slash), but its name is unique within the directory of the queue.
    return pathToGenericString(pathFromString(file_path).filename());
}

bool DistributedAsyncInsertDirectoryQueue::registerFailedAttempt(const std::string & file_path)
{
    if (max_retries == 0)
        return false;

    size_t failed_attempts = 0;
    {
        std::lock_guard status_lock(status_mutex);
        auto & attempts = failed_attempts_per_file[getFailedAttemptsKey(file_path)];
        ++attempts;
        failed_attempts = attempts;
    }

    if (failed_attempts < max_retries)
    {
        LOG_INFO(log, "Failed to send `{}` (attempt {} of {})", file_path, failed_attempts, max_retries);
        return false;
    }

    LOG_ERROR(log, "Failed to send `{}` {} times, reaching `background_insert_max_retries`, it will be marked as broken", file_path, failed_attempts);
    return true;
}

void DistributedAsyncInsertDirectoryQueue::processFiles(bool force, const SettingsChanges & settings_changes)
try
{
    if (should_batch_inserts)
        processFilesWithBatching(force, settings_changes);
    else
    {
        /// Process unprocessed file.
        if (!current_file.empty())
            processFile(current_file, settings_changes);

        while ((force || !monitor_blocker.isCancelled()) && !pending_files.isFinished() && pending_files.tryPop(current_file))
            processFile(current_file, settings_changes);
    }

    std::lock_guard status_lock(status_mutex);
    status.last_exception = std::exception_ptr{};
}
catch (...)
{
    ProfileEvents::increment(ProfileEvents::DistributedAsyncInsertionFailures);

    std::lock_guard status_lock(status_mutex);

    ++status.error_count;
    status.last_exception = std::current_exception();
    status.last_exception_time = std::chrono::system_clock::now();

    throw;
}

void DistributedAsyncInsertDirectoryQueue::processFile(std::string & file_path, const SettingsChanges & settings_changes)
{
    OpenTelemetry::TracingContextHolderPtr thread_trace_context;

    Stopwatch watch;
    try
    {
        CurrentMetrics::Increment metric_increment{CurrentMetrics::DistributedSend};

        ReadBufferFromFile in(file_path);
        const auto & distributed_header = DistributedAsyncInsertHeader::read(in, log);
        thread_trace_context = distributed_header.createTracingContextHolder(
            __PRETTY_FUNCTION__,
            storage.getContext()->getOpenTelemetrySpanLog());

        Settings insert_settings = *distributed_header.insert_settings;
        insert_settings.applyChanges(settings_changes);

        auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(insert_settings);
        const auto current_pool = getPool();
        auto results = current_pool->getManyCheckedForInsert(timeouts, insert_settings, PoolMode::GET_ONE, storage.remote_storage.getQualifiedName());
        auto result = current_pool->getValidTryResult(results, insert_settings[Setting::distributed_insert_skip_read_only_replicas]);
        auto connection = std::move(result.entry);

        LOG_DEBUG(log, "Sending `{}` to {} ({} rows, {} bytes)",
            file_path,
            connection->getDescription(),
            formatReadableQuantity(distributed_header.rows),
            formatReadableSizeWithBinarySuffix(distributed_header.bytes));

        RemoteInserter remote{*connection, timeouts,
            distributed_header.insert_query,
            insert_settings,
            distributed_header.client_info};
        remote.initialize();

        bool compression_expected = connection->getCompression() == Protocol::Compression::Enable;
        writeRemoteConvert(
            distributed_header, remote, compression_expected, in, insert_settings, storage.getContext(), log);
        remote.onFinish();
    }
    catch (Exception & e)
    {
        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute(std::current_exception());

        e.addMessage(fmt::format("While sending {}", file_path));
        if (isDistributedSendBroken(e.code(), e.isRemoteException()) || registerFailedAttempt(file_path))
        {
            markAsBroken(file_path);
            file_path.clear();
        }
        throw;
    }
    catch (...)
    {
        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute(std::current_exception());

        throw;
    }

    auto dir_sync_guard = getDirectorySyncGuard(relative_path);
    markAsSend(file_path);
    LOG_TRACE(log, "Finished processing `{}` (took {} ms)", file_path, watch.elapsedMilliseconds());
    file_path.clear();
}

struct DistributedAsyncInsertDirectoryQueue::BatchHeader
{
    Settings settings;
    String query;
    ClientInfo client_info;
    Block header;

    BatchHeader(Settings settings_, String query_, ClientInfo client_info_, Block header_)
        : settings(std::move(settings_))
        , query(std::move(query_))
        , client_info(std::move(client_info_))
        , header(std::move(header_))
    {
    }

    bool operator==(const BatchHeader & other) const
    {
        /// The whole batch is sent with the `ClientInfo` of its first file, so files that the shard would
        /// authenticate differently must never be merged into one batch.
        return std::tie(settings, query, client_info.query_kind, client_info.client_agent, client_info.is_internal) ==
               std::tie(other.settings, other.query, other.client_info.query_kind, other.client_info.client_agent, other.client_info.is_internal) &&
               getRemoteAuthenticationIdentity(client_info) == getRemoteAuthenticationIdentity(other.client_info) &&
               blocksHaveEqualStructure(header, other.header);
    }

    struct Hash
    {
        size_t operator()(const BatchHeader & batch_header) const
        {
            SipHash hash_state;
            hash_state.update(batch_header.query.data(), batch_header.query.size());
            const auto [initial_user, initial_host] = getRemoteAuthenticationIdentity(batch_header.client_info);
            hash_state.update(initial_user.data(), initial_user.size());
            hash_state.update(initial_host.data(), initial_host.size());
            hash_state.update(batch_header.client_info.client_agent.data(), batch_header.client_info.client_agent.size());
            hash_state.update(batch_header.client_info.is_internal);
            batch_header.header.updateHash(hash_state);
            return hash_state.get64();
        }
    };
};

bool DistributedAsyncInsertDirectoryQueue::addFileAndSchedule(const std::string & file_path, size_t file_size, size_t ms)
{
    std::string absolute_file_path = pathToGenericString(fs::absolute(pathFromString(file_path)));

    /// Count the file before it is pushed: the background task can send it and uncount it in `markAsSend`
    /// as soon as it is in the queue, which would take the counters below zero for a while.
    {
        std::lock_guard lock(status_mutex);
        metric_pending_files.add();
        metric_pending_bytes.add(file_size);
        status.bytes_count += file_size;
        ++status.files_count;
    }

    /// Uncount the file if it does not get into the queue: either the queue is finished, or `push` throws.
    scope_guard uncount_file([&]
    {
        std::lock_guard lock(status_mutex);
        metric_pending_files.sub();
        metric_pending_bytes.sub(file_size);
        status.bytes_count -= file_size;
        --status.files_count;
    });

    if (!pending_files.push(std::move(absolute_file_path)))
    {
        LOG_DEBUG(log, "File {} had not been scheduled, since the table had been detached", file_path);
        return false;
    }
    uncount_file.release();

    return task_handle->scheduleAfter(ms, false);
}

DistributedAsyncInsertDirectoryQueue::Status DistributedAsyncInsertDirectoryQueue::getStatus()
{
    std::lock_guard status_lock(status_mutex);
    Status current_status{status, path, monitor_blocker.isCancelled()};
    return current_status;
}

void DistributedAsyncInsertDirectoryQueue::processFilesWithBatching(bool force, const SettingsChanges & settings_changes)
{
    /// Possibly, we failed to send a batch on the previous iteration. Try to send exactly the same batch.
    if (fs::exists(pathFromString(current_batch_file_path)))
    {
        LOG_DEBUG(log, "Restoring the batch");

        DistributedAsyncInsertBatch batch(*this);
        if (batch.recoverBatch())
            batch.send(settings_changes, /*update_current_batch=*/ false);

        /// Remove the batch info unconditionally since it is either valid and sent or broken and should be re-created from scratch.
        auto dir_sync_guard = getDirectorySyncGuard(relative_path);
        fs::remove(pathFromString(current_batch_file_path));
    }

    std::unordered_map<BatchHeader, DistributedAsyncInsertBatch, BatchHeader::Hash> header_to_batch;

    std::string file_path;

    try
    {
        while ((force || !monitor_blocker.isCancelled()) && !pending_files.isFinished() && pending_files.tryPop(file_path))
        {
            if (!fs::exists(pathFromString(file_path)))
            {
                LOG_WARNING(log, "File {} does not exist, likely due to current_batch.txt processing", file_path);
                continue;
            }

            size_t total_rows = 0;
            size_t total_bytes = 0;
            Block header;
            DistributedAsyncInsertHeader distributed_header;
            try
            {
                /// Determine metadata of the current file and check if it is not broken.
                ReadBufferFromFile in{file_path};
                distributed_header = DistributedAsyncInsertHeader::read(in, log);

                if (distributed_header.rows)
                {
                    total_rows += distributed_header.rows;
                    total_bytes += distributed_header.bytes;
                }

                if (!distributed_header.block_header.empty())
                    header = distributed_header.block_header;

                if (!total_rows || header.empty())
                {
                    LOG_DEBUG(log, "Processing batch {} with old format (no header/rows)", in.getFileName());

                    CompressedReadBuffer decompressing_in(in);
                    NativeReader block_in(decompressing_in, distributed_header.revision);

                    for (Block block = block_in.read(); !block.empty(); block = block_in.read())
                    {
                        total_rows += block.rows();
                        total_bytes += block.bytes();

                        if (header.empty())
                            header = block.cloneEmpty();
                    }
                }
            }
            catch (const Exception & e)
            {
                if (isDistributedSendBroken(e.code(), e.isRemoteException()))
                {
                    markAsBroken(file_path);
                    tryLogCurrentException(log, "File is marked broken due to");
                    continue;
                }
                throw;
            }

            BatchHeader batch_header(
                std::move(*distributed_header.insert_settings),
                std::move(distributed_header.insert_query),
                std::move(distributed_header.client_info),
                std::move(header)
            );
            DistributedAsyncInsertBatch & batch = header_to_batch.try_emplace(batch_header, *this).first->second;

            batch.files.push_back(file_path);
            batch.total_rows += total_rows;
            batch.total_bytes += total_bytes;

            if (batch.isEnoughSize())
                batch.send(settings_changes, /*update_current_batch=*/ true);
        }

        for (auto & kv : header_to_batch)
        {
            DistributedAsyncInsertBatch & batch = kv.second;
            batch.send(settings_changes, /*update_current_batch=*/ true);
        }
    }
    catch (...)
    {
        /// Revert uncommitted files.
        for (const auto & [_, batch] : header_to_batch)
        {
            for (const auto & file : batch.files)
            {
                if (!pending_files.pushFront(file))
                    LOG_DEBUG(log, "File {} had not been scheduled, since the table had been detached", file);
            }
        }
        /// Rethrow exception
        throw;
    }

    {
        auto dir_sync_guard = getDirectorySyncGuard(relative_path);

        /// current_batch.txt will not exist if there was no send
        /// (this is the case when all batches that was pending has been marked as pending)
        if (fs::exists(pathFromString(current_batch_file_path)))
            fs::remove(pathFromString(current_batch_file_path));
    }
}

void DistributedAsyncInsertDirectoryQueue::markAsBroken(const std::string & file_path)
{
    const String & broken_file_path = pathToGenericString(pathFromString(broken_path) / pathFromString(file_path).filename());

    auto dir_sync_guard = getDirectorySyncGuard(relative_path);
    auto broken_dir_sync_guard = getDirectorySyncGuard(broken_relative_path);

    {
        std::lock_guard status_lock(status_mutex);

        size_t file_size = fs::file_size(pathFromString(file_path));

        --status.files_count;
        status.bytes_count -= file_size;
        metric_pending_files.sub();
        metric_pending_bytes.sub(file_size);
        failed_attempts_per_file.erase(getFailedAttemptsKey(file_path));

        ++status.broken_files_count;
        status.broken_bytes_count += file_size;

        metric_broken_files.add();
        metric_broken_bytes.add(file_size);
    }

    fs::rename(pathFromString(file_path), pathFromString(broken_file_path));
    LOG_ERROR(log, "Renamed `{}` to `{}`", file_path, broken_file_path);
}

void DistributedAsyncInsertDirectoryQueue::markAsSend(const std::string & file_path)
{
    size_t file_size = fs::file_size(pathFromString(file_path));

    {
        std::lock_guard status_lock(status_mutex);
        metric_pending_files.sub();
        metric_pending_bytes.sub(file_size);
        --status.files_count;
        status.bytes_count -= file_size;
        failed_attempts_per_file.erase(getFailedAttemptsKey(file_path));
    }

    fs::remove(pathFromString(file_path));
}

SyncGuardPtr DistributedAsyncInsertDirectoryQueue::getDirectorySyncGuard(const std::string & dir_path)
{
    if (dir_fsync)
        return disk->getDirectorySyncGuard(dir_path);
    return nullptr;
}

std::string DistributedAsyncInsertDirectoryQueue::getLoggerName() const
{
    return storage.getStorageID().getFullTableName() + ".DistributedInsertQueue." + disk->getName();
}

void DistributedAsyncInsertDirectoryQueue::updatePath(const std::string & new_relative_path)
{
    task_handle->deactivate();
    std::lock_guard lock{mutex};

    {
        std::lock_guard status_lock(status_mutex);
        relative_path = new_relative_path;
        path = pathToGenericString(pathFromString(disk->getPath()) / pathFromString(relative_path) / "");
    }
    current_batch_file_path = path + "current_batch.txt";

    task_handle->activateAndSchedule();
}

}
