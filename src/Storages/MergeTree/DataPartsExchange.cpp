#include <base/pathToString.h>
#include <Storages/MergeTree/DataPartsExchange.h>

#include "config.h"

#include <Disks/IO/createReadBufferFromFileBase.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/createVolume.h>
#include <Formats/NativeWriter.h>
#include <IO/HTTPCommon.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromEncryptedFile.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/S3Common.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>
#include <Storages/MergeTree/ReplicatedFetchList.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <boost/algorithm/string/join.hpp>
#include <Poco/Net/HTTPRequest.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/filesystemHelpers.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/randomDelay.h>
#include <Common/thread_local_rng.h>
#include <Core/UUID.h>
#include <base/errnoToString.h>
#include <base/sleep.h>

#include <fcntl.h>
#include <optional>

namespace fs = std::filesystem;

namespace CurrentMetrics
{
    extern const Metric ReplicatedSend;
    extern const Metric ReplicatedFetch;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool enable_the_endpoint_id_with_zookeeper_name_prefix;
    extern const MergeTreeSettingsBool fsync_part_directory;
    extern const MergeTreeSettingsUInt64 min_compressed_bytes_to_fsync_after_fetch;
    extern const MergeTreeSettingsUInt64 min_compressed_bytes_to_drop_page_cache_after_fetch;
}

namespace FailPoints
{
    extern const char replicated_sends_sleep_before_file_send[];
}

namespace ErrorCodes
{
    extern const int NO_SUCH_DATA_PART;
    extern const int ABORTED;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INSECURE_PATH;
    extern const int LOGICAL_ERROR;
    extern const int S3_ERROR;
    extern const int ZERO_COPY_REPLICATION_ERROR;
}

namespace DataPartsExchange
{

namespace
{

constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE = 1;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE_AND_TTL_INFOS = 2;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_TYPE = 3;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_DEFAULT_COMPRESSION = 4;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_UUID = 5;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_ZERO_COPY = 6;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_PARTS_PROJECTION = 7;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_METADATA_VERSION = 8;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_COLUMNS_SUBSTREAMS = 9;
constexpr auto REPLICATION_PROTOCOL_VERSION_WITH_INVALIDATED_SYSTEM_COLUMNS = 10;

std::string getEndpointId(const std::string & node_id)
{
    return "DataPartsExchange:" + node_id;
}

/// Returns the descriptor of a written file if the file can be dropped from the OS page cache.
/// A file on a remote disk is not in the page cache. A file on an encrypted disk is written through a
/// decorator, so the descriptor is taken from the underlying file.
std::optional<int> getDescriptorToDropPageCache([[maybe_unused]] WriteBufferFromFileBase & file)
{
#if defined(POSIX_FADV_DONTNEED)
    WriteBuffer * buffer = &file;
#if USE_SSL
    if (auto * encrypted = dynamic_cast<WriteBufferFromEncryptedFile *>(buffer))
        buffer = encrypted->getNestedBuffer();
#endif
    if (const auto * file_with_descriptor = dynamic_cast<const WriteBufferFromFileDescriptor *>(buffer))
        return file_with_descriptor->getFD();
#endif
    return {};
}

/// Returns the path of the local file which is written by the buffer from `getDescriptorToDropPageCache`.
String getLocalFileName(WriteBufferFromFileBase & file)
{
#if USE_SSL
    if (auto * encrypted = dynamic_cast<WriteBufferFromEncryptedFile *>(&file))
        return assert_cast<WriteBufferFromFileBase &>(*encrypted->getNestedBuffer()).getFileName();
#endif
    return file.getFileName();
}

/// Drops a written and synced file from the OS page cache. It is only advice, so a failure is not an error.
void dropPageCache([[maybe_unused]] int fd, [[maybe_unused]] const String & file_name, [[maybe_unused]] LoggerPtr log)
{
#if defined(POSIX_FADV_DONTNEED)
    /// Unlike most functions, it returns the error number instead of setting errno.
    if (int res = posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED); res != 0)
        LOG_WARNING(log, "Cannot drop file {} from the page cache: {}", file_name, errnoToString(res));
#endif
}

/// Drops a local file, which was already synced, from the OS page cache again after it was read back.
void dropPageCache([[maybe_unused]] const String & file_name, [[maybe_unused]] LoggerPtr log)
{
#if defined(POSIX_FADV_DONTNEED)
    int fd = ::open(file_name.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0)
    {
        LOG_WARNING(log, "Cannot open file {} to drop it from the page cache: {}", file_name, errnoToString(errno));
        return;
    }
    SCOPE_EXIT({ [[maybe_unused]] int err = ::close(fd); });
    dropPageCache(fd, file_name, log);
#endif
}

/// Simple functor for tracking fetch progress in system.replicated_fetches table.
struct ReplicatedFetchReadCallback
{
    ReplicatedFetchList::Entry & replicated_fetch_entry;

    explicit ReplicatedFetchReadCallback(ReplicatedFetchList::Entry & replicated_fetch_entry_)
        : replicated_fetch_entry(replicated_fetch_entry_)
    {}

    void operator() (size_t bytes_count)
    {
        /// The entry is cancelled on server shutdown - there is no point in finishing
        /// the download, its result would be discarded anyway.
        if (replicated_fetch_entry->is_cancelled)
            throw Exception(ErrorCodes::ABORTED,
                "Fetching of part {} was cancelled", replicated_fetch_entry->result_part_name);

        replicated_fetch_entry->bytes_read_compressed.store(bytes_count, std::memory_order_relaxed);

        /// It's possible when we fetch part from very old clickhouse version
        /// which doesn't send total size.
        if (replicated_fetch_entry->total_size_bytes_compressed != 0)
        {
            replicated_fetch_entry->progress.store(
                    static_cast<double>(bytes_count) / static_cast<double>(replicated_fetch_entry->total_size_bytes_compressed),
                    std::memory_order_relaxed);
        }
    }
};

/// Validate a projection name from an untrusted replica before it is used to build a path.
/// It becomes a single directory component ("<name>.proj"), so it must be non-empty and contain
/// no '/'. Standalone "." and ".." are safe here ("..proj"/"...proj" are single components).
bool isProjectionNameSafe(const std::string & projection_name)
{
    return !projection_name.empty()
        && !projection_name.contains('/');
}

}


Service::Service(StorageReplicatedMergeTree & data_)
    : data(data_)
    , log(getLogger(data.getStorageID().getNameForLogs() + " (Replicated PartsService)"))
{}

std::string Service::getId(const std::string & node_id) const
{
    return getEndpointId(node_id);
}

void Service::processQuery(const String &, const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response)
{
    // nothing to read from body
    body.reset();

    int client_protocol_version = parse<int>(params.get("client_protocol_version", "0"));

    String part_name = params.get("part");

    const auto data_settings = data.getSettings();

    /// Validation of the input that may come from malicious replica.
    MergeTreePartInfo::fromPartName(part_name, data.format_version);

    /// We pretend to work as older server version, to be sure that client will correctly process our version
    response.addCookie({"server_protocol_version", toString(std::min(client_protocol_version, REPLICATION_PROTOCOL_VERSION_WITH_INVALIDATED_SYSTEM_COLUMNS))});

    LOG_TRACE(log, "Sending part {}", part_name);

    static const auto test_delay = data.getContext()->getConfigRefSlow().getUInt64("test.data_parts_exchange.delay_before_sending_part_ms", 0);
    if (test_delay)
        randomDelayForMaxMilliseconds(test_delay, log, "DataPartsExchange: Before sending part");

    MergeTreeData::DataPartPtr part;

    auto report_broken_part = [&]()
    {
        if (part)
            data.reportBrokenPart(part);
        else
            LOG_TRACE(log, "Part {} was not found, do not report it as broken", part_name);
    };

    try
    {
        part = findPart(part_name);

        CurrentMetrics::Increment metric_increment{CurrentMetrics::ReplicatedSend};

        if (client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE)
            writeBinary(part->checksums.getTotalSizeOnDisk(), out);

        if (client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE_AND_TTL_INFOS)
        {
            WriteBufferFromOwnString ttl_infos_buffer;
            part->ttl_infos.write(ttl_infos_buffer);
            writeBinary(ttl_infos_buffer.str(), out);
        }

        if (client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_TYPE)
            writeStringBinary(part->getType().toString(), out);

        if (client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_UUID)
            writeUUIDText(part->uuid, out);

        String remote_fs_metadata = parse<String>(params.get("remote_fs_metadata", ""));

        /// Tokenize capabilities from remote_fs_metadata
        /// E.g. remote_fs_metadata = "local, s3_plain, web" --> capabilities = ["local", "s3_plain", "web"]
        Strings capabilities;
        const String delimiter(", ");
        size_t pos_start = 0;
        size_t pos_end = 0;
        while ((pos_end = remote_fs_metadata.find(delimiter, pos_start)) != std::string::npos)
        {
            const String token = remote_fs_metadata.substr(pos_start, pos_end - pos_start);
            pos_start = pos_end + delimiter.size();
            capabilities.push_back(token);
        }
        capabilities.push_back(remote_fs_metadata.substr(pos_start));

        bool send_projections = client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_PROJECTION;

        if (send_projections)
        {
            const auto & projections = part->getProjectionParts();
            writeBinary(projections.size(), out);
        }

        if ((*data_settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] &&
            client_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_ZERO_COPY)
        {
            auto disk_type = part->getDataPartStorage().getDiskType();
            if (part->getDataPartStorage().supportZeroCopyReplication() && std::find(capabilities.begin(), capabilities.end(), disk_type) != capabilities.end())
            {
                /// Send metadata if the receiver's capabilities covers the source disk type.
                response.addCookie({"remote_fs_metadata", disk_type});
                sendPartFromDisk(part, out, client_protocol_version, true, send_projections);
                return;
            }
        }

        sendPartFromDisk(part, out, client_protocol_version, false, send_projections);
        data.addLastSentPart(part->info);
    }
    catch (...)
    {
        if (!isRetryableException(std::current_exception()))
            report_broken_part();
        throw;
    }
}


MergeTreeData::DataPart::Checksums Service::sendPartFromDisk(
    const MergeTreeData::DataPartPtr & part,
    WriteBuffer & out,
    int client_protocol_version,
    bool from_remote_disk,
    bool send_projections)
{
    NameSet files_to_replicate;
    auto file_names_without_checksums = part->getFileNamesWithoutChecksums();

    for (const auto & [name, _] : part->checksums.files)
    {
        if (endsWith(name, ".proj"))
            continue;

        files_to_replicate.insert(name);
    }

    for (const auto & name : file_names_without_checksums)
    {
        if (client_protocol_version < REPLICATION_PROTOCOL_VERSION_WITH_PARTS_DEFAULT_COMPRESSION
            && name == IMergeTreeDataPart::DEFAULT_COMPRESSION_CODEC_FILE_NAME)
            continue;

        if (client_protocol_version < REPLICATION_PROTOCOL_VERSION_WITH_METADATA_VERSION
            && name == IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
            continue;

        if (client_protocol_version < REPLICATION_PROTOCOL_VERSION_WITH_COLUMNS_SUBSTREAMS
            && name == IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME)
            continue;

        if (client_protocol_version < REPLICATION_PROTOCOL_VERSION_WITH_INVALIDATED_SYSTEM_COLUMNS
            && name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME)
            continue;

        files_to_replicate.insert(name);
    }

    auto data_part_storage = part->getDataPartStoragePtr();
    IDataPartStorage::ReplicatedFilesDescription replicated_description;

    if (from_remote_disk)
    {
        replicated_description = data_part_storage->getReplicatedFilesDescriptionForRemoteDisk(files_to_replicate);
        if (!part->isProjectionPart())
            writeStringBinary(replicated_description.unique_id, out);
    }
    else
    {
        replicated_description = data_part_storage->getReplicatedFilesDescription(files_to_replicate);
    }

    MergeTreeData::DataPart::Checksums data_checksums;
    for (const auto & [name, projection] : part->getProjectionParts())
    {
        if (send_projections)
        {
            writeStringBinary(name, out);
            MergeTreeData::DataPart::Checksums projection_checksum = sendPartFromDisk(projection, out, client_protocol_version, from_remote_disk, false);
            data_checksums.addFile(name + ".proj", projection_checksum.getTotalSizeOnDisk(), projection_checksum.getTotalChecksumUInt128());
        }
        else if (part->checksums.has(name + ".proj"))
        {
            // We don't send this projection, just add out checksum to bypass the following check
            const auto & our_checksum = part->checksums.files.find(name + ".proj")->second;
            data_checksums.addFile(name + ".proj", our_checksum.file_size, our_checksum.file_hash);
        }
    }

    /// Handle unknown projections: .proj entries in part->checksums that are
    /// not in getProjectionParts() (e.g. a projection was dropped while the
    /// part was detached, then re-attached).  Copy their stored checksums to
    /// data_checksums so that checkEqual below does not fail.
    for (const auto & [name, checksum] : part->checksums.files)
    {
        if (name.ends_with(".proj") && !data_checksums.has(name))
            data_checksums.addFile(name, checksum.file_size, checksum.file_hash);
    }

    writeBinary(replicated_description.files.size(), out);
    for (const auto & [file_name, desc] : replicated_description.files)
    {
        /// The flush makes the send observable by the receiver: without it, small (e.g. zero-copy
        /// metadata) files accumulate in `out` and are sent in one piece at the end, and the sleeps
        /// would just delay that single send instead of simulating a slow streaming transfer.
        fiu_do_on(FailPoints::replicated_sends_sleep_before_file_send,
        {
            out.next();
            sleepForSeconds(5);
        });

        writeStringBinary(file_name, out);
        writeBinary(desc.file_size, out);

        auto file_in = desc.input_buffer_getter();
        HashingWriteBuffer hashing_out(out);

        const auto & is_cancelled = blocker.getCounter();
        copyDataWithThrottler(*file_in, hashing_out, is_cancelled, data.getSendsThrottler());

        hashing_out.finalize();

        if (hashing_out.count() != desc.file_size)
            throw Exception(
                ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                "Unexpected size of file {}, expected {} got {}",
                pathToGenericString(fs::path(part->getDataPartStorage().getRelativePath()) / file_name),
                desc.file_size, hashing_out.count());

        writePODBinary(hashing_out.getHash(), out);

        if (!file_names_without_checksums.contains(file_name))
            data_checksums.addFile(file_name, hashing_out.count(), hashing_out.getHash());
    }

    if (!from_remote_disk && isFullPartStorage(part->getDataPartStorage()))
        part->checksums.checkEqual(data_checksums, false, part->name);

    return data_checksums;
}

static bool wait_loop(UInt32 wait_timeout_ms, const std::function<bool()> & pred)
{
    static const UInt32 loop_delay_ms = 5;

    /// this is sleep-based wait, it has to be short
    chassert(wait_timeout_ms < 2000);

    if (pred())
        return true;

    Stopwatch timer;
    sleepForMilliseconds(loop_delay_ms);
    while (!pred() && timer.elapsedMilliseconds() < wait_timeout_ms)
    {
        sleepForMilliseconds(loop_delay_ms);
    }

    return pred();
}

MergeTreeData::DataPartPtr Service::findPart(const String & name)
{
    /// It is important to include Outdated parts here because remote replicas cannot reliably
    /// determine the local state of the part, so queries for the parts in these states are completely normal.
    MergeTreeData::DataPartPtr part;

    part = data.getPartIfExists(name, {MergeTreeDataPartState::PreActive, MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});

    if (!part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No part {} in table {}", name, data.getStorageID().getNameForLogs());

    bool zero_copy_enabled = (*data.getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication];
    if (!zero_copy_enabled)
        return part;

    /// Ephemeral zero-copy lock may be lost for PreActive parts
    /// do not expose PreActive parts for zero-copy

    static const UInt32 wait_timeout_ms = 1000;
    auto pred = [&] ()
    {
        auto lock = data.readLockParts();
        return part->getState() != MergeTreeDataPartState::PreActive;
    };

    bool pred_result = wait_loop(wait_timeout_ms, pred);
    if (!pred_result)
        throw Exception(
                ErrorCodes::ABORTED,
                "Could not exchange part {} as it's in preActive state ({} ms) and it uses zero copy replication. "
                "This is expected behaviour and the client will retry fetching the part automatically.",
                name, wait_timeout_ms);

    return part;
}

Fetcher::Fetcher(StorageReplicatedMergeTree & data_)
    : data(data_)
    , log(getLogger(data.getStorageID().getNameForLogs() + " (Fetcher)"))
{}

std::pair<MergeTreeData::MutableDataPartPtr, scope_guard> Fetcher::fetchSelectedPart(
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    const String & part_name,
    const String & zookeeper_name,
    const String & replica_path,
    const String & host,
    int port,
    const ConnectionTimeouts & timeouts,
    const String & user,
    const SecretString & password,
    const String & interserver_scheme,
    ThrottlerPtr throttler,
    bool to_detached,
    const String & tmp_prefix_,
    std::optional<CurrentlySubmergingEmergingTagger> * tagger_ptr,
    bool try_zero_copy,
    DiskPtr disk)
{
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Fetching of part was cancelled");

    const auto data_settings = data.getSettings();

    if (data.canUseZeroCopyReplication() && !try_zero_copy)
        LOG_INFO(log, "Zero copy replication enabled, but trying to fetch part {} without zero copy", part_name);

    /// It should be "tmp-fetch_" and not "tmp_fetch_", because we can fetch part to detached/,
    /// but detached part name prefix should not contain underscore.
    static const String TMP_PREFIX = "tmp-fetch_";
    String tmp_prefix = tmp_prefix_.empty() ? TMP_PREFIX : tmp_prefix_;
    String part_dir = tmp_prefix + part_name;
    auto temporary_directory_lock = data.getTemporaryPartDirectoryHolder(part_dir);

    /// Validation of the input that may come from malicious replica.
    auto part_info = MergeTreePartInfo::fromPartName(part_name, data.format_version);

    String endpoint_id = getEndpointId(
            (*data_settings)[MergeTreeSetting::enable_the_endpoint_id_with_zookeeper_name_prefix] ?
        zookeeper_name + ":" + replica_path :
        replica_path);

    Poco::URI uri;
    uri.setScheme(interserver_scheme);
    uri.setHost(host);
    uri.setPort(static_cast<uint16_t>(port));
    uri.setQueryParameters(
    {
        {"endpoint",                endpoint_id},
        {"part",                    part_name},
        {"client_protocol_version", toString(REPLICATION_PROTOCOL_VERSION_WITH_INVALIDATED_SYSTEM_COLUMNS)},
        {"compress",                "false"}
    });

    if (disk)
        LOG_TRACE(log, "Will fetch to disk {} with type {}", disk->getName(), disk->getDataSourceDescription().toString());

    Strings capability;
    if (try_zero_copy && (*data_settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        if (!disk)
        {
            LOG_TRACE(log, "Trying to fetch with zero-copy replication, but disk is not provided, will try to select");
            Disks disks = data.getDisks();
            for (const auto & data_disk : disks)
            {
                LOG_TRACE(log, "Checking disk {} with type {}", data_disk->getName(), data_disk->getDataSourceDescription().toString());
                if (data_disk->supportZeroCopyReplication())
                {
                    LOG_TRACE(log, "Disk {} (with type {}) supports zero-copy replication", data_disk->getName(), data_disk->getDataSourceDescription().toString());
                    capability.push_back(data_disk->getDataSourceDescription().name());
                }
            }
        }
        else if (disk->supportZeroCopyReplication())
        {
            LOG_TRACE(log, "Trying to fetch with zero copy replication, provided disk {} with type {}", disk->getName(), disk->getDataSourceDescription().toString());
            capability.push_back(disk->getDataSourceDescription().name());
        }
    }

    if (!capability.empty())
    {
        ::sort(capability.begin(), capability.end());
        capability.erase(std::unique(capability.begin(), capability.end()), capability.end());
        const String & remote_fs_metadata = boost::algorithm::join(capability, ", ");
        uri.addQueryParameter("remote_fs_metadata", remote_fs_metadata);
    }
    else
    {
        if (data.canUseZeroCopyReplication())
            LOG_INFO(log, "Cannot select any zero-copy disk for {}", part_name);

        try_zero_copy = false;
    }

    Poco::Net::HTTPBasicCredentials creds{};
    if (!user.empty())
    {
        creds.setUsername(user);
        creds.setPassword(String(password));
    }

    ReadSettings read_settings = context->getReadSettings();
    /// Disable retries for fetches, this will be done by the engine itself.
    read_settings.http_settings.max_tries = 1;

    auto in = BuilderRWBufferFromHTTP(uri)
                  .withConnectionGroup(HTTPConnectionGroupType::HTTP)
                  .withBypassProxy(true)
                  .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
                  .withTimeouts(timeouts)
                  .withSettings(read_settings)
                  /// The buffer size determines how often `ReplicatedFetchReadCallback` observes the
                  /// cancellation of the fetch (e.g. on server shutdown): the underlying read blocks
                  /// until a whole buffer is received, and the callback runs between the refills.
                  .withBufSize(read_settings.remote_fs_settings.buffer_size)
                  /// Delay the request until the shutdown cancellation callback below is installed:
                  /// with eager initialization the constructor would perform the first blocking read
                  /// before `setNextCallback` can run.
                  .withDelayInit(true)
                  .create(creds);

    /// Make the shutdown cancellation (`ReplicatedFetchList::cancelAll`) effective from the very
    /// first read of the response body: the part header (sizes, TTL infos, part type, UUID,
    /// projection count) is read below before the fetch is registered in the list, and a sender
    /// stalled in that prefix would otherwise pin the fetch worker until the HTTP timeouts fire.
    /// The callback is replaced by `ReplicatedFetchReadCallback` after the registration.
    auto & replicated_fetch_list = data.getContext()->getReplicatedFetchList();
    in->setNextCallback([&replicated_fetch_list, part_name](size_t)
    {
        if (replicated_fetch_list.isAllCancelled())
            throw Exception(ErrorCodes::ABORTED, "Fetching of part {} was cancelled", part_name);
    });

    /// Send the request and read the first chunk of the response body. `nextImpl` runs the callback
    /// before the connection and each blocking refill, so the whole transfer is cancellable.
    /// The response is needed just below for the cookies.
    in->next();

    int server_protocol_version = parse<int>(in->getResponseCookie("server_protocol_version", "0"));
    String remote_fs_metadata = parse<String>(in->getResponseCookie("remote_fs_metadata", ""));

    DiskPtr preffered_disk = disk;

    if (!preffered_disk)
    {
        for (const auto & disk_candidate : data.getDisks())
        {
            if (disk_candidate->getDataSourceDescription().name() == remote_fs_metadata)
            {
                preffered_disk = disk_candidate;
                break;
            }
        }
    }

    ReservationPtr reservation;
    size_t sum_files_size = 0;
    if (server_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE)
    {
        readBinary(sum_files_size, *in);

        if (server_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_SIZE_AND_TTL_INFOS)
        {
            IMergeTreeDataPart::TTLInfos ttl_infos;
            String ttl_infos_string;
            readBinary(ttl_infos_string, *in);

            ReadBufferFromString ttl_infos_buffer(ttl_infos_string);
            assertString("ttl format version: 1\n", ttl_infos_buffer);
            ttl_infos.read(ttl_infos_buffer);

            if (!disk)
            {
                LOG_TEST(log, "Disk for fetch is not provided, reserving space using storage balanced reservation");
                reservation
                    = data.balancedReservation(metadata_snapshot, sum_files_size, 0, part_name, part_info, {}, tagger_ptr, &ttl_infos, true);

                if (!reservation)
                {
                    LOG_TEST(log, "Disk for fetch is not provided, reserving space using TTL rules");
                    reservation
                        = data.reserveSpacePreferringTTLRules(metadata_snapshot, sum_files_size, ttl_infos, std::time(nullptr), 0, true, preffered_disk);
                }
            }
        }
        else if (!disk)
        {
            LOG_TEST(log, "Making balanced reservation");
            reservation = data.balancedReservation(metadata_snapshot, sum_files_size, 0, part_name, part_info, {}, tagger_ptr, nullptr);
            if (!reservation)
            {
                LOG_TEST(log, "Making simple reservation");
                reservation = data.reserveSpace(sum_files_size);
            }
        }
    }
    else if (!disk)
    {
        LOG_TEST(log, "Making reservation on the largest disk");
        /// We don't know real size of part because sender server version is too old
        reservation = data.makeEmptyReservationOnLargestDisk();
    }

    if (!disk)
    {
        disk = reservation->getDisk();
        LOG_TRACE(log, "Disk for fetch is not provided, getting disk from reservation {} with type '{}'", disk->getName(), disk->getDataSourceDescription().toString());
    }
    else
    {
        LOG_TEST(log, "Disk for fetch is disk {} with type {}", disk->getName(), disk->getDataSourceDescription().toString());
    }

    bool sync = ((*data_settings)[MergeTreeSetting::min_compressed_bytes_to_fsync_after_fetch]
                    && sum_files_size >= (*data_settings)[MergeTreeSetting::min_compressed_bytes_to_fsync_after_fetch]);
    bool drop_page_cache = ((*data_settings)[MergeTreeSetting::min_compressed_bytes_to_drop_page_cache_after_fetch]
                    && sum_files_size >= (*data_settings)[MergeTreeSetting::min_compressed_bytes_to_drop_page_cache_after_fetch]);

    using PartType = MergeTreeDataPartType;
    PartType part_type = PartType::Wide;
    if (server_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_TYPE)
    {
        String part_type_str;
        readStringBinary(part_type_str, *in);
        part_type.fromString(part_type_str);
    }

    UUID part_uuid = UUIDHelpers::Nil;
    if (server_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_UUID)
        readUUIDText(part_uuid, *in);

    size_t projections = 0;
    if (server_protocol_version >= REPLICATION_PROTOCOL_VERSION_WITH_PARTS_PROJECTION)
        readBinary(projections, *in);

    /// Register the fetch before branching on `remote_fs_metadata`, so that both the regular and the
    /// zero-copy download participate in the shutdown cancellation (`ReplicatedFetchList::cancelAll`):
    /// the callback aborts the fetch with `ABORTED` on the next buffer refill after the entry is cancelled.
    auto storage_id = data.getStorageID();
    String new_part_path = pathToGenericString(fs::path(data.getFullPathOnDisk(disk)) / part_name / "");
    auto entry = replicated_fetch_list.insert(
        storage_id.getDatabaseName(), storage_id.getTableName(),
        part_info.getPartitionId(), part_name, new_part_path,
        replica_path, uri, to_detached, sum_files_size);

    in->setNextCallback(ReplicatedFetchReadCallback(*entry));

    if (!remote_fs_metadata.empty())
    {
        if (!try_zero_copy)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got unexpected 'remote_fs_metadata' cookie");
        if (std::find(capability.begin(), capability.end(), remote_fs_metadata) == capability.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got 'remote_fs_metadata' cookie {}, expect one from {}",
                            remote_fs_metadata, fmt::join(capability, ", "));
        if (server_protocol_version < REPLICATION_PROTOCOL_VERSION_WITH_PARTS_ZERO_COPY)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got 'remote_fs_metadata' cookie with old protocol version {}", server_protocol_version);

        try
        {
            auto output_buffer_getter = [](IDataPartStorage & part_storage, const auto & file_name, size_t file_size)
            {
                auto full_path = fs::path(part_storage.getFullPath()) / file_name;
                return std::make_unique<WriteBufferFromFile>(pathToGenericString(full_path), std::min<UInt64>(DBMS_DEFAULT_BUFFER_SIZE, file_size));
            };

            return std::make_pair(downloadPartToDisk(part_name, replica_path, to_detached, tmp_prefix, disk, true, *in, output_buffer_getter, projections, throttler, sync, /* drop_page_cache = */ false), std::move(temporary_directory_lock));
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::S3_ERROR && e.code() != ErrorCodes::ZERO_COPY_REPLICATION_ERROR)
                throw;

#if USE_AWS_S3
            if (const auto * s3_exception = dynamic_cast<const S3Exception *>(&e))
            {
                /// It doesn't make sense to retry Access Denied or No Such Key
                if (!s3_exception->isRetryableError())
                {
                    tryLogCurrentException(log, fmt::format("while fetching part: {}", part_name));
                    throw;
                }
            }
#endif

            LOG_WARNING(log, "Will retry fetching part without zero-copy: {}", e.message());

            /// The recursive call registers its own entry in the `ReplicatedFetchList`.
            /// `in` still holds a callback referencing this entry, but it is never read after this point.
            entry.reset();
            temporary_directory_lock = {};

            /// Try again but without zero-copy
            return fetchSelectedPart(
                metadata_snapshot,
                context,
                part_name,
                zookeeper_name,
                replica_path,
                host,
                port,
                timeouts,
                user, password, interserver_scheme, throttler, to_detached, tmp_prefix, nullptr, false, disk);
        }
    }

    auto output_buffer_getter = [](IDataPartStorage & part_storage, const String & file_name, size_t file_size)
    {
        return part_storage.writeFile(file_name, std::min<UInt64>(file_size, DBMS_DEFAULT_BUFFER_SIZE), {});
    };

    return std::make_pair(downloadPartToDisk(
        part_name, replica_path, to_detached, tmp_prefix,
        disk, false, *in, output_buffer_getter,
        projections, throttler, sync, drop_page_cache),std::move(temporary_directory_lock));
}


void Fetcher::downloadBaseOrProjectionPartToDisk(
    const String & replica_path,
    const MutableDataPartStoragePtr & data_part_storage,
    ReadWriteBufferFromHTTP & in,
    OutputBufferGetter output_buffer_getter,
    MergeTreeData::DataPart::Checksums & checksums,
    ThrottlerPtr throttler,
    bool sync,
    VectorWithMemoryTracking<String> * files_dropped_from_page_cache) const
{
    size_t files = 0;
    readBinary(files, in);
    LOG_DEBUG(log, "Downloading files {}", files);


    std::vector<std::unique_ptr<WriteBufferFromFileBase>> written_files;

    for (size_t i = 0; i < files; ++i)
    {
        String file_name;
        UInt64 file_size = 0;

        readStringBinary(file_name, in);
        readBinary(file_size, in);

        /// Guard against a malicious replica writing outside the part directory.
        /// Runs for both the base part and projection parts.
        const auto absolute_file_path = fs::weakly_canonical(fs::path(data_part_storage->getRelativePath()) / file_name);
        if (!pathStartsWith(absolute_file_path, fs::path(data_part_storage->getRelativePath())))
            throw Exception(ErrorCodes::INSECURE_PATH,
                "File path ({}) doesn't appear to be inside part path ({}). "
                "This may happen if we are trying to download part from malicious replica or logical error.",
                absolute_file_path.string(),
                data_part_storage->getRelativePath());

        written_files.emplace_back(output_buffer_getter(*data_part_storage, file_name, file_size));
        auto & file = *written_files.back();
        HashingWriteBuffer hashing_out(file);
        copyDataWithThrottler(in, hashing_out, file_size, blocker.getCounter(), throttler);
        hashing_out.finalize();

        if (blocker.isCancelled())
        {
            /// NOTE The is_cancelled flag also makes sense to check every time you read over the network,
            /// performing a poll with a not very large timeout.
            /// And now we check it only between read chunks (in the `copyData` function).
            throw Exception(ErrorCodes::ABORTED, "Fetching of part was cancelled");
        }

        MergeTreeDataPartChecksum::uint128 expected_hash;
        readPODBinary(expected_hash, in);

        if (expected_hash != hashing_out.getHash())
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
                "Checksum mismatch for file {} transferred from {} (0x{} vs 0x{})",
                (fs::path(data_part_storage->getFullPath()) / file_name).string(),
                replica_path,
                getHexUIntLowercase(expected_hash),
                getHexUIntLowercase(hashing_out.getHash()));

        if (file_name != "checksums.txt" &&
            file_name != "columns.txt" &&
            file_name != IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME &&
            file_name != IMergeTreeDataPart::DEFAULT_COMPRESSION_CODEC_FILE_NAME &&
            file_name != IMergeTreeDataPart::METADATA_VERSION_FILE_NAME &&
            file_name != IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME)
            checksums.addFile(file_name, file_size, expected_hash);

        /// Drop each file as soon as it is written, so that a big part does not evict much more than one file.
        /// The page cache does not drop dirty pages, so the file has to be synced first.
        if (files_dropped_from_page_cache)
        {
            if (auto fd = getDescriptorToDropPageCache(file))
            {
                file.finalize();
                file.sync();
                String local_file_name = getLocalFileName(file);
                dropPageCache(*fd, local_file_name, log);
                files_dropped_from_page_cache->push_back(std::move(local_file_name));
            }
        }
    }

    /// Call fsync for all files at once in attempt to decrease the latency
    for (auto & file : written_files)
    {
        file->finalize();
        if (sync)
            file->sync();
    }
}

MergeTreeData::MutableDataPartPtr Fetcher::downloadPartToDisk(
    const String & part_name,
    const String & replica_path,
    bool to_detached,
    const String & tmp_prefix,
    DiskPtr disk,
    bool to_remote_disk,
    ReadWriteBufferFromHTTP & in,
    OutputBufferGetter output_buffer_getter,
    size_t projections,
    ThrottlerPtr throttler,
    bool sync,
    bool drop_page_cache)
{
    String part_id;
    /// Local files which were dropped from the page cache, to drop them again after they are read back.
    VectorWithMemoryTracking<String> files_dropped_from_page_cache;
    const auto data_settings = data.getSettings();
    MergeTreeData::DataPart::Checksums data_checksums;

    zkutil::EphemeralNodeHolderPtr zero_copy_temporary_lock_holder;
    if (to_remote_disk)
    {
        readStringBinary(part_id, in);

        if (!disk->supportZeroCopyReplication() || !disk->checkUniqueId(part_id))
            throw Exception(ErrorCodes::ZERO_COPY_REPLICATION_ERROR, "Part {} unique id {} doesn't exist on {} (with type {}).", part_name, part_id, disk->getName(), disk->getDataSourceDescription().toString());

        LOG_DEBUG(log, "Downloading part {} unique id {} metadata onto disk {}.", part_name, part_id, disk->getName());
        zero_copy_temporary_lock_holder = data.lockSharedDataTemporary(part_name, part_id, disk);
    }
    else
    {
        LOG_DEBUG(log, "Downloading part {} onto disk {}.", part_name, disk->getName());
    }

    /// We will remove directory if it's already exists. Make precautions.
    if (tmp_prefix.empty()
        || part_name.empty()
        || std::string::npos != tmp_prefix.find_first_of("/.")
        || std::string::npos != part_name.find_first_of("/."))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "`tmp_prefix` and `part_name` cannot be empty or contain '.' or '/' characters.");

    auto part_dir = tmp_prefix + part_name;
    auto part_relative_path = data.getRelativeDataPath() + String(to_detached ? MergeTreeData::DETACHED_DIR_NAME : "");

    /// Same rationale as `MergeTreeData::loadDataPart`: the `SingleDiskVolume` and the
    /// `DataPartStorageOnDiskFull` below are stored on the resulting part and live for its
    /// lifetime. Only this two-line scope is wrapped — the actual fetch I/O buffers below
    /// are short-lived and stay in the default arena.
    auto [volume, part_storage_for_loading] = [&]
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        auto v = std::make_shared<SingleDiskVolume>("volume_" + part_name, disk);
        auto s = std::make_shared<DataPartStorageOnDiskFull>(v, part_relative_path, part_dir);
        return std::pair{std::move(v), std::move(s)};
    }();

    if (!to_remote_disk)
        part_storage_for_loading->beginTransaction();

    /// Not `MergeTreeData::reclaimStaleTemporaryPartDirectory`: that one only handles directories
    /// directly under the table data path, while a fetch with `to_detached` writes under `detached/`.
    if (part_storage_for_loading->exists())
    {
        LOG_WARNING(log, "Directory {} already exists, probably result of a failed fetch. Will remove it before fetching part.",
            part_storage_for_loading->getFullPath());

        /// Even if it's a temporary part it could be downloaded with zero copy replication and this function
        /// is executed as a callback.
        ///
        /// We don't control the amount of refs for temporary parts so we cannot decide can we remove blobs
        /// or not. So we are not doing it
        bool keep_shared = part_storage_for_loading->supportZeroCopyReplication() && (*data_settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication];
        part_storage_for_loading->removeSharedRecursive(keep_shared);
    }

    part_storage_for_loading->createDirectories();

    SyncGuardPtr sync_guard;
    if ((*data.getSettings())[MergeTreeSetting::fsync_part_directory])
        sync_guard = part_storage_for_loading->getDirectorySyncGuard();

    CurrentMetrics::Increment metric_increment{CurrentMetrics::ReplicatedFetch};

    try
    {
        for (size_t i = 0; i < projections; ++i)
        {
            String projection_name;
            readStringBinary(projection_name, in);

            /// Validate before getProjection()/createDirectories() so no attacker-named
            /// directory is ever created from an untrusted replica's projection name.
            if (!isProjectionNameSafe(projection_name))
                throw Exception(ErrorCodes::INSECURE_PATH,
                    "Projection name ({}) doesn't appear to be a valid name. "
                    "This may happen if we are trying to download part from malicious replica or logical error.",
                    projection_name);

            MergeTreeData::DataPart::Checksums projection_checksum;

            auto projection_part_storage = part_storage_for_loading->getProjection(projection_name + ".proj");
            projection_part_storage->createDirectories();

            downloadBaseOrProjectionPartToDisk(
                replica_path, projection_part_storage, in, output_buffer_getter, projection_checksum, throttler, sync, drop_page_cache ? &files_dropped_from_page_cache : nullptr);

            data_checksums.addFile(
                projection_name + ".proj", projection_checksum.getTotalSizeOnDisk(), projection_checksum.getTotalChecksumUInt128());
        }

        downloadBaseOrProjectionPartToDisk(
            replica_path, part_storage_for_loading, in, output_buffer_getter, data_checksums, throttler, sync, drop_page_cache ? &files_dropped_from_page_cache : nullptr);
    }
    catch (const Exception & e)
    {
        /// Remove the whole part directory if fetch of base
        /// part or fetch of any projection was stopped.
        if (e.code() == ErrorCodes::ABORTED)
        {
            part_storage_for_loading->removeSharedRecursive(true);
            if (part_storage_for_loading->hasActiveTransaction())
                part_storage_for_loading->commitTransaction();
        }
        throw;
    }

    assertEOF(in);
    MergeTreeData::MutableDataPartPtr new_data_part;
    try
    {
        if (part_storage_for_loading->hasActiveTransaction())
            part_storage_for_loading->commitTransaction();

        MergeTreeDataPartBuilder builder(data, part_name, volume, part_relative_path, part_dir, getReadSettings(), PartDirIntent::OpenExisting);
        new_data_part = builder.withPartFormatFromDisk().build();

        new_data_part->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);
        new_data_part->is_temp = true;
        /// In case of replicated merge tree with zero copy replication
        /// Here ClickHouse claims that this new part can be deleted in temporary state without unlocking the blobs
        /// The blobs have to stay intact, this temporary part does not own them and does not share them yet.
        new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::PRESERVE_BLOBS;
        new_data_part->modification_time = time(nullptr);
        new_data_part->loadColumnsChecksumsIndexes(true, false);
    }
#if USE_AWS_S3
    catch (const S3Exception & ex)
    {
        if (ex.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY)
        {
            throw Exception(ErrorCodes::S3_ERROR, "Cannot fetch part {} because we lost lock and it was concurrently removed", part_name);
        }
        throw;
    }
#endif
    catch (...) /// Redundant catch, just to be able to add first one with #if
    {
        throw;
    }

    if (to_remote_disk)
    {
        LOG_DEBUG(log, "Download of part {} unique id {} metadata onto disk {} finished.", part_name, part_id, disk->getName());
    }
    else
    {
        if (isFullPartStorage(new_data_part->getDataPartStorage()))
        {
            /// Handle unknown projections on the fetch side: .proj entries in
            /// checksums.txt that were not transferred (e.g. a projection was
            /// dropped while the part was detached, then re-attached on the
            /// sender).  Copy them to data_checksums so that checkEqual does
            /// not fail.
            for (const auto & [name, checksum] : new_data_part->checksums.files)
            {
                if (name.ends_with(".proj") && !data_checksums.has(name))
                    data_checksums.addFile(name, checksum.file_size, checksum.file_hash);
            }
            new_data_part->checksums.checkEqual(data_checksums, false, new_data_part->name);
        }
        else
        {
            /// A packed part is transferred as a single data.packed archive, so the per-file wire
            /// hashes above only prove the archive arrived intact, not that its logical contents match
            /// the checksums it advertises (data_checksums is keyed by data.packed, not by the logical
            /// files in part->checksums, which is why the checkEqual above is limited to full storage).
            /// Recompute the checksums from the archive and compare them, so a corrupted packed part is
            /// rejected on fetch instead of being accepted and propagated to this replica.
            /// checkDataPart itself tolerates an unknown <name>.proj that the table no longer knows about
            /// (a projection dropped while the part was detached, then re-attached): it drops such
            /// entries from the expected checksums when throw_on_broken_projection is false. Genuine
            /// base-file corruption still fails checkEqual, so it is left to propagate.
            bool is_broken_projection = false;
            /// checkDataPart rethrows a retryable error (transient read / memory limit / Azure 403), failing the fetch so it retries instead of publishing an unverified part.
            checkDataPart(new_data_part, /*require_checksums=*/ true, is_broken_projection);

            /// The check has read the archive back into the page cache, so drop it again.
            for (const auto & file_name : files_dropped_from_page_cache)
                dropPageCache(file_name, log);
        }
        LOG_DEBUG(log, "Download of part {} onto disk {} finished.", part_name, disk->getName());
    }

    if (zero_copy_temporary_lock_holder)
        zero_copy_temporary_lock_holder->setAlreadyRemoved();

    return new_data_part;
}

}

}
