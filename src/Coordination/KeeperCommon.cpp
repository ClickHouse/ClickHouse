#include <Coordination/KeeperCommon.h>

#include <array>
#include <limits>
#include <optional>
#include <string>
#include <filesystem>
#include <thread>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Disks/DiskLocal.h>
#include <Disks/IDisk.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/CoordinationSettings.h>
#include <IO/HashingReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/find_symbols.h>
#include <base/scope_guard.h>

namespace ProfileEvents
{
    extern const Event S3CompleteMultipartUploadAdoptedExistingObject;
    extern const Event KeeperFileMoves;
    extern const Event KeeperFileMoveFailedBeforeMarkerPublication;
    extern const Event KeeperFileMoveMarkerPublishedCopyNotCompleted;
    extern const Event KeeperFileMoveCopyCompletedDestinationValidationFailed;
    extern const Event KeeperFileMoveMarkerRemovalFailed;
    extern const Event KeeperFileMoveCallbackRejectedOrThrew;
    extern const Event KeeperFileMoveDestinationPublishedSourceRemovalFailed;
    extern const Event KeeperFileMoveBytes;
    extern const Event KeeperFileMoveMicroseconds;
    extern const Event KeeperFileMoveDigestMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 disk_move_retries_during_init;
    extern const CoordinationSettingsUInt64 disk_move_retries_wait_ms;
    extern const CoordinationSettingsBool disk_move_verify_destination_digest;
}

namespace
{
constexpr std::string_view keeper_move_marker_magic = "KEEPERMV";
constexpr uint8_t keeper_move_marker_version = 1;
constexpr size_t keeper_move_marker_size = 33;

std::string markerPathForDestination(const std::string & path_to)
{
    return getKeeperMoveMarkerPath(path_to);
}

void syncLocalParentDirectory(const DiskPtr & disk, const std::string & path)
{
    if (const auto * local_disk = dynamic_cast<const DiskLocal *>(disk.get()))
        local_disk->syncDirectory(fs::path(path).parent_path().generic_string());
}

void syncLocalFileAndParentDirectory(const DiskPtr & disk, const std::string & path)
{
    if (const auto * local_disk = dynamic_cast<const DiskLocal *>(disk.get()))
    {
        local_disk->syncFile(path);
        local_disk->syncDirectory(fs::path(path).parent_path().generic_string());
    }
}
}

bool checkDigest(const KeeperDigest & first, const KeeperDigest & second)
{
    if (first.version != second.version)
        return true;

    if (first.version == KeeperDigestVersion::NO_DIGEST)
        return true;

    return first.value == second.value;
}

void assertDigest(const KeeperRequestBatch & batch, const KeeperDigest & actual, std::string_view operation)
{
    if (!checkDigest(batch.digest, actual))
    {
        LOG_FATAL(
            getLogger("KeeperStateMachine"),
            "Digest for nodes is not matching after {} request batch at log index {}.\nExpected digest - {}, actual digest - {} "
            "(digest {}). Keeper will terminate to avoid inconsistencies.\nExtra information about the request:\n{}",
            operation,
            batch.log_idx,
            batch.digest.value,
            actual.value,
            batch.digest.version,
            batch.toString());
        std::terminate();
    }
}

bool KeeperRequestBatch::ownsZxids() const
{
    return requests.size() != 1 || requests[0].request->getOpNum() != Coordination::OpNum::SessionID;
}

std::string KeeperRequestBatch::toString() const
{
    std::string res = fmt::format("batch of {} request(s), first zxid {}, log idx {}", requests.size(), first_zxid, log_idx);
    for (size_t i = 0; i < requests.size(); ++i)
    {
        const auto & request_for_session = requests[i];
        res += fmt::format(
            "\nrequest #{}: zxid {}, session id {}, op '{}'\n{}",
            i,
            getZxid(i),
            request_for_session.session_id,
            Coordination::opNumToString(request_for_session.request->getOpNum()),
            request_for_session.request->toString());
    }
    return res;
}

bool isLocalDisk(const IDisk & disk)
{
    return dynamic_cast<const DiskLocal *>(&disk) != nullptr;
}

uint64_t getLogIdxFromSnapshotPath(const std::string & snapshot_path)
{
    std::filesystem::path path(snapshot_path);
    std::string filename = path.stem();
    std::vector<std::string_view> name_parts;
    splitInto<'_', '.'>(name_parts, filename);
    return parse<uint64_t>(name_parts[1]);
}

std::string getCanonicalSnapshotS3Name(const std::string & snapshot_path)
{
    const uint64_t up_to_log_idx = getLogIdxFromSnapshotPath(snapshot_path);
    return fmt::format("snapshot_{}.bin{}", up_to_log_idx, snapshot_path.ends_with(".zstd") ? ".zstd" : "");
}

int32_t getValueOrMaxInt32AndLogWarning(uint64_t value, const std::string & name, LoggerPtr log)
{
    if (value > std::numeric_limits<int32_t>::max())
    {
        LOG_WARNING(
            log,
            "Got {} value for setting '{}' which is bigger than int32_t max value, lowering value to {}.",
            value,
            name,
            std::numeric_limits<int32_t>::max());
        return std::numeric_limits<int32_t>::max();
    }

    return static_cast<int32_t>(value);
}

/// Keeper move marker format (33 bytes):
///
/// | Bytes | 0 .. 7     | 8         | 9 .. 16        | 17 .. 24       | 25 .. 32        |
/// |-------|------------|-----------|----------------|----------------|-----------------|
/// | Field | `KEEPERMV` | version   | file size      | hash low 64    | hash high 64    |
/// | Type  | 8 bytes    | `uint8_t` | `uint64_t` LE  | `uint64_t` LE  | `uint64_t` LE   |
std::string serializeKeeperMoveMarker(const KeeperFileDigest & digest)
{
    WriteBufferFromOwnString output;
    output.write(keeper_move_marker_magic.data(), keeper_move_marker_magic.size());
    writeBinaryLittleEndian(keeper_move_marker_version, output);
    writeBinaryLittleEndian(digest.size, output);
    writeBinaryLittleEndian(digest.hash.low64, output);
    writeBinaryLittleEndian(digest.hash.high64, output);
    output.finalize();
    chassert(output.str().size() == keeper_move_marker_size);
    return output.str();
}

KeeperMoveMarkerParseResult parseKeeperMoveMarker(std::string_view marker)
{
    if (marker.empty())
        return std::unexpected(KeeperMoveMarkerParseError::LegacyEmpty);

    if (marker.size() <= keeper_move_marker_magic.size() || !marker.starts_with(keeper_move_marker_magic))
        return std::unexpected(KeeperMoveMarkerParseError::Malformed);

    const auto version = static_cast<uint8_t>(marker[keeper_move_marker_magic.size()]);
    if (version != keeper_move_marker_version)
        return std::unexpected(KeeperMoveMarkerParseError::UnknownVersion);

    if (marker.size() != keeper_move_marker_size)
        return std::unexpected(KeeperMoveMarkerParseError::Malformed);

    ReadBufferFromString input(marker.substr(keeper_move_marker_magic.size() + sizeof(version)));
    KeeperFileDigest digest;
    readBinaryLittleEndian(digest.size, input);
    readBinaryLittleEndian(digest.hash.low64, input);
    readBinaryLittleEndian(digest.hash.high64, input);
    return digest;
}

KeeperMoveMarkerParseResult readKeeperMoveMarker(const DiskPtr & disk, const std::string & path)
{
    auto input = disk->readFile(path, getReadSettings());
    std::array<char, keeper_move_marker_size + 1> contents{};
    size_t size = 0;
    while (size < contents.size())
    {
        const size_t bytes_read = input->readBig(contents.data() + size, contents.size() - size);
        if (bytes_read == 0)
            break;
        size += bytes_read;
    }

    return parseKeeperMoveMarker(std::string_view(contents.data(), size));
}

KeeperFileDigest computeKeeperFileDigest(ReadBuffer & input)
{
    HashingReadBuffer hashing_input(input, DBMS_DEFAULT_HASHING_BLOCK_SIZE);
    hashing_input.ignoreAll();
    return {.size = hashing_input.count(), .hash = hashing_input.getHash()};
}

KeeperFileDigest computeKeeperFileDigest(const DiskPtr & disk, const std::string & path)
{
    ReadSettings settings = getReadSettings();
    settings.enable_filesystem_cache = false;
    auto input = disk->readFile(path, settings);
    return computeKeeperFileDigest(*input);
}

std::string getKeeperMoveMarkerPath(const std::string & destination_path)
{
    const fs::path destination(destination_path);
    return (destination.parent_path() / (std::string{tmp_keeper_file_prefix} + destination.filename().string())).generic_string();
}

void removeKeeperFileIfExists(const DiskPtr & disk, const std::string & path)
{
    disk->removeFileIfExists(path);
    syncLocalParentDirectory(disk, path);
}

void keepKeeperFileAndRemoveMoveMarker(
    const DiskPtr & file_disk, const std::string & file_path, const DiskPtr & marker_disk, const std::string & marker_path)
{
    /// The file was validated through the page cache, so it may not be durable yet: the marker is its only
    /// record of an unfinished move.
    if (const auto * local_disk = dynamic_cast<const DiskLocal *>(file_disk.get()))
        local_disk->syncFile(file_path);
    removeKeeperFileIfExists(marker_disk, marker_path);
}

void syncKeeperParentDirectory(const DiskPtr & disk, const std::string & path)
{
    syncLocalParentDirectory(disk, path);
}

void checkKeeperSerializedBufferSize(uint64_t size, std::string_view description)
{
    if (size > MAX_KEEPER_SERIALIZED_BUFFER_SIZE)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "The size of {} is too big: {}, the maximum is {}",
            description,
            size,
            MAX_KEEPER_SERIALIZED_BUFFER_SIZE);
}

namespace
{

/// Time spent in the individual phases of a move, accumulated over all attempts, including failed
/// ones, but excluding retry sleeps. `bytes` is the size of the moved file.
struct KeeperMoveTimings
{
    UInt64 digest_microseconds = 0;
    UInt64 copy_microseconds = 0;
    UInt64 verification_microseconds = 0;
    UInt64 bytes = 0;
};

KeeperMoveResult moveFileBetweenDisksImpl(
    DiskPtr disk_from,
    const std::string & path_from,
    DiskPtr disk_to,
    const std::string & path_to,
    const std::function<bool()> & before_file_remove_op,
    LoggerPtr logger,
    const KeeperContextPtr & keeper_context,
    KeeperMoveTimings & timings)
{
    /// This is the only work that frees the local disk, and the Raft write path that fills it is
    /// itself exempt from memory limit exceptions. Refusing the mover under memory pressure turns
    /// that pressure into a full disk and a fail-stop abort, so it is exempt too.
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    LOG_TRACE(logger, "Moving {} to {} from disk {} to disk {}", path_from, path_to, disk_from->getName(), disk_to->getName());
    const auto from_path = fs::path(path_from);
    const auto tmp_file_name = markerPathForDestination(path_to);

    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();
    auto max_retries_on_init = coordination_settings[CoordinationSetting::disk_move_retries_during_init].value;
    auto retries_sleep = std::chrono::milliseconds(coordination_settings[CoordinationSetting::disk_move_retries_wait_ms]);
    auto run_with_retries = [&](const auto & op, std::string_view operation_description)
    {
        size_t retry_num = 0;
        do
        {
            try
            {
                op();
                return true;
            }
            catch (...)
            {
                tryLogCurrentException(
                    logger,
                    fmt::format(
                        "While moving file {} to disk {} and running '{}'", path_from, disk_to->getName(), operation_description));
                std::this_thread::sleep_for(retries_sleep);
            }

            ++retry_num;
            if (keeper_context->getServerState() == KeeperContext::Phase::INIT && retry_num == max_retries_on_init)
            {
                LOG_ERROR(logger, "Operation '{}' failed too many times", operation_description);
                break;
            }
        } while (!keeper_context->isShutdownCalled());

        LOG_ERROR(
            logger,
            "Failed to run '{}' while moving file {} to disk {}",
            operation_description,
            path_from,
            disk_to->getName());
        return false;
    };

    std::optional<KeeperFileDigest> source_digest;
    if (!run_with_retries(
            [&]
            {
                Stopwatch digest_watch;
                SCOPE_EXIT(timings.digest_microseconds += digest_watch.elapsedMicroseconds());
                source_digest = computeKeeperFileDigest(disk_from, path_from);
            },
            "calculating source file digest"))
        return std::unexpected(KeeperMoveError::FailedBeforeMarkerPublication);

    chassert(source_digest.has_value());
    timings.bytes = source_digest->size;
    const std::string marker = serializeKeeperMoveMarker(*source_digest);

    if (!run_with_retries(
            [&]
            {
                auto buf = disk_to->writeFile(tmp_file_name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);
                buf->write(marker.data(), marker.size());
                buf->finalize();
                if (isLocalDisk(*disk_to))
                {
                    buf->sync();
                    syncLocalParentDirectory(disk_to, tmp_file_name);
                }
            },
            "creating temporary file"))
        return std::unexpected(KeeperMoveError::FailedBeforeMarkerPublication);

    const auto adopted_existing_object_before = ProfileEvents::global_counters[ProfileEvents::S3CompleteMultipartUploadAdoptedExistingObject];
    if (!run_with_retries(
            [&]
            {
                Stopwatch copy_watch;
                SCOPE_EXIT(timings.copy_microseconds += copy_watch.elapsedMicroseconds());
                disk_from->copyFile(from_path, *disk_to, path_to, {});
                if (isLocalDisk(*disk_to))
                    syncLocalFileAndParentDirectory(disk_to, path_to);
            },
            "copying file"))
        return std::unexpected(KeeperMoveError::MarkerPublishedCopyNotCompleted);

    try
    {
        if (disk_to->getFileSize(path_to) != source_digest->size)
        {
            LOG_ERROR(logger, "Copied destination {} on disk {} has an unexpected size", path_to, disk_to->getName());
            return std::unexpected(KeeperMoveError::CopyCompletedDestinationValidationFailed);
        }

        /// The profile event is process-wide. An unrelated concurrent multipart completion can add
        /// an unnecessary read-back, but cannot skip the mandatory verification for an adopted object.
        const bool adopted_existing_object
            = ProfileEvents::global_counters[ProfileEvents::S3CompleteMultipartUploadAdoptedExistingObject] > adopted_existing_object_before;
        const bool verify_digest
            = coordination_settings[CoordinationSetting::disk_move_verify_destination_digest].value || adopted_existing_object;
        if (verify_digest)
        {
            Stopwatch verification_watch;
            SCOPE_EXIT(timings.verification_microseconds += verification_watch.elapsedMicroseconds());
            if (computeKeeperFileDigest(disk_to, path_to) != *source_digest)
            {
                LOG_ERROR(logger, "Copied destination {} on disk {} has an unexpected digest", path_to, disk_to->getName());
                return std::unexpected(KeeperMoveError::CopyCompletedDestinationValidationFailed);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(logger, fmt::format("Failed to validate copied destination {}", path_to));
        return std::unexpected(KeeperMoveError::CopyCompletedDestinationValidationFailed);
    }

    if (!run_with_retries(
            [&]
            {
                disk_to->removeFileIfExists(tmp_file_name);
                if (isLocalDisk(*disk_to))
                    syncLocalParentDirectory(disk_to, tmp_file_name);
            },
            "removing temporary file"))
        return std::unexpected(KeeperMoveError::MarkerRemovalFailed);

    try
    {
        if (before_file_remove_op && !before_file_remove_op())
        {
            LOG_DEBUG(logger, "Move of {} to disk {} was rejected by the caller, keeping the source file", path_from, disk_to->getName());
            return std::unexpected(KeeperMoveError::CallbackRejectedOrThrew);
        }
    }
    catch (...)
    {
        tryLogCurrentException(logger, fmt::format("Move callback failed for {}", path_from));
        return std::unexpected(KeeperMoveError::CallbackRejectedOrThrew);
    }

    if (!run_with_retries(
            [&]
            {
                disk_from->removeFileIfExists(path_from);
                if (isLocalDisk(*disk_from))
                    syncLocalParentDirectory(disk_from, path_from);
            },
            "removing file from source disk"))
        return std::unexpected(KeeperMoveError::DestinationPublishedSourceRemovalFailed);

    return {};
}

}

KeeperMoveResult moveFileBetweenDisks(
    DiskPtr disk_from,
    const std::string & path_from,
    DiskPtr disk_to,
    const std::string & path_to,
    std::function<bool()> before_file_remove_op,
    LoggerPtr logger,
    const KeeperContextPtr & keeper_context)
{
    KeeperMoveTimings timings;
    Stopwatch total_watch;
    const auto result = moveFileBetweenDisksImpl(disk_from, path_from, disk_to, path_to, before_file_remove_op, logger, keeper_context, timings);
    const UInt64 total_microseconds = total_watch.elapsedMicroseconds();

    ProfileEvents::increment(ProfileEvents::KeeperFileMoveMicroseconds, total_microseconds);
    ProfileEvents::increment(ProfileEvents::KeeperFileMoveDigestMicroseconds, timings.digest_microseconds + timings.verification_microseconds);

    if (result)
    {
        ProfileEvents::increment(ProfileEvents::KeeperFileMoves);
        ProfileEvents::increment(ProfileEvents::KeeperFileMoveBytes, timings.bytes);
        LOG_DEBUG(
            logger,
            "Moved {} to {} from disk {} to disk {} ({} bytes) in {} ms: digest {} ms, copy {} ms, verification {} ms",
            path_from,
            path_to,
            disk_from->getName(),
            disk_to->getName(),
            timings.bytes,
            total_microseconds / 1000,
            timings.digest_microseconds / 1000,
            timings.copy_microseconds / 1000,
            timings.verification_microseconds / 1000);
    }
    else
    {
        switch (result.error())
        {
            case KeeperMoveError::FailedBeforeMarkerPublication:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveFailedBeforeMarkerPublication);
                break;
            case KeeperMoveError::MarkerPublishedCopyNotCompleted:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveMarkerPublishedCopyNotCompleted);
                break;
            case KeeperMoveError::CopyCompletedDestinationValidationFailed:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveCopyCompletedDestinationValidationFailed);
                break;
            case KeeperMoveError::MarkerRemovalFailed:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveMarkerRemovalFailed);
                break;
            case KeeperMoveError::CallbackRejectedOrThrew:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveCallbackRejectedOrThrew);
                break;
            case KeeperMoveError::DestinationPublishedSourceRemovalFailed:
                ProfileEvents::increment(ProfileEvents::KeeperFileMoveDestinationPublishedSourceRemovalFailed);
                break;
        }
    }

    return result;
}

/// When this function is updated, update KEEPER_CURRENT_DIGEST_VERSION!!
uint64_t KeeperNodeStats::calculateDigest(std::string_view path, std::string_view data) const
{
    /// Must match calculateDigest in KeeperStorage.cpp (KEEPER_CURRENT_DIGEST_VERSION).
    SipHash hash;

    hash.update(path);
    if (!data.empty())
        hash.update(data);

    hash.update(czxid);
    hash.update(mzxid);
    hash.update(getCTime());
    hash.update(mtime);
    hash.update(version);
    hash.update(cversion);
    hash.update(aversion);
    hash.update(getEphemeralOwner()); // covers EPHEMERAL and CONTAINER flags
    hash.update(getNumChildren());
    hash.update(pzxid);

    hash.update(isTTL());
    if (isTTL())
        hash.update(getTTL());

    /// TODO: Hash seq num (or replace getEphemeralOwner(), getCTime(), getTTL() above with plain ephemeral_or_seq_num_or_ttl and ctime_and_flags).

    uint64_t digest = hash.get64();

    /// 0 means no calculated digest, it's not a valid digest value.
    if (digest == 0)
        digest = 1;

    return digest;
}

void KeeperNodeStats::setResponseStat(Coordination::Stat & response_stat) const
{
    response_stat.czxid = czxid;
    response_stat.mzxid = mzxid;
    response_stat.ctime = getCTime();
    response_stat.mtime = mtime;
    response_stat.version = version;
    response_stat.cversion = cversion;
    response_stat.aversion = aversion;
    response_stat.ephemeralOwner = getEphemeralOwner();
    response_stat.dataLength = static_cast<int32_t>(data_size);
    response_stat.numChildren = getNumChildren();
    response_stat.pzxid = pzxid;
}

void KeeperNodeStats::makeEphemeral(int64_t ephemeral_owner)
{
    chassert(ephemeral_owner != 0 && ephemeral_owner != CONTAINER_EPHEMERAL_OWNER);
    chassert(!isTTL() && !isContainer() && num_children == 0);
    ctime_and_flags |= EPHEMERAL;
    ephemeral_or_seq_num_or_ttl = ephemeral_owner;
}

void KeeperNodeStats::makeTTL(int64_t ttl)
{
    chassert(!isEphemeral() && !isContainer() && num_children == 0);
    ctime_and_flags |= TTL;
    ephemeral_or_seq_num_or_ttl = ttl;
}

void KeeperNodeStats::makeContainer()
{
    chassert(!isEphemeral() && !isTTL());
    ctime_and_flags |= CONTAINER;
}

void KeeperNodeStats::setNumChildren(uint32_t new_num_children)
{
    chassert(!isEphemeral() && !isTTL());
    chassert(new_num_children <= uint32_t(std::numeric_limits<int32_t>::max()));
    num_children = static_cast<int32_t>(new_num_children);
}

void KeeperNodeStats::setCTime(int64_t ctime)
{
    chassert(isValidCTime(ctime));
    ctime_and_flags = (ctime_and_flags & FLAGS_MASK) | (uint64_t(ctime) & ~FLAGS_MASK);
}

void KeeperNodeStats::increaseNumChildren()
{
    chassert(!isEphemeral() && !isTTL());
    ++num_children;
}

void KeeperNodeStats::decreaseNumChildren()
{
    chassert(num_children > 0);
    --num_children;
}

void KeeperNodeStats::setSeqNum(int64_t seq_num)
{
    chassert(!isEphemeral() && !isTTL());
    ephemeral_or_seq_num_or_ttl = seq_num;
}

void KeeperNodeStats::increaseSeqNum()
{
    chassert(!isEphemeral() && !isTTL());
    ++ephemeral_or_seq_num_or_ttl;
}

bool checkIfRequestIncreaseMem(const Coordination::ZooKeeperRequestPtr & request)
{
    if (request->getOpNum() == Coordination::OpNum::Create
        || request->getOpNum() == Coordination::OpNum::Create2
        || request->getOpNum() == Coordination::OpNum::CreateContainer
        || request->getOpNum() == Coordination::OpNum::CreateTTL
        || request->getOpNum() == Coordination::OpNum::CreateIfNotExists
        /// It creates the node if the node does not exist.
        || request->getOpNum() == Coordination::OpNum::Increment)
    {
        return true;
    }

    if (request->getOpNum() == Coordination::OpNum::Set)
    {
        /// A Set cannot allocate a znode: the node must already exist, otherwise the request fails
        /// with ZNONODE and stores nothing. With empty data the amount of *stored* data can only
        /// shrink, so refusing it buys nothing - and it is how a client re-registers its session
        /// (ZooKeeper::initSession), so refusing it prevents recovery from the very condition that
        /// triggered the refusal.
        ///
        /// "Can only shrink" is about the committed state. Preprocessing an admitted Set still copies
        /// the node's current payload once into `UpdateNodeDataDelta::old_data`, so an empty Set over a
        /// large node does allocate transiently before commit frees it. That is deliberate: this is
        /// best-effort load shedding, and the alternative - refusing the write - keeps sessions from
        /// re-registering for as long as the memory event lasts.
        const auto & set_req = dynamic_cast<const Coordination::ZooKeeperSetRequest &>(*request);
        return !set_req.data.empty();
    }

    if (request->getOpNum() == Coordination::OpNum::Multi)
    {
        Coordination::ZooKeeperMultiRequest & multi_req = dynamic_cast<Coordination::ZooKeeperMultiRequest &>(*request);
        /// Add up sizes of create/set requests, subtract sizes of remove requests.
        /// This doesn't really make sense because we're interested in memory usage of znodes, not requests.
        /// But we don't know znode sizes at this point (is the Remove removing a small or big znode?),
        /// so can't do much better here. Maybe it would make sense to move this check to preprocessRequest,
        /// where we have access to the znode states.
        /// The sizes are converted to `Int64` before the arithmetic, because `memory_delta` goes below zero.
        Int64 memory_delta = 0;
        for (const auto & sub_req : multi_req.requests)
        {
            auto sub_zk_request = std::dynamic_pointer_cast<Coordination::ZooKeeperRequest>(sub_req);
            switch (sub_zk_request->getOpNum())
            {
                case Coordination::OpNum::Create:
                case Coordination::OpNum::Create2:
                case Coordination::OpNum::CreateContainer:
                case Coordination::OpNum::CreateTTL:
                case Coordination::OpNum::CreateIfNotExists: {
                    Coordination::ZooKeeperCreateRequest & create_req
                        = dynamic_cast<Coordination::ZooKeeperCreateRequest &>(*sub_zk_request);
                    memory_delta += static_cast<Int64>(create_req.bytesSize());
                    break;
                }
                case Coordination::OpNum::Increment: {
                    /// It creates the node if the node does not exist. The value of the node is a number.
                    Coordination::ZooKeeperIncrementRequest & increment_req
                        = dynamic_cast<Coordination::ZooKeeperIncrementRequest &>(*sub_zk_request);
                    memory_delta += static_cast<Int64>(increment_req.path.size());
                    break;
                }
                case Coordination::OpNum::Set: {
                    Coordination::ZooKeeperSetRequest & set_req = dynamic_cast<Coordination::ZooKeeperSetRequest &>(*sub_zk_request);
                    /// Only the data can grow the stored size; the path already exists.
                    memory_delta += static_cast<Int64>(set_req.data.size());
                    break;
                }
                case Coordination::OpNum::Remove:
                case Coordination::OpNum::TryRemove: {
                    Coordination::ZooKeeperRemoveRequest & remove_req
                        = dynamic_cast<Coordination::ZooKeeperRemoveRequest &>(*sub_zk_request);
                    memory_delta -= static_cast<Int64>(remove_req.bytesSize());
                    break;
                }
                case Coordination::OpNum::RemoveRecursive: {
                    Coordination::ZooKeeperRemoveRecursiveRequest & remove_req
                        = dynamic_cast<Coordination::ZooKeeperRemoveRecursiveRequest &>(*sub_zk_request);
                    memory_delta -= static_cast<Int64>(remove_req.bytesSize());
                    break;
                }
                default:
                    break;
            }
        }
        return memory_delta > 0;
    }

    return false;
}

}
