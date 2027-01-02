#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperConstants.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStorage.h>
#include <Coordination/ReadBufferFromNuraftBuffer.h>
#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <Core/Field.h>
#include <Disks/IDisk.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/ZstdContext.h>
#include <IO/copyData.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <base/unaligned.h>
#include <base/unit.h>
#include <Common/ProfileEvents.h>
#include <Common/SharedLockGuard.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <city.h>
/// For `ZSTD_getCParams`.
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>

namespace ProfileEvents
{
    extern const Event KeeperSnapshotWrittenBytes;
    extern const Event KeeperSnapshotFileSyncMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric KeeperSnapshotRecoveryThreads;
    extern const Metric KeeperSnapshotRecoveryThreadsActive;
    extern const Metric KeeperSnapshotRecoveryThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
    extern const int KEEPER_EXCEPTION;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_SNAPSHOT;
    extern const int LOGICAL_ERROR;
    extern const int ZSTD_ENCODER_FAILED;
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 snapshot_load_read_ahead_chunks;
    extern const CoordinationSettingsUInt64 snapshot_nodes_per_chunk;
    extern const CoordinationSettingsUInt64 snapshot_zstd_window_log;
}

namespace
{
    int validateSnapshotZstdCompressionLevel(Int64 level)
    {
        const int min_level = ZSTD_minCLevel();
        const int max_level = ZSTD_maxCLevel();
        if (level < min_level || level > max_level)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "snapshot_zstd_compression_level must be between {} and {}, got {}",
                min_level,
                max_level,
                level);

        return static_cast<int>(level);
    }

    std::string getSnapshotFileName(uint64_t up_to_log_idx, bool compress_zstd, uint64_t recovery_generation = 0)
    {
        /// Unique-from-birth name avoids collisions between concurrent same-index writes.
        auto base = recovery_generation
            ? fmt::format("snapshot_{}_recovered_{}_{:016x}.bin", up_to_log_idx, recovery_generation, thread_local_rng())
            : fmt::format("snapshot_{}_{:016x}.bin", up_to_log_idx, thread_local_rng());
        if (compress_zstd)
            base += ".zstd";
        return base;
    }

    uint64_t getSnapshotRecoveryGeneration(const std::string & path)
    {
        const auto name = fs::path(path).filename().string();
        const auto index_end = name.find('_', std::string_view("snapshot_").size());
        constexpr std::string_view recovered_prefix = "_recovered_";
        if (index_end == std::string::npos || !std::string_view(name).substr(index_end).starts_with(recovered_prefix))
            return 0;

        const auto generation_begin = index_end + recovered_prefix.size();
        const auto generation_end = name.find('_', generation_begin);
        return parse<uint64_t>(name.substr(generation_begin, generation_end - generation_begin));
    }

    void cancelAndResetWriteBuffer(std::unique_ptr<WriteBuffer> & buffer)
    {
        if (buffer && !buffer->isFinalized() && !buffer->isCanceled())
            buffer->cancel();

        buffer.reset();
    }

    void removeFailedSnapshotArtifacts(
        const DiskPtr & disk,
        const std::string & snapshot_file_name,
        const std::string & tmp_snapshot_file_name,
        const LoggerPtr & log)
    {
        try
        {
            disk->removeFileIfExists(snapshot_file_name);
            LOG_DEBUG(log, "Ensured partial snapshot artifact {} is absent from disk {}", snapshot_file_name, disk->getName());
        }
        catch (...)
        {
            tryLogCurrentException(
                log,
                fmt::format("Failed to remove partial snapshot artifact {} from disk {}", snapshot_file_name, disk->getName()));
            LOG_WARNING(
                log,
                "Keeping partial snapshot marker {} on disk {} because data file {} could not be removed",
                tmp_snapshot_file_name,
                disk->getName(),
                snapshot_file_name);
            return;
        }

        try
        {
            disk->removeFileIfExists(tmp_snapshot_file_name);
            LOG_DEBUG(log, "Ensured partial snapshot marker {} is absent from disk {}", tmp_snapshot_file_name, disk->getName());
        }
        catch (...)
        {
            tryLogCurrentException(
                log,
                fmt::format("Failed to remove partial snapshot marker {} from disk {}", tmp_snapshot_file_name, disk->getName()));
        }
    }

    /// A file fsync does not persist a directory-entry change, so the marker unlink needs the
    /// directory fsynced too, with the fd opened before the unlink. Snapshots live at the disk
    /// root; getDirectorySyncGuard("") returns nullptr (no-op) on non-local disks.
    void removeSnapshotMarker(const DiskPtr & disk, const std::string & tmp_snapshot_file_name, bool checked_directory_sync = false)
    {
        SyncGuardPtr dir_sync_guard = disk->getDirectorySyncGuard("");
        disk->removeFile(tmp_snapshot_file_name);
        if (checked_directory_sync && dir_sync_guard)
            dir_sync_guard->sync();
    }

    void writeNode(std::string_view data, const KeeperNodeStats & stats, SnapshotVersion version, WriteBuffer & out)
    {
        writeBinary(data, out);

        /// Serialize ACL
        if (version >= SnapshotVersion::V7)
            writeBinary(stats.acl_id, out);
        else
            writeBinary(static_cast<uint64_t>(stats.acl_id), out);
        /// Write is_sequential for backwards compatibility
        if (version < SnapshotVersion::V6)
            writeBinary(false, out);

        /// Serialize stat
        writeBinary(stats.czxid, out);
        writeBinary(stats.mzxid, out);
        writeBinary(stats.getCTime(), out);
        writeBinary(stats.mtime, out);
        writeBinary(stats.version, out);
        writeBinary(stats.cversion, out);
        writeBinary(stats.aversion, out);
        writeBinary(stats.getEphemeralOwner(), out);
        if (version < SnapshotVersion::V6)
            writeBinary(static_cast<int32_t>(stats.data_size), out);
        writeBinary(stats.getNumChildren(), out);
        writeBinary(stats.pzxid, out);

        if (version >= SnapshotVersion::V7)
            writeBinary(stats.getSeqNum(), out);
        else
        {
            auto seq_num = stats.getSeqNum();
            if (seq_num < std::numeric_limits<int32_t>::min() || seq_num > std::numeric_limits<int32_t>::max())
                throw Exception(ErrorCodes::KEEPER_EXCEPTION,
                    "Sequential node counter {} overflows int32, upgrade to snapshot version >= V7", seq_num);
            writeBinary(static_cast<int32_t>(seq_num), out);
        }

        if (version >= SnapshotVersion::V4 && version <= SnapshotVersion::V5)
        {
            size_t approx_size_in_memory = sizeof(KeeperNodeStats) + stats.data_size + stats.getNumChildren() * 20;
            writeBinary(approx_size_in_memory, out);
        }

        if (version >= SnapshotVersion::V8)
        {
            writeBinary(stats.isTTL(), out);
            if (stats.isTTL())
                writeBinary(stats.getTTL(), out);
        }
        else if (stats.isTTL())
        {
            /// KeeperContext::validateWriteSnapshotVersion already checked that CREATE_TTL feature
            /// flag is disabled, so this is pretty unexpected. Still possible if the feature flag
            /// was disabled after the node was created.
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot serialize snapshot with version {}: storage contains TTL node, which requires write_snapshot_version "
                "{} or higher.",
                static_cast<uint8_t>(version),
                static_cast<uint8_t>(SnapshotVersion::V8));
        }

        if (stats.isContainer() && version < SnapshotVersion::V9)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot serialize snapshot with version {}: storage contains container node, which requires write_snapshot_version "
                "{} or higher.",
                static_cast<uint8_t>(version),
                static_cast<uint8_t>(SnapshotVersion::V9));
        }
    }

    void serializeSnapshotMetadata(const SnapshotMetadataPtr & snapshot_meta, WriteBuffer & out)
    {
        auto buffer = snapshot_meta->serialize();
        writeVarUInt(buffer->size(), out);
        out.write(reinterpret_cast<const char *>(buffer->data_begin()), buffer->size());
    }

    SnapshotMetadataPtr deserializeSnapshotMetadata(ReadBuffer & in)
    {
        size_t data_size = 0;
        readVarUInt(data_size, in);
        /// `alloc` adds a header to the size, which wraps around near 2^64.
        if (data_size > static_cast<size_t>(INT32_MAX))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Snapshot metadata size is too big: {}", data_size);
        auto buffer = nuraft::buffer::alloc(data_size);
        in.readStrict(reinterpret_cast<char *>(buffer->data_begin()), data_size);
        buffer->pos(0);
        return SnapshotMetadata::deserialize(*buffer);
    }

    /// The parts of the logical snapshot stream: the header (up to and including the node count),
    /// the nodes, and the tail (sessions and the cluster config).

    void serializeSnapshotHeader(const KeeperStorageSnapshot & snapshot, WriteBuffer & out, const KeeperContextPtr & keeper_context)
    {
        writeBinary(static_cast<uint8_t>(snapshot.version), out);
        serializeSnapshotMetadata(snapshot.snapshot_meta, out);

        if (snapshot.version >= SnapshotVersion::V5)
        {
            writeBinary(snapshot.zxid, out);
            if (keeper_context->digestEnabled())
            {
                writeBinary(static_cast<uint8_t>(KEEPER_CURRENT_DIGEST_VERSION), out);
                writeBinary(snapshot.nodes_digest, out);
            }
            else
                writeBinary(static_cast<uint8_t>(KeeperDigestVersion::NO_DIGEST), out);
        }

        writeBinary(snapshot.session_id, out);

        /// Better to sort before serialization, otherwise snapshots can be different on different replicas
        std::vector<std::pair<ACLId, Coordination::ACLs>> sorted_acl_map(snapshot.acl_map.begin(), snapshot.acl_map.end());
        ::sort(sorted_acl_map.begin(), sorted_acl_map.end());
        /// Serialize ACLs map
        writeBinary(sorted_acl_map.size(), out);
        for (const auto & [acl_id, acls] : sorted_acl_map)
        {
            if (snapshot.version >= SnapshotVersion::V7)
                writeBinary(acl_id, out);
            else
                writeBinary(static_cast<uint64_t>(acl_id), out);
            writeBinary(acls.size(), out);
            for (const auto & acl : acls)
            {
                writeBinary(acl.permissions, out);
                writeBinary(acl.scheme, out);
                writeBinary(acl.id, out);
            }
        }

        writeBinary(snapshot.view->getNodeCount() - keeper_context->getSystemNodesWithData().size(), out);
    }

    /// Returns false if the node is not written: only the root system path is written, because of the digest.
    bool serializeSnapshotNode(
        const KeeperStorageSnapshot & snapshot,
        std::string_view node_path,
        std::string_view node_data,
        const KeeperNodeStats & node_stats,
        WriteBuffer & out)
    {
        if (Coordination::matchPath(node_path, keeper_system_path) == Coordination::PathMatchResult::IS_CHILD)
            return false;

        /// (This is guaranteed because KeeperStorageSnapshot constructor is called with nuraft's
        ///  commit_lock_ held, and therefore storage can't change between when we get storage->zxid
        ///  and when we issue the read view.)
        if (node_stats.mzxid > snapshot.zxid)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to serialize node with mzxid {}, but last snapshot index {}", node_stats.mzxid, snapshot.zxid);

        writeBinary(node_path, out);
        writeNode(node_data, node_stats, snapshot.version, out);
        return true;
    }

    void serializeSnapshotTail(const KeeperStorageSnapshot & snapshot, WriteBuffer & out)
    {
        /// Session must be saved in a sorted order,
        /// otherwise snapshots will be different
        std::vector<std::pair<int64_t, int64_t>> sorted_session_and_timeout(
            snapshot.session_and_timeout.begin(), snapshot.session_and_timeout.end());
        ::sort(sorted_session_and_timeout.begin(), sorted_session_and_timeout.end());

        /// Serialize sessions
        size_t size = sorted_session_and_timeout.size();

        writeBinary(size, out);
        for (const auto & [session_id, timeout] : sorted_session_and_timeout)
        {
            writeBinary(session_id, out);
            writeBinary(timeout, out);

            KeeperStorage::AuthIDs ids;
            if (snapshot.session_and_auth.contains(session_id))
                ids = snapshot.session_and_auth.at(session_id);

            writeBinary(ids.size(), out);
            for (const auto & [scheme, id] : ids)
            {
                writeBinary(scheme, out);
                writeBinary(id, out);
            }
        }

        /// Serialize cluster config
        if (snapshot.cluster_config)
        {
            auto buffer = snapshot.cluster_config->serialize();
            writeVarUInt(buffer->size(), out);
            out.write(reinterpret_cast<const char *>(buffer->data_begin()), buffer->size());
        }
    }

    /// Chunked snapshots.
    ///
    /// A chunked snapshot has the same logical stream as an ordinary ZSTD snapshot, but it is
    /// compressed as several independent ZSTD frames:
    ///   - frame 0: the header, up to and including the node count;
    ///   - frames 1..N: the nodes, at most `snapshot_nodes_per_chunk` nodes and about
    ///     `CHUNKED_SNAPSHOT_MAX_CHUNK_BYTES` uncompressed bytes each;
    ///   - frame N + 1: the tail (sessions and the cluster config);
    ///   - a ZSTD skippable frame with the index of the frames.
    /// A ZSTD decoder reads concatenated frames as one stream and skips skippable frames, so a
    /// reader that does not know about chunks (also an older version) reads the snapshot sequentially.
    ///
    /// The content of the skippable frame, all integers little-endian:
    ///   UInt8 index version; UInt64 chunk count;
    ///   for each chunk: UInt64 offset, UInt64 compressed size, UInt64 node count;
    ///   UInt64 tail offset, UInt64 tail compressed size;
    ///   UInt64 `CityHash64` of all the fields above;
    ///   the trailer: UInt64 offset of the skippable frame, UInt32 tag.
    /// The offsets are from the start of the snapshot. A reader finds the index from the trailer at
    /// the end of the snapshot.

    constexpr UInt32 CHUNKED_SNAPSHOT_SKIPPABLE_MAGIC = 0x184D2A5C;
    constexpr UInt32 CHUNKED_SNAPSHOT_TAG = 0x4B48434B; /// "KCHK"
    constexpr UInt8 CHUNKED_SNAPSHOT_INDEX_VERSION = 1;
    constexpr size_t CHUNKED_SNAPSHOT_TRAILER_SIZE = sizeof(UInt64) + sizeof(UInt32);
    constexpr size_t CHUNKED_SNAPSHOT_MAX_CHUNK_BYTES = 32_MiB;

    /// The hash table of level 1 (2^14 entries) is too small to index a wide window.
    constexpr unsigned SNAPSHOT_ZSTD_MIN_HASH_LOG = 16;

    /// Compresses into `out` with ZSTD. `endFrame` closes the current frame, so that every part of the
    /// data between two calls is an independent ZSTD frame. Does not own, finalize or sync `out`.
    class ZstdFramesWriteBuffer : public BufferWithOwnMemory<WriteBuffer>
    {
    public:
        ZstdFramesWriteBuffer(WriteBuffer & out_, int compression_level, int window_log)
            : out(out_)
        {
            cctx.reset(ZSTD_createCCtx());
            if (!cctx)
                throw Exception(ErrorCodes::ZSTD_ENCODER_FAILED, "Cannot create a ZSTD compression context");
            setParameter(ZSTD_c_compressionLevel, compression_level);
            setParameter(ZSTD_c_checksumFlag, 1);
            if (window_log != 0)
            {
                /// Never narrower than the window of the level, which is 128 MiB at level 22.
                const auto level_params = ZSTD_getCParams(compression_level, /*estimatedSrcSize=*/ 0, /*dictSize=*/ 0);
                setParameter(ZSTD_c_windowLog, std::max(window_log, static_cast<int>(level_params.windowLog)));
                setParameter(ZSTD_c_hashLog, static_cast<int>(std::max(level_params.hashLog, SNAPSHOT_ZSTD_MIN_HASH_LOG)));
            }
        }

        /// Does nothing if nothing was written since the previous frame.
        void endFrame()
        {
            next();
            if (!frame_started)
                return;
            compress(nullptr, 0, ZSTD_e_end);
            frame_started = false;
        }

    private:
        void setParameter(ZSTD_cParameter parameter, int value)
        {
            if (auto ret = ZSTD_CCtx_setParameter(cctx.get(), parameter, value); ZSTD_isError(ret))
                throw Exception(ErrorCodes::ZSTD_ENCODER_FAILED, "Cannot set a ZSTD compression parameter: {}", ZSTD_getErrorName(ret));
        }

        void nextImpl() override
        {
            compress(working_buffer.begin(), offset(), ZSTD_e_continue);
            frame_started = true;
        }

        void finalizeImpl() override { endFrame(); }

        void compress(const char * data, size_t size, ZSTD_EndDirective mode)
        {
            ZSTD_inBuffer input{data, size, 0};
            while (true)
            {
                out.nextIfAtEnd();
                ZSTD_outBuffer output{out.position(), out.available(), 0};
                const size_t remaining = ZSTD_compressStream2(cctx.get(), &output, &input, mode);
                if (ZSTD_isError(remaining))
                    throw Exception(ErrorCodes::ZSTD_ENCODER_FAILED, "ZSTD compression of a snapshot failed: {}", ZSTD_getErrorName(remaining));
                out.position() += output.pos;
                if (input.pos == input.size && (mode == ZSTD_e_continue || remaining == 0))
                    return;
            }
        }

        WriteBuffer & out;
        ZstdCCtxPtr cctx;
        bool frame_started = false;
    };

    struct ChunkedSnapshotFrame
    {
        size_t offset = 0;
        size_t compressed_size = 0;
        size_t nodes = 0;
    };

    void writeChunkedSnapshotIndex(
        WriteBuffer & out, const VectorWithMemoryTracking<ChunkedSnapshotFrame> & chunks, size_t tail_offset, size_t tail_compressed_size, size_t index_offset)
    {
        WriteBufferFromOwnString index;
        writeBinaryLittleEndian(CHUNKED_SNAPSHOT_INDEX_VERSION, index);
        writeBinaryLittleEndian(static_cast<UInt64>(chunks.size()), index);
        for (const auto & chunk : chunks)
        {
            writeBinaryLittleEndian(static_cast<UInt64>(chunk.offset), index);
            writeBinaryLittleEndian(static_cast<UInt64>(chunk.compressed_size), index);
            writeBinaryLittleEndian(static_cast<UInt64>(chunk.nodes), index);
        }
        writeBinaryLittleEndian(static_cast<UInt64>(tail_offset), index);
        writeBinaryLittleEndian(static_cast<UInt64>(tail_compressed_size), index);
        std::string content = std::move(index.str());

        WriteBufferFromOwnString trailer;
        writeBinaryLittleEndian(static_cast<UInt64>(CityHash_v1_0_2::CityHash64(content.data(), content.size())), trailer);
        writeBinaryLittleEndian(static_cast<UInt64>(index_offset), trailer);
        writeBinaryLittleEndian(CHUNKED_SNAPSHOT_TAG, trailer);
        content += trailer.str();

        if (content.size() > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk index of a snapshot is too big: {} bytes", content.size());
        writeBinaryLittleEndian(CHUNKED_SNAPSHOT_SKIPPABLE_MAGIC, out);
        writeBinaryLittleEndian(static_cast<UInt32>(content.size()), out);
        out.write(content.data(), content.size());
    }

    size_t getSnapshotNodesPerChunk(const KeeperContextPtr & keeper_context, bool compress_snapshots_zstd)
    {
        /// Legacy LZ4 snapshots are never chunked.
        if (!compress_snapshots_zstd)
            return 0;
        return keeper_context->getCoordinationSettings()[CoordinationSetting::snapshot_nodes_per_chunk];
    }
}

void KeeperStorageSnapshot::serialize(const KeeperStorageSnapshot & snapshot, WriteBuffer & out, KeeperContextPtr keeper_context)
{
    serializeSnapshotHeader(snapshot, out, keeper_context);

    std::string_view node_path;
    std::string_view node_data;
    KeeperNodeStats node_stats;
    size_t nodes_seen = 0;
    while (snapshot.view->next(node_path, node_data, node_stats))
    {
        ++nodes_seen;
        serializeSnapshotNode(snapshot, node_path, node_data, node_stats, out);
    }
    chassert(nodes_seen == snapshot.view->getNodeCount());

    serializeSnapshotTail(snapshot, out);
}

size_t KeeperStorageSnapshot::serializeChunked(
    const KeeperStorageSnapshot & snapshot, WriteBuffer & out, KeeperContextPtr keeper_context, int zstd_level, size_t nodes_per_chunk)
{
    chassert(nodes_per_chunk > 0);
    const size_t out_begin = out.count();
    const auto window_log = static_cast<int>(keeper_context->getCoordinationSettings()[CoordinationSetting::snapshot_zstd_window_log]);
    ZstdFramesWriteBuffer frames(out, zstd_level, window_log);

    serializeSnapshotHeader(snapshot, frames, keeper_context);
    frames.endFrame();

    VectorWithMemoryTracking<ChunkedSnapshotFrame> chunks;
    ChunkedSnapshotFrame chunk{.offset = out.count() - out_begin};
    size_t chunk_uncompressed_begin = frames.count();
    const auto end_chunk = [&]
    {
        frames.endFrame();
        const size_t chunk_end = out.count() - out_begin;
        chunk.compressed_size = chunk_end - chunk.offset;
        chunks.push_back(chunk);
        chunk = {.offset = chunk_end};
        chunk_uncompressed_begin = frames.count();
    };

    std::string_view node_path;
    std::string_view node_data;
    KeeperNodeStats node_stats;
    size_t nodes_seen = 0;
    while (snapshot.view->next(node_path, node_data, node_stats))
    {
        ++nodes_seen;
        if (!serializeSnapshotNode(snapshot, node_path, node_data, node_stats, frames))
            continue;

        ++chunk.nodes;
        if (chunk.nodes >= nodes_per_chunk || frames.count() - chunk_uncompressed_begin >= CHUNKED_SNAPSHOT_MAX_CHUNK_BYTES)
            end_chunk();
    }
    chassert(nodes_seen == snapshot.view->getNodeCount());
    if (chunk.nodes > 0)
        end_chunk();

    const size_t tail_offset = chunk.offset;
    serializeSnapshotTail(snapshot, frames);
    frames.finalize();
    const size_t tail_end = out.count() - out_begin;

    writeChunkedSnapshotIndex(out, chunks, tail_offset, /*tail_compressed_size=*/tail_end - tail_offset, /*index_offset=*/tail_end);
    return frames.count();
}

KeeperStorageSnapshot::KeeperStorageSnapshot(KeeperStorage * storage_, uint64_t up_to_log_idx_, const ClusterConfigPtr & cluster_config_, SnapshotVersion version_)
    : KeeperStorageSnapshot(
          storage_, std::make_shared<SnapshotMetadata>(up_to_log_idx_, 0, std::make_shared<nuraft::cluster_config>()), cluster_config_, version_)
{
}

KeeperStorageSnapshot::KeeperStorageSnapshot(
    KeeperStorage * storage_, const SnapshotMetadataPtr & snapshot_meta_, const ClusterConfigPtr & cluster_config_, SnapshotVersion version_)
    : storage(storage_)
    , version(version_)
    , snapshot_meta(snapshot_meta_)
    , session_id(storage->session_id_counter)
    , view(storage->issueReadView())
    , cluster_config(cluster_config_)
    , zxid(storage->zxid)
    , nodes_digest(storage->nodes_digest)
{
    session_and_timeout = storage->getActiveSessions();
    acl_map = storage->acl_map.getMapping();
    session_and_auth = storage->committed_session_and_auth;
}

SnapshotFileInfoPtr
KeeperSnapshotManager::makeManagedSnapshotFileInfo(std::string path, DiskPtr disk, uint64_t log_idx) const
{
    return std::shared_ptr<SnapshotFileInfo>(
        new SnapshotFileInfo{std::move(path), std::move(disk)},
        [logger = log, log_idx](SnapshotFileInfo * p) noexcept
        {
            try
            {
                /// Unlink only explicitly retired snapshots (publish-race losers, failed creates,
                /// outdated-snapshot maintenance, corruption recovery). Manager destruction keeps files.
                if (p->retired_for_removal.load(std::memory_order_acquire))
                {
                    p->disk->removeFileIfExists(p->path);
                    if (p->recovery_marker_path)
                        p->disk->removeFileIfExists(*p->recovery_marker_path);
                    LOG_DEBUG(logger, "Removed retired snapshot {} at path {}", log_idx, p->path);
                }
            }
            catch (...)
            {
                /// Log failed unlinks; constructor scan handles leftover files.
                LOG_ERROR(logger, "Failed to remove snapshot file {} via deleter: {}",
                          p->path, getCurrentExceptionMessage(/*with_stacktrace=*/true));
            }
            delete p;
        });
}

namespace
{

struct DiskInventory
{
    DiskPtr disk;
    size_t precedence = 0;
    std::vector<std::pair<uint64_t, String>> snapshots;
    std::vector<std::pair<String, String>> markers; /// target basename, marker path
};

struct SnapshotRecoveryCandidate
{
    SnapshotFileInfoPtr info;
    std::optional<String> marker_path;
    bool has_unknown_marker_version = false;
};

/// Creates the managed `SnapshotFileInfo` for a discovered snapshot file.
using SnapshotFileInfoFactory = std::function<SnapshotFileInfoPtr(const String & path, const DiskPtr & disk, uint64_t log_idx)>;

/// Rank old/current/latest snapshot disks by precedence and list snapshots and move markers on each.
std::vector<DiskInventory> inventoryDisks(
    const LoggerPtr & log, const std::vector<DiskPtr> & old_disks, const DiskPtr & main_disk, const DiskPtr & latest_disk)
{
    std::vector<DiskInventory> inventories;
    /// Disks added later take precedence.
    size_t next_precedence = 0;
    const auto add_disk = [&](const DiskPtr & candidate)
    {
        const size_t precedence = next_precedence;
        ++next_precedence;
        auto it = std::ranges::find(inventories, candidate, &DiskInventory::disk);
        if (it == inventories.end())
            inventories.push_back({.disk = candidate, .precedence = precedence, .snapshots = {}, .markers = {}});
        else
            it->precedence = std::max(it->precedence, precedence);
    };
    for (const auto & old_disk : old_disks)
        add_disk(old_disk);
    add_disk(main_disk);
    add_disk(latest_disk);
    const auto inventory_disk = [&](DiskInventory & inventory)
    {
        LOG_TRACE(log, "Inventorying snapshots on disk {}", inventory.disk->getName());
        for (auto it = inventory.disk->iterateDirectory(""); it->isValid(); it->next())
        {
            const auto & name = it->name();
            /// A disk can hold changelogs too: their move markers are left to the changelog recovery,
            /// which runs later and must still find them.
            if (name.starts_with(tmp_keeper_file_prefix) && std::string_view(name).substr(tmp_keeper_file_prefix.size()).starts_with("snapshot_"))
            {
                LOG_TRACE(log, "Found snapshot move marker {} on disk {}", it->path(), inventory.disk->getName());
                inventory.markers.emplace_back(name.substr(tmp_keeper_file_prefix.size()), it->path());
            }
            else if (name.starts_with("snapshot_"))
            {
                LOG_TRACE(log, "Found snapshot {} on disk {}", it->path(), inventory.disk->getName());
                inventory.snapshots.emplace_back(getLogIdxFromSnapshotPath(it->path()), it->path());
            }
        }
    };

    if (inventories.size() == 1)
    {
        inventory_disk(inventories.front());
    }
    else
    {
        ThreadPool pool(
            CurrentMetrics::KeeperSnapshotRecoveryThreads,
            CurrentMetrics::KeeperSnapshotRecoveryThreadsActive,
            CurrentMetrics::KeeperSnapshotRecoveryThreadsScheduled,
            inventories.size() - 1,
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (auto & inventory : inventories)
            if (&inventory != &inventories.front())
                pool.scheduleOrThrowOnError([&inventory, &inventory_disk] { inventory_disk(inventory); });
        inventory_disk(inventories.front());
        pool.wait();
    }

    return inventories;
}

/// Pair snapshots with their move markers and group same-index candidates; markers left over after
/// pairing are orphaned.
std::pair<std::map<uint64_t, std::vector<SnapshotRecoveryCandidate>>, std::vector<std::pair<DiskPtr, String>>> groupRecoveryCandidates(
    std::vector<DiskInventory> inventories, const SnapshotFileInfoFactory & make_snapshot_file_info)
{
    std::map<uint64_t, std::vector<SnapshotRecoveryCandidate>> groups;
    std::vector<std::pair<DiskPtr, String>> orphan_markers;
    for (auto & inventory : inventories)
    {
        std::unordered_map<String, String> markers;
        for (auto & [target_name, marker_path] : inventory.markers)
            markers.emplace(target_name, marker_path);

        for (auto & [log_idx, path] : inventory.snapshots)
        {
            SnapshotRecoveryCandidate candidate{
                .info = make_snapshot_file_info(path, inventory.disk, log_idx),
                .marker_path = std::nullopt};
            candidate.info->recovery_precedence = inventory.precedence;
            const String basename = fs::path(path).filename();
            if (auto marker_it = markers.find(basename); marker_it != markers.end())
            {
                candidate.marker_path = marker_it->second;
                markers.erase(marker_it);
            }
            groups[log_idx].push_back(std::move(candidate));
        }
        for (auto & [name, marker_path] : markers)
            orphan_markers.emplace_back(inventory.disk, marker_path);
    }

    return {std::move(groups), std::move(orphan_markers)};
}

/// Resolve one log-index group down to a single candidate, validating move markers and disk
/// precedence; `duplicates` collects the losing copies to keep as recovery backups. Returns nullptr if
/// every candidate in the group was removed.
SnapshotFileInfoPtr selectRecoveryCandidate(
    const LoggerPtr & log, std::vector<SnapshotRecoveryCandidate> & candidates, std::vector<SnapshotFileInfoPtr> & duplicates)
{
    for (auto it = candidates.begin(); it != candidates.end();)
    {
        if (!it->marker_path)
        {
            ++it;
            continue;
        }

        const auto marker = readKeeperMoveMarker(it->info->disk, *it->marker_path);
        if (!marker)
        {
            switch (marker.error())
            {
                case KeeperMoveMarkerParseError::LegacyEmpty:
                    /// An empty marker means that the snapshot creation (or a legacy move) was interrupted,
                    /// so the snapshot is incomplete.
                    LOG_TRACE(
                        log,
                        "Removing incomplete snapshot {} and legacy marker {} from disk {}",
                        it->info->path,
                        *it->marker_path,
                        it->info->disk->getName());
                    removeKeeperFileIfExists(it->info->disk, it->info->path);
                    removeKeeperFileIfExists(it->info->disk, *it->marker_path);
                    it = candidates.erase(it);
                    continue;
                case KeeperMoveMarkerParseError::UnknownVersion:
                    /// Only a newer server writes other marker versions, so this can only happen after a downgrade.
                    it->has_unknown_marker_version = true;
                    ++it;
                    continue;
                case KeeperMoveMarkerParseError::Malformed:
                    break; /// handled as a mismatch below
            }
        }
        else if (it->info->disk->getFileSize(it->info->path) == marker->size
            && computeKeeperFileDigest(it->info->disk, it->info->path) == *marker)
        {
            LOG_TRACE(
                log,
                "Snapshot {} on disk {} matches move marker {}, removing the marker",
                it->info->path,
                it->info->disk->getName(),
                *it->marker_path);
            keepKeeperFileAndRemoveMoveMarker(it->info->disk, it->info->path, it->info->disk, *it->marker_path);
            it->marker_path.reset();
            ++it;
            continue;
        }

        if (candidates.size() == 1)
        {
            LOG_WARNING(
                log,
                "Snapshot {} on disk {} does not match move marker {}; removing the marker and keeping the only recovery candidate",
                it->info->path,
                it->info->disk->getName(),
                *it->marker_path);
            keepKeeperFileAndRemoveMoveMarker(it->info->disk, it->info->path, it->info->disk, *it->marker_path);
            it->marker_path.reset();
            ++it;
            continue;
        }

        LOG_TRACE(
            log,
            "Snapshot {} on disk {} does not match move marker {}, removing the snapshot and marker",
            it->info->path,
            it->info->disk->getName(),
            *it->marker_path);
        removeKeeperFileIfExists(it->info->disk, it->info->path);
        removeKeeperFileIfExists(it->info->disk, *it->marker_path);
        it = candidates.erase(it);
    }

    if (candidates.empty())
        return nullptr;

    /// This can only happen after a downgrade (a newer server wrote the markers).
    /// Keep the highest-precedence copy instead of dropping the last one.
    if (std::ranges::all_of(candidates, &SnapshotRecoveryCandidate::has_unknown_marker_version))
    {
        const auto fallback = std::ranges::max_element(candidates, {}, [](const auto & candidate)
        {
            return candidate.info->recovery_precedence;
        });
        LOG_WARNING(
            log,
            "All snapshot recovery candidates for index {} have an unknown marker version; removing marker {} and using {} on disk {}",
            getLogIdxFromSnapshotPath(fallback->info->path),
            *fallback->marker_path,
            fallback->info->path,
            fallback->info->disk->getName());
        removeKeeperFileIfExists(fallback->info->disk, *fallback->marker_path);
        fallback->marker_path.reset();
        fallback->has_unknown_marker_version = false;
    }

    std::erase_if(candidates, [&](const auto & candidate)
    {
        if (!candidate.has_unknown_marker_version)
            return false;

        LOG_WARNING(
            log,
            "Keeping snapshot {} and unknown-version marker {} on disk {} as a recovery copy; excluding it from replay selection",
            candidate.info->path,
            *candidate.marker_path,
            candidate.info->disk->getName());
        candidate.info->recovery_marker_path = *candidate.marker_path;
        duplicates.push_back(candidate.info);
        return true;
    });

    /// A completed recovery is authoritative for this index, even if archiving its old copies was
    /// interrupted. A later recovery of that file has a higher generation.
    const auto selected = std::ranges::max_element(candidates, {}, [](const auto & candidate)
    {
        return std::pair{getSnapshotRecoveryGeneration(candidate.info->path), candidate.info->recovery_precedence};
    });
    for (const auto & candidate : candidates)
    {
        if (&candidate != &*selected)
        {
            LOG_WARNING(
                log,
                "Keeping duplicate snapshot {} on disk {} as a recovery copy; using {} on disk {}",
                candidate.info->path,
                candidate.info->disk->getName(),
                selected->info->path,
                selected->info->disk->getName());
            duplicates.push_back(candidate.info);
        }
    }
    auto selected_snapshot = selected->info;
    LOG_TRACE(log, "Using snapshot {} from disk {}", selected_snapshot->path, selected_snapshot->disk->getName());
    return selected_snapshot;
}

/// One entry per recovered log index: the snapshot to use and the duplicate copies kept as recovery
/// copies (empty for a single copy).
struct RecoveredSnapshot
{
    uint64_t log_idx = 0;
    SnapshotFileInfoPtr snapshot;
    std::vector<SnapshotFileInfoPtr> duplicates;
};

/// Use a single copy without a move marker directly, and resolve the other groups in a thread pool.
std::vector<RecoveredSnapshot> resolveRecoveryGroups(
    const LoggerPtr & log, std::map<uint64_t, std::vector<SnapshotRecoveryCandidate>> groups, size_t disk_count)
{
    std::vector<RecoveredSnapshot> recovered;

    /// Process independent logical groups concurrently. Markers are resolved before disk precedence.
    std::vector<std::pair<uint64_t, std::vector<SnapshotRecoveryCandidate> *>> unresolved_groups;
    for (auto & [log_idx, candidates] : groups)
    {
        if (candidates.size() == 1 && !candidates.front().marker_path)
        {
            const auto & candidate = candidates.front();
            LOG_TRACE(log, "Using snapshot {} from disk {}", candidate.info->path, candidate.info->disk->getName());
            recovered.push_back({.log_idx = log_idx, .snapshot = candidate.info, .duplicates = {}});
        }
        else
            unresolved_groups.emplace_back(log_idx, &candidates);
    }

    /// Reserve the unresolved slots up front so the thread pool below can write into `recovered`
    /// without triggering a reallocation.
    const size_t first_unresolved = recovered.size();
    recovered.resize(first_unresolved + unresolved_groups.size());
    for (size_t i = 0; i < unresolved_groups.size(); ++i)
        recovered[first_unresolved + i].log_idx = unresolved_groups[i].first;

    if (!unresolved_groups.empty())
    {
        ThreadPool pool(
            CurrentMetrics::KeeperSnapshotRecoveryThreads,
            CurrentMetrics::KeeperSnapshotRecoveryThreadsActive,
            CurrentMetrics::KeeperSnapshotRecoveryThreadsScheduled,
            std::min(disk_count, unresolved_groups.size()),
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (size_t group_index = 0; group_index < unresolved_groups.size(); ++group_index)
        {
            pool.scheduleOrThrowOnError([&, group_index]
            {
                auto & entry = recovered[first_unresolved + group_index];
                entry.snapshot = selectRecoveryCandidate(log, *unresolved_groups[group_index].second, entry.duplicates);
            });
        }
        pool.wait();
    }

    /// `selectRecoveryCandidate` returns nullptr only when it removed every candidate in the group,
    /// before any duplicate could have been recorded.
    std::erase_if(recovered, [](const auto & entry) { return !entry.snapshot; });
    return recovered;
}

void removeOrphanMarkers(const LoggerPtr & log, const std::vector<std::pair<DiskPtr, String>> & orphan_markers)
{
    for (const auto & marker : orphan_markers)
    {
        LOG_TRACE(log, "Removing orphaned snapshot move marker {} from disk {}", marker.second, marker.first->getName());
        removeKeeperFileIfExists(marker.first, marker.second);
    }
}

}

KeeperSnapshotManager::KeeperSnapshotManager(
    size_t snapshots_to_keep_,
    const KeeperContextPtr & keeper_context_,
    bool compress_snapshots_zstd_,
    Int64 snapshot_zstd_compression_level_)
    : snapshots_to_keep(snapshots_to_keep_)
    , compress_snapshots_zstd(compress_snapshots_zstd_)
    , snapshot_zstd_compression_level(validateSnapshotZstdCompressionLevel(snapshot_zstd_compression_level_))
    , keeper_context(keeper_context_)
{
    auto inventories = inventoryDisks(log, keeper_context->getOldSnapshotDisks(), getDisk(), getLatestSnapshotDisk());
    const size_t disk_count = inventories.size();
    auto [groups, orphan_markers] = groupRecoveryCandidates(
        std::move(inventories),
        [this](const String & path, const DiskPtr & disk, uint64_t log_idx) { return makeManagedSnapshotFileInfo(path, disk, log_idx); });
    auto recovered = resolveRecoveryGroups(log, std::move(groups), disk_count);

    for (const auto & entry : recovered)
        existing_snapshots.emplace(entry.log_idx, entry.snapshot);

    /// The retained window always includes the latest snapshot, even with `snapshots_to_keep = 0`:
    /// `KeeperStateMachine::init` has not yet proved that the selected copy is readable, and its
    /// duplicates may be the only readable copies of the snapshot that startup loads.
    std::optional<uint64_t> oldest_retained_idx;
    if (!existing_snapshots.empty())
    {
        const size_t retained_count = std::max<size_t>(snapshots_to_keep, 1);
        const size_t purged_count
            = existing_snapshots.size() > retained_count ? existing_snapshots.size() - retained_count : 0;
        oldest_retained_idx = std::next(existing_snapshots.begin(), purged_count)->first;
    }
    for (auto & entry : recovered)
    {
        /// Finish an interrupted recovery before ordinary maintenance can move or retire files:
        /// copies superseded by a completed recovery of this index are archived, not kept as duplicates.
        const auto selected_generation = getSnapshotRecoveryGeneration(entry.snapshot->path);
        std::erase_if(entry.duplicates, [&](const auto & duplicate)
        {
            if (duplicate->recovery_marker_path || getSnapshotRecoveryGeneration(duplicate->path) >= selected_generation)
                return false;
            archiveSnapshotFile(duplicate);
            return true;
        });

        if (entry.duplicates.empty())
            continue;

        if (oldest_retained_idx && entry.log_idx >= *oldest_retained_idx)
        {
            retained_duplicate_snapshots.emplace(entry.log_idx, std::move(entry.duplicates));
            continue;
        }

        for (const auto & duplicate : entry.duplicates)
        {
            LOG_WARNING(
                log,
                "Removing duplicate snapshot {} on disk {} for log index {} outside the retained window",
                duplicate->path,
                duplicate->disk->getName(),
                entry.log_idx);
            removeKeeperFileIfExists(duplicate->disk, duplicate->path);
            if (duplicate->recovery_marker_path)
                removeKeeperFileIfExists(duplicate->disk, *duplicate->recovery_marker_path);
        }
    }
    removeOrphanMarkers(log, orphan_markers);
}

SnapshotFileInfoPtr KeeperSnapshotManager::writeSnapshotBufferToFile(nuraft::buffer & buffer, uint64_t up_to_log_idx)
{
    const auto snapshot_file_name = getSnapshotFileName(up_to_log_idx, compress_snapshots_zstd);

    ReadBufferFromNuraftBuffer reader(buffer);

    auto tmp_snapshot_file_name = "tmp_" + snapshot_file_name;

    auto disk = getLatestSnapshotDisk();
    LOG_DEBUG(log, "Receiving snapshot {} to {} disk", up_to_log_idx, isLocalDisk(*disk) ? "local" : "remote");

    std::unique_ptr<WriteBuffer> plain_buf;
    try
    {
        /// Create empty marker: if both tmp_<name> and <name> exist on restart, the snapshot
        /// is treated as incomplete and both are removed (see KeeperSnapshotManager constructor).
        {
            auto buf = disk->writeFile(tmp_snapshot_file_name);
            buf->finalize();
        }

        plain_buf = disk->writeFile(snapshot_file_name);
        copyData(reader, *plain_buf);

        const size_t bytes_written = plain_buf->count();
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotWrittenBytes, bytes_written);

        plain_buf->finalize();

        Stopwatch watch;
        plain_buf->sync();
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotFileSyncMicroseconds, watch.elapsedMicroseconds());

        plain_buf.reset();
        removeSnapshotMarker(disk, tmp_snapshot_file_name);
    }
    catch (...)
    {
        cancelAndResetWriteBuffer(plain_buf);
        removeFailedSnapshotArtifacts(disk, snapshot_file_name, tmp_snapshot_file_name, log);
        throw;
    }

    return makeManagedSnapshotFileInfo(snapshot_file_name, disk, up_to_log_idx);
}

SnapshotFileInfoPtr KeeperSnapshotManager::tryReuseRegisteredSnapshot(uint64_t up_to_log_idx) const
{
    if (auto it = existing_snapshots.find(up_to_log_idx); it != existing_snapshots.end())
    {
        LOG_INFO(
            log,
            "Snapshot with log index {} is already registered at path {} on disk {}, reusing existing metadata without rewriting it",
            up_to_log_idx,
            it->second->path,
            it->second->disk->getName());
        return it->second;
    }
    return nullptr;
}

SnapshotFileInfoPtr KeeperSnapshotManager::publishAndRunMaintenance(uint64_t up_to_log_idx, SnapshotFileInfoPtr written)
{
    auto published_snapshot_file_info = publishSnapshotFile(up_to_log_idx, written);
    if (published_snapshot_file_info != written)
        retireUnpublishedSnapshotFile(written);
    runMaintenanceInline(up_to_log_idx);
    return published_snapshot_file_info;
}

SnapshotFileInfoPtr KeeperSnapshotManager::serializeSnapshotBufferToDisk(nuraft::buffer & buffer, uint64_t up_to_log_idx)
{
    if (auto existing = tryReuseRegisteredSnapshot(up_to_log_idx))
        return existing;

    auto snapshot_file_info = writeSnapshotBufferToFile(buffer, up_to_log_idx);
    return publishAndRunMaintenance(up_to_log_idx, snapshot_file_info);
}

std::unique_ptr<SnapshotReceiveCtx> KeeperSnapshotManager::beginSnapshotReceiveToDisk(uint64_t up_to_log_idx)
{
    auto snapshot_file_name = getSnapshotFileName(up_to_log_idx, compress_snapshots_zstd);

    auto disk = getLatestSnapshotDisk();
    LOG_DEBUG(log, "Receiving snapshot {} to {} disk", up_to_log_idx, isLocalDisk(*disk) ? "local" : "remote");
    const auto tmp_snapshot_file_name = "tmp_" + snapshot_file_name;

    try
    {
        /// Create an empty tmp_ marker file. On restart, if both tmp_<name> and <name> exist,
        /// the snapshot is treated as incomplete and both are removed (see constructor).
        {
            auto buf = disk->writeFile(tmp_snapshot_file_name);
            buf->finalize();
        }

        auto write_buf = disk->writeFile(snapshot_file_name);
        return std::make_unique<SnapshotReceiveCtx>(std::move(write_buf), disk, std::move(snapshot_file_name), up_to_log_idx);
    }
    catch (...)
    {
        removeFailedSnapshotArtifacts(disk, snapshot_file_name, tmp_snapshot_file_name, log);
        throw;
    }
}

SnapshotFileInfoPtr KeeperSnapshotManager::finalizeSnapshotReceiveToDisk(SnapshotReceiveCtx & ctx)
{
    const auto tmp_snapshot_file_name = "tmp_" + ctx.snapshot_file_name;

    try
    {
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotWrittenBytes, ctx.write_buf->count());

        ctx.write_buf->finalize();

        Stopwatch watch;
        ctx.write_buf->sync();
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotFileSyncMicroseconds, watch.elapsedMicroseconds());

        ctx.write_buf.reset();
        removeSnapshotMarker(ctx.disk, tmp_snapshot_file_name);
    }
    catch (...)
    {
        cancelAndResetWriteBuffer(ctx.write_buf);
        removeFailedSnapshotArtifacts(ctx.disk, ctx.snapshot_file_name, tmp_snapshot_file_name, log);
        throw;
    }

    auto snapshot_file_info = makeManagedSnapshotFileInfo(ctx.snapshot_file_name, ctx.disk, ctx.log_idx);
    return publishAndRunMaintenance(ctx.log_idx, snapshot_file_info);
}

namespace
{
    constexpr unsigned char ZSTD_COMPRESSED_MAGIC[4] = {0x28, 0xB5, 0x2F, 0xFD};

    /// Holds the trailer and, for up to ~2700 chunks, the whole index frame.
    constexpr size_t CHUNKED_SNAPSHOT_END_READ_BYTES = 64_KiB;

    class MemorySnapshotSource final : public SnapshotSource
    {
    public:
        explicit MemorySnapshotSource(nuraft::ptr<nuraft::buffer> buffer_) : buffer(std::move(buffer_)) {}

        [[nodiscard]] size_t size() const override { return buffer->size(); }

        [[nodiscard]] std::unique_ptr<RangeReader> makeRangeReader() const override { return std::make_unique<MemoryRangeReader>(*buffer); }

        [[nodiscard]] bool inMemory() const override { return true; }

        [[nodiscard]] bool isRemote() const override { return false; }

    private:
        class MemoryRangeReader final : public RangeReader
        {
        public:
            explicit MemoryRangeReader(const nuraft::buffer & buffer_) : buffer(buffer_) {}

            std::string_view read(size_t offset, size_t n) override
            {
                chassert(offset <= buffer.size() && n <= buffer.size() - offset);
                return {reinterpret_cast<const char *>(buffer.data_begin()) + offset, n};
            }

        private:
            const nuraft::buffer & buffer;
        };

        nuraft::ptr<nuraft::buffer> buffer;
    };

    class DiskSnapshotSource final : public SnapshotSource
    {
    public:
        DiskSnapshotSource(DiskPtr disk_, std::string path_, size_t file_size_)
            : disk(std::move(disk_)), path(std::move(path_)), file_size(file_size_)
        {}

        [[nodiscard]] size_t size() const override { return file_size; }

        [[nodiscard]] std::unique_ptr<RangeReader> makeRangeReader() const override { return std::make_unique<DiskRangeReader>(*this); }

        [[nodiscard]] bool inMemory() const override { return false; }

        [[nodiscard]] bool isRemote() const override { return disk->isRemote(); }

    private:
        class DiskRangeReader final : public RangeReader
        {
        public:
            explicit DiskRangeReader(const DiskSnapshotSource & source_) : source(source_) {}

            std::string_view read(size_t offset, size_t n) override
            {
                if (offset > source.file_size || n > source.file_size - offset)
                    throw Exception(
                        ErrorCodes::CORRUPTED_DATA,
                        "Range [{}, {}) is outside the snapshot file {} of {} bytes",
                        offset,
                        offset + n,
                        source.path,
                        source.file_size);
                if (bytes.size() < n)
                    bytes.resize(n);
                if (n == 0)
                    return {};

                if (!in)
                {
                    auto settings = getReadSettings();
                    /// The default `pread_threadpool` has no `readBigAt`.
                    settings.local_fs_settings.method = LocalFSReadMethod::pread;
                    in = source.disk->readFile(source.path, settings, n);
                    read_at = in->supportsReadAt();
                }
                if (read_at)
                {
                    const size_t read_bytes = in->readBigAt(bytes.data(), n, offset, nullptr);
                    if (read_bytes != n)
                        throw Exception(
                            ErrorCodes::CANNOT_READ_ALL_DATA,
                            "Read {} of {} bytes at offset {} of the snapshot file {}",
                            read_bytes,
                            n,
                            offset,
                            source.path);
                    return {bytes.data(), n};
                }
                /// A remote read buffer refuses a read-until position before the data that it has read, and
                /// does not seek past its read-until position: so seek first backwards, set the bound first forwards.
                if (offset < static_cast<size_t>(in->getPosition()))
                {
                    in->seek(static_cast<off_t>(offset), SEEK_SET);
                    in->setReadUntilPosition(offset + n);
                }
                else
                {
                    in->setReadUntilPosition(offset + n);
                    in->seek(static_cast<off_t>(offset), SEEK_SET);
                }
                in->readBigStrict(bytes.data(), n);
                return {bytes.data(), n};
            }

        private:
            const DiskSnapshotSource & source;
            std::unique_ptr<ReadBufferFromFileBase> in;
            bool read_at = false;
            StringWithMemoryTracking bytes;
        };

        DiskPtr disk;
        std::string path;
        size_t file_size;
    };

    /// Whether the file starts with the ZSTD magic; consumes nothing. A file shorter than the magic throws.
    bool peekZstdMagic(ReadBufferFromFileBase & in)
    {
        if (!in.eof() && in.available() >= sizeof(ZSTD_COMPRESSED_MAGIC))
            return memcmp(in.position(), ZSTD_COMPRESSED_MAGIC, sizeof(ZSTD_COMPRESSED_MAGIC)) == 0;
        unsigned char magic[sizeof(ZSTD_COMPRESSED_MAGIC)]{};
        in.readStrict(reinterpret_cast<char *>(magic), sizeof(magic));
        in.seek(0, SEEK_SET);
        return memcmp(magic, ZSTD_COMPRESSED_MAGIC, sizeof(magic)) == 0;
    }

    void checkReadFrame(std::string_view bytes, std::string_view what)
    {
        const size_t found_size = ZSTD_findFrameCompressedSize(bytes.data(), bytes.size());
        if (ZSTD_isError(found_size) || found_size != bytes.size())
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "The {} of the chunked snapshot is not one ZSTD frame of {} bytes ({})",
                what,
                bytes.size(),
                ZSTD_isError(found_size) ? std::string(ZSTD_getErrorName(found_size)) : std::to_string(found_size));
    }
}

nuraft::ptr<nuraft::buffer> KeeperSnapshotManager::deserializeLatestSnapshotBufferFromDisk()
{
    while (!existing_snapshots.empty())
    {
        auto latest_itr = existing_snapshots.rbegin();
        try
        {
            return deserializeSnapshotBufferFromDisk(latest_itr->first);
        }
        catch (const DB::Exception &)
        {
            /// Retire unreadable snapshots through the managed deleter.
            auto retired_info = latest_itr->second;
            retired_info->retired_for_removal.store(true, std::memory_order_release);
            LOG_WARNING(log, "Removing corrupt snapshot {} at path {}",
                        latest_itr->first, retired_info->path);
            existing_snapshots.erase(latest_itr->first);
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    return nullptr;
}

nuraft::ptr<nuraft::buffer> KeeperSnapshotManager::deserializeSnapshotBufferFromDisk(uint64_t up_to_log_idx) const
{
    const auto & snapshot_info = *existing_snapshots.at(up_to_log_idx);
    return deserializeSnapshotBufferFromDisk(snapshot_info);
}

nuraft::ptr<nuraft::buffer> KeeperSnapshotManager::deserializeSnapshotBufferFromDisk(const SnapshotFileInfo & snapshot_info) const
{
    /// Read into a buffer of the file size: a growing buffer would copy the data several times and
    /// hold about twice the file size at its peak. A snapshot file is complete before it is read, so a
    /// file of another size than reported is an error.
    const size_t file_size = snapshot_info.disk->getFileSize(snapshot_info.path);
    auto reader = snapshot_info.disk->readFile(snapshot_info.path, getReadSettings());
    auto buffer = nuraft::buffer::alloc(file_size);
    reader->readStrict(reinterpret_cast<char *>(buffer->data_begin()), file_size);
    if (!reader->eof())
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Snapshot file {} is larger than its reported size of {} bytes",
            snapshot_info.path,
            file_size);
    return buffer;
}

nuraft::ptr<nuraft::buffer> KeeperSnapshotManager::serializeSnapshotToBuffer(const KeeperStorageSnapshot & snapshot) const
{
    std::unique_ptr<WriteBufferFromNuraftBuffer> writer = std::make_unique<WriteBufferFromNuraftBuffer>();
    auto * buffer_raw_ptr = writer.get();

    if (const size_t nodes_per_chunk = getSnapshotNodesPerChunk(keeper_context, compress_snapshots_zstd))
    {
        KeeperStorageSnapshot::serializeChunked(snapshot, *writer, keeper_context, snapshot_zstd_compression_level, nodes_per_chunk);
        writer->finalize();
        return buffer_raw_ptr->getBuffer();
    }

    std::unique_ptr<WriteBuffer> compressed_writer;
    if (compress_snapshots_zstd)
        compressed_writer = wrapWriteBufferWithCompressionMethod(
            std::move(writer), CompressionMethod::Zstd, snapshot_zstd_compression_level);
    else
        /// Pin `LZ4` explicitly: this is the legacy custom-frame snapshot format, so it must stay `LZ4`
        /// independently of the server's default compression codec.
        compressed_writer = std::make_unique<CompressedWriteBuffer>(*writer, CompressionCodecFactory::instance().get("LZ4", {}));

    KeeperStorageSnapshot::serialize(snapshot, *compressed_writer, keeper_context);
    compressed_writer->finalize();
    return buffer_raw_ptr->getBuffer();
}

bool KeeperSnapshotManager::isZstdCompressed(nuraft::ptr<nuraft::buffer> buffer)
{
    ReadBufferFromNuraftBuffer reader(buffer);
    unsigned char magic_from_buffer[4]{};
    reader.readStrict(reinterpret_cast<char *>(&magic_from_buffer), sizeof(magic_from_buffer));
    buffer->pos(0);
    return memcmp(magic_from_buffer, ZSTD_COMPRESSED_MAGIC, 4) == 0;
}

std::unique_ptr<KeeperSnapshotReader> KeeperSnapshotManager::makeSnapshotReader(nuraft::ptr<nuraft::buffer> buffer) const
{
    bool is_zstd_compressed = isZstdCompressed(buffer);

    std::unique_ptr<ReadBuffer> in = std::make_unique<ReadBufferFromNuraftBuffer>(buffer);

    if (is_zstd_compressed)
        in = wrapReadBufferWithCompressionMethod(std::move(in), CompressionMethod::Zstd);
    else
        in = std::make_unique<CompressedReadBuffer>(std::move(in));

    auto reader = std::make_unique<KeeperSnapshotReader>(std::move(in), keeper_context);
    if (is_zstd_compressed)
        reader->detectChunks(std::make_shared<MemorySnapshotSource>(buffer));
    return reader;
}

std::unique_ptr<KeeperSnapshotReader> KeeperSnapshotManager::makeSnapshotReader(const SnapshotFileInfo & snapshot_info) const
{
    const size_t file_size = snapshot_info.disk->getFileSize(snapshot_info.path);
    auto file_in = snapshot_info.disk->readFile(snapshot_info.path, getReadSettings(), file_size);

    const bool is_zstd_compressed = peekZstdMagic(*file_in);

    std::unique_ptr<ReadBuffer> in = std::move(file_in);
    if (is_zstd_compressed)
        in = wrapReadBufferWithCompressionMethod(std::move(in), CompressionMethod::Zstd);
    else
        in = std::make_unique<CompressedReadBuffer>(std::move(in));

    auto reader = std::make_unique<KeeperSnapshotReader>(std::move(in), keeper_context);
    if (is_zstd_compressed)
        reader->detectChunks(std::make_shared<DiskSnapshotSource>(snapshot_info.disk, snapshot_info.path, file_size));
    return reader;
}

SnapshotDeserializationResult KeeperSnapshotManager::deserializeSnapshotFromDisk(
    const SnapshotFileInfo & snapshot_info, KeeperStorage & storage, bool allow_orphaned_nodes_removal) const
{
    auto reader = makeSnapshotReader(snapshot_info);
    reader->allow_orphaned_nodes_removal = allow_orphaned_nodes_removal;
    storage.loadFromSnapshot(*reader);
    LOG_DEBUG(
        log,
        "Loaded snapshot {} from disk {} without reading it into memory: {} chunks read by their streams, {} of them ahead",
        snapshot_info.path,
        snapshot_info.disk->getName(),
        reader->numStreamChunks(),
        reader->numPrefetchedChunks());

    SnapshotDeserializationResult result;
    result.snapshot_meta = reader->snapshot_meta;
    result.cluster_config = reader->cluster_config;
    result.removed_orphan_subtree_roots = std::move(reader->removed_orphan_subtree_roots);
    result.removed_orphan_ephemeral_sessions = std::move(reader->removed_orphan_ephemeral_sessions);
    return result;
}

SnapshotDeserializationResult KeeperSnapshotManager::deserializeSnapshotFromBuffer(
    nuraft::ptr<nuraft::buffer> buffer, KeeperStorage & storage, bool allow_orphaned_nodes_removal) const
{
    auto reader = makeSnapshotReader(std::move(buffer));
    reader->allow_orphaned_nodes_removal = allow_orphaned_nodes_removal;
    storage.loadFromSnapshot(*reader);

    SnapshotDeserializationResult result;
    result.snapshot_meta = reader->snapshot_meta;
    result.cluster_config = reader->cluster_config;
    result.removed_orphan_subtree_roots = std::move(reader->removed_orphan_subtree_roots);
    result.removed_orphan_ephemeral_sessions = std::move(reader->removed_orphan_ephemeral_sessions);
    return result;
}

SnapshotMetadataPtr KeeperSnapshotManager::deserializeSnapshotMetadataFromBuffer(nuraft::ptr<nuraft::buffer> buffer) const
{
    auto reader = makeSnapshotReader(std::move(buffer));
    reader->readMetadata();
    return reader->snapshot_meta;
}

SnapshotDeserializationResult KeeperSnapshotManager::restoreFromLatestSnapshot(KeeperStorage & storage)
{
    if (existing_snapshots.empty())
        return {};

    auto buffer = deserializeLatestSnapshotBufferFromDisk();
    if (!buffer)
        return {};
    /// Orphaned-nodes removal is deliberately NOT allowed here. `KeeperStateMachine::init` is the only
    /// caller that removes orphans, because it is the only one whose caller (`KeeperServer::startup`)
    /// afterwards verifies that no local log entry above the snapshot references the removed nodes.
    /// Pruning from here would skip that verification and could silently diverge this replica.
    return deserializeSnapshotFromBuffer(buffer, storage, /*allow_orphaned_nodes_removal=*/ false);
}

DiskPtr KeeperSnapshotManager::getDisk() const
{
    return keeper_context->getSnapshotDisk();
}

DiskPtr KeeperSnapshotManager::getLatestSnapshotDisk() const
{
    return keeper_context->getLatestSnapshotDisk();
}

void KeeperSnapshotManager::setProtectedSnapshotIndex(uint64_t log_idx)
{
    protected_snapshot_log_idx = log_idx;
}

void KeeperSnapshotManager::setProtectedPendingSnapshotIndex(uint64_t log_idx)
{
    protected_pending_snapshot_log_idx = log_idx;
}

std::vector<SnapshotFileInfoPtr>
KeeperSnapshotManager::detachSnapshotForRemoval(std::map<uint64_t, SnapshotFileInfoPtr>::iterator itr)
{
    const uint64_t log_idx = itr->first;
    std::vector<SnapshotFileInfoPtr> retired;
    auto snapshot_file_info = itr->second;
    snapshot_file_info->retired_for_removal.store(true, std::memory_order_release);
    existing_snapshots.erase(itr);
    retired.push_back(snapshot_file_info);

    if (auto duplicate_it = retained_duplicate_snapshots.find(log_idx); duplicate_it != retained_duplicate_snapshots.end())
    {
        for (auto & duplicate : duplicate_it->second)
        {
            /// A move of the registered snapshot can land on the path of a retained copy. Then the copy is
            /// the registered file itself, and only the registered object, which carries the pins, may unlink it.
            /// `disk` and `path` are mutated only under `snapshots_lock`, which the caller holds.
            if (duplicate->disk == snapshot_file_info->disk && duplicate->path == snapshot_file_info->path)
            {
                LOG_DEBUG(
                    log,
                    "Retained copy {} on disk {} of snapshot {} was replaced by a move of the registered snapshot",
                    duplicate->path,
                    duplicate->disk->getName(),
                    log_idx);
                continue;
            }
            duplicate->retired_for_removal.store(true, std::memory_order_release);
            retired.push_back(std::move(duplicate));
        }
        retained_duplicate_snapshots.erase(duplicate_it);
    }

    return retired;
}

std::vector<SnapshotFileInfoPtr> KeeperSnapshotManager::detachOutdatedSnapshotsIfNeeded(uint64_t just_written_log_idx)
{
    /// Keep the `snapshots_to_keep` newest snapshots, plus the protected (mark-backing) entry,
    /// the pending-install entry, and the just-written entry. Worst-case: snapshots_to_keep + 3.
    std::vector<SnapshotFileInfoPtr> retired_snapshots;
    size_t pinned_below = 0;
    auto candidate = existing_snapshots.begin();
    while (candidate != existing_snapshots.end()
           && existing_snapshots.size() > snapshots_to_keep + pinned_below)
    {
        if (candidate->first == protected_snapshot_log_idx
            || candidate->first == protected_pending_snapshot_log_idx
            || candidate->first == just_written_log_idx)
        {
            ++pinned_below;
            ++candidate;
            continue;
        }
        auto to_remove = candidate;
        ++candidate;
        auto detached = detachSnapshotForRemoval(to_remove);
        retired_snapshots.insert(
            retired_snapshots.end(), std::make_move_iterator(detached.begin()), std::make_move_iterator(detached.end()));
    }
    return retired_snapshots;
}

std::vector<SnapshotMoveCandidate> KeeperSnapshotManager::selectSnapshotsToMove()
{
    std::vector<SnapshotMoveCandidate> move_candidates;
    auto regular_disk = getDisk();
    auto latest_snapshot_disk = getLatestSnapshotDisk();
    auto latest_snapshot_idx = getLatestSnapshotIndex();

    for (auto & [idx, file_info] : existing_snapshots)
    {
        DiskPtr target_disk = (idx == latest_snapshot_idx) ? latest_snapshot_disk : regular_disk;

        if (file_info->disk == target_disk)
            continue;

        if (file_info->retired_for_removal.load(std::memory_order_acquire))
            continue;

        /// A retained recovery copy of this index can occupy the destination path, and it may be the
        /// only readable copy: the move would overwrite it with the registered file.
        if (auto duplicate_it = retained_duplicate_snapshots.find(idx); duplicate_it != retained_duplicate_snapshots.end()
            && std::ranges::any_of(
                duplicate_it->second,
                [&](const auto & duplicate) { return duplicate->disk == target_disk && duplicate->path == file_info->path; }))
        {
            LOG_DEBUG(
                log,
                "Not moving snapshot {} to disk {} because its retained recovery copy occupies {} there",
                idx,
                target_disk->getName(),
                file_info->path);
            continue;
        }

        const int64_t count = file_info.use_count();
        if (count > 1)
        {
            LOG_DEBUG(log, "Deferring move of snapshot {} - has {} outside references", idx, count - 1);
            continue;
        }

        move_candidates.push_back(
            SnapshotMoveCandidate{
                .log_idx = idx,
                .file_info = file_info,
                .source_disk = file_info->disk,
                .source_path = file_info->path,
                .target_disk = target_disk,
                .target_path = file_info->path,
            });
    }

    return move_candidates;
}

SnapshotMaintenanceTasks KeeperSnapshotManager::prepareSnapshotMaintenanceTasks(uint64_t just_written_log_idx)
{
    SnapshotMaintenanceTasks tasks;
    tasks.retired_snapshots = detachOutdatedSnapshotsIfNeeded(just_written_log_idx);
    tasks.move_candidates = selectSnapshotsToMove();
    return tasks;
}

void KeeperSnapshotManager::removeSnapshot(uint64_t log_idx)
{
    /// Tests/tools only: the dropped pins unlink synchronously here; the server reclaims
    /// via the deferred Phase 4 path.
    auto it = existing_snapshots.find(log_idx);
    if (it == existing_snapshots.end())
        throw Exception(ErrorCodes::UNKNOWN_SNAPSHOT, "Unknown snapshot with log index {}", log_idx);
    detachSnapshotForRemoval(it);
}

SnapshotFileInfoPtr KeeperSnapshotManager::writeSnapshotFile(const KeeperStorageSnapshot & snapshot)
{
    return writeSnapshotFile(
        snapshot, getLatestSnapshotDisk(), getSnapshotFileName(snapshot.snapshot_meta->get_last_log_idx(), compress_snapshots_zstd));
}

SnapshotFileInfoPtr KeeperSnapshotManager::writeSnapshotFile(
    const KeeperStorageSnapshot & snapshot, const DiskPtr & disk, const std::string & snapshot_file_name, bool checked_directory_sync)
{
    auto up_to_log_idx = snapshot.snapshot_meta->get_last_log_idx();
    auto tmp_snapshot_file_name = "tmp_" + snapshot_file_name;

    std::unique_ptr<WriteBuffer> writer;
    std::unique_ptr<WriteBuffer> compressed_writer;
    try
    {
        /// Create empty marker: if both tmp_<name> and <name> exist on restart, the snapshot
        /// is treated as incomplete and both are removed (see KeeperSnapshotManager constructor).
        {
            auto dir_sync_guard = checked_directory_sync ? disk->getDirectorySyncGuard("") : nullptr;
            auto buf = disk->writeFile(tmp_snapshot_file_name);
            buf->finalize();
            if (checked_directory_sync)
            {
                buf->sync();
                if (dir_sync_guard)
                    dir_sync_guard->sync();
            }
        }

        writer = disk->writeFile(snapshot_file_name);
        /// The chunked writer and a CompressedWriteBuffer do not own the buffer they write into, so
        /// in these cases the file buffer needs its own finalize and sync. The zstd decorator owns
        /// it and forwards both. `KeeperSnapshotWrittenBytes` counts the uncompressed bytes.
        WriteBuffer * unowned_file_buffer = nullptr;
        size_t bytes_written = 0;
        if (const size_t nodes_per_chunk = getSnapshotNodesPerChunk(keeper_context, compress_snapshots_zstd))
        {
            unowned_file_buffer = writer.get();
            bytes_written = KeeperStorageSnapshot::serializeChunked(
                snapshot, *writer, keeper_context, snapshot_zstd_compression_level, nodes_per_chunk);
        }
        else
        {
            if (compress_snapshots_zstd)
                compressed_writer = wrapWriteBufferWithCompressionMethod(
                    std::move(writer), CompressionMethod::Zstd, snapshot_zstd_compression_level);
            else
            {
                unowned_file_buffer = writer.get();
                /// Pin `LZ4` explicitly: this is the legacy custom-frame snapshot format, so it must stay `LZ4`
                /// independently of the server's default compression codec.
                compressed_writer = std::make_unique<CompressedWriteBuffer>(*writer, CompressionCodecFactory::instance().get("LZ4", {}));
            }

            const size_t bytes_before = compressed_writer->count();
            KeeperStorageSnapshot::serialize(snapshot, *compressed_writer, keeper_context);
            bytes_written = compressed_writer->count() - bytes_before;
            compressed_writer->finalize();
        }
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotWrittenBytes, bytes_written);

        if (unowned_file_buffer)
            unowned_file_buffer->finalize();
        WriteBuffer & file_buffer = unowned_file_buffer ? *unowned_file_buffer : *compressed_writer;

        Stopwatch watch;
        file_buffer.sync();
        ProfileEvents::increment(ProfileEvents::KeeperSnapshotFileSyncMicroseconds, watch.elapsedMicroseconds());

        compressed_writer.reset();
        writer.reset();
        removeSnapshotMarker(disk, tmp_snapshot_file_name, checked_directory_sync);
    }
    catch (...)
    {
        cancelAndResetWriteBuffer(compressed_writer);
        cancelAndResetWriteBuffer(writer);
        removeFailedSnapshotArtifacts(disk, snapshot_file_name, tmp_snapshot_file_name, log);
        throw;
    }

    return makeManagedSnapshotFileInfo(snapshot_file_name, disk, up_to_log_idx);
}

SnapshotFileInfoPtr KeeperSnapshotManager::rewriteSnapshotAfterRecovery(const KeeperStorageSnapshot & snapshot)
{
    if (keeper_context->getServerState() != KeeperContext::Phase::INIT)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Snapshot recovery is only allowed during startup");

    const auto log_idx = snapshot.snapshot_meta->get_last_log_idx();
    auto original = existing_snapshots.at(log_idx);
    const auto generation = getSnapshotRecoveryGeneration(original->path);
    if (generation == std::numeric_limits<uint64_t>::max())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Snapshot recovery generation overflow for index {}", log_idx);

    /// Never replace an existing file: plain object storage cannot rename, and replacement on
    /// other object disks can unlink the destination before installing the source. The marker
    /// protects an incomplete write; removing it commits the higher recovery generation on disk.
    auto repaired = writeSnapshotFile(
        snapshot,
        getLatestSnapshotDisk(),
        getSnapshotFileName(log_idx, compress_snapshots_zstd, generation + 1),
        /*checked_directory_sync=*/true);

    /// From this point the repaired file must survive any subsequent failure. Restart will prefer
    /// it and finish archiving old copies, so never retire it as an unpublished write.
    auto & old_copies = retained_duplicate_snapshots[log_idx];
    /// A move of the registered snapshot can land on the path of a retained copy (see `detachSnapshotForRemoval`).
    /// Archive that file once: archiving the alias after the original would read an already removed path.
    std::erase_if(
        old_copies, [&](const SnapshotFileInfoPtr & copy) { return copy->disk == original->disk && copy->path == original->path; });
    old_copies.push_back(original);
    existing_snapshots.at(log_idx) = repaired;
    while (!old_copies.empty())
    {
        archiveSnapshotFile(old_copies.back());
        old_copies.pop_back();
    }
    retained_duplicate_snapshots.erase(log_idx);
    LOG_WARNING(log, "Persisted recovered snapshot {} at {} on disk {}", log_idx, repaired->path, repaired->disk->getName());
    return repaired;
}

void KeeperSnapshotManager::archiveSnapshotFile(const SnapshotFileInfoPtr & file_info)
{
    const auto & disk = file_info->disk;
    if (!file_info->path.starts_with("orphaned_"))
    {
        auto backup_path = "orphaned_" + file_info->path;
        {
            auto dir_sync_guard = disk->getDirectorySyncGuard("");
            auto reader = disk->readFile(file_info->path, getReadSettings());
            auto writer = disk->writeFile(backup_path);
            copyData(*reader, *writer);
            writer->finalize();
            writer->sync();
            if (dir_sync_guard)
                dir_sync_guard->sync();
        }

        auto dir_sync_guard = disk->getDirectorySyncGuard("");
        disk->removeFile(file_info->path);
        /// A failed directory sync can be retried without trying to read an already removed file.
        file_info->path.swap(backup_path);
        LOG_WARNING(
            log, "Removed superseded snapshot {} after preserving it at {} on disk {}", backup_path, file_info->path, disk->getName());
        if (dir_sync_guard)
            dir_sync_guard->sync();
    }
    else if (auto dir_sync_guard = disk->getDirectorySyncGuard(""))
        dir_sync_guard->sync();
}

SnapshotFileInfoPtr KeeperSnapshotManager::serializeSnapshotToDisk(const KeeperStorageSnapshot & snapshot)
{
    auto up_to_log_idx = snapshot.snapshot_meta->get_last_log_idx();
    if (auto existing = tryReuseRegisteredSnapshot(up_to_log_idx))
        return existing;

    auto snapshot_file_info = writeSnapshotFile(snapshot);
    return publishAndRunMaintenance(up_to_log_idx, snapshot_file_info);
}

SnapshotFileInfoPtr KeeperSnapshotManager::publishSnapshotFile(uint64_t up_to_log_idx, SnapshotFileInfoPtr file_info)
{
    if (!file_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot publish empty snapshot file info for log index {}", up_to_log_idx);

    auto [it, inserted] = existing_snapshots.emplace(up_to_log_idx, file_info);
    if (inserted)
        return file_info;

    LOG_INFO(
        log,
        "Snapshot with log index {} is already registered at path {} on disk {}, reusing existing metadata",
        up_to_log_idx,
        it->second->path,
        it->second->disk->getName());
    return it->second;
}

void KeeperSnapshotManager::retireUnpublishedSnapshotFile(const SnapshotFileInfoPtr & file_info) const
{
    if (file_info)
        file_info->retired_for_removal.store(true, std::memory_order_release);
}

bool KeeperSnapshotManager::publishMovedSnapshotIfValid(const SnapshotMoveCandidate & candidate)
{
    const auto it = existing_snapshots.find(candidate.log_idx);
    if (it == existing_snapshots.end())
    {
        LOG_DEBUG(log, "Rejecting move publication for snapshot {} because metadata is absent", candidate.log_idx);
        return false;
    }

    if (it->second != candidate.file_info)
    {
        LOG_DEBUG(log, "Rejecting move publication for snapshot {} because metadata was replaced", candidate.log_idx);
        return false;
    }

    /// `disk`/`path` are mutated only under `snapshots_lock`; a concurrent pin release
    /// can only lower `use_count`, i.e. reject a move, never make one unsafe.
    if (candidate.file_info->disk != candidate.source_disk || candidate.file_info->path != candidate.source_path)
    {
        LOG_DEBUG(log, "Rejecting move publication for snapshot {} because source metadata changed", candidate.log_idx);
        return false;
    }

    if (candidate.file_info->retired_for_removal.load(std::memory_order_acquire))
    {
        LOG_DEBUG(log, "Rejecting move publication for retired snapshot {}", candidate.log_idx);
        return false;
    }

    const int64_t count = candidate.file_info.use_count();
    if (count != 2)
    {
        LOG_DEBUG(log, "Rejecting move publication for snapshot {} because it has {} shared references", candidate.log_idx, count);
        return false;
    }

    auto latest_snapshot_idx = getLatestSnapshotIndex();
    DiskPtr current_target_disk = (candidate.log_idx == latest_snapshot_idx) ? getLatestSnapshotDisk() : getDisk();
    if (current_target_disk != candidate.target_disk)
    {
        LOG_DEBUG(log, "Rejecting move publication for snapshot {} because target disk role changed", candidate.log_idx);
        return false;
    }

    candidate.file_info->disk = candidate.target_disk;
    candidate.file_info->path = candidate.target_path;
    return true;
}

bool KeeperSnapshotManager::tryRemoveUnpublishedMoveTarget(const DiskPtr & target_disk, const std::string & target_path) const
{
    try
    {
        /// The destination goes first: without it, a leftover move marker is an orphan that startup
        /// removes, while a destination without its marker could be accepted as a snapshot.
        removeKeeperFileIfExists(target_disk, target_path);
        removeKeeperFileIfExists(target_disk, getKeeperMoveMarkerPath(target_path));
        LOG_DEBUG(log, "Removed leftover snapshot file {} of a move from disk {}", target_path, target_disk->getName());
        return true;
    }
    catch (...)
    {
        tryLogCurrentException(
            log,
            fmt::format("Failed to remove leftover snapshot file {} of a move from disk {}", target_path, target_disk->getName()));
        return false;
    }
}

void KeeperSnapshotManager::retryPendingMoveTargetCleanupsLocked()
{
    /// Like the move itself, this only frees a disk, so it is not refused under memory pressure.
    /// It also keeps the predicate below from throwing in the middle of `std::erase_if`.
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    std::erase_if(
        pending_move_target_cleanups,
        [&](const auto & pending) { return !pending.move_in_progress && tryRemoveUnpublishedMoveTarget(pending.disk, pending.path); });
}

void KeeperSnapshotManager::retryPendingMoveTargetCleanups()
{
    std::lock_guard lock(pending_move_target_cleanups_mutex);
    retryPendingMoveTargetCleanupsLocked();
}

size_t KeeperSnapshotManager::getPendingMoveTargetCleanupsCount() const
{
    std::lock_guard lock(pending_move_target_cleanups_mutex);
    return pending_move_target_cleanups.size();
}

bool KeeperSnapshotManager::moveSnapshotCandidate(
    const SnapshotMoveCandidate & candidate,
    const std::function<bool(const SnapshotMoveCandidate &)> & publish_moved_snapshot)
{
    const auto is_same_target = [&](const PendingMoveTargetCleanup & pending)
    {
        return pending.disk == candidate.target_disk && pending.path == candidate.target_path;
    };

    /// Copied before the destination is owned, so that nothing allocates between taking the ownership and
    /// installing the guard below, which hands the source over to the cleanup list without allocating.
    std::string leftover_source_path = candidate.source_path;

    {
        /// A destination left by an earlier failed move is removed only while it is in the list,
        /// under its mutex, and a move starts only after its destination has left the list. So a retried
        /// removal can never unlink a destination that a later move has published.
        std::lock_guard lock(pending_move_target_cleanups_mutex);
        retryPendingMoveTargetCleanupsLocked();
        if (std::ranges::any_of(pending_move_target_cleanups, is_same_target))
        {
            LOG_WARNING(
                log,
                "Not moving snapshot {} to disk {} because the destination {} of an earlier failed move is not removed yet",
                candidate.log_idx,
                candidate.target_disk->getName(),
                candidate.target_path);
            return false;
        }

        /// Take the ownership of the destination before the move can create it. This is the only
        /// allocation the ownership needs, and if it fails here, nothing exists on the target disk yet.
        /// While the move runs, the entry is skipped by the removal retries of other threads.
        pending_move_target_cleanups.push_back({candidate.target_disk, candidate.target_path, /*move_in_progress=*/ true});
    }

    bool metadata_published = false;
    /// Whether this move may have written the destination or its marker.
    bool target_touched = true;
    /// Whether the move published the destination but could not remove the source.
    bool source_removal_failed = false;
    {
        /// Settle the ownership on every way out, without allocating: a published or untouched
        /// destination leaves the list, an unpublished one stays in it for the removal. When the
        /// destination is published but the source could not be removed, no snapshot metadata points
        /// to the source anymore, so neither retention nor the startup recovery of a running server
        /// would ever remove it: the entry is reused to own the source until a maintenance pass removes it.
        SCOPE_EXIT({
            std::lock_guard lock(pending_move_target_cleanups_mutex);
            const auto it = std::ranges::find_if(pending_move_target_cleanups, is_same_target);
            chassert(it != pending_move_target_cleanups.end() && it->move_in_progress);
            if (it == pending_move_target_cleanups.end())
                return;
            if (metadata_published && source_removal_failed)
            {
                it->disk = candidate.source_disk;
                it->path.swap(leftover_source_path);
                it->move_in_progress = false;
            }
            else if (metadata_published || !target_touched)
                pending_move_target_cleanups.erase(it);
            else
                it->move_in_progress = false;
        });

        try
        {
            const auto move_result = moveFileBetweenDisks(
                candidate.source_disk,
                candidate.source_path,
                candidate.target_disk,
                candidate.target_path,
                /// Returning false keeps the source file; the caller owns target cleanup.
                [&] { metadata_published = publish_moved_snapshot(candidate); return metadata_published; },
                log,
                keeper_context);

            if (!move_result)
            {
                target_touched = move_result.error() != KeeperMoveError::FailedBeforeMarkerPublication;
                source_removal_failed = move_result.error() == KeeperMoveError::DestinationPublishedSourceRemovalFailed;
                if (move_result.error() != KeeperMoveError::CallbackRejectedOrThrew)
                    LOG_WARNING(
                        log,
                        "Failed to move snapshot {} from {} on disk {} to {} on disk {} at stage {}",
                        candidate.log_idx,
                        candidate.source_path,
                        candidate.source_disk->getName(),
                        candidate.target_path,
                        candidate.target_disk->getName(),
                        magic_enum::enum_name(move_result.error()));
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to move snapshot {}", candidate.log_idx));
        }
    }

    /// An unpublished destination must not survive, whatever stage the move failed at: the metadata
    /// still points to the source, so retention removes only the source when it retires the snapshot,
    /// and the destination with its marker would stay on the disk until restart. If the removal fails
    /// too, the destination stays in the list and every later maintenance pass retries it.
    if (!metadata_published && target_touched)
        retryPendingMoveTargetCleanups();
    return metadata_published;
}

void KeeperSnapshotManager::runMaintenanceInline(uint64_t just_written_log_idx)
{
    /// Best-effort: swallow all exceptions so a failure here never unregisters the just-written snapshot.
    try
    {
        SnapshotMaintenanceTasks tasks = prepareSnapshotMaintenanceTasks(just_written_log_idx);
        tasks.retired_snapshots.clear();
        retryPendingMoveTargetCleanups();
        for (const auto & candidate : tasks.move_candidates)
            moveSnapshotCandidate(candidate, [this](const SnapshotMoveCandidate & move_candidate)
            {
                return publishMovedSnapshotIfValid(move_candidate);
            });
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to cleanup and/or move older snapshots");
    }
}

size_t KeeperSnapshotManager::getLatestSnapshotIndex() const
{
    if (!existing_snapshots.empty())
        return existing_snapshots.rbegin()->first;
    return 0;
}

SnapshotFileInfoPtr KeeperSnapshotManager::getLatestSnapshotInfo() const
{
    if (existing_snapshots.empty())
        return nullptr;
    auto it = existing_snapshots.find(getLatestSnapshotIndex());
    if (it == existing_snapshots.end())
        return nullptr;

    /// Return the map entry so callers pin the same file and deleter state.
    try
    {
        if (it->second->disk->existsFile(it->second->path))
            return it->second;
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
    return nullptr;
}

std::map<uint64_t, SnapshotFileInfoPtr> KeeperSnapshotManager::getExistingSnapshots(const std::lock_guard<std::mutex> & /*snapshots_lock*/) const
{
    return existing_snapshots;
}

SnapshotFileInfoPtr KeeperSnapshotManager::getSnapshotPin(uint64_t log_idx) const
{
    auto it = existing_snapshots.find(log_idx);
    if (it == existing_snapshots.end())
        return nullptr;
    return it->second;
}

KeeperSnapshotReader::KeeperSnapshotReader(std::unique_ptr<ReadBuffer> in_, KeeperContextPtr keeper_context_)
    : keeper_context(keeper_context_), in(std::move(in_)) {}

void KeeperSnapshotReader::readMetadata()
{
    uint8_t version = 0;
    readBinary(version, *in);
    if (version > static_cast<uint8_t>(MAX_SUPPORTED_SNAPSHOT_VERSION))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported snapshot version {}", version);
    current_version = static_cast<SnapshotVersion>(version);

    snapshot_meta = deserializeSnapshotMetadata(*in);

    if (version >= SnapshotVersion::V5)
    {
        readBinary(commit_zxid, *in);
        uint8_t digest_version = 0;
        readBinary(digest_version, *in);
        if (digest_version != static_cast<uint8_t>(KeeperDigestVersion::NO_DIGEST))
        {
            readBinary(nodes_digest, *in);
            if (digest_version != static_cast<uint8_t>(KEEPER_CURRENT_DIGEST_VERSION))
                nodes_digest = 0;
        }
    }
    else
    {
        commit_zxid = snapshot_meta->get_last_log_idx();
        old_snapshot_zxid = commit_zxid;
    }

    readBinary(session_id_counter, *in);
}

void KeeperSnapshotReader::readACLMapAndNodeCount()
{
    /// Before V1 we serialized ACL without acl_map
    if (current_version >= SnapshotVersion::V1)
    {
        size_t acls_map_size = 0;

        readBinary(acls_map_size, *in);
        size_t current_map_size = 0;
        while (current_map_size < acls_map_size)
        {
            ACLId acl_id = 0;
            if (current_version >= SnapshotVersion::V7)
            {
                readBinary(acl_id, *in);
            }
            else
            {
                /// V1-V6 stored acl_id as uint64_t (8 bytes)
                uint64_t acl_id_64 = 0;
                readBinary(acl_id_64, *in);
                if (acl_id_64 > std::numeric_limits<ACLId>::max())
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "ACL ID in snapshot is too large: {}", acl_id_64);
                acl_id = static_cast<ACLId>(acl_id_64);
            }

            size_t acls_size = 0;
            readBinary(acls_size, *in);
            Coordination::ACLs acls;
            for (size_t i = 0; i < acls_size; ++i)
            {
                Coordination::ACL acl;
                readBinary(acl.permissions, *in);
                readBinary(acl.scheme, *in);
                readBinary(acl.id, *in);
                acls.push_back(acl);
            }

            if (!keeper_context->shouldBlockACL())
                acl_map.addMapping(acl_id, acls);
            current_map_size++;
        }
    }

    readBinary(node_count, *in);
    /// The loaders reserve hash tables for this many nodes, and the size of a table wraps around near 2^62.
    if (node_count > (1ULL << 40))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Node count in snapshot is too big: {}", node_count);
}

bool KeeperSnapshotReader::detectChunks(std::shared_ptr<const SnapshotSource> source_)
{
    const size_t size = source_->size();
    if (size < CHUNKED_SNAPSHOT_TRAILER_SIZE)
        return false;

    /// This reader also reads the header and the tail (`tail_reader`): opening one costs a request on `s3_plain`.
    auto end_reader = source_->makeRangeReader();
    const size_t end_size = std::min(size, CHUNKED_SNAPSHOT_END_READ_BYTES);
    const std::string_view end_bytes = end_reader->read(size - end_size, end_size);
    const char * const trailer = end_bytes.data() + end_size - CHUNKED_SNAPSHOT_TRAILER_SIZE;
    if (unalignedLoadLittleEndian<UInt32>(trailer + sizeof(UInt64)) != CHUNKED_SNAPSHOT_TAG)
        return false;

    const auto reject = [&](std::string_view reason)
    {
        LOG_WARNING(getLogger("KeeperSnapshotReader"), "The chunk index of the snapshot is not valid ({}), the snapshot is read sequentially", reason);
        chunks.clear();
        return false;
    };

    /// The skippable frame: magic, content size, content (the index and the trailer). Its size, and so
    /// the number of chunks, is known from `index_offset` alone, so all sizes are checked before the
    /// frame is parsed, and no read of the parse below can fail.

    /// Magic and content size.
    constexpr size_t frame_header_size = 2 * sizeof(UInt32);
    /// Version, chunk count, tail offset and tail size.
    constexpr size_t fixed_fields_size = sizeof(UInt8) + 3 * sizeof(UInt64);
    /// Offset, compressed size and node count of one chunk.
    constexpr size_t chunk_fields_size = 3 * sizeof(UInt64);
    /// `CityHash64` of the fields, then the trailer.
    constexpr size_t checksum_and_trailer_size = sizeof(UInt64) + CHUNKED_SNAPSHOT_TRAILER_SIZE;
    const UInt64 index_offset = unalignedLoadLittleEndian<UInt64>(trailer);
    /// The frame must fit before the end, and hold at least an index with no chunks. Checked in this
    /// order, `size - index_offset` cannot wrap around.
    if (index_offset > size || size - index_offset < frame_header_size + fixed_fields_size + checksum_and_trailer_size)
        return reject("index offset out of range");
    /// The frame goes from `index_offset` to the end of the snapshot.
    const size_t frame_size = size - index_offset;
    /// The fields that the checksum covers: the frame without its header, the checksum and the trailer.
    const size_t fields_size = frame_size - frame_header_size - checksum_and_trailer_size;
    /// After the fixed fields, only whole chunk entries are left.
    if ((fields_size - fixed_fields_size) % chunk_fields_size != 0)
        return reject("index size does not match a whole number of chunks");

    /// Parsed in the order in which `writeChunkedSnapshotIndex` writes it.
    const std::string_view frame_bytes
        = frame_size <= end_size ? end_bytes.substr(end_size - frame_size) : end_reader->read(index_offset, frame_size);
    ReadBufferFromMemory frame(frame_bytes);
    const auto read_uint64 = [&]
    {
        UInt64 value = 0;
        readBinaryLittleEndian(value, frame);
        return value;
    };

    UInt32 magic = 0;
    UInt32 content_size = 0;
    readBinaryLittleEndian(magic, frame);
    readBinaryLittleEndian(content_size, frame);
    if (magic != CHUNKED_SNAPSHOT_SKIPPABLE_MAGIC || content_size != frame_size - frame_header_size)
        return reject("no skippable frame at the index offset");

    const char * const fields_begin = frame.position();
    UInt8 index_version = 0;
    readBinaryLittleEndian(index_version, frame);
    if (index_version != CHUNKED_SNAPSHOT_INDEX_VERSION)
        return reject(fmt::format("unknown index version {}", static_cast<unsigned>(index_version)));
    const UInt64 num_chunks = read_uint64();
    /// The count must be the number of entries that the size has room for.
    if (num_chunks != (fields_size - fixed_fields_size) / chunk_fields_size)
        return reject("index size does not match the chunk count");
    chunks.resize(num_chunks);
    for (auto & chunk : chunks)
    {
        chunk.offset = read_uint64();
        chunk.compressed_size = read_uint64();
        chunk.nodes = read_uint64();
    }
    tail_offset = read_uint64();
    tail_compressed_size = read_uint64();

    if (read_uint64() != CityHash_v1_0_2::CityHash64(fields_begin, fields_size))
        return reject("index checksum mismatch");
    /// Only the trailer is left, and it was read at the start.
    chassert(frame.available() == CHUNKED_SNAPSHOT_TRAILER_SIZE);

    /// Each indexed range must be exactly one ZSTD frame, and the frames must follow each other with
    /// no gap: header, chunks, tail, index. Then every byte of the snapshot is in a known frame.
    /// On a disk, only the header frame is checked here, the others when they are read (`checkReadFrame`).
    std::unique_ptr<SnapshotSource::RangeReader> whole_reader;
    if (source_->inMemory())
        whole_reader = source_->makeRangeReader();
    const char * const data = whole_reader ? whole_reader->read(0, size).data() : nullptr;
    const auto is_frame_at = [&](size_t offset, size_t compressed_size)
    {
        if (offset >= index_offset || compressed_size == 0 || compressed_size > index_offset - offset)
            return false;
        if (!data)
            return true;
        const size_t found_size = ZSTD_findFrameCompressedSize(data + offset, index_offset - offset);
        return !ZSTD_isError(found_size) && found_size == compressed_size;
    };

    size_t expected_offset = chunks.empty() ? tail_offset : chunks.front().offset;
    if (!is_frame_at(0, expected_offset))
        return reject("no header frame before the first chunk");
    if (!data)
    {
        /// The index is parsed, so the end of the snapshot in `end_reader` is not needed any more.
        const std::string_view header = end_reader->read(0, expected_offset);
        const size_t found_size = ZSTD_findFrameCompressedSize(header.data(), header.size());
        if (ZSTD_isError(found_size) || found_size != expected_offset)
            return reject("no header frame before the first chunk");
    }
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        if (chunks[i].offset != expected_offset || chunks[i].nodes == 0 || !is_frame_at(chunks[i].offset, chunks[i].compressed_size))
            return reject(fmt::format("chunk {} is not one ZSTD frame with nodes after the previous frame", i));
        expected_offset = chunks[i].offset + chunks[i].compressed_size;
    }
    if (tail_offset != expected_offset || !is_frame_at(tail_offset, tail_compressed_size) || tail_offset + tail_compressed_size != index_offset)
        return reject("the tail frame does not follow the last chunk or does not end at the index");

    source = std::move(source_);
    tail_reader = std::move(end_reader);
    return true;
}

std::vector<std::unique_ptr<KeeperSnapshotReader::Stream>> KeeperSnapshotReader::createStreams(size_t n)
{
    chassert(n >= 1);
    std::vector<std::unique_ptr<Stream>> streams;

    /// V0 snapshots store ACLs inline, and `readNodeDataAndStats` converts them on the fly, so they
    /// are read sequentially.
    size_t indexed_nodes = 0;
    for (const auto & chunk : chunks)
        indexed_nodes += chunk.nodes;
    if (n > 1 && !chunks.empty() && current_version >= SnapshotVersion::V1)
    {
        if (indexed_nodes == node_count)
        {
            chunked_streams = true;
            const size_t num_streams = std::min(n, chunks.size());
            num_chunked_streams = num_streams;
            if (!source->inMemory())
            {
                const UInt64 configured = keeper_context->getCoordinationSettings()[CoordinationSetting::snapshot_load_read_ahead_chunks];
                read_ahead_chunks = chooseReadAheadChunks(configured, source->isRemote());
            }
            for (size_t i = 0; i < num_streams; ++i)
                streams.push_back(std::unique_ptr<Stream>(new Stream(*this, /*chunked_=*/ true)));
            return streams;
        }
        LOG_WARNING(
            getLogger("KeeperSnapshotReader"),
            "The chunk index of the snapshot has {} nodes, the snapshot has {}, the snapshot is read sequentially",
            indexed_nodes,
            node_count);
    }

    streams.push_back(std::unique_ptr<Stream>(new Stream(*this, /*chunked_=*/ false)));
    return streams;
}

KeeperSnapshotReader::Stream::~Stream()
{
    for (auto & pending : pending_chunks)
        if (pending->thread)
            pending->thread->join();
}

void KeeperSnapshotReader::Stream::startReadAhead()
{
    while (!read_ahead_off && pending_chunks.size() < parent.read_ahead_chunks)
    {
        /// Hold k chunks ahead only while k chunks per stream are not taken yet, so that near the end no
        /// chunk waits behind a busy stream while another stream has nothing to read.
        const size_t taken = parent.next_chunk.load(std::memory_order_relaxed);
        const size_t untaken = taken < parent.chunks.size() ? parent.chunks.size() - taken : 0;
        if ((pending_chunks.size() + 1) * parent.num_chunked_streams > untaken)
            return;
        const size_t chunk_idx = parent.next_chunk.fetch_add(1, std::memory_order_relaxed);
        if (chunk_idx >= parent.chunks.size())
            return;

        auto & pending = *pending_chunks.emplace_back(std::make_unique<PendingChunk>());
        pending.chunk = chunk_idx;
        if (spare_readers.empty())
            pending.reader = parent.source->makeRangeReader();
        else
        {
            pending.reader = std::move(spare_readers.back());
            spare_readers.pop_back();
        }
        const auto read = [&pending, offset = parent.chunks[chunk_idx].offset, size = parent.chunks[chunk_idx].compressed_size]
        {
            try
            {
                pending.bytes = pending.reader->read(offset, size);
            }
            catch (...)
            {
                pending.exception = std::current_exception();
            }
        };
        try
        {
            pending.thread = std::make_unique<ThreadFromGlobalPool>(read);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("KeeperSnapshotReader"), "Cannot start a thread to read a snapshot chunk ahead, reading it in the stream");
            read_ahead_off = true;
            read();
            return;
        }
        parent.prefetched_chunks.fetch_add(1, std::memory_order_relaxed);
        size_t max_ahead = parent.max_chunks_ahead.load(std::memory_order_relaxed);
        while (pending_chunks.size() > max_ahead && !parent.max_chunks_ahead.compare_exchange_weak(max_ahead, pending_chunks.size(), std::memory_order_relaxed))
        {
        }
    }
}

bool KeeperSnapshotReader::Stream::readNodePathSize(size_t & out_path_size)
{
    if (chunked)
    {
        while (nodes_left_in_chunk == 0)
        {
            /// A chunk must end with its last node.
            if (chunk_in && !chunk_in->eof())
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Chunk {} of the snapshot has data after its last node", current_chunk);

            /// The previous chunk's reader may point into the memory of `chunk_reader`.
            chunk_in.reset();

            size_t chunk_idx = 0;
            std::string_view bytes;
            if (chunk_reader && !pending_chunks.empty())
                spare_readers.push_back(std::move(chunk_reader));
            if (!pending_chunks.empty())
            {
                const std::unique_ptr<PendingChunk> pending = std::move(pending_chunks.front());
                pending_chunks.pop_front();
                if (pending->thread)
                    pending->thread->join();
                if (pending->exception)
                    std::rethrow_exception(pending->exception);
                chunk_idx = pending->chunk;
                bytes = pending->bytes;
                chunk_reader = std::move(pending->reader);
            }
            else
            {
                chunk_idx = parent.next_chunk.fetch_add(1, std::memory_order_relaxed);
                if (chunk_idx >= parent.chunks.size())
                {
                    chunk_reader.reset();
                    spare_readers.clear();
                    in = nullptr;
                    return false;
                }
                if (!chunk_reader && !spare_readers.empty())
                {
                    chunk_reader = std::move(spare_readers.back());
                    spare_readers.pop_back();
                }
                if (!chunk_reader)
                    chunk_reader = parent.source->makeRangeReader();
                const auto & chunk = parent.chunks[chunk_idx];
                bytes = chunk_reader->read(chunk.offset, chunk.compressed_size);
            }

            const auto & chunk = parent.chunks[chunk_idx];
            if (!parent.source->inMemory())
            {
                checkReadFrame(bytes, fmt::format("chunk {}", chunk_idx));
                startReadAhead();
            }
            chunk_in = wrapReadBufferWithCompressionMethod(std::make_unique<ReadBufferFromMemory>(bytes), CompressionMethod::Zstd);
            in = chunk_in.get();
            current_chunk = chunk_idx;
            nodes_left_in_chunk = chunk.nodes;
        }
        --nodes_left_in_chunk;
    }
    else if (nodes_read >= parent.node_count)
        return false;

    ++nodes_read;
    readVarUInt(out_path_size, *in);
    if (out_path_size == 0)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Snapshot contains an empty node path");
    if (out_path_size > static_cast<size_t>(INT32_MAX))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Node path size in snapshot is too big: {}", out_path_size);
    return true;
}

void KeeperSnapshotReader::Stream::readNodePathAndDataSize(char * out_path, size_t path_size, size_t & out_data_size)
{
    in->readStrict(out_path, path_size);
    readVarUInt(out_data_size, *in);

    if (out_data_size > static_cast<size_t>(INT32_MAX))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Node data size in snapshot is too big: {}", out_data_size);
}

void KeeperSnapshotReader::Stream::readNodeDataAndStats(std::string_view path, char * out_data, size_t data_size, KeeperNodeStats & out_stats)
{
    bool cleanup_acl = parent.keeper_context->shouldBlockACL();
    SnapshotVersion version = parent.current_version;

    in->readStrict(out_data, data_size);

    bool add_usage = true;
    if (version >= SnapshotVersion::V7)
    {
        readBinary(out_stats.acl_id, *in);
    }
    else if (version >= SnapshotVersion::V1)
    {
        /// V1-V6 stored acl_id as uint64_t
        uint64_t acl_id_64 = 0;
        readBinary(acl_id_64, *in);

        /// Some strange ACL ID during deserialization from ZooKeeper
        if (acl_id_64 == std::numeric_limits<uint64_t>::max())
            acl_id_64 = 0;

        if (acl_id_64 > std::numeric_limits<ACLId>::max())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "ACL ID in snapshot is too large: {}", acl_id_64);
        out_stats.acl_id = static_cast<ACLId>(acl_id_64);
    }
    else if (version == SnapshotVersion::V0)
    {
        /// Deserialize ACL
        size_t acls_size = 0;
        readBinary(acls_size, *in);
        Coordination::ACLs acls;
        for (size_t i = 0; i < acls_size; ++i)
        {
            Coordination::ACL acl;
            readBinary(acl.permissions, *in);
            readBinary(acl.scheme, *in);
            readBinary(acl.id, *in);
            acls.push_back(acl);
        }

        add_usage = false; // convertACLs increments usage counter
        if (!cleanup_acl)
            out_stats.acl_id = parent.acl_map.convertACLs(acls);
    }

    if (cleanup_acl)
        out_stats.acl_id = 0;
    else if (add_usage && chunked)
    {
        if (out_stats.acl_id != 0)
            ++acl_usage[out_stats.acl_id];
    }
    else if (add_usage)
        parent.acl_map.addUsage(out_stats.acl_id);

    if (version < SnapshotVersion::V6)
    {
        bool is_sequential = false;
        readBinary(is_sequential, *in);
    }

    /// Deserialize stat
    /// (Reset flags and children count first, in case the caller reuses `out_stats` across nodes.)
    out_stats.ctime_and_flags = 0;
    out_stats.num_children = 0;
    out_stats.data_size = static_cast<uint32_t>(data_size);
    readBinary(out_stats.czxid, *in);
    readBinary(out_stats.mzxid, *in);
    int64_t ctime = 0;
    readBinary(ctime, *in);
    if (!KeeperNodeStats::isValidCTime(ctime))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Node {} of the snapshot has ctime {}, which does not fit in {} bits",
            path, ctime, 64 - KeeperNodeStats::NUM_FLAGS);
    out_stats.setCTime(ctime);
    readBinary(out_stats.mtime, *in);
    readBinary(out_stats.version, *in);
    readBinary(out_stats.cversion, *in);
    readBinary(out_stats.aversion, *in);
    int64_t ephemeral_owner = 0;
    readBinary(ephemeral_owner, *in);

    if (version < SnapshotVersion::V6)
    {
        int32_t data_length = 0;
        readBinary(data_length, *in);
    }
    int32_t num_children = 0;
    readBinary(num_children, *in);
    /// A wrong number of children, also a negative one, is loaded, but it must leave room for later changes.
    if (num_children > INT32_MAX / 2 || num_children < INT32_MIN / 2)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Node {} of the snapshot has an impossible number of children: {}", path, num_children);

    if (ephemeral_owner == KeeperNodeStats::CONTAINER_EPHEMERAL_OWNER)
        out_stats.makeContainer();
    else if (ephemeral_owner != 0)
        out_stats.makeEphemeral(ephemeral_owner);

    readBinary(out_stats.pzxid, *in);

    if (version >= SnapshotVersion::V7)
    {
        int64_t seq_num = 0;
        readBinary(seq_num, *in);
        if (!out_stats.isEphemeral())
            out_stats.setSeqNum(seq_num);
    }
    else
    {
        int32_t seq_num = 0;
        readBinary(seq_num, *in);
        if (!out_stats.isEphemeral())
            out_stats.setSeqNum(seq_num);
    }

    if (version >= SnapshotVersion::V4 && version <= SnapshotVersion::V5)
    {
        uint64_t size_bytes = 0;
        readBinary(size_bytes, *in);
    }

    if (version >= SnapshotVersion::V8)
    {
        bool has_ttl = false;
        readBinary(has_ttl, *in);
        if (has_ttl)
        {
            int64_t ttl_ms = 0;
            readBinary(ttl_ms, *in);
            if (ephemeral_owner != 0)
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Node {} of the snapshot has both a TTL and an ephemeral owner ({})",
                    path, ephemeral_owner);
            out_stats.makeTTL(ttl_ms);
        }
    }

    /// A snapshot written by a release build can have a wrong, even negative, number of children.
    if (!out_stats.isEphemeral() && !out_stats.isTTL())
        out_stats.num_children = num_children;

    /// `//b` is accepted: a client can create it, as a child of the root.
    if (!path.starts_with('/') || (path.size() > 1 && path.ends_with('/')))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Node path {} of the snapshot does not start with '/' or ends with '/'", path);
    if (path == "/" && (out_stats.isEphemeral() || out_stats.isTTL()))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Root node {} of the snapshot has an ephemeral owner ({}) or a TTL ({})",
            path, out_stats.getEphemeralOwner(), out_stats.getTTL());

    /// Refuse to load system nodes from snapshot.
    auto match_result = Coordination::matchPath(path, keeper_system_path);
    if (match_result == Coordination::PathMatchResult::IS_CHILD)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Snapshot contains system node: {}", path);
    if (match_result == Coordination::PathMatchResult::EXACT &&
        (out_stats.data_size != 0 || out_stats.mzxid != 0))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Snapshot contains system root node {} with unexpected data ({} bytes) or stats (mzxid={})",
            path, out_stats.data_size, out_stats.mzxid);
}

void KeeperSnapshotReader::finishStreams(std::vector<std::unique_ptr<Stream>> streams)
{
    if (chunked_streams)
    {
        size_t nodes_read = 0;
        for (const auto & stream : streams)
        {
            for (const auto & [acl_id, count] : stream->acl_usage)
                acl_map.addUsage(acl_id, count);
            nodes_read += stream->nodes_read;
        }

        /// Each chunk is read whole by one stream, and the chunks have `node_count` nodes in total.
        if (nodes_read != node_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunked snapshot streams read {} nodes, the snapshot has {}", nodes_read, node_count);

        /// The tail follows the last chunk.
        chassert(tail_reader);
        const std::string_view bytes = tail_reader->read(tail_offset, tail_compressed_size);
        if (!source->inMemory())
            checkReadFrame(bytes, "tail");
        in = wrapReadBufferWithCompressionMethod(std::make_unique<ReadBufferFromMemory>(bytes), CompressionMethod::Zstd);
    }

    /// The snapshot's ACL map may contain ACLs that are not referenced by any node, e.g. ACLs
    /// that were referenced only by uncommitted nodes.
    acl_map.removeUnusedACLs();
}

void KeeperSnapshotReader::readSessionsAndClusterConfig(KeeperStorage & storage)
{
    size_t active_sessions_size = 0;
    readBinary(active_sessions_size, *in);

    size_t current_session_size = 0;
    while (current_session_size < active_sessions_size)
    {
        int64_t active_session_id = 0;
        int64_t timeout = 0;
        readBinary(active_session_id, *in);
        readBinary(timeout, *in);
        /// A timeout fits in the microseconds of a `Poco::Timespan`. `SessionExpiryQueue` adds the current time to it.
        if (timeout > std::numeric_limits<int64_t>::max() / 1000)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Session {} of the snapshot has timeout {} ms, which is too big", active_session_id, timeout);
        storage.addSessionID(active_session_id, timeout);

        if (current_version >= SnapshotVersion::V1)
        {
            size_t session_auths_size = 0;
            readBinary(session_auths_size, *in);

            typename KeeperStorage::AuthIDs ids;
            size_t session_auth_counter = 0;
            while (session_auth_counter < session_auths_size)
            {
                String scheme;
                String id;
                readBinary(scheme, *in);
                readBinary(id, *in);
                ids.emplace_back(typename KeeperStorage::AuthID{scheme, id});

                session_auth_counter++;
            }
            if (!ids.empty())
                storage.committed_session_and_auth[active_session_id] = ids;
        }
        current_session_size++;
    }

    /// Optional cluster config
    if (!in->eof())
    {
        size_t data_size = 0;
        readVarUInt(data_size, *in);
        if (data_size > static_cast<size_t>(INT32_MAX))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Cluster config size in snapshot is too big: {}", data_size);
        auto buffer = nuraft::buffer::alloc(data_size);
        in->readStrict(reinterpret_cast<char *>(buffer->data_begin()), data_size);
        buffer->pos(0);
        cluster_config = ClusterConfig::deserialize(*buffer);
    }
}

}
