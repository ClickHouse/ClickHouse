#pragma once
#include "config.h"

#include <atomic>
#include <deque>
#include <Common/CopyableAtomic.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Coordination/ACLMap.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperConstants.h>
#include <Coordination/KeeperStorage.h>
#include <exception>
#include <functional>
#include <libnuraft/nuraft.hxx>
#include <IO/WriteBuffer.h>
#include <unordered_map>
#include <vector>

#include <mutex>

namespace DB
{

using SnapshotMetadata = nuraft::snapshot;
using SnapshotMetadataPtr = std::shared_ptr<SnapshotMetadata>;
using ClusterConfig = nuraft::cluster_config;
using ClusterConfigPtr = nuraft::ptr<ClusterConfig>;

class ReadBuffer;

class KeeperContext;
using KeeperContextPtr = std::shared_ptr<KeeperContext>;

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

enum SnapshotVersion : uint8_t
{
    V0 = 0,
    V1 = 1, /// with ACL map
    V2 = 2, /// with 64 bit buffer header
    V3 = 3, /// compress snapshots with ZSTD codec
    V4 = 4, /// add Node size to snapshots
    V5 = 5, /// add ZXID and digest to snapshots
    V6 = 6, /// remove is_sequential, per node size, data length
    V7 = 7, /// acl_id narrowed from uint64_t to uint32_t, seq_num widened from int32_t to int64_t
    V8 = 8, /// add destroy_time and ttl for TTL nodes
    V9 = 9, /// container nodes (ephemeralOwner = INT64_MIN sentinel)
};

static constexpr auto MAX_SUPPORTED_SNAPSHOT_VERSION = SnapshotVersion::V9;

/// The compressed bytes of a snapshot, for reads at any offset: a buffer in memory, or a file on a disk
/// (local or remote), which is then read range by range and never as a whole.
class SnapshotSource
{
public:
    /// Reads ranges of the source, for one thread at a time. A stream of a parallel load keeps one for all
    /// its chunks, so that a file is opened once per stream (on S3: one metadata request per stream).
    class RangeReader
    {
    public:
        virtual ~RangeReader() = default;
        /// The bytes [offset, offset + n). They point into the source if it is in memory, otherwise into
        /// the reader's own memory, valid until its next `read`.
        [[nodiscard]] virtual std::string_view read(size_t offset, size_t n) = 0;
    };

    virtual ~SnapshotSource() = default;
    [[nodiscard]] virtual size_t size() const = 0;
    [[nodiscard]] virtual std::unique_ptr<RangeReader> makeRangeReader() const = 0;
    /// Whether the bytes are in memory. Then the chunk frames were all checked when the index was read;
    /// otherwise each frame is checked when it is read.
    [[nodiscard]] virtual bool inMemory() const = 0;
    /// Whether the bytes are on a remote disk, where each read waits for the first byte of a request.
    [[nodiscard]] virtual bool isRemote() const = 0;
};

struct KeeperSnapshotReader
{
    struct Stream
    {
        /// Call these 3 in order to read a node.
        /// Returns false if there are no more nodes to read.
        bool readNodePathSize(size_t & out_path_size);
        void readNodePathAndDataSize(char * out_path, size_t path_size, size_t & out_data_size);
        void readNodeDataAndStats(std::string_view path, char * out_data, size_t data_size, KeeperNodeStats & out_stats);

        /// The index of the chunk of the last node that `readNodePathSize` started, for a chunked
        /// stream. The nodes of a chunk are consecutive nodes of the snapshot, and the chunks are in
        /// the order of the snapshot, so (chunk, order within the stream) gives the node order.
        [[nodiscard]] size_t currentChunk() const { return current_chunk; }

        /// Waits for the reads ahead that are in flight.
        ~Stream();

    private:
        friend struct KeeperSnapshotReader;

        KeeperSnapshotReader & parent;
        ReadBuffer * in = nullptr;
        size_t nodes_read = 0;

        /// A chunked stream takes the next chunk that no stream has taken yet (`parent.next_chunk`)
        /// when its current chunk ends, and stops when there are no chunks left. It decompresses
        /// the chunk directly from the snapshot buffer.
        const bool chunked = false;
        std::unique_ptr<ReadBuffer> chunk_in;
        /// Reads the compressed chunks from `parent.source`.
        std::unique_ptr<SnapshotSource::RangeReader> chunk_reader;
        size_t current_chunk = 0;
        size_t nodes_left_in_chunk = 0;
        /// ACL usage of the nodes read by a chunked stream, added to `parent.acl_map` by
        /// `finishStreams`, so that the streams do not contend for the map.
        UnorderedMapWithMemoryTracking<ACLId, uint64_t> acl_usage;

        /// For a source that is not in memory, the stream keeps up to `parent.read_ahead_chunks` chunks
        /// taken ahead of the one that it decompresses, in the order taken (`ahead`). Each is read by a
        /// thread of its own with a range reader of its own, so the latency of the reads (on S3, the
        /// first byte of a ranged GET) overlaps the work on the current chunk and the other reads.
        struct ReadAhead
        {
            size_t chunk = 0;
            std::unique_ptr<SnapshotSource::RangeReader> reader;
            /// Null if no thread could be started: the chunk was then read by the stream itself.
            std::unique_ptr<ThreadFromGlobalPool> thread;
            /// Points into the memory of `reader` once `thread` is joined.
            std::string_view bytes;
            std::exception_ptr exception;
        };
        void startReadAhead();
        std::deque<std::unique_ptr<ReadAhead>> ahead;
        /// Set when a thread for a read ahead could not be started: the stream then reads its chunks itself.
        bool read_ahead_off = false;
        /// The range readers of finished chunks, for the next reads ahead.
        std::vector<std::unique_ptr<SnapshotSource::RangeReader>> spare_readers;

        Stream(KeeperSnapshotReader & parent_, bool chunked_) : parent(parent_), in(chunked_ ? nullptr : parent.in.get()), chunked(chunked_) {}
    };

    KeeperSnapshotReader(std::unique_ptr<ReadBuffer> in_, KeeperContextPtr keeper_context_);

    /// How to read a snapshot:
    ///   readMetadata();
    ///   readACLMapAndNodeCount();
    ///   streams = createStreams(desired_num_threads);
    ///   actual_num_threads = streams.size(); // may be less than desired_num_threads
    ///   spawn threads, i-th thread does:
    ///       while (streams[i]->readNodePathAndDataSize(...))
    ///           streams[i]->readNodeDataAndStats(...);
    ///   join threads;
    ///   finishStreams(std::move(streams));
    ///   readSessionsAndClusterConfig(...);
    ///
    /// Each node is read by exactly one stream. Each stream reads some subsequence (i.e. order is
    /// preserved) of the snapshot's sequence of nodes. E.g. if the snapshot has all nodes sorted by
    /// path, each stream will see nodes sorted by path, but not necessarily consecutive.
    /// If you don't want to implement multithreaded loading, just use createStreams(1).
    ///
    /// Several streams are created only for a chunked snapshot (see `KeeperStorageSnapshot::serializeChunked`),
    /// whose nodes are in independent ZSTD frames. Each stream then reads whole chunks. Otherwise,
    /// and also for createStreams(1), one stream reads all nodes sequentially from the main buffer.

    /// These must be called in exactly this order (as shown above) and can't be skipped (but you
    /// can stop early and destroy the KeeperSnapshotReader, e.g. just read metadata).
    void readMetadata();
    void readACLMapAndNodeCount();
    /// Creates sub-readers that can be used from different threads in parallel.
    std::vector<std::unique_ptr<Stream>> createStreams(size_t n);
    /// The number of chunks that the streams read, or 0 if the streams are not chunked.
    [[nodiscard]] size_t numStreamChunks() const { return chunked_streams ? chunks.size() : 0; }
    /// How many of them a stream read ahead, while it decompressed its previous chunk.
    [[nodiscard]] size_t numPrefetchedChunks() const { return prefetched_chunks.load(std::memory_order_relaxed); }
    /// How many chunks a stream may read ahead, and the most chunks that one stream held ahead at a time.
    [[nodiscard]] size_t readAheadChunks() const { return read_ahead_chunks; }
    [[nodiscard]] size_t maxChunksAhead() const { return max_chunks_ahead.load(std::memory_order_relaxed); }
    /// The read-ahead depth for `snapshot_load_read_ahead_chunks` = `configured`: 0 means 1 on a local disk
    /// and 4 on a remote one.
    static size_t chooseReadAheadChunks(UInt64 configured, bool remote_source) { return configured != 0 ? configured : (remote_source ? 4 : 1); }
    /// Called when a stream fails: the other streams take no new chunk, so the load ends after the chunks
    /// that they have taken, instead of reading the rest of the snapshot.
    void stopTakingChunks() { next_chunk.store(chunks.size(), std::memory_order_relaxed); }
    /// Finalizes acl_map.
    void finishStreams(std::vector<std::unique_ptr<Stream>> streams);
    void readSessionsAndClusterConfig(KeeperStorage & storage);

    KeeperContextPtr keeper_context;

    /// Whether orphaned nodes (nodes whose parent is absent from the snapshot) may be removed
    /// while loading this snapshot. Set only when loading the latest local snapshot during server
    /// startup (`remove_orphaned_nodes_on_startup` recovery). It must never be set when applying
    /// a snapshot received from another node (`KeeperStateMachine::apply_snapshot`), otherwise
    /// this replica would silently diverge from the rest of the cluster.
    bool allow_orphaned_nodes_removal = false;

    /// Filled in by `loadNodesFromSnapshot` when orphaned nodes were removed: the topmost paths that
    /// are absent from this snapshot, i.e. the roots of the region where the loaded tree differs from
    /// the tree that the raft log above this snapshot was produced against. Verified by
    /// `KeeperStateMachine::findOrphanConflictInLogTail` before the raft server is launched.
    std::vector<std::string> removed_orphan_subtree_roots;

    /// Filled in alongside `removed_orphan_subtree_roots`: the sessions that owned at least one of the
    /// removed ephemeral nodes. A `Close` for such a session in the raft log above this snapshot would
    /// remove those ephemerals (and bump their parents' stats) on every other replica but not here, so
    /// `KeeperStateMachine::findOrphanConflictInLogTail` refuses to replay it. Sorted, unique.
    std::vector<int64_t> removed_orphan_ephemeral_sessions;

    SnapshotVersion current_version = SnapshotVersion::V0;
    SnapshotMetadataPtr snapshot_meta;
    ClusterConfigPtr cluster_config;
    size_t node_count = 0;
    int64_t commit_zxid = 0;
    int64_t old_snapshot_zxid = 0;
    int64_t session_id_counter = 0;
    uint64_t nodes_digest = 0;
    ACLMap acl_map;

private:
    friend class KeeperSnapshotManager;

    /// Reads the chunk index of a chunked ZSTD snapshot in `source_`. Returns false, and keeps the
    /// snapshot sequential, if there is no index or if the index does not describe the frames of the
    /// snapshot exactly. Never throws because of the content of an in-memory source. For a source on a
    /// disk it checks the layout of the index and the header frame; each chunk frame and the tail frame
    /// are checked when a stream reads them, and a bad one then fails the load. A read error throws.
    bool detectChunks(std::shared_ptr<const SnapshotSource> source_);

    std::unique_ptr<ReadBuffer> in;

    struct ChunkInfo
    {
        size_t offset = 0;
        size_t compressed_size = 0;
        size_t nodes = 0;
    };

    /// Set by `detectChunks` for a chunked snapshot.
    std::shared_ptr<const SnapshotSource> source;
    VectorWithMemoryTracking<ChunkInfo> chunks;
    size_t tail_offset = 0;
    size_t tail_compressed_size = 0;
    /// Set by `detectChunks`: the reader that read the end and the header frame. It reads the
    /// compressed tail frame, and is kept while `in` reads it.
    std::unique_ptr<SnapshotSource::RangeReader> tail_reader;

    /// Set by `createStreams`.
    bool chunked_streams = false;
    size_t num_chunked_streams = 0;
    /// How many chunks a stream reads ahead of the one that it decompresses, for a source not in memory
    /// (`snapshot_load_read_ahead_chunks`).
    size_t read_ahead_chunks = 0;
    std::atomic<size_t> next_chunk{0};
    std::atomic<size_t> prefetched_chunks{0};
    std::atomic<size_t> max_chunks_ahead{0};
};

/// Misc metadata from a snapshot
struct SnapshotDeserializationResult
{
    /// Snapshot metadata (up_to_log_idx and so on)
    SnapshotMetadataPtr snapshot_meta;
    ClusterConfigPtr cluster_config;
    /// See `KeeperSnapshotReader::removed_orphan_subtree_roots`. Empty unless orphaned nodes were
    /// removed while loading this snapshot.
    std::vector<std::string> removed_orphan_subtree_roots;
    /// See `KeeperSnapshotReader::removed_orphan_ephemeral_sessions`.
    std::vector<int64_t> removed_orphan_ephemeral_sessions;
};

/// In memory keeper snapshot. Keeper Storage based on a hash map which can be
/// captured by a lock-free MVCC-style read view. This operation is fast and KeeperStorageSnapshot
/// class does it in constructor. It also copies iterators from storage hash table
/// up to some log index with lock. In destructor this class retires the read view.
///
/// This representation of snapshot has to be serialized into NuRaft
/// buffer and sent over network or saved to file.
///
/// During the constructor call, storage contents must not change, and up_to_log_idx_ must match
/// the storage's commit idx. In keeper server, this means that nuraft's commit_lock_ must be held.
struct KeeperStorageSnapshot
{
public:
    KeeperStorageSnapshot(KeeperStorage * storage_, uint64_t up_to_log_idx_, const ClusterConfigPtr & cluster_config_, SnapshotVersion version_);

    KeeperStorageSnapshot(
        KeeperStorage * storage_, const SnapshotMetadataPtr & snapshot_meta_, const ClusterConfigPtr & cluster_config_, SnapshotVersion version_);

    KeeperStorageSnapshot(const KeeperStorageSnapshot &) = delete;
    KeeperStorageSnapshot(KeeperStorageSnapshot &&) = default;

    static void serialize(const KeeperStorageSnapshot & snapshot, WriteBuffer & out, KeeperContextPtr keeper_context);

    /// Writes the snapshot into `out` as a chunked ZSTD snapshot (see `KeeperSnapshotReader`), with
    /// at most `nodes_per_chunk` nodes in each chunk. Returns the number of uncompressed bytes.
    static size_t serializeChunked(
        const KeeperStorageSnapshot & snapshot, WriteBuffer & out, KeeperContextPtr keeper_context, int zstd_level, size_t nodes_per_chunk);

    KeeperStorage * storage;

    SnapshotVersion version;
    /// Snapshot metadata
    SnapshotMetadataPtr snapshot_meta;
    /// Max session id
    int64_t session_id;
    /// Lock-free MVCC-style read view of the storage container.
    std::unique_ptr<KeeperNodesReadView> view;
    /// Active sessions and their timeouts
    SessionAndTimeout session_and_timeout;
    /// Sessions credentials
    KeeperStorage::SessionAndAuth session_and_auth;
    /// ACLs cache for better performance. Without we cannot deserialize storage.
    std::vector<std::pair<ACLId, Coordination::ACLs>> acl_map;
    /// Cluster config from snapshot, can be empty
    ClusterConfigPtr cluster_config;
    /// Last committed ZXID
    int64_t zxid;
    /// Current digest of committed nodes
    uint64_t nodes_digest;
};

struct SnapshotFileInfo
{
    SnapshotFileInfo(std::string path_, DiskPtr disk_)
        : path(std::move(path_))
        , disk(std::move(disk_))
    {}

    std::string path;
    DiskPtr disk;

    /// Set when the file should be unlinked after the last `shared_ptr` drops.
    /// A false value keeps the file across manager destruction.
    std::atomic<bool> retired_for_removal{false};
};

using SnapshotFileInfoPtr = std::shared_ptr<SnapshotFileInfo>;

struct SnapshotMoveCandidate
{
    uint64_t log_idx = 0;
    SnapshotFileInfoPtr file_info;
    DiskPtr source_disk;
    std::string source_path;
    DiskPtr target_disk;
    std::string target_path;
};

struct SnapshotMaintenanceTasks
{
    std::vector<SnapshotFileInfoPtr> retired_snapshots;
    std::vector<SnapshotMoveCandidate> move_candidates;
};

using KeeperStorageSnapshotPtr = std::shared_ptr<KeeperStorageSnapshot>;
using CreateSnapshotCallback = std::function<SnapshotFileInfoPtr(KeeperStorageSnapshotPtr &&, bool)>;

/// In-progress chunked snapshot receive state on the follower side.
/// Holds the write buffer for writing chunks directly to disk and the tmp_
/// marker path used to detect incomplete writes on restart.
struct SnapshotReceiveCtx
{
    const uint64_t log_idx = 0;
    /// The obj_id of the next chunk we expect to receive. Starts at 0, incremented after
    /// each chunk is written. Used to detect duplicate or out-of-order chunks.
    uint64_t expected_obj_id = 0;
    const std::string snapshot_file_name;
    const DiskPtr disk;
    std::unique_ptr<WriteBuffer> write_buf;

    SnapshotReceiveCtx(
        std::unique_ptr<WriteBuffer> write_buf_,
        DiskPtr disk_,
        std::string snapshot_file_name_,
        uint64_t log_idx_)
        : log_idx(log_idx_)
        , expected_obj_id(0)
        , snapshot_file_name(std::move(snapshot_file_name_))
        , disk(std::move(disk_))
        , write_buf(std::move(write_buf_))
    {
    }

    /// Cancel write buffer if not finalized.
    ~SnapshotReceiveCtx()
    {
        if (write_buf && !write_buf->isFinalized())
            write_buf->cancel();
    }

};

/// Class responsible for snapshots serialization and deserialization. Each snapshot
/// has it's path on disk and log index.
class KeeperSnapshotManager
{
public:
    KeeperSnapshotManager(
        size_t snapshots_to_keep_,
        const KeeperContextPtr & keeper_context_,
        bool compress_snapshots_zstd_ = true,
        Int64 snapshot_zstd_compression_level_ = DEFAULT_KEEPER_SNAPSHOT_ZSTD_COMPRESSION_LEVEL);

    /// TODO: We should probably allow arbitrary WriteBuffer/SeekableReadBuffer in most of these
    ///       methods, instead of requiring the whole snapshot to be read/written into memory first.
    /// TODO: Rename methods that just copy a buffer to/from file from serialize*/deserialize* to
    ///       read/write or something, to avoid confusion with methods that actually serialize/deserialize.

    /// Restore storage from latest available snapshot.
    /// Orphaned-nodes removal (`remove_orphaned_nodes_on_startup` startup recovery) is deliberately
    /// NOT allowed here: `KeeperStateMachine::init` is the only caller that may remove orphans,
    /// because `KeeperServer::startup` then verifies that no local log entry above the snapshot
    /// references the removed paths. Pruning from here would skip that verification.
    SnapshotDeserializationResult restoreFromLatestSnapshot(KeeperStorage & storage);

    /// Compress snapshot and serialize it to buffer
    [[nodiscard]] nuraft::ptr<nuraft::buffer> serializeSnapshotToBuffer(const KeeperStorageSnapshot & snapshot) const;

    /// Write helpers do disk I/O under a fresh unique name and do not publish metadata.
    SnapshotFileInfoPtr writeSnapshotFile(const KeeperStorageSnapshot & snapshot);
    SnapshotFileInfoPtr writeSnapshotBufferToFile(nuraft::buffer & buffer, uint64_t up_to_log_idx);

    /// Startup-only: publish a repaired snapshot after orphan recovery and log-tail validation.
    /// Preserve the original and same-index duplicates under names excluded from snapshot discovery.
    SnapshotFileInfoPtr rewriteSnapshotAfterRecovery(const KeeperStorageSnapshot & snapshot);

    /// Returns the already-registered entry for `up_to_log_idx` so the caller can skip rewriting.
    /// Returns nullptr if nothing is registered.
    [[nodiscard]] SnapshotFileInfoPtr tryReuseRegisteredSnapshot(uint64_t up_to_log_idx) const;

    /// Publish `written`, retire it if a race was lost, run inline maintenance, and return the
    /// published metadata. Used by write-from-scratch and receive paths (not by
    /// `KeeperStateMachine::publishWrittenSnapshot`, which calls `publishSnapshotFile` directly).
    SnapshotFileInfoPtr publishAndRunMaintenance(uint64_t up_to_log_idx, SnapshotFileInfoPtr written);

    /// Metadata-only; call under `IKeeperStateMachine::snapshots_lock`.
    /// Returns the already-registered entry for the same log index if any; caller retires its file on loss.
    SnapshotFileInfoPtr publishSnapshotFile(uint64_t up_to_log_idx, SnapshotFileInfoPtr file_info);
    /// `just_written_log_idx` (0 = none) pins the caller's own entry through this pass.
    SnapshotMaintenanceTasks prepareSnapshotMaintenanceTasks(uint64_t just_written_log_idx);
    bool publishMovedSnapshotIfValid(const SnapshotMoveCandidate & candidate);
    void retireUnpublishedSnapshotFile(const SnapshotFileInfoPtr & file_info) const;

    /// Cross-disk copy/removal; must run outside `snapshots_lock`.
    bool moveSnapshotCandidate(
        const SnapshotMoveCandidate & candidate,
        const std::function<bool(const SnapshotMoveCandidate &)> & publish_moved_snapshot);

    /// Best-effort maintenance (swallows exceptions); `just_written_log_idx` (0 = none) pins the
    /// caller's own entry through this pass.
    void runMaintenanceInline(uint64_t just_written_log_idx);

    /// Serialize already compressed snapshot to disk (return path)
    SnapshotFileInfoPtr serializeSnapshotBufferToDisk(nuraft::buffer & buffer, uint64_t up_to_log_idx);

    /// Chunked receive: open a snapshot file under a fresh unique name and return a context.
    std::unique_ptr<SnapshotReceiveCtx> beginSnapshotReceiveToDisk(uint64_t up_to_log_idx);

    /// Finalize chunked receive: sync, finalize write buffer, remove tmp marker, register snapshot.
    SnapshotFileInfoPtr finalizeSnapshotReceiveToDisk(SnapshotReceiveCtx & ctx);

    /// Serialize snapshot directly to disk
    SnapshotFileInfoPtr serializeSnapshotToDisk(const KeeperStorageSnapshot & snapshot);

    [[nodiscard]] std::unique_ptr<KeeperSnapshotReader> makeSnapshotReader(nuraft::ptr<nuraft::buffer> buffer) const;

    /// `allow_orphaned_nodes_removal` must be set only when loading a snapshot from the local disk
    /// during server startup; see `KeeperSnapshotReader::allow_orphaned_nodes_removal`.
    SnapshotDeserializationResult deserializeSnapshotFromBuffer(
        nuraft::ptr<nuraft::buffer> buffer, KeeperStorage & storage, bool allow_orphaned_nodes_removal = false) const;

    [[nodiscard]] SnapshotMetadataPtr deserializeSnapshotMetadataFromBuffer(nuraft::ptr<nuraft::buffer> buffer) const;

    /// The same three, for the snapshot file itself: the file is never read into memory as a whole. A
    /// chunked snapshot is read chunk by chunk, each chunk with one ranged read by the stream that
    /// decompresses it; any other snapshot is decompressed as one sequential stream from the file.
    /// A read error throws, also in the middle of the load: the caller must discard `storage` then.
    [[nodiscard]] std::unique_ptr<KeeperSnapshotReader> makeSnapshotReader(const SnapshotFileInfo & snapshot_info) const;
    SnapshotDeserializationResult deserializeSnapshotFromDisk(
        const SnapshotFileInfo & snapshot_info, KeeperStorage & storage, bool allow_orphaned_nodes_removal = false) const;

    /// Deserialize pinned snapshot from disk into compressed nuraft buffer.
    [[nodiscard]] nuraft::ptr<nuraft::buffer> deserializeSnapshotBufferFromDisk(const SnapshotFileInfo & snapshot_info) const;

    /// Deserialize snapshot with log index up_to_log_idx from disk into compressed nuraft buffer.
    [[nodiscard]] nuraft::ptr<nuraft::buffer> deserializeSnapshotBufferFromDisk(uint64_t up_to_log_idx) const;

    /// Deserialize latest snapshot from disk into compressed nuraft buffer.
    nuraft::ptr<nuraft::buffer> deserializeLatestSnapshotBufferFromDisk();

    /// Remove snapshot with this log_index. Used by tests and tools only.
    void removeSnapshot(uint64_t log_idx);

    /// Total amount of snapshots
    [[nodiscard]] size_t totalSnapshots() const { return existing_snapshots.size(); }

    /// The most fresh snapshot log index we have
    [[nodiscard]] size_t getLatestSnapshotIndex() const;

    [[nodiscard]] SnapshotFileInfoPtr getLatestSnapshotInfo() const;

    [[nodiscard]] std::map<uint64_t, SnapshotFileInfoPtr> getExistingSnapshots(const std::lock_guard<std::mutex> & /*snapshots_lock*/) const;

    /// Return the map entry for `log_idx`, or `nullptr` if absent. Holding the
    /// result pins the file against unlink and cross-disk moves.
    /// Caller must hold `KeeperStateMachine::snapshots_lock`.
    [[nodiscard]] SnapshotFileInfoPtr getSnapshotPin(uint64_t log_idx) const;

    /// Protect this log index from retention — the file backing `latest_snapshot_meta` must
    /// stay servable to NuRaft. 0 = none. Caller must hold `KeeperStateMachine::snapshots_lock`.
    void setProtectedSnapshotIndex(uint64_t log_idx);

    /// Protect a pending install from retention until `apply_snapshot` consumes it. 0 = none.
    /// Caller must hold `KeeperStateMachine::snapshots_lock`.
    void setProtectedPendingSnapshotIndex(uint64_t log_idx);

private:
    SnapshotFileInfoPtr writeSnapshotFile(
        const KeeperStorageSnapshot & snapshot,
        const DiskPtr & disk,
        const std::string & snapshot_file_name,
        bool checked_directory_sync = false);

    /// Copy to an ignored backup, synchronize, then remove the old discoverable name.
    void archiveSnapshotFile(const SnapshotFileInfoPtr & file_info);

    /// Detach the entry at `it` and same-index recovery copies, marking retired; caller's drop unlinks them.
    std::vector<SnapshotFileInfoPtr> detachSnapshotForRemoval(std::map<uint64_t, SnapshotFileInfoPtr>::iterator it);
    /// `just_written_log_idx` (0 = none) pins the calling writer's own entry through this pass.
    std::vector<SnapshotFileInfoPtr> detachOutdatedSnapshotsIfNeeded(uint64_t just_written_log_idx);
    std::vector<SnapshotMoveCandidate> selectSnapshotsToMove();
    void cleanupCopiedMoveTarget(const SnapshotMoveCandidate & candidate) const;

    /// Build a `shared_ptr<SnapshotFileInfo>` whose deleter unlinks only when
    /// `retired_for_removal` is set.
    [[nodiscard]] SnapshotFileInfoPtr makeManagedSnapshotFileInfo(std::string path, DiskPtr disk, uint64_t log_idx) const;

    [[nodiscard]] DiskPtr getDisk() const;
    [[nodiscard]] DiskPtr getLatestSnapshotDisk() const;

    /// Checks first 4 buffer bytes to became sure that snapshot compressed with
    /// ZSTD codec.
    static bool isZstdCompressed(nuraft::ptr<nuraft::buffer> buffer);

    /// How many snapshots to keep before remove
    const size_t snapshots_to_keep;
    /// All existing snapshots in our path (log_index -> path)
    std::map<uint64_t, SnapshotFileInfoPtr> existing_snapshots;
    /// Same-index recovery copies kept on disk at startup but NOT registered in
    /// `existing_snapshots` (retained-window duplicates + re-point orphans), keyed by log index.
    /// `detachSnapshotForRemoval` retires them with their index so they age out without a restart.
    std::unordered_map<uint64_t, std::vector<SnapshotFileInfoPtr>> retained_duplicate_snapshots;
    /// See `setProtectedSnapshotIndex` / `setProtectedPendingSnapshotIndex`. Both checked by
    /// `detachOutdatedSnapshotsIfNeeded`.
    uint64_t protected_snapshot_log_idx = 0;
    uint64_t protected_pending_snapshot_log_idx = 0;
    /// Compress snapshots in common ZSTD format instead of custom ClickHouse block LZ4 format
    const bool compress_snapshots_zstd;
    /// ZSTD compression level used by both in-memory and on-disk snapshot writers
    const int snapshot_zstd_compression_level;

    KeeperContextPtr keeper_context;

    LoggerPtr log = getLogger("KeeperSnapshotManager");
};

/// Keeper creates snapshots in background thread. KeeperStateMachine just creates
/// in-memory snapshot from storage and pushes task for its serialization into
/// special tasks queue. Background thread checks this queue and after snapshot
/// successfully serialized notifies state machine.
struct CreateSnapshotTask
{
    /// Declared before `snapshot`: the closure keeps the captured storage alive while the
    /// snapshot holds a raw pointer into it; reverse member destruction protects a task
    /// that is destroyed without being executed.
    CreateSnapshotCallback create_snapshot;
    KeeperStorageSnapshotPtr snapshot;
};

}
