#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStateMachine.h>
#include <Coordination/ReadBufferFromNuraftBuffer.h>
#include <Coordination/SnapshotableHashTable.h>

#include <Disks/DiskLocal.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/ProfileEvents.h>
#include <Common/tests/gtest_global_context.h>

#include <Poco/Util/MapConfiguration.h>

#include <fmt/ranges.h>

#include <base/scope_guard.h>
#include <base/unaligned.h>
#include <city.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <optional>
#include <set>
#include <thread>

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsBool compress_snapshots_with_zstd_format;
    extern const CoordinationSettingsUInt64 snapshot_load_read_ahead_chunks;
    extern const CoordinationSettingsUInt64 snapshot_load_threads;
    extern const CoordinationSettingsUInt64 snapshot_nodes_per_chunk;
}

namespace ProfileEvents
{
    extern const Event KeeperSnapshotWrittenBytes;
    extern const Event KeeperSnapshotLoadFromFileFailed;
}

namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
}

namespace
{

constexpr auto snapshots_dir = "./snapshots_parallel_load";

/// A context that writes snapshots with `nodes_per_chunk` nodes per chunk and loads them on
/// `load_threads` threads, each reading `read_ahead_chunks` chunks ahead from a file (0: the default).
DB::KeeperContextPtr makeLoadContext(
    bool use_lsmt_storage, uint64_t nodes_per_chunk, uint64_t load_threads, bool digest_enabled, uint64_t read_ahead_chunks = 0)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = nodes_per_chunk;
    (*settings)[DB::CoordinationSetting::snapshot_load_threads] = load_threads;
    (*settings)[DB::CoordinationSetting::snapshot_load_read_ahead_chunks] = read_ahead_chunks;
    auto ctx = makeKeeperContext(use_lsmt_storage, settings);
    ctx->setLocalLogsPreprocessed();
    ctx->setDigestEnabled(digest_enabled);
    ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", snapshots_dir));
    return ctx;
}

void addSpecialNode(DB::KeeperStorage & storage, const std::string & path, bool ttl)
{
    DB::KeeperNodeStats stats;
    if (ttl)
        stats.makeTTL(5000);
    else
        stats.makeContainer();
    storage.nodes_storage->addCommittedNodeIfNotExists(path, stats, "special", /*update_parent_num_children=*/true, /*out_digest=*/nullptr);
}

/// A tree with nested parents, data, ACLs, ephemeral, TTL and container nodes, and sessions.
void fillStorage(DB::KeeperStorage & storage)
{
    const auto acl_world = storage.acl_map.convertACLs({{31, "world", "anyone"}});
    const auto acl_digest = storage.acl_map.convertACLs({{1, "digest", "user1:pwd"}});
    addNode(storage, "/hello", "");
    for (size_t i = 0; i < 5000; ++i)
    {
        const DB::ACLId acl = i < 1000 ? (i % 2 ? acl_world : acl_digest) : 0;
        addNode(storage, "/hello_" + std::to_string(i), i % 3 ? "world" : "", /*ephemeral_owner=*/0, acl);
        addNode(storage, "/hello/somepath_" + std::to_string(i), "somedata", /*ephemeral_owner=*/0, /*acl_id=*/0, /*seq_num=*/i);
    }
    for (size_t i = 0; i < 100; ++i)
        addNode(storage, "/hello/somepath_" + std::to_string(i) + "/leaf", std::string(i, 'x'));
    addNode(storage, "/hello/ephemeral_1", "e1", /*ephemeral_owner=*/3);
    addNode(storage, "/hello/ephemeral_2", "e2", /*ephemeral_owner=*/3);
    addNode(storage, "/hello_7/ephemeral_3", "e3", /*ephemeral_owner=*/5, acl_world);
    addSpecialNode(storage, "/ttl_node", /*ttl=*/true);
    addSpecialNode(storage, "/container_node", /*ttl=*/false);
    addNode(storage, "/container_node/child", "c");

    for (size_t i = 0; i < 3333; ++i)
        storage.getSessionID(130 * (i + 1));
    storage.committed_session_and_auth[2].push_back(DB::KeeperStorage::AuthID{"digest", "user1:pwd"});
}

/// Everything a snapshot load restores, independent of the order of insertion.
std::string dumpLoadedState(DB::KeeperStorage & storage)
{
    std::string out;
    std::vector<std::string> paths{"/"};
    while (!paths.empty())
    {
        const auto path = std::move(paths.back());
        paths.pop_back();
        DB::KeeperNodeStats stats;
        std::string data;
        if (!storage.nodes_storage->getCommittedNodeSimple(path, &stats, &data))
        {
            out += fmt::format("missing {}\n", path);
            continue;
        }
        auto children = storage.nodes_storage->listCommittedChildrenNames(path);
        std::sort(children.begin(), children.end());
        out += fmt::format(
            "{} data={} czxid={} mzxid={} ctime={} mtime={} version={} cversion={} aversion={} owner={} num_children={} "
            "children={} pzxid={} seq={} acl={} ttl={} container={}\n",
            path, data, stats.czxid, stats.mzxid, stats.getCTime(), stats.mtime, stats.version, stats.cversion, stats.aversion,
            stats.getEphemeralOwner(), stats.getNumChildren(), fmt::join(children, ","), stats.pzxid, stats.getSeqNum(),
            stats.acl_id, stats.isTTL() ? stats.getTTL() : 0, stats.isContainer());
        for (auto it = children.rbegin(); it != children.rend(); ++it)
            paths.push_back(path == "/" ? "/" + *it : path + "/" + *it);
    }

    const auto stats = storage.getStorageStats();
    out += fmt::format("nodes={} data_size={} digest={} zxid={}\n", stats.nodes_count, stats.approximate_data_size, storage.nodes_digest, storage.getZXID());

    std::map<int64_t, std::set<std::string>> ephemerals;
    for (const auto & [session, ephemeral_paths] : storage.committed_ephemerals)
        ephemerals[session].insert(ephemeral_paths.begin(), ephemeral_paths.end());
    for (const auto & [session, ephemeral_paths] : ephemerals)
        out += fmt::format("ephemerals {}: {}\n", session, fmt::join(ephemeral_paths, ","));
    out += fmt::format("ephemeral nodes {}\n", storage.committed_ephemeral_nodes);
    out += fmt::format("ttl {}\n", fmt::join(std::set<std::string>(storage.ttl_paths.begin(), storage.ttl_paths.end()), ","));
    out += fmt::format("container {}\n", fmt::join(std::set<std::string>(storage.container_paths.begin(), storage.container_paths.end()), ","));

    auto acls = storage.acl_map.getMapping();
    std::sort(acls.begin(), acls.end());
    for (const auto & [id, acl_list] : acls)
        for (const auto & acl : acl_list)
            out += fmt::format("acl {}: {} {} {}\n", id, acl.permissions, acl.scheme, acl.id);

    out += fmt::format("session_id_counter {}\n", storage.session_id_counter);
    std::map<int64_t, int64_t> sessions(storage.session_and_timeout.begin(), storage.session_and_timeout.end());
    for (const auto & [session, timeout] : sessions)
        out += fmt::format("session {} {}\n", session, timeout);
    std::map<int64_t, std::vector<std::string>> auths;
    for (const auto & [session, ids] : storage.committed_session_and_auth)
        for (const auto & id : ids)
            auths[session].push_back(id.scheme + ":" + id.id);
    for (const auto & [session, ids] : auths)
        out += fmt::format("auth {}: {}\n", session, fmt::join(ids, ","));
    return out;
}

nuraft::ptr<DB::ClusterConfig> makeClusterConfig()
{
    auto config = std::make_shared<DB::ClusterConfig>(/*log_idx=*/ 3, /*prev_log_idx=*/ 2);
    config->get_servers().push_back(std::make_shared<nuraft::srv_config>(1, "localhost:1234"));
    return config;
}

nuraft::ptr<nuraft::buffer> writeSnapshot(DB::KeeperStorage & storage, const DB::KeeperContextPtr & writer_ctx, bool compress_zstd = true)
{
    DB::KeeperSnapshotManager manager(3, writer_ctx, compress_zstd);
    DB::KeeperStorageSnapshot snapshot(&storage, 50, makeClusterConfig(), DB::SnapshotVersion::V9);
    return manager.serializeSnapshotToBuffer(snapshot);
}

struct LoadResult
{
    std::string state;
    std::string cluster_config;
};

LoadResult loadSnapshot(const nuraft::ptr<nuraft::buffer> & buffer, const DB::KeeperContextPtr & loader_ctx)
{
    DB::KeeperSnapshotManager manager(3, loader_ctx, true);
    auto restored = DB::KeeperStorage::create(500, "", loader_ctx, /*initialize_system_nodes=*/false);
    auto result = manager.deserializeSnapshotFromBuffer(buffer, *restored);
    auto config = result.cluster_config->serialize();
    return {dumpLoadedState(*restored), std::string(reinterpret_cast<const char *>(config->data_begin()), config->size())};
}

/// Snapshot files for the loads from a disk. A directory of their own: the managers of the tests scan
/// `snapshots_dir` for snapshots.
constexpr auto snapshot_files_dir = "./snapshots_parallel_load_files";

/// Writes `buffer` as a file, as a snapshot file is on a disk.
DB::SnapshotFileInfoPtr writeSnapshotFile(
    const nuraft::ptr<nuraft::buffer> & buffer, const std::string & name = "snapshot.bin", DB::DiskPtr disk = nullptr)
{
    if (!disk)
        disk = std::make_shared<DB::DiskLocal>("SnapshotFilesDisk", snapshot_files_dir);
    auto out = disk->writeFile(name);
    out->write(reinterpret_cast<const char *>(buffer->data_begin()), buffer->size());
    out->finalize();
    return std::make_shared<DB::SnapshotFileInfo>(name, disk);
}

/// Loads the snapshot from its file with `deserializeSnapshotFromDisk`, which never reads the file into
/// memory as a whole.
LoadResult loadSnapshotFromFile(const DB::SnapshotFileInfo & file, const DB::KeeperContextPtr & loader_ctx)
{
    DB::KeeperSnapshotManager manager(3, loader_ctx, true);
    auto restored = DB::KeeperStorage::create(500, "", loader_ctx, /*initialize_system_nodes=*/false);
    auto result = manager.deserializeSnapshotFromDisk(file, *restored);
    auto config = result.cluster_config->serialize();
    return {dumpLoadedState(*restored), std::string(reinterpret_cast<const char *>(config->data_begin()), config->size())};
}

LoadResult loadSnapshotFromFile(const nuraft::ptr<nuraft::buffer> & buffer, const DB::KeeperContextPtr & loader_ctx)
{
    return loadSnapshotFromFile(*writeSnapshotFile(buffer), loader_ctx);
}

/// An object storage disk on local files: its files are read through the read buffers of remote disks.
/// With `plain_metadata` it is laid out as `s3_plain`, otherwise as `s3` (metadata on a local disk).
constexpr auto object_meta_dir = "./snapshots_parallel_load_object_meta";
constexpr auto objects_dir = "./snapshots_parallel_load_objects/";

DB::DiskPtr makeObjectStorageDisk(bool plain_metadata)
{
    auto obj_storage = std::make_shared<DB::LocalObjectStorage>(DB::LocalObjectStorageSettings("SnapshotObjectDisk", objects_dir, false));
    std::unordered_map<DB::Location, DB::LocationInfo> cluster_locations = {{"main", {true, true, ""}}};
    auto cluster = std::make_shared<DB::ClusterConfiguration>("SnapshotObjectDisk", std::move(cluster_locations));
    auto router = std::make_shared<DB::ObjectStorageRouter>(std::unordered_map<DB::Location, DB::ObjectStoragePtr>{{"main", obj_storage}});
    Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration);
    DB::MetadataStoragePtr metadata_storage;
    if (plain_metadata)
        metadata_storage = std::make_shared<DB::MetadataStorageFromPlainObjectStorage>(obj_storage, "", 0);
    else
        metadata_storage = std::make_shared<DB::MetadataStorageFromDisk>(
            std::make_shared<DB::DiskLocal>("SnapshotObjectMetaDisk", object_meta_dir), "", obj_storage->createKeyGenerator(), *config, "");
    getContext().context->setConfig(config);
    return std::make_shared<DB::DiskObjectStorage>("SnapshotObjectDisk", cluster, metadata_storage, router, /*wrapped_disk=*/nullptr, *config, "");
}

/// The node count of the snapshot and the number of streams that `createStreams(n)` returns.
std::pair<size_t, size_t> countStreams(const nuraft::ptr<nuraft::buffer> & buffer, const DB::KeeperContextPtr & ctx, size_t n)
{
    DB::KeeperSnapshotManager manager(3, ctx, true);
    auto reader = manager.makeSnapshotReader(buffer);
    reader->readMetadata();
    reader->readACLMapAndNodeCount();
    return {reader->node_count, reader->createStreams(n).size()};
}

std::string decompressWhole(const nuraft::ptr<nuraft::buffer> & buffer)
{
    auto in = DB::wrapReadBufferWithCompressionMethod(std::make_unique<DB::ReadBufferFromNuraftBuffer>(buffer), DB::CompressionMethod::Zstd);
    std::string result;
    DB::readStringUntilEOF(result, *in);
    return result;
}

/// The chunk index of a chunked snapshot, as `KeeperSnapshotReader::detectChunks` reads it.
struct ChunkIndex
{
    struct Chunk
    {
        UInt64 offset;
        UInt64 compressed_size;
        UInt64 nodes;
    };
    std::vector<Chunk> chunks;
    UInt64 tail_offset = 0;
    UInt64 tail_size = 0;
    UInt64 index_offset = 0;

    static ChunkIndex read(const nuraft::ptr<nuraft::buffer> & buffer)
    {
        const char * data = reinterpret_cast<const char *>(buffer->data_begin());
        ChunkIndex index;
        index.index_offset = unalignedLoadLittleEndian<UInt64>(data + buffer->size() - 12);
        const char * pos = data + index.index_offset + 8 + 1;
        const auto next = [&] { UInt64 value = unalignedLoadLittleEndian<UInt64>(pos); pos += 8; return value; };
        index.chunks.resize(next());
        for (auto & chunk : index.chunks)
            chunk = {next(), next(), next()};
        index.tail_offset = next();
        index.tail_size = next();
        return index;
    }

    /// Writes the index back in place, with a correct checksum. The number of chunks must not change.
    void write(const nuraft::ptr<nuraft::buffer> & buffer) const
    {
        char * fields = reinterpret_cast<char *>(buffer->data_begin()) + index_offset + 8;
        char * pos = fields + 1;
        const auto put = [&](UInt64 value) { unalignedStoreLittleEndian<UInt64>(pos, value); pos += 8; };
        put(chunks.size());
        for (const auto & chunk : chunks)
        {
            put(chunk.offset);
            put(chunk.compressed_size);
            put(chunk.nodes);
        }
        put(tail_offset);
        put(tail_size);
        put(CityHash_v1_0_2::CityHash64(fields, pos - fields));
    }
};

nuraft::ptr<nuraft::buffer> copyBuffer(const nuraft::ptr<nuraft::buffer> & buffer)
{
    auto copy = nuraft::buffer::alloc(buffer->size());
    memcpy(copy->data_begin(), buffer->data_begin(), buffer->size());
    return copy;
}

/// Runs the jobs on `threads` threads, as `KeeperMemNodesStorage` does.
struct ParallelRunner
{
    size_t threads;

    template <typename Job>
    void operator()(size_t num_jobs, Job && job) const
    {
        std::atomic<size_t> next_job = 0;
        std::exception_ptr exception;
        std::mutex exception_mutex;
        std::vector<std::thread> workers;
        for (size_t t = 0; t < threads; ++t)
            workers.emplace_back([&]
            {
                for (size_t i = next_job++; i < num_jobs; i = next_job++)
                {
                    try
                    {
                        job(i);
                    }
                    catch (...)
                    {
                        std::lock_guard lock(exception_mutex);
                        if (!exception)
                            exception = std::current_exception();
                    }
                }
            });
        for (auto & worker : workers)
            worker.join();
        if (exception)
            std::rethrow_exception(exception);
    }
};

struct IntValue
{
    int value;
    IntValue(int value_) : value(value_) { } /// NOLINT(google-explicit-constructor)
    [[maybe_unused]] IntValue copyFromSnapshotNode() { return *this; }
    [[nodiscard]] UInt64 sizeInBytes() const { return sizeof(value) + static_cast<UInt64>(value % 7); }
};

using IntTable = DB::SnapshotableHashTable<IntValue>;

void addToBatch(IntTable & table, IntTable::Batch & batch, const std::string & key, int value)
{
    auto key_data = table.allocateKey(key.size());
    memcpy(key_data.get(), key.data(), key.size());
    table.addToBatch(batch, std::move(key_data), key.size(), value, table.hashKey(key));
}

void insertOrReplace(IntTable & table, const std::string & key, int value)
{
    auto key_data = table.allocateKey(key.size());
    memcpy(key_data.get(), key.data(), key.size());
    table.insertOrReplace(std::move(key_data), key.size(), value);
}

std::vector<std::pair<std::string, int>> listOf(const IntTable & table)
{
    std::vector<std::pair<std::string, int>> result;
    for (const auto & elem : table)
        result.emplace_back(std::string(elem.key), elem.value.value);
    return result;
}

}

/// A chunked snapshot loads into the same state as an unchunked one, at any number of threads, and
/// its frames decompress into the same logical stream.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotRoundTrip)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    /// Without a digest in the snapshot, the load computes it, on the load threads.
    auto source_ctx = makeLoadContext(GetParam().use_lsmt_storage, 0, 1, /*digest_enabled=*/false);
    auto storage = DB::KeeperStorage::create(500, "", source_ctx);
    fillStorage(*storage);

    const auto unchunked = writeSnapshot(*storage, makeLoadContext(false, 0, 1, false));
    const auto reference = loadSnapshot(unchunked, makeLoadContext(GetParam().use_lsmt_storage, 0, 1, /*digest_enabled=*/true));
    ASSERT_NE(reference.state.find("/hello/somepath_99/leaf"), std::string::npos);

    for (uint64_t nodes_per_chunk : {7, 1000, 100000})
    {
        const auto chunked = writeSnapshot(*storage, makeLoadContext(false, nodes_per_chunk, 1, false));
        EXPECT_EQ(decompressWhole(chunked), decompressWhole(unchunked)) << nodes_per_chunk;
        const auto index = ChunkIndex::read(chunked);
        const auto [node_count, num_streams] = countStreams(chunked, source_ctx, 4);
        size_t indexed_nodes = 0;
        for (const auto & chunk : index.chunks)
            indexed_nodes += chunk.nodes;
        EXPECT_GT(node_count, 10000);
        EXPECT_EQ(indexed_nodes, node_count);
        EXPECT_EQ(index.chunks.size(), (node_count + nodes_per_chunk - 1) / nodes_per_chunk) << nodes_per_chunk;
        EXPECT_EQ(num_streams, std::min<size_t>(4, index.chunks.size())) << nodes_per_chunk;

        for (uint64_t threads : {1, 4, 16})
        {
            const auto loaded = loadSnapshot(chunked, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, /*digest_enabled=*/true));
            EXPECT_EQ(loaded.state, reference.state) << nodes_per_chunk << " nodes per chunk, " << threads << " threads";
            EXPECT_EQ(loaded.cluster_config, reference.cluster_config);
            const auto from_file = loadSnapshotFromFile(chunked, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true));
            EXPECT_EQ(from_file.state, reference.state) << nodes_per_chunk << " nodes per chunk, " << threads << " threads, from the file";
            EXPECT_EQ(from_file.cluster_config, reference.cluster_config);
        }
    }

    /// An unchunked snapshot also loads on several threads (one stream; see also LargeChunkedSnapshotRoundTrip).
    for (uint64_t threads : {1, 4, 16})
    {
        EXPECT_EQ(loadSnapshot(unchunked, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)).state, reference.state);
        EXPECT_EQ(loadSnapshotFromFile(unchunked, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)).state, reference.state);
    }
}

/// A snapshot big enough for the parallel index build (at least 2^16 cells) and, unchunked, for
/// several batches of one stream.
TEST_P(CoordinationTestWithCompression, LargeChunkedSnapshotRoundTrip)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto source_ctx = makeLoadContext(GetParam().use_lsmt_storage, 0, 1, /*digest_enabled=*/false);
    auto storage = DB::KeeperStorage::create(500, "", source_ctx);
    fillStorage(*storage);
    for (size_t folder = 0; folder < 130; ++folder)
    {
        addNode(*storage, "/big_" + std::to_string(folder), "");
        for (size_t i = 0; i < 1000; ++i)
            addNode(*storage, "/big_" + std::to_string(folder) + "/" + std::to_string(i * 7919 % 100003), std::string(i % 5, 'd'));
    }

    const auto unchunked = writeSnapshot(*storage, makeLoadContext(false, 0, 1, false));
    ASSERT_GT(countStreams(unchunked, source_ctx, 1).first, 2 * 65536);
    const auto reference = loadSnapshot(unchunked, makeLoadContext(GetParam().use_lsmt_storage, 0, 1, /*digest_enabled=*/true));
    const auto chunked = writeSnapshot(*storage, makeLoadContext(false, 1000, 1, false));
    for (const auto & buffer : {unchunked, chunked})
        for (uint64_t threads : {4, 16})
        {
            EXPECT_EQ(loadSnapshot(buffer, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)).state, reference.state) << threads;
            EXPECT_EQ(loadSnapshotFromFile(buffer, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)).state, reference.state)
                << threads;
        }
}

/// A chunk index that does not describe the file exactly is ignored: the snapshot is read sequentially.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotBrokenIndexFallsBack)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto ctx = makeLoadContext(GetParam().use_lsmt_storage, 7, 4, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*storage);
    const auto chunked = writeSnapshot(*storage, ctx);
    const auto reference = loadSnapshot(chunked, ctx);
    ASSERT_EQ(countStreams(chunked, ctx, 4).second, 4);

    const auto index = ChunkIndex::read(chunked);
    ASSERT_GT(index.chunks.size(), 10);
    ASSERT_EQ(index.chunks[1].nodes, index.chunks[2].nodes);

    std::vector<std::pair<std::string, std::function<void(const nuraft::ptr<nuraft::buffer> &)>>> corruptions;
    corruptions.emplace_back("no tag", [](const auto & buffer) { buffer->data_begin()[buffer->size() - 1] ^= 1; });
    corruptions.emplace_back("checksum", [&](const auto & buffer) { buffer->data_begin()[index.index_offset + 8 + 1 + 8 + 2] ^= 1; });
    corruptions.emplace_back("chunk listed twice", [&](const auto & buffer)
    {
        auto broken = index;
        broken.chunks[2] = broken.chunks[1];
        broken.write(buffer);
    });
    corruptions.emplace_back("chunks swapped", [&](const auto & buffer)
    {
        auto broken = index;
        std::swap(broken.chunks[1], broken.chunks[2]);
        broken.write(buffer);
    });
    corruptions.emplace_back("chunk boundary moved", [&](const auto & buffer)
    {
        auto broken = index;
        broken.chunks[1].compressed_size -= 1;
        broken.chunks[2].offset -= 1;
        broken.chunks[2].compressed_size += 1;
        broken.write(buffer);
    });

    for (const auto & [name, corrupt] : corruptions)
    {
        auto broken = copyBuffer(chunked);
        corrupt(broken);
        EXPECT_EQ(countStreams(broken, ctx, 4).second, 1) << name;
        EXPECT_EQ(loadSnapshot(broken, ctx).state, reference.state) << name;
        /// From the file, the index is checked without reading the chunks: an index that is not laid out
        /// as the frames must be is ignored as from a buffer. Frames that do not match a well laid out
        /// index are found only when a stream reads them, and the load fails then
        /// (`KeeperStateMachine::init` loads such a snapshot again from a buffer, see
        /// InitLoadsSnapshotFromFileOrAgainFromBuffer).
        if (name == "chunk boundary moved" && !GetParam().use_lsmt_storage)
            EXPECT_THROW(loadSnapshotFromFile(broken, ctx), DB::Exception) << name;
        else
            EXPECT_EQ(loadSnapshotFromFile(broken, ctx).state, reference.state) << name;
    }

    /// An index with a correct checksum and correct frames, but wrong node counts, can only come
    /// from a broken writer. The chunks are then read in parallel, and the load fails. The LSMT
    /// storage reads every snapshot sequentially, so the index does not matter to it.
    for (const bool to_first : {true, false})
    {
        auto broken = copyBuffer(chunked);
        auto broken_index = index;
        /// One node moves from one chunk to the other.
        ++broken_index.chunks[to_first ? 1 : 2].nodes;
        --broken_index.chunks[to_first ? 2 : 1].nodes;
        broken_index.write(broken);
        EXPECT_EQ(countStreams(broken, ctx, 4).second, 4);
        if (GetParam().use_lsmt_storage)
        {
            EXPECT_EQ(loadSnapshot(broken, ctx).state, reference.state) << to_first;
            EXPECT_EQ(loadSnapshotFromFile(broken, ctx).state, reference.state) << to_first;
        }
        else
        {
            EXPECT_THROW(loadSnapshot(broken, ctx), DB::Exception) << to_first;
            EXPECT_THROW(loadSnapshotFromFile(broken, ctx), DB::Exception) << to_first;
        }
    }
}

/// Damaged data in a chunk fails the load, on one thread and on several.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotCorruptChunkThrows)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto ctx = makeLoadContext(GetParam().use_lsmt_storage, 7, 4, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*storage);
    auto broken = writeSnapshot(*storage, ctx);
    const auto chunk = ChunkIndex::read(broken).chunks.at(3);
    broken->data_begin()[chunk.offset + chunk.compressed_size / 2] ^= 0x55;

    for (uint64_t threads : {1, 4})
    {
        EXPECT_THROW(loadSnapshot(broken, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)), DB::Exception) << threads;
        EXPECT_THROW(loadSnapshotFromFile(broken, makeLoadContext(GetParam().use_lsmt_storage, 0, threads, true)), DB::Exception) << threads;
    }
}

/// Orphaned nodes and a missing root are handled as in a sequential load.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotOrphansAndMissingRoot)
{
    if (!this->enable_compression || GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Chunked snapshots need ZSTD; LSMT storage rejects orphans, see TestSnapshotOrphanedNodesRemoval";
    ChangelogDirTest test(snapshots_dir);

    auto writer_ctx = makeLoadContext(false, 7, 1, /*digest_enabled=*/false);
    auto storage = DB::KeeperStorage::create(500, "", writer_ctx);
    for (size_t i = 0; i < 100; ++i)
        addNode(*storage, "/node_" + std::to_string(i), "data");
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage->nodes_storage);
    const auto baseline_size = mem_storage.container.size();
    for (size_t i = 0; i < 20; ++i)
    {
        DB::KeeperMemNode orphan;
        orphan.setData("orphan");
        mem_storage.container.insertOrReplace("/missing/child_" + std::to_string(i), std::move(orphan));
    }
    const auto buffer = writeSnapshot(*storage, writer_ctx);
    ASSERT_GT(ChunkIndex::read(buffer).chunks.size(), 4);

    for (uint64_t threads : {1, 4})
    {
        auto ctx = makeLoadContext(false, 0, threads, /*digest_enabled=*/false);
        DB::KeeperSnapshotManager manager(3, ctx, true);

        ctx->setRemoveOrphanedNodesOnStartup(false);
        auto rejected = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
        EXPECT_THROW(manager.deserializeSnapshotFromBuffer(buffer, *rejected, /*allow_orphaned_nodes_removal=*/true), DB::Exception);

        ctx->setRemoveOrphanedNodesOnStartup(true);
        auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
        auto result = manager.deserializeSnapshotFromBuffer(buffer, *restored, /*allow_orphaned_nodes_removal=*/true);
        EXPECT_EQ(dynamic_cast<DB::KeeperMemNodesStorage &>(*restored->nodes_storage).container.size(), baseline_size) << threads;
        EXPECT_EQ(result.removed_orphan_subtree_roots, std::vector<std::string>{"/missing"}) << threads;
        EXPECT_EQ(restored->nodes_storage->listCommittedChildrenNames("/").size(), 101) << threads;
    }

    mem_storage.container.erase("/");
    const auto rootless = writeSnapshot(*storage, writer_ctx);
    auto ctx = makeLoadContext(false, 0, 4, /*digest_enabled=*/false);
    ctx->setRemoveOrphanedNodesOnStartup(true);
    DB::KeeperSnapshotManager manager(3, ctx, true);
    auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
    EXPECT_THROW(manager.deserializeSnapshotFromBuffer(rootless, *restored, /*allow_orphaned_nodes_removal=*/true), DB::Exception);
}

/// `KeeperSnapshotWrittenBytes` counts the uncompressed bytes, chunked or not.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotWrittenBytes)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);

    auto source_ctx = makeLoadContext(GetParam().use_lsmt_storage, 0, 1, true);
    auto storage = DB::KeeperStorage::create(500, "", source_ctx);
    fillStorage(*storage);

    std::vector<uint64_t> written;
    for (uint64_t nodes_per_chunk : {0, 1000})
    {
        DB::KeeperSnapshotManager manager(3, makeLoadContext(false, nodes_per_chunk, 1, true), true);
        DB::KeeperStorageSnapshot snapshot(storage.get(), 50, nullptr, DB::SnapshotVersion::V9);
        const auto before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotWrittenBytes];
        manager.writeSnapshotFile(snapshot);
        written.push_back(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotWrittenBytes] - before);
    }
    EXPECT_GT(written[0], 0);
    EXPECT_EQ(written[0], written[1]);
}

/// A follower installs a chunked snapshot that it received.
TEST_P(CoordinationTest, ApplyChunkedSnapshot)
{
    ChangelogDirTest test(snapshots_dir);

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
    (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = 7;
    (*settings)[DB::CoordinationSetting::snapshot_load_threads] = 4;
    auto ctx = ::makeKeeperContext(GetParam(), settings);
    ctx->setLocalLogsPreprocessed();
    ctx->setDigestEnabled(true);
    ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", snapshots_dir));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*snapshot_storage);
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;
    DB::KeeperSnapshotManager manager(3, ctx, true);
    DB::KeeperStorageSnapshot storage_snapshot(snapshot_storage.get(), 1, nullptr, DB::SnapshotVersion::V9);
    auto buffer = manager.serializeSnapshotToBuffer(storage_snapshot);
    ASSERT_GT(ChunkIndex::read(buffer).chunks.size(), 4);

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(snapshot, obj_id, *buffer, /*is_first_obj=*/true, /*is_last_obj=*/true);
    ASSERT_TRUE(state_machine->apply_snapshot(snapshot));

    auto & storage = state_machine->getStorageUnsafe();
    EXPECT_EQ(committedNodeData(storage, "/hello/somepath_4999"), "somedata");
    EXPECT_EQ(storage.nodes_storage->listCommittedChildrenNames("/hello").size(), 5002);
    EXPECT_EQ(storage.nodes_storage->listCommittedChildrenNames("/hello/somepath_42").size(), 1);
    EXPECT_EQ(storage.committed_ephemerals[3].size(), 2);
}

/// A legacy LZ4 snapshot is never chunked.
TEST_P(CoordinationTest, LZ4SnapshotIsNotChunked)
{
    ChangelogDirTest test(snapshots_dir);
    auto ctx = makeLoadContext(GetParam(), 7, 4, true);
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*storage);
    const auto lz4 = writeSnapshot(*storage, ctx, /*compress_zstd=*/false);
    EXPECT_NE(std::string_view(reinterpret_cast<const char *>(lz4->data_begin()), 4), "\x28\xB5\x2F\xFD");
    EXPECT_EQ(loadSnapshot(lz4, ctx).state, loadSnapshot(writeSnapshot(*storage, makeLoadContext(GetParam(), 0, 1, true)), ctx).state);
    ChangelogDirTest files_test(snapshot_files_dir);
    EXPECT_EQ(loadSnapshotFromFile(lz4, ctx).state, loadSnapshot(lz4, ctx).state);
}

/// A file cut short loads from its file as from a buffer: both fail, or both load the whole tree (a
/// snapshot without its index, or with a cut index, is read sequentially).
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotTruncatedFile)
{
    if (!this->enable_compression)
        GTEST_SKIP() << "Chunked snapshots need ZSTD";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto ctx = makeLoadContext(GetParam().use_lsmt_storage, 7, 4, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*storage);
    const auto chunked = writeSnapshot(*storage, ctx);
    const auto reference = loadSnapshot(chunked, ctx);
    const auto index = ChunkIndex::read(chunked);
    ASSERT_GT(index.chunks.size(), 4);

    size_t failed = 0;
    for (const size_t size : std::initializer_list<size_t>{
             chunked->size() - 1, chunked->size() - 12, index.index_offset + 5, index.index_offset, index.tail_offset + 3,
             index.tail_offset, index.chunks[3].offset + index.chunks[3].compressed_size / 2, index.chunks[0].offset, 100, 3})
    {
        auto cut = nuraft::buffer::alloc(size);
        memcpy(cut->data_begin(), chunked->data_begin(), size);
        std::optional<std::string> from_buffer;
        std::optional<std::string> from_file;
        try { from_buffer = loadSnapshot(cut, ctx).state; } catch (const DB::Exception &) {} // NOLINT(bugprone-empty-catch)
        try { from_file = loadSnapshotFromFile(cut, ctx).state; } catch (const DB::Exception &) {} // NOLINT(bugprone-empty-catch)
        EXPECT_EQ(from_buffer.has_value(), from_file.has_value()) << size;
        if (from_buffer)
            EXPECT_EQ(*from_buffer, reference.state) << size;
        if (from_file)
            EXPECT_EQ(*from_file, reference.state) << size;
        failed += !from_file;
    }
    /// A file cut in its header, a chunk or the tail cannot load.
    EXPECT_GE(failed, 5);
}

/// A read error in the middle of a load from the file fails the load: the file loses its end after the
/// index was read, before the streams read the chunks.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotFileReadErrorThrows)
{
    if (!this->enable_compression || GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Chunked snapshots need ZSTD; the LSMT storage reads the whole file at once through one buffer";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto ctx = makeLoadContext(false, 7, 4, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    fillStorage(*storage);
    const auto chunked = writeSnapshot(*storage, ctx);
    const auto index = ChunkIndex::read(chunked);
    ASSERT_GT(index.chunks.size(), 4);

    DB::KeeperSnapshotManager manager(3, ctx, true);
    {
        const auto file = writeSnapshotFile(chunked);
        auto reader = manager.makeSnapshotReader(*file);
        fs::resize_file(fs::path(snapshot_files_dir) / file->path, index.chunks[3].offset + 1);
        auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
        EXPECT_THROW(restored->loadFromSnapshot(*reader), DB::Exception);
    }
    {
        /// Only the read of the last chunk is short (no read starts past the end of the file): the range
        /// reader's strict read reports it, not the decompression of a partial frame.
        const auto file = writeSnapshotFile(chunked);
        auto reader = manager.makeSnapshotReader(*file);
        fs::resize_file(fs::path(snapshot_files_dir) / file->path, index.chunks.back().offset + 1);
        auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
        try
        {
            restored->loadFromSnapshot(*reader);
            ADD_FAILURE() << "the load of a file without the end of its last chunk did not throw";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_READ_ALL_DATA) << e.message();
        }
    }
}

/// A load from a file reads the next chunk of each stream ahead, while the stream decompresses its current
/// chunk, except near the end, and loads the same state as a load from a buffer, where nothing is read
/// ahead.
TEST_P(CoordinationTestWithCompression, ChunkedSnapshotFileLoadReadsAhead)
{
    if (!this->enable_compression || GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Chunked snapshots need ZSTD; the LSMT storage reads the whole file at once through one buffer";
    ChangelogDirTest test(snapshots_dir);
    ChangelogDirTest files_test(snapshot_files_dir);

    auto writer_ctx = makeLoadContext(false, 7, 1, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", writer_ctx);
    fillStorage(*storage);
    const auto chunked = writeSnapshot(*storage, writer_ctx);
    const auto reference = loadSnapshot(chunked, makeLoadContext(false, 0, 1, /*digest_enabled=*/true));
    const auto file = writeSnapshotFile(chunked);
    for (uint64_t threads : {2, 4, 16})
    {
        /// 0 is the default: 1 on a local disk.
        for (uint64_t read_ahead : {0, 3, 64})
        {
            auto ctx = makeLoadContext(false, 0, threads, /*digest_enabled=*/true, read_ahead);
            DB::KeeperSnapshotManager manager(3, ctx, true);
            for (const bool from_file : {true, false})
            {
                auto reader = from_file ? manager.makeSnapshotReader(*file) : manager.makeSnapshotReader(chunked);
                auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
                restored->loadFromSnapshot(*reader);
                EXPECT_EQ(dumpLoadedState(*restored), reference.state) << threads << " " << read_ahead << " " << from_file;
                ASSERT_GT(reader->numStreamChunks(), 4 * threads);
                if (from_file)
                {
                    const size_t depth = read_ahead == 0 ? 1 : read_ahead;
                    EXPECT_EQ(reader->readAheadChunks(), depth) << threads << " " << read_ahead;
                    EXPECT_GT(reader->numPrefetchedChunks(), 0) << threads << " " << read_ahead;
                    /// The first chunk of a stream is never read ahead.
                    EXPECT_LT(reader->numPrefetchedChunks(), reader->numStreamChunks()) << threads << " " << read_ahead;
                    EXPECT_LE(reader->maxChunksAhead(), depth) << threads << " " << read_ahead;
                    /// With 2 streams and more than 64 chunks, a stream holds `depth` chunks ahead at its start,
                    /// up to the half of the chunks that no stream has taken yet.
                    if (threads == 2)
                        EXPECT_GE(reader->maxChunksAhead(), std::min<size_t>(depth, 8)) << read_ahead;
                }
                else
                    EXPECT_EQ(reader->numPrefetchedChunks(), 0) << threads << " " << read_ahead;
            }
        }
    }
}

/// The read-ahead depth that `snapshot_load_read_ahead_chunks` gives: 0 is 1 on a local disk and 4 on a
/// remote one.
TEST(CoordinationSnapshotReadAhead, DefaultDepth)
{
    EXPECT_EQ(DB::KeeperSnapshotReader::chooseReadAheadChunks(0, /*remote_source=*/false), 1);
    EXPECT_EQ(DB::KeeperSnapshotReader::chooseReadAheadChunks(0, /*remote_source=*/true), 4);
    EXPECT_EQ(DB::KeeperSnapshotReader::chooseReadAheadChunks(3, /*remote_source=*/false), 3);
    EXPECT_EQ(DB::KeeperSnapshotReader::chooseReadAheadChunks(7, /*remote_source=*/true), 7);
}

/// A file on a remote disk is read through a remote read buffer, which refuses a read bound before the
/// data that it has read and does not seek past its bound. A range reader reads backwards too: the reader
/// of the end of the file also reads the header frame before it, and the tail after that. So a chunked
/// file on an object storage disk (laid out as `s3_plain` and as `s3`) must load from the file, at any
/// read-ahead depth, to the state of a load from a buffer; and an unchunked file sequentially. The load
/// is called directly, not through `KeeperStateMachine::init`, whose fallback would hide a failure.
TEST_P(CoordinationTestWithCompression, SnapshotLoadsFromObjectStorageDisk)
{
    if (!this->enable_compression || GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Chunked snapshots need ZSTD; the LSMT storage reads the whole file at once through one buffer";
    getContext(); /// needed for `DiskObjectStorage` background threads
    ChangelogDirTest test(snapshots_dir);

    auto writer_ctx = makeLoadContext(false, 7, 1, /*digest_enabled=*/true);
    auto storage = DB::KeeperStorage::create(500, "", writer_ctx);
    fillStorage(*storage);
    const auto chunked = writeSnapshot(*storage, writer_ctx);
    const auto unchunked = writeSnapshot(*storage, makeLoadContext(false, 0, 1, /*digest_enabled=*/true));
    const auto reference = loadSnapshot(chunked, makeLoadContext(false, 0, 1, /*digest_enabled=*/true));
    ASSERT_EQ(loadSnapshot(unchunked, makeLoadContext(false, 0, 1, /*digest_enabled=*/true)).state, reference.state);

    for (const bool plain_metadata : {true, false})
    {
        ChangelogDirTest meta_test(object_meta_dir);
        ChangelogDirTest objects_test(objects_dir);
        const auto disk = makeObjectStorageDisk(plain_metadata);
        SCOPE_EXIT({ disk->shutdown(); });
        const auto chunked_file = writeSnapshotFile(chunked, "chunked.bin", disk);
        const auto unchunked_file = writeSnapshotFile(unchunked, "unchunked.bin", disk);
        for (uint64_t threads : {1, 4})
        {
            for (uint64_t read_ahead : {0, 1, 3})
            {
                auto ctx = makeLoadContext(false, 0, threads, /*digest_enabled=*/true, read_ahead);
                DB::KeeperSnapshotManager manager(3, ctx, true);
                for (const bool is_chunked : {true, false})
                {
                    const auto trace = fmt::format("plain {} threads {} read ahead {} chunked {}", plain_metadata, threads, read_ahead, is_chunked);
                    auto reader = manager.makeSnapshotReader(is_chunked ? *chunked_file : *unchunked_file);
                    auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
                    ASSERT_NO_THROW(restored->loadFromSnapshot(*reader)) << trace;
                    EXPECT_EQ(dumpLoadedState(*restored), reference.state) << trace;
                    if (is_chunked && threads > 1)
                    {
                        EXPECT_GT(reader->numStreamChunks(), 4 * threads) << trace;
                        EXPECT_GT(reader->numPrefetchedChunks(), 0) << trace;
                    }
                    else
                        EXPECT_EQ(reader->numStreamChunks(), 0) << trace;
                }
            }
        }
    }
}

/// `KeeperStateMachine::init` loads the latest snapshot from its file. If that fails, it loads it again
/// from a buffer of the whole file, which ignores an index whose frames do not match, and counts the
/// failure in `KeeperSnapshotLoadFromFileFailed`.
TEST_P(CoordinationTest, InitLoadsSnapshotFromFileOrAgainFromBuffer)
{
    for (const bool broken_frames : {false, true})
    {
        ChangelogDirTest test(snapshots_dir);
        auto ctx = makeLoadContext(GetParam(), 7, 4, /*digest_enabled=*/true);
        std::string reference;
        {
            auto storage = DB::KeeperStorage::create(500, "", ctx);
            fillStorage(*storage);
            DB::KeeperSnapshotManager manager(3, ctx, true);
            DB::KeeperStorageSnapshot snapshot(storage.get(), 50, makeClusterConfig(), DB::SnapshotVersion::V9);
            auto buffer = manager.serializeSnapshotToBuffer(snapshot);
            reference = loadSnapshot(buffer, ctx).state;
            auto index = ChunkIndex::read(buffer);
            ASSERT_GT(index.chunks.size(), 4);
            if (broken_frames)
            {
                index.chunks[1].compressed_size -= 1;
                index.chunks[2].offset -= 1;
                index.chunks[2].compressed_size += 1;
                index.write(buffer);
                ChangelogDirTest files_test(snapshot_files_dir);
                if (!GetParam())
                    ASSERT_THROW(loadSnapshotFromFile(buffer, ctx), DB::Exception);
            }
            manager.writeSnapshotBufferToFile(*buffer, 50);
        }

        DB::SnapshotsQueue snapshots_queue{1};
        auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        const auto failed_before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotLoadFromFileFailed];
        state_machine->init();
        /// The LSMT storage reads the whole file at once through one buffer, so the broken frames do not fail its load.
        EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotLoadFromFileFailed] - failed_before, broken_frames && !GetParam() ? 1 : 0)
            << broken_frames;
        EXPECT_EQ(state_machine->last_commit_index(), 50) << broken_frames;
        EXPECT_EQ(dumpLoadedState(state_machine->getStorageUnsafe()), reference) << broken_frames;
    }
}

/// `insertBatch` gives the same table as `insertOrReplace` of each element in order.
TEST(SnapshotableHashMapLoad, InsertBatch)
{
    std::vector<std::vector<std::pair<std::string, int>>> batches_data = {
        {{"/a", 1}, {"/b", 2}, {"/a", 3}, {"/c", 4}},
        {{"/b", 5}, {"/d", 6}, {"", 7}},
        {},
        {{"/d", 8}, {"", 9}, {"/e", 10}, {"/a", 11}},
    };

    IntTable reference;
    insertOrReplace(reference, "/pre", 100);
    for (const auto & batch_data : batches_data)
        for (const auto & [key, value] : batch_data)
            insertOrReplace(reference, key, value);

    IntTable table;
    insertOrReplace(table, "/pre", 100);
    size_t duplicates = 0;
    for (const auto & batch_data : batches_data)
    {
        IntTable::Batch batch;
        for (const auto & [key, value] : batch_data)
            addToBatch(table, batch, key, value);
        duplicates += table.insertBatch(batch);
        EXPECT_TRUE(batch.list.empty());
    }

    EXPECT_EQ(duplicates, 5);
    EXPECT_EQ(listOf(table), listOf(reference));
    EXPECT_EQ(table.size(), reference.size());
    EXPECT_EQ(table.getApproximateDataSize(), reference.getApproximateDataSize());
    for (const auto & [key, value] : listOf(reference))
        EXPECT_EQ(table.getValue(key).value, value) << key;
}

/// `insertBatchesParallel` gives the same table as `insertBatch`, also for keys whose probes leave
/// their range of cells, wrap at the end of the table, or repeat across batches.
TEST(SnapshotableHashMapLoad, InsertBatchesParallel)
{
    constexpr size_t num_keys = 200000;
    constexpr size_t num_batches = 8;
    /// `reserve(num_keys)` makes 2^19 cells; `insertBatchesParallel` splits them into 16 ranges of 2^15 cells.
    constexpr size_t cells = 1 << 19;
    constexpr size_t range_cells = 1 << 15;

    IntTable probe;
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < num_keys - 1000; ++i)
        keys.push_back("/node_" + std::to_string(i));

    /// Keys whose home cell is in the last cells of range 2 (their probes reach range 3) and of the
    /// last range (their probes wrap to cell 0), and many keys of range 5.
    size_t near_range_end = 0;
    size_t near_table_end = 0;
    size_t in_range_5 = 0;
    for (size_t i = 0; near_range_end < 40 || near_table_end < 40 || in_range_5 < 3000; ++i)
    {
        std::string key = "/edge_" + std::to_string(i);
        const size_t place = probe.hashKey(key) & (cells - 1);
        if (place >= 3 * range_cells - 8 && place < 3 * range_cells && near_range_end < 40)
            ++near_range_end;
        else if (place >= cells - 8 && near_table_end < 40)
            ++near_table_end;
        else if (place / range_cells == 5 && in_range_5 < 3000)
            ++in_range_5;
        else
            continue;
        keys.push_back(std::move(key));
    }
    keys.emplace_back();

    /// Each batch gets a slice of the keys; some keys repeat in later batches.
    std::vector<std::vector<std::pair<std::string, int>>> batches_data(num_batches);
    for (size_t i = 0; i < keys.size(); ++i)
        batches_data[i * num_batches / keys.size()].emplace_back(keys[i], static_cast<int>(i));
    for (size_t i = 0; i < keys.size(); i += 997)
        batches_data[num_batches - 1 - (i % 3)].emplace_back(keys[i], static_cast<int>(i) + 1);
    for (size_t i = 0; i < 10; ++i)
        batches_data[i % num_batches].emplace_back("/repeated", static_cast<int>(i));

    /// Keys that are in the table before the load, some of them also in the batches.
    const auto insert_existing = [&](IntTable & table)
    {
        for (size_t i = 0; i < keys.size(); i += 1009)
            insertOrReplace(table, keys[i], static_cast<int>(1000000 + i));
        insertOrReplace(table, "/existing_only", 1);
    };

    const auto make_batches = [&](IntTable & table)
    {
        DB::VectorWithMemoryTracking<IntTable::Batch> batches(num_batches);
        for (size_t b = 0; b < num_batches; ++b)
            for (const auto & [key, value] : batches_data[b])
                addToBatch(table, batches[b], key, value);
        return batches;
    };

    IntTable reference;
    reference.reserve(num_keys);
    insert_existing(reference);
    auto reference_batches = make_batches(reference);
    size_t reference_duplicates = 0;
    for (auto & batch : reference_batches)
        reference_duplicates += reference.insertBatch(batch);
    ASSERT_GT(reference_duplicates, 200);

    for (size_t threads : {1, 2, 4, 16})
    {
        IntTable table;
        table.reserve(num_keys);
        insert_existing(table);
        auto batches = make_batches(table);
        const size_t duplicates = table.insertBatchesParallel(batches, threads, ParallelRunner{threads});

        EXPECT_EQ(duplicates, reference_duplicates) << threads;
        EXPECT_EQ(table.size(), reference.size()) << threads;
        EXPECT_EQ(table.getApproximateDataSize(), reference.getApproximateDataSize()) << threads;
        EXPECT_TRUE(listOf(table) == listOf(reference)) << threads;
        for (const auto & elem : reference)
        {
            ASSERT_TRUE(table.contains(elem.key)) << elem.key;
            EXPECT_EQ(table.getValue(elem.key).value, elem.value.value) << elem.key;
        }
        EXPECT_FALSE(table.contains("/absent"));
    }
}

#endif
