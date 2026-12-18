#include "config.h"

#if USE_NURAFT

#include <gtest/gtest.h>

#include <Coordination/Storage/BackgroundWork.h>
#include <Coordination/Storage/Node.h>
#include <Coordination/Storage/Memtable.h>
#include <Coordination/Storage/NodeStream.h>
#include <Coordination/Storage/SortedFile.h>
#include <Coordination/Storage/SortedRun.h>
#include <Coordination/Storage/StorageState.h>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperLSMTNodesStorage.h>
#include <Coordination/KeeperStorage.h>
#include <Common/FailPoint.h>
#include <Common/SharedMutex.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Disks/DiskLocal.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <base/scope_guard.h>

#include <fmt/format.h>
#include <pcg_random.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <mutex>
#include <ranges>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace Coordination::Storage;

namespace DB::FailPoints
{
    extern const char keeper_lsmt_get_committed_node_after_repointing[];
}

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsBool use_lsmt_storage;
    extern const CoordinationSettingsBool storage_memory_only;
    extern const CoordinationSettingsUInt64 block_cache_size;
    extern const CoordinationSettingsUInt64 committed_memtable_size;
    extern const CoordinationSettingsUInt64 memtable_block_size;
    extern const CoordinationSettingsUInt64 file_block_size;
    extern const CoordinationSettingsUInt64 file_block_group_compressed_size;
    extern const CoordinationSettingsUInt64 sorted_file_uncompressed_size;
    extern const CoordinationSettingsUInt64 min_files_to_merge;
    extern const CoordinationSettingsUInt64 max_files_to_merge;
    extern const CoordinationSettingsFloat max_size_ratio;
    extern const CoordinationSettingsUInt64 unflushed_memtables_soft_limit;
    extern const CoordinationSettingsUInt64 sorted_runs_soft_limit;
    extern const CoordinationSettingsUInt64 write_throttling_min_delay_us;
    extern const CoordinationSettingsUInt64 write_throttling_max_delay_us;
    extern const CoordinationSettingsFloat write_throttling_factor;
}

namespace
{

/// Temporary directory for the data disk of on-disk tests. Removed on destruction.
struct TestDataDir
{
    std::string path;

    explicit TestDataDir(std::string path_) : path(std::move(path_))
    {
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
    }

    ~TestDataDir() { std::filesystem::remove_all(path); }
};

/// Number of files at the root of the disk.
size_t countDiskFiles(const DB::DiskPtr & disk)
{
    size_t count = 0;
    for (auto it = disk->iterateDirectory(""); it->isValid(); it->next())
        ++count;
    return count;
}

FullNode makeNode(
    NodeAction action,
    uint32_t depth,
    std::string_view path,
    std::string_view data,
    uint32_t acl_id,
    uint32_t version,
    uint32_t num_children,
    bool is_ephemeral,
    DB::KeeperNodeStats stats)
{
    FullNode node;
    node.action = action;
    node.stats = stats; // stat fields (czxid, mzxid, ...); the rest are overwritten below
    node.stats.acl_id = acl_id;
    node.stats.version = static_cast<int32_t>(version);
    if (is_ephemeral)
        node.stats.makeEphemeral(42);
    else
        node.stats.setNumChildren(num_children);
    node.data_ptr = data.data();
    node.stats.data_size = static_cast<uint32_t>(data.size());
    node.path = NodePath(path, depth);
    return node;
}

/// Ephemeral node with data.
FullNode makeNodeA(std::string_view path)
{
    return makeNode(
        NodeAction::Create, 2, path, "hello world", /*acl_id*/ 1, /*version*/ 3, /*num_children*/ 0, /*is_ephemeral*/ true,
        DB::KeeperNodeStats{
            .czxid = 101,
            .mzxid = 205,
            .pzxid = 210,
            .ctime_and_flags = 1700000000123,
            .mtime = 1700000111456,
            .cversion = 7,
            .aversion = 2,
            .ephemeral_or_seq_num_or_ttl = 777});
}

/// Non-ephemeral node with a seq num and children, empty data.
FullNode makeNodeB(std::string_view path)
{
    return makeNode(
        NodeAction::Update, 2, path, "", /*acl_id*/ 0, /*version*/ 0, /*num_children*/ 5, /*is_ephemeral*/ false,
        DB::KeeperNodeStats{
            .czxid = 300,
            .mzxid = 300,
            .pzxid = 305,
            .ctime_and_flags = 1,
            .mtime = 2,
            .cversion = 1,
            .aversion = 0,
            .ephemeral_or_seq_num_or_ttl = 4});
}

/// Root node with all-default stats and 1-byte data.
FullNode makeNodeC()
{
    return makeNode(
        NodeAction::Create, 0, "/", "x", /*acl_id*/ 0, /*version*/ 0, /*num_children*/ 2, /*is_ephemeral*/ false, DB::KeeperNodeStats{});
}

void expectNodesEqual(const FullNode & expected, const FullNode & actual)
{
    EXPECT_EQ(expected.action, actual.action);
    EXPECT_EQ(expected.stats.data_size, actual.stats.data_size);
    EXPECT_EQ(expected.stats.acl_id, actual.stats.acl_id);
    EXPECT_EQ(expected.stats.version, actual.stats.version);
    EXPECT_EQ(expected.stats.getNumChildren(), actual.stats.getNumChildren());
    EXPECT_EQ(expected.stats.isEphemeral(), actual.stats.isEphemeral());

    EXPECT_EQ(expected.stats.czxid, actual.stats.czxid);
    EXPECT_EQ(expected.stats.mzxid, actual.stats.mzxid);
    EXPECT_EQ(expected.stats.pzxid, actual.stats.pzxid);
    EXPECT_EQ(expected.stats.ctime_and_flags, actual.stats.ctime_and_flags);
    EXPECT_EQ(expected.stats.mtime, actual.stats.mtime);
    EXPECT_EQ(expected.stats.cversion, actual.stats.cversion);
    EXPECT_EQ(expected.stats.aversion, actual.stats.aversion);
    EXPECT_EQ(expected.stats.ephemeral_or_seq_num_or_ttl, actual.stats.ephemeral_or_seq_num_or_ttl);

    EXPECT_EQ(expected.path.depth, actual.path.depth);
    EXPECT_EQ(expected.path.str(), actual.path.str());
    EXPECT_EQ(expected.getData(), actual.getData());
}

}

TEST(KeeperStorage, NodeSerializationRoundTrip)
{
    const std::string path_a = "/test/digest_a";
    const std::string path_b = "/test/digest_b";
    const std::string path_tomb = "/test/removed";

    FullNode node_a = makeNodeA(path_a);
    FullNode node_b = makeNodeB(path_b);
    FullNode node_c = makeNodeC();
    FullNode tomb;
    tomb.action = NodeAction::Remove;
    tomb.path = NodePath(path_tomb, 2);

    /// Tiny initial capacity, so that appends exercise block reallocation.
    BlockPtr block = BlockData::create(16);
    block->compatible_digest = true;

    std::vector<NodeRef> refs;
    refs.push_back(BlockData::appendNode(block, node_a));
    refs.push_back(BlockData::appendNode(block, node_b));
    refs.push_back(BlockData::appendNode(block, tomb));
    refs.push_back(BlockData::appendNode(block, node_c));

    /// appendNode assigned digests to the (non-tombstone) input nodes.
    EXPECT_NE(node_a.digest, 0);
    EXPECT_NE(node_b.digest, 0);
    EXPECT_NE(node_c.digest, 0);

    FullNode out;
    std::string path_buf;

    refs[0].read(out, path_buf);
    expectNodesEqual(node_a, out);
    EXPECT_EQ(out.digest, node_a.digest);
    EXPECT_EQ(refs[0].offset + out.serialized_size, refs[1].offset);

    refs[1].read(out, path_buf);
    expectNodesEqual(node_b, out);
    EXPECT_EQ(out.digest, node_b.digest);
    EXPECT_EQ(refs[1].offset + out.serialized_size, refs[2].offset);

    /// Tombstones store only the path; stats are not stored for them.
    FullNode tomb_out;
    refs[2].read(tomb_out, path_buf);
    EXPECT_EQ(tomb_out.action, NodeAction::Remove);
    EXPECT_EQ(tomb_out.path.str(), path_tomb);
    EXPECT_EQ(tomb_out.path.depth, 2);
    EXPECT_EQ(tomb_out.stats.data_size, 0);
    EXPECT_EQ(refs[2].offset + tomb_out.serialized_size, refs[3].offset);

    refs[3].read(out, path_buf);
    expectNodesEqual(node_c, out);
    EXPECT_EQ(refs[3].offset + out.serialized_size, block->size);

    /// Partial read: everything except the path.
    FullNode partial;
    refs[0].readWithoutPath(partial);
    EXPECT_EQ(partial.stats.version, node_a.stats.version);
    EXPECT_EQ(partial.getData(), node_a.getData());

    /// Digests of nodes read from a block with !compatible_digest are discarded.
    /// (refs[0].block is not necessarily `block`: appends may have reallocated into a bigger
    ///  block, while refs keep the blocks they were written to alive.)
    refs[0].block->compatible_digest = false;
    refs[0].read(out, path_buf);
    EXPECT_EQ(out.digest, 0);
}

/// After appendNode, the input node's data pointer must point at the serialized copy inside the
/// block, not at the caller's buffer. The caller's buffer may be short-lived (e.g. request data
/// that doesn't survive from prepare until commit), while a FullNode kept alongside its NodeRef
/// (e.g. in LSMTDelta) must stay valid as long as the block is pinned.
TEST(KeeperStorage, AppendRepointsDataIntoBlock)
{
    const std::string path = "/test/data_repoint";
    const std::string data_copy = "columns format version: 1";

    FullNode node;
    NodeRef ref;
    {
        std::string transient_data = data_copy;
        node = makeNode(
            NodeAction::Create, 2, path, transient_data, /*acl_id*/ 0, /*version*/ 0, /*num_children*/ 0,
            /*is_ephemeral*/ false, DB::KeeperNodeStats{.czxid = 1, .mzxid = 1, .pzxid = 1});

        BlockPtr block = BlockData::create(16);
        block->compatible_digest = true;
        ref = BlockData::appendNode(block, node);

        /// The data view now points into the (possibly reallocated) block that `ref` pins.
        const char * block_begin = ref.block->data();
        const char * block_end = block_begin + ref.block->size;
        EXPECT_GE(node.getData().data(), block_begin);
        EXPECT_LE(node.getData().data() + node.getData().size(), block_end);

        /// Clobber and destroy the original buffer; the node must be unaffected.
        std::fill(transient_data.begin(), transient_data.end(), '*');
    }
    EXPECT_EQ(node.getData(), data_copy);
}

/// A node that is created and then removed is dropped from `node_cache`. The map is a `HashMap`,
/// whose `erase` zeroes the cell without running the value's destructor, so the entry's weak
/// reference to the node's block has to be released by hand - otherwise the block's control block
/// is leaked (LeakSanitizer catches this in every Keeper run).
TEST(KeeperStorage, NodeCacheEraseReleasesBlockRef)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.memory_only = true;
    storage.startup();

    auto append = [&](NodeAction action, const std::string & path, std::string_view data)
    {
        FullNode node;
        node.action = action;
        node.path = NodePath(path);
        node.data_ptr = data.data();
        node.stats.data_size = static_cast<uint32_t>(data.size());
        return storage.appendCommittedNode(node);
    };

    /// The lock has to be released before `shutdown`: the flush and merge threads take
    /// `storage_mutex` in shared mode at the top of their loops, and `shutdown` joins them.
    {
        std::lock_guard lock(storage_mutex);
        const NodeRef created = append(NodeAction::Create, "/erase_ref", "X");
        BlockPtrControlBlock * control = created.block.control;
        ASSERT_TRUE(control != nullptr);
        const uint32_t weak_after_create = control->weak.load();

        /// Create + Remove cancel out, so the `node_cache` entry (and its weak ref) goes away.
        append(NodeAction::Remove, "/erase_ref", "");
        EXPECT_EQ(control->weak.load(), weak_after_create - 1);
    }

    storage.shutdown();
}

/// End-to-end stress of the background flush/merge pipeline: insert a large committed dataset (with
/// removals and a nested subtree) with tiny memtable/file thresholds, so it goes through many flushes
/// and merges that incrementally publish their output and trim their (fully consumed) inputs. Then
/// check that reads and child listings reflect exactly the survivors once it converges to one run.
TEST(KeeperStorage, BackgroundFlushAndMerge)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    /// Tiny thresholds: force frequent flushes, multi-file runs, and partial-publishing merges.
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 2048;
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_size] = 256;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 512;
    (*settings)[DB::CoordinationSetting::min_files_to_merge] = 2;
    (*settings)[DB::CoordinationSetting::max_files_to_merge] = 8;
    (*settings)[DB::CoordinationSetting::max_size_ratio] = 1.0f; // always merge, so it converges to one run

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.memory_only = true;
    storage.startup();

    auto append = [&](NodeAction action, const std::string & path, std::string_view data)
    {
        FullNode node;
        node.action = action;
        node.path = NodePath(path);
        node.data_ptr = data.data();
        node.stats.data_size = static_cast<uint32_t>(data.size());
        storage.appendCommittedNode(node);
    };
    auto numbered = [](std::string_view prefix, int i)
    {
        return fmt::format("{}{:05}", prefix, i);
    };

    constexpr int num_k = 1200; // direct children /a/k*
    constexpr int num_removed = 400; // first num_removed of them get removed
    constexpr int num_c = 600; // grandchildren /a/b/c*

    {
        std::lock_guard lock(storage_mutex);
        append(NodeAction::Create, "/a", "A");
        append(NodeAction::Create, "/a/b", "B");
        for (int i = 0; i < num_k; ++i)
            append(NodeAction::Create, numbered("/a/k", i), "K");
        for (int i = 0; i < num_removed; ++i)
            append(NodeAction::Remove, numbered("/a/k", i), "");
        for (int i = 0; i < num_c; ++i)
            append(NodeAction::Create, numbered("/a/b/c", i), "C");
    }

    /// Wait for background flushes and merges to converge to a single sorted run.
    bool converged = false;
    for (int attempt = 0; attempt < 4000 && !converged; ++attempt)
    {
        {
            std::shared_lock lock(storage_mutex);
            converged = storage.immutable_memtables.empty() && storage.sorted_runs.size() == 1;
        }
        if (!converged)
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ASSERT_TRUE(converged);

    std::shared_lock lock(storage_mutex);

    /// The dataset is much bigger than sorted_file_uncompressed_size, so the converged run spans many
    /// files - which means merges did incrementally publish output and trim inputs along the way.
    EXPECT_FALSE(storage.sorted_runs[0]->min_path_cutoff.has_value());
    EXPECT_GT(storage.sorted_runs[0]->files.size(), 1u);

    auto count_living_children = [&](const std::string & parent)
    {
        DB::Arena arena;
        ChildrenSet2 children;
        storage.listCommittedChildrenNames(NodePath(parent).withCalculatedHash(), children, arena);
        size_t count = 0;
        for (const auto & entry : children.set)
            count += entry.action != NodeAction::Remove;
        return count;
    };

    /// Direct children of /a are the surviving /a/k* plus /a/b (grandchildren /a/b/c* are excluded).
    EXPECT_EQ(count_living_children("/a"), size_t(num_k - num_removed + 1));
    EXPECT_EQ(count_living_children("/a/b"), size_t(num_c));

    auto paged_names = [&](const std::string & parent, uint32_t page_size)
    {
        std::vector<std::string> names;
        std::string cursor;
        bool truncated = true;
        while (truncated)
        {
            std::vector<std::string> page;
            storage.listDirectChildrenPage(NodePath(parent).withCalculatedHash(), cursor, page_size, page, truncated);
            names.insert(names.end(), page.begin(), page.end());
            if (page.empty())
                break;
            cursor = page.back();
        }
        return names;
    };
    auto living_sorted = [&](const std::string & parent)
    {
        DB::Arena arena;
        ChildrenSet2 children;
        storage.listCommittedChildrenNames(NodePath(parent).withCalculatedHash(), children, arena);
        std::vector<std::string> names;
        for (const auto & entry : children.set)
        {
            if (entry.action != NodeAction::Remove)
                names.emplace_back(entry.str());
        }
        std::ranges::sort(names);
        return names;
    };
    EXPECT_EQ(paged_names("/a", 50), living_sorted("/a"));
    EXPECT_EQ(paged_names("/a/b", 17), living_sorted("/a/b"));

    /// node_count_delta summed across the run and memtables must equal the true node count:
    /// /a + /a/b + surviving /a/k* + /a/b/c* (the removed /a/k* net out to zero).
    int64_t total_node_count_delta = storage.sorted_runs[0]->node_count_delta;
    for (const MemtablePtr & memtable : storage.immutable_memtables)
        total_node_count_delta += memtable->node_count_delta;
    if (storage.mutable_memtable)
        total_node_count_delta += storage.mutable_memtable->node_count_delta;
    EXPECT_EQ(total_node_count_delta, int64_t(2 + (num_k - num_removed) + num_c));

    /// The run's total_entries must stay equal to the sum of per-file num_entries through merges
    /// and trims.
    size_t run_entries = 0;
    for (const SortedFilePtr & file : storage.sorted_runs[0]->files)
        run_entries += file->num_entries;
    EXPECT_EQ(storage.sorted_runs[0]->total_entries, run_entries);

    /// Each surviving node contributes one entry to the run or the remaining memtable; a removed
    /// node contributes zero, one, or two entries (Create and Remove tombstone), depending on
    /// which of them got combined away.
    size_t total_entries = run_entries;
    if (storage.mutable_memtable)
        total_entries += storage.mutable_memtable->num_entries;
    EXPECT_GE(total_entries, size_t(2 + (num_k - num_removed) + num_c));
    EXPECT_LE(total_entries, size_t(2 + num_k + num_removed + num_c));

    std::string buf;
    for (int i = 0; i < num_removed; ++i)
        EXPECT_FALSE(bool(storage.getCommittedNode(NodePath(numbered("/a/k", i)).withCalculatedHash())))
            << "removed node " << numbered("/a/k", i) << " is still present";

    for (int i = num_removed; i < num_k; ++i)
    {
        NodeRef ref = storage.getCommittedNode(NodePath(numbered("/a/k", i)).withCalculatedHash());
        ASSERT_TRUE(bool(ref)) << "survivor " << numbered("/a/k", i) << " is missing";
        FullNode out;
        ref.read(out, buf);
        EXPECT_EQ(out.getData(), "K");
    }

    for (int i = 0; i < num_c; ++i)
        EXPECT_TRUE(bool(storage.getCommittedNode(NodePath(numbered("/a/b/c", i)).withCalculatedHash())))
            << "grandchild " << numbered("/a/b/c", i) << " is missing";

    storage.shutdown();
}

/// Same flush/merge pipeline as above, but on disk: sorted files are written to a local disk in
/// compressed block groups, the tiny block cache forces reads to load groups back from disk, and
/// files that became obsolete after merges are deleted from disk.
TEST(KeeperStorage, BackgroundFlushAndMergeOnDisk)
{
    TestDataDir data_dir("./keeper_storage_on_disk_test");

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::storage_memory_only] = false;
    /// Tiny thresholds: many small files with several block groups per file.
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 2048;
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_group_compressed_size] = 256;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 2048;
    (*settings)[DB::CoordinationSetting::min_files_to_merge] = 2;
    (*settings)[DB::CoordinationSetting::max_files_to_merge] = 8;
    (*settings)[DB::CoordinationSetting::max_size_ratio] = 1.0f; // always merge, so it converges to one run
    /// Tiny block cache: most blocks get evicted, so the reads below have to hit the disk.
    (*settings)[DB::CoordinationSetting::block_cache_size] = 8192;

    auto data_disk = std::make_shared<DB::DiskLocal>("DataDisk", data_dir.path);
    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    keeper_context->setDataDisk(data_disk);

    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.startup();

    /// startup() wrote the info file and read it back through readBigAt.
    EXPECT_TRUE(data_disk->existsFile("info"));

    auto append = [&](NodeAction action, const std::string & path, std::string_view data)
    {
        FullNode node;
        node.action = action;
        node.path = NodePath(path);
        node.data_ptr = data.data();
        node.stats.data_size = static_cast<uint32_t>(data.size());
        storage.appendCommittedNode(node);
    };
    auto numbered = [](std::string_view prefix, int i)
    {
        return fmt::format("{}{:05}", prefix, i);
    };

    constexpr int num_k = 1200; // direct children /a/k*
    constexpr int num_removed = 400; // first num_removed of them get removed
    constexpr int num_c = 600; // grandchildren /a/b/c*

    {
        std::lock_guard lock(storage_mutex);
        append(NodeAction::Create, "/a", "A");
        append(NodeAction::Create, "/a/b", "B");
        for (int i = 0; i < num_k; ++i)
            append(NodeAction::Create, numbered("/a/k", i), "K");
        for (int i = 0; i < num_removed; ++i)
            append(NodeAction::Remove, numbered("/a/k", i), "");
        for (int i = 0; i < num_c; ++i)
            append(NodeAction::Create, numbered("/a/b/c", i), "C");
    }

    /// Wait for background flushes and merges to converge to a single sorted run.
    bool converged = false;
    for (int attempt = 0; attempt < 4000 && !converged; ++attempt)
    {
        {
            std::shared_lock lock(storage_mutex);
            converged = storage.immutable_memtables.empty() && storage.sorted_runs.size() == 1;
        }
        if (!converged)
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ASSERT_TRUE(converged);

    size_t final_run_files = 0;
    {
        std::shared_lock lock(storage_mutex);

        EXPECT_FALSE(storage.sorted_runs[0]->min_path_cutoff.has_value());
        EXPECT_GT(storage.sorted_runs[0]->files.size(), 1u);
        final_run_files = storage.sorted_runs[0]->files.size();

        /// Blocks are not pinned; block group metadata was assigned by the writer. The dataset is
        /// much bigger than the group and file thresholds, so both multi-block groups and
        /// multi-group files must have been produced.
        size_t blocks_not_first_in_group = 0;
        size_t files_with_multiple_groups = 0;
        for (const SortedFilePtr & file : storage.sorted_runs[0]->files)
        {
            EXPECT_TRUE(file->pinned_blocks.empty());
            EXPECT_TRUE(file->read_buffer != nullptr);
            EXPECT_GT(file->file_size, 0u);
            EXPECT_TRUE(data_disk->existsFile(file->file_path));
            for (const SortedFile::BlockInfo & info : file->blocks)
            {
                EXPECT_GT(info.block_size, 0u);
                EXPECT_GT(info.group_compressed_size, 0u);
                blocks_not_first_in_group += info.offset_in_group != 0;
            }
            files_with_multiple_groups += file->blocks.back().group_offset_in_file != 0;
        }
        EXPECT_GT(blocks_not_first_in_group, 0u);
        EXPECT_GT(files_with_multiple_groups, 0u);

        auto count_living_children = [&](const std::string & parent)
        {
            DB::Arena arena;
            ChildrenSet2 children;
            storage.listCommittedChildrenNames(NodePath(parent).withCalculatedHash(), children, arena);
            size_t count = 0;
            for (const auto & entry : children.set)
                count += entry.action != NodeAction::Remove;
            return count;
        };

        EXPECT_EQ(count_living_children("/a"), size_t(num_k - num_removed + 1));
        EXPECT_EQ(count_living_children("/a/b"), size_t(num_c));

        std::string buf;
        for (int i = 0; i < num_removed; ++i)
            EXPECT_FALSE(bool(storage.getCommittedNode(NodePath(numbered("/a/k", i)).withCalculatedHash())))
                << "removed node " << numbered("/a/k", i) << " is still present";

        for (int i = num_removed; i < num_k; ++i)
        {
            NodeRef ref = storage.getCommittedNode(NodePath(numbered("/a/k", i)).withCalculatedHash());
            ASSERT_TRUE(bool(ref)) << "survivor " << numbered("/a/k", i) << " is missing";
            FullNode out;
            ref.read(out, buf);
            EXPECT_EQ(out.getData(), "K");
        }

        for (int i = 0; i < num_c; ++i)
        {
            NodeRef ref = storage.getCommittedNode(NodePath(numbered("/a/b/c", i)).withCalculatedHash());
            ASSERT_TRUE(bool(ref)) << "grandchild " << numbered("/a/b/c", i) << " is missing";
            FullNode out;
            ref.read(out, buf);
            EXPECT_EQ(out.getData(), "C");
        }
    }

    /// Files that fell out of the visible set (merge inputs) delete themselves from disk when the
    /// last reference is dropped; the background threads drain the delete queue on their next
    /// iteration. Eventually the disk contains exactly the info file plus the final run's files.
    const size_t expected_files_on_disk = 1 + final_run_files;
    size_t files_on_disk = 0;
    for (int attempt = 0; attempt < 400; ++attempt)
    {
        files_on_disk = countDiskFiles(data_disk);
        if (files_on_disk == expected_files_on_disk)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    EXPECT_EQ(files_on_disk, expected_files_on_disk);
    EXPECT_TRUE(data_disk->existsFile("info"));

    storage.shutdown();
}

/// Files written by an unfinished SortedRunWriter (like after a failed or cancelled flush/merge)
/// still have delete_when_destroyed set, so they enqueue themselves for deletion when the writer
/// lets go of them, and a background thread deletes them from disk.
TEST(KeeperStorage, OnDiskWriterCleanup)
{
    TestDataDir data_dir("./keeper_storage_writer_cleanup_test");

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::storage_memory_only] = false;
    (*settings)[DB::CoordinationSetting::file_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_group_compressed_size] = 256;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 512;

    auto data_disk = std::make_shared<DB::DiskLocal>("DataDisk", data_dir.path);
    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    keeper_context->setDataDisk(data_disk);

    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.startup();

    {
        SortedRunWriter writer(std::make_shared<SortedRun>(1, 1), &storage);
        for (int i = 0; i < 200; ++i)
        {
            static constexpr std::string_view data = "some data";
            const std::string path = fmt::format("/w/n{:05}", i);
            FullNode node;
            node.action = NodeAction::Create;
            node.path = NodePath(path);
            node.data_ptr = data.data();
            node.stats.data_size = static_cast<uint32_t>(data.size());
            writer.appendNode(node);
            writer.finishFileIfBigEnough();
        }

        /// Several files were finished and written to disk, in addition to the info file.
        EXPECT_GT(countDiskFiles(data_disk), 1u);

        /// The writer is destroyed without finish(), as if the flush failed.
    }

    /// Wake up a flush thread; it drains the file delete queue before looking for work.
    storage.background->maybeStartFlush();

    size_t files_on_disk = 0;
    for (int attempt = 0; attempt < 400; ++attempt)
    {
        files_on_disk = countDiskFiles(data_disk);
        if (files_on_disk == 1)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    EXPECT_EQ(files_on_disk, 1u); // only the info file survives
    EXPECT_TRUE(data_disk->existsFile("info"));

    storage.shutdown();
}

/// A block group can start when the previous group's compressed output filled the file buffer
/// exactly. The adapter must still give the compressor room to write, or ZSTD loops forever.
TEST(KeeperStorage, AppendWriteBufferOverFullBuffer)
{
    TestDataDir data_dir("./keeper_storage_append_full_buffer_test");
    auto data_disk = std::make_shared<DB::DiskLocal>("DataDisk", data_dir.path);

    auto file_writer = data_disk->writeFile("file", /*buf_size=*/ 4096, DB::WriteMode::Rewrite, {});
    const std::string filler(file_writer->available(), 'f');
    file_writer->write(filler.data(), filler.size());
    ASSERT_EQ(file_writer->available(), 0u);

    AppendWriteBuffer appender(file_writer.get());
    SCOPE_EXIT({
        appender.cancel();
        file_writer->cancel();
    });
    ASSERT_GT(appender.available(), 0u);

    /// Incompressible, so that the compressed output overflows the file buffer several times.
    std::string payload(16384, '\0');
    pcg64 rng(42);
    for (char & c : payload)
        c = static_cast<char>(rng());

    auto compressed_writer = DB::wrapWriteBufferWithCompressionMethod(
        &appender, DB::CompressionMethod::Zstd, /*level=*/ 3, /*zstd_window_log=*/ 0, DB::SnappyMode::Basic, /*buf_size=*/ 256);
    compressed_writer->write(payload.data(), payload.size());
    compressed_writer->finalize();
    file_writer->finalize();

    std::string contents;
    {
        DB::ReadBufferFromFile in(data_dir.path + "/file");
        DB::readStringUntilEOF(contents, in);
    }
    ASSERT_GT(contents.size(), filler.size());
    EXPECT_EQ(std::string_view(contents).substr(0, filler.size()), filler);

    auto reader = DB::wrapReadBufferWithCompressionMethod(
        std::make_unique<DB::ReadBufferFromMemory>(contents.data() + filler.size(), contents.size() - filler.size()),
        DB::CompressionMethod::Zstd);
    std::string decompressed;
    DB::readStringUntilEOF(decompressed, *reader);
    EXPECT_EQ(decompressed, payload);
}

/// SnapshotWriterNodeStream emits exactly the set of existing committed nodes, with no NodeAction
/// nonsense. Here everything stays in a single mutable memtable (large committed_memtable_size, no
/// flush), which exercises the memtable phase, including that a tombstone must suppress (not emit)
/// the node and must not let an older Create for the same path resurrect it.
TEST(KeeperStorage, SnapshotWriter)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 64 * 1024 * 1024; // never flush
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 256; // several blocks per memtable

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.memory_only = true;
    storage.startup();

    auto numbered = [](std::string_view prefix, int i) { return fmt::format("{}{:05}", prefix, i); };

    constexpr int num_n = 300;
    constexpr int num_removed = 100;

    std::set<std::string> expected;
    {
        std::lock_guard lock(storage_mutex);
        auto append = [&](NodeAction action, const std::string & path)
        {
            static constexpr std::string_view data = "v";
            FullNode node;
            node.action = action;
            node.path = NodePath(path);
            node.data_ptr = data.data();
            node.stats.data_size = static_cast<uint32_t>(data.size());
            storage.appendCommittedNode(node);
        };

        append(NodeAction::Create, "/s");
        expected.insert("/s");
        for (int i = 0; i < num_n; ++i)
        {
            append(NodeAction::Create, numbered("/s/n", i));
            expected.insert(numbered("/s/n", i));
        }
        /// Remove the first num_removed nodes (Create + Remove of the same path in one memtable).
        for (int i = 0; i < num_removed; ++i)
        {
            append(NodeAction::Remove, numbered("/s/n", i));
            expected.erase(numbered("/s/n", i));
        }
    }

    std::shared_lock lock(storage_mutex);
    /// Everything stayed in the single mutable memtable (nothing was flushed).
    ASSERT_TRUE(storage.immutable_memtables.empty());
    ASSERT_TRUE(storage.sorted_runs.empty());

    SnapshotWriterNodeStream snapshot(storage);
    EXPECT_EQ(snapshot.getNodeCount(), expected.size());

    std::set<std::string> emitted;
    size_t emitted_count = 0;
    while (true)
    {
        snapshot.next();
        if (snapshot.at_end)
            break;
        EXPECT_TRUE(snapshot.node.action == NodeAction::Create);
        emitted.insert(std::string(snapshot.node.path.str()));
        ++emitted_count;
    }

    EXPECT_EQ(emitted_count, expected.size()); // every node emitted exactly once
    EXPECT_EQ(emitted, expected);

    storage.shutdown();
}

/// recalculateWriteThrottling sets the throttle level to how far past the soft limits the number of
/// unflushed memtables and active sorted runs got. We drive it directly (no background threads).
TEST(KeeperStorage, WriteThrottling)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::unflushed_memtables_soft_limit] = 4;
    (*settings)[DB::CoordinationSetting::sorted_runs_soft_limit] = 2;
    (*settings)[DB::CoordinationSetting::write_throttling_min_delay_us] = 10000;
    (*settings)[DB::CoordinationSetting::write_throttling_max_delay_us] = 1000000;
    (*settings)[DB::CoordinationSetting::write_throttling_factor] = 16.0f;

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    /// Deliberately not calling startup(): no background threads touch the state we set up here.

    std::lock_guard lock(storage_mutex);

    /// Within both soft limits: no throttling.
    storage.recalculateWriteThrottling();
    EXPECT_EQ(storage.write_throttling_us.load(), 0u);

    /// 6/4 unflushed memtables and 4/2 sorted runs.
    for (int i = 0; i < 6; ++i)
        storage.immutable_memtables.push_back(std::make_shared<Memtable>());
    for (uint32_t i = 0; i < 4; ++i)
        storage.sorted_runs.push_back(std::make_shared<SortedRun>(i, i));

    storage.recalculateWriteThrottling();
    EXPECT_NEAR(double(storage.write_throttling_us.load()), 10000.0 * pow(16.0, 0.5 + 1.0), 2.0);

    /// Only 7/2 sorted runs over the limit now.
    storage.immutable_memtables.clear();
    for (uint32_t i = 4; i < 7; ++i)
        storage.sorted_runs.push_back(std::make_shared<SortedRun>(i, i)); // 7 runs total
    storage.recalculateWriteThrottling();
    EXPECT_EQ(storage.write_throttling_us.load(), 1000000);

    /// Back within limits: throttling clears.
    storage.sorted_runs.clear();
    storage.recalculateWriteThrottling();
    EXPECT_EQ(storage.write_throttling_us.load(), 0u);
}

/// Cursor pagination over flushed sorted runs, with a newer memtable tombstone hiding one child.
TEST(KeeperStorage, ListDirectChildrenPageAcrossRunsAndTombstones)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 256;
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 128;
    (*settings)[DB::CoordinationSetting::file_block_size] = 128;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 256;
    (*settings)[DB::CoordinationSetting::min_files_to_merge] = 64;
    (*settings)[DB::CoordinationSetting::max_files_to_merge] = 64;

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.memory_only = true;
    storage.startup();

    const std::string payload(64, 'x');
    auto append = [&](NodeAction action, const std::string & path)
    {
        FullNode node;
        node.action = action;
        node.path = NodePath(path);
        node.data_ptr = payload.data();
        node.stats.data_size = action == NodeAction::Remove ? 0 : static_cast<uint32_t>(payload.size());
        storage.appendCommittedNode(node);
    };

    {
        std::lock_guard lock(storage_mutex);
        append(NodeAction::Create, "/p");
        for (const auto * name : {"a", "c", "e", "g", "i"})
            append(NodeAction::Create, std::string("/p/") + name);
    }

    bool flushed = false;
    for (int attempt = 0; attempt < 4000 && !flushed; ++attempt)
    {
        {
            std::shared_lock lock(storage_mutex);
            flushed = storage.immutable_memtables.empty() && !storage.sorted_runs.empty();
        }
        if (!flushed)
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ASSERT_TRUE(flushed);

    {
        std::lock_guard lock(storage_mutex);
        append(NodeAction::Remove, "/p/c");
        append(NodeAction::Create, "/p/d");
    }

    std::vector<std::string> paged;
    {
        std::shared_lock lock(storage_mutex);
        ASSERT_FALSE(storage.sorted_runs.empty());

        std::string cursor;
        bool truncated = true;
        while (truncated)
        {
            std::vector<std::string> page;
            storage.listDirectChildrenPage(NodePath("/p").withCalculatedHash(), cursor, /*max_results*/ 2, page, truncated);
            EXPECT_LE(page.size(), 2u);
            paged.insert(paged.end(), page.begin(), page.end());
            if (page.empty())
                break;
            cursor = page.back();
        }
    }

    EXPECT_EQ(paged, (std::vector<std::string>{"a", "d", "e", "g", "i"}));

    storage.shutdown();
}

/// A reader that loads an evicted block re-points the node cache entries of all nodes in it at its
/// copy, through weak pointers. Concurrent readers of the same block (under a shared storage_mutex)
/// may load their own copies and re-point the same entries; a reader that then drops its copy leaves
/// the entries expired if the block cache keeps nothing. The first reader must still return its node.
TEST(KeeperStorage, GetCommittedNodeAfterConcurrentReaderDroppedItsCopy)
{
    TestDataDir data_dir("./keeper_storage_repointed_entry_test");

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::storage_memory_only] = false;
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 2048;
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_group_compressed_size] = 256;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 2048;
    /// The block cache keeps nothing: a block lives only as long as someone holds it.
    (*settings)[DB::CoordinationSetting::block_cache_size] = 1;
    /// No merges: publishing a merge takes storage_mutex exclusively, which would wait for the paused
    /// reader and block the shared lock the test takes while the reader is paused.
    (*settings)[DB::CoordinationSetting::min_files_to_merge] = 1'000'000;

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    keeper_context->setDataDisk(std::make_shared<DB::DiskLocal>("DataDisk", data_dir.path));

    DB::SharedMutex storage_mutex;
    StorageState storage(keeper_context, &storage_mutex);
    storage.startup();

    {
        std::lock_guard lock(storage_mutex);
        for (int i = 0; i < 200; ++i)
        {
            const std::string path = fmt::format("/n{:05}", i);
            const std::string data = fmt::format("data{}", i);
            FullNode node;
            node.action = NodeAction::Create;
            node.path = NodePath(path);
            node.data_ptr = data.data();
            node.stats.data_size = static_cast<uint32_t>(data.size());
            storage.appendCommittedNode(node);
        }
    }

    /// Wait until the first node's entry is expired, so the read below takes the slow path. That happens
    /// once its memtable is flushed and the flush thread drops its reference to the memtable, which
    /// may be a bit after the memtable is removed from `immutable_memtables`. Nothing re-points the
    /// entry afterwards: there are no other readers, no writes and no merges.
    const NodePathWithHash path = NodePath("/n00000").withCalculatedHash();
    bool expired = false;
    for (int attempt = 0; attempt < 4000 && !expired; ++attempt)
    {
        {
            std::shared_lock lock(storage_mutex);
            const NodeRefCache::Entry * entry = storage.node_cache.findEntry(path.hash);
            ASSERT_NE(entry, nullptr);
            std::lock_guard guard(entry->block);
            expired = storage.immutable_memtables.empty() && !entry->block.get();
        }
        if (!expired)
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ASSERT_TRUE(expired);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
    SCOPE_EXIT({ DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing); });

    std::string read_data;
    std::string read_error;
    std::thread reader([&]
    {
        try
        {
            std::shared_lock lock(storage_mutex);
            NodeRef ref = storage.getCommittedNode(path);
            if (!ref)
            {
                read_error = "node not found";
                return;
            }
            FullNode out;
            std::string buf;
            ref.read(out, buf);
            read_data = std::string(out.getData());
        }
        catch (const DB::Exception & e)
        {
            read_error = e.message();
        }
    });

    /// The reader has loaded the block and re-pointed the entries at its copy. Do what a concurrent
    /// reader of the same block does: re-point the entry at another copy, then drop that copy.
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
    {
        std::shared_lock lock(storage_mutex);
        NodeRefCache::Entry * entry = storage.node_cache.findEntry(path.hash);
        ASSERT_NE(entry, nullptr);
        BlockPtr other_copy = BlockData::create(256);
        std::lock_guard guard(entry->block);
        entry->block.set(other_copy);
    }
    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
    reader.join();

    EXPECT_EQ(read_error, "");
    EXPECT_EQ(read_data, "data0");

    storage.shutdown();
}

/// SetWatches reads committed nodes, so it must hold storage_mutex: background flushes and merges change
/// `sorted_runs` under an exclusive storage_mutex. Pause a SetWatches lookup in the slow path, after the
/// `sorted_runs` scan, and check that a publisher cannot take storage_mutex meanwhile.
TEST(KeeperStorage, SetWatchesHoldsStorageMutexWhileReadingNodes)
{
    TestDataDir data_dir("./keeper_storage_set_watches_test");

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::use_lsmt_storage] = true;
    (*settings)[DB::CoordinationSetting::storage_memory_only] = false;
    (*settings)[DB::CoordinationSetting::committed_memtable_size] = 2048;
    (*settings)[DB::CoordinationSetting::memtable_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_size] = 256;
    (*settings)[DB::CoordinationSetting::file_block_group_compressed_size] = 256;
    (*settings)[DB::CoordinationSetting::sorted_file_uncompressed_size] = 2048;
    /// The block cache keeps nothing, so every lookup of a flushed node takes the slow path.
    (*settings)[DB::CoordinationSetting::block_cache_size] = 1;
    /// No merges: the staged runs stay as flushed.
    (*settings)[DB::CoordinationSetting::min_files_to_merge] = 1'000'000;

    auto keeper_context = std::make_shared<DB::KeeperContext>(/*standalone_keeper*/ true, settings);
    keeper_context->setDataDisk(std::make_shared<DB::DiskLocal>("DataDisk", data_dir.path));
    keeper_context->setLocalLogsPreprocessed();

    const auto storage_ptr = DB::KeeperStorage::create(500, "", keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    StorageState & state = dynamic_cast<DB::KeeperLSMTNodesStorage &>(*storage.nodes_storage).state;

    const int64_t watcher = 1;
    const int64_t writer = 2;
    int64_t zxid = 0;
    for (int i = 0; i < 200; ++i)
    {
        auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
        request->path = fmt::format("/n{:05}", i);
        request->data = fmt::format("data{}", i);
        storage.preprocessRequest(request, writer, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(request, writer, zxid);
    }

    /// Only a lookup of an expired entry reaches the failpoint (see the test above).
    const NodePathWithHash path = NodePath("/n00000").withCalculatedHash();
    const auto entry_expired = [&]
    {
        std::shared_lock lock(*state.storage_mutex);
        const NodeRefCache::Entry * entry = state.node_cache.findEntry(path.hash);
        if (!entry)
            return false;
        std::lock_guard guard(entry->block);
        return state.immutable_memtables.empty() && !entry->block.get();
    };
    bool expired = false;
    for (int attempt = 0; attempt < 4000 && !expired; ++attempt)
    {
        expired = entry_expired();
        if (!expired)
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ASSERT_TRUE(expired);

    /// Stop the flush and merge threads, so only the paused lookup below can hold storage_mutex.
    state.background->shutdown();

    SCOPE_EXIT({ DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing); });

    const auto lookup_excludes_publishers = [&](const std::function<void()> & send)
    {
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
        std::atomic<bool> sent = false;
        std::thread client([&]
        {
            send();
            sent = true;
            /// Ends the wait below if the lookup did not pause.
            DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
        });
        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
        const bool paused = !sent;
        EXPECT_TRUE(paused) << "The lookup did not reach the failpoint";
        const bool publisher_could_lock = paused && state.storage_mutex->try_lock();
        if (publisher_could_lock)
            state.storage_mutex->unlock();
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_lsmt_get_committed_node_after_repointing);
        client.join();
        return paused && !publisher_could_lock;
    };

    {
        SCOPED_TRACE("SetWatches, local read");
        DB::KeeperResponsesForSessions responses;
        EXPECT_TRUE(lookup_excludes_publishers([&]
        {
            auto request = std::make_shared<Coordination::ZooKeeperSetWatchesRequest>();
            request->zxid = zxid;
            request->data_watches = {"/n00000"};
            responses = storage.processLocalRequests({DB::KeeperRequestForSession{.session_id = watcher, .request = request}}, /*check_acl=*/true);
        }));
        ASSERT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    }

    ASSERT_TRUE(entry_expired());

    {
        SCOPED_TRACE("SetWatches2, quorum read");
        DB::KeeperResponsesForSessions responses;
        const int64_t last_zxid = zxid;
        const int64_t commit_zxid = ++zxid;
        EXPECT_TRUE(lookup_excludes_publishers([&]
        {
            auto request = std::make_shared<Coordination::ZooKeeperSetWatches2Request>();
            request->zxid = last_zxid;
            request->data_watches = {"/n00000"};
            storage.preprocessRequest(request, watcher, 0, commit_zxid, /*check_acl=*/true, /*log_idx=*/0);
            responses = storage.processRequest(request, watcher, commit_zxid);
        }));
        ASSERT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    }

    /// Both requests registered the same data watch.
    EXPECT_EQ(storage.getTotalWatchesCount(), 1);
}

TEST(KeeperStorage, ChildrenSet2ManyShortNames)
{
    /// Decimal ids of 1 to 6 bytes, the names whose hash `ChildNameHash` fills.
    std::vector<std::string> names;
    names.reserve(200000);
    for (size_t id = 0; id < 200000; ++id)
        names.push_back(std::to_string(id));

    DB::Arena arena;
    ChildrenSet2 children;
    for (size_t i = 0; i < 100000; ++i)
        ASSERT_TRUE(children.insert(names[i], NodeAction::Create, arena).second) << names[i];
    EXPECT_EQ(children.set.size(), 100000);

    for (const auto & entry : children.set)
        ASSERT_EQ(ChildrenSet2::Entry::StrHash{}(entry), DB::ChildNameHash{}(entry.str())) << entry.str();

    for (size_t i = 0; i < 100000; ++i)
        ASSERT_TRUE(children.set.contains(std::string_view(names[i]))) << names[i];
    for (size_t i = 100000; i < 200000; ++i)
        ASSERT_FALSE(children.set.contains(std::string_view(names[i]))) << names[i];

    /// Create + Remove cancel out.
    for (size_t i = 0; i < 100000; i += 2)
        children.insertCombine(names[i], NodeAction::Remove, arena, /*strict=*/ true);
    EXPECT_EQ(children.set.size(), 50000);
    for (size_t i = 0; i < 100000; ++i)
        ASSERT_EQ(children.set.contains(std::string_view(names[i])), i % 2 == 1) << names[i];
}

#endif
