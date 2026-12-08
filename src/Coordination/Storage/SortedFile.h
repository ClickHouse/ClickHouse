#pragma once

#include <Coordination/Storage/Common.h>
#include <Coordination/KeeperCommon.h>
#include <Common/Arena.h>
#include <Interpreters/BloomFilter.h>

#include <deque>
#include <mutex>
#include <vector>

namespace DB
{

class ReadBufferFromFileBase;

}


namespace Coordination::Storage
{

struct StorageState;

struct FileDeleteQueue;
using FileDeleteQueuePtr = std::shared_ptr<FileDeleteQueue>;

/// Immutable file containing sequence of nodes/tombstones sorted by NodePath (depth and path).
/// Paths don't repeat. File always contains at least 1 block.
struct SortedFile
{
    struct BlockInfo
    {
        NodePath min_path;
        /// (Should we store max_path like this, or should we use the next block's min_path as upper
        ///  bound for this block's paths? Unclear. Omitting max_path saves memory, but including
        ///  it speeds up lookup if the searched path falls in the gap between blocks (which might
        ///  matter if we choose block boundaries carefully to maximize such gaps; e.g. put the
        ///  boundary where consecutive nodes have the shortest common prefix, within some range of
        ///  allowed block sizes).)
        NodePath max_path;

        uint32_t block_size = 0;

        /// Information about a group of consecutive blocks that are compressed and read together.
        size_t group_offset_in_file = 0;
        size_t group_compressed_size = 0;
        size_t offset_in_group = 0;

        /// If in block cache or in pinned_blocks.
        mutable BlockWeakPtrWithSpinlock data;
    };

    String file_path;

    /// If true, destructor will enqueue this file to `file_deleter` to be deleted.
    bool delete_when_destroyed = false;
    FileDeleteQueuePtr file_deleter;

    /// The file opened for reading. All block loads use positioned reads (readBigAt) on this
    /// buffer, which is thread safe. Null in memory-only mode.
    std::unique_ptr<DB::ReadBufferFromFileBase> read_buffer;

    uint32_t serialization_version = 0;
    /// Forward compatibility: the file can be read by readers this old and newer.
    /// E.g. we can add optional fields under Node's varints_size without breaking old readers.
    uint32_t min_compatible_version = 0;
    DB::KeeperDigestVersion digest_version = DB::KeeperDigestVersion::NO_DIGEST;

    size_t total_block_size = 0; // uncompressed
    size_t file_size = 0; // compressed
    size_t num_entries = 0; // number of nodes/tombstones

    /// Number of Create-d nodes minus number of Remove-d nodes.
    int64_t node_count_delta = 0;

    /// Unique only within a process, changes on restart.
    uint32_t file_id = generateFileId();

    DB::Arena arena; // for path strings used in `blocks`

    /// BlockInfo::data is the only mutable part of this struct after construction (everything
    /// else must not be mutated after the SortedFile is published to readers).
    std::vector<BlockInfo> blocks;

    /// If we're in memory-only mode, files are not written to disk. Blocks don't go to BlockCache
    /// and are instead owned by this array to always stay in memory.
    std::vector<BlockPtr> pinned_blocks;

    /// Nodes that have children added or removed in this file.
    /// Used for early-out in `listChildrenNames` calls.
    std::optional<DB::BloomFilter> parent_paths_filter;

    /// TODO: Consider storing children index.

    /// If delete_when_destroyed, enqueues the file to file_deleter.
    ~SortedFile();

    /// Gets from cache or reads from file. Thread safe.
    BlockPtr getOrLoadBlock(uint32_t block_idx, BlockCache * block_cache) const;

    /// See SortedRun for explanation of these methods.
    BlockPtr getBlockCoveringPath(NodePath path, BlockCache * block_cache) const;
    void listChildrenNames(NodePath range_start, NodePath range_end, UInt128 parent_path_hash, ChildrenSet2 & out, DB::Arena & arena, BlockCache * block_cache) const;

    /// Assigns `read_buffer`. Must be called before first call to any of the read methods above.
    void prepareReadBuffer(StorageState * storage);

    /// Hint to the block cache that this file's blocks are no longer needed, e.g. the file was
    /// removed from the visible set and is pending deletion from disk.
    /// (This is not fully reliable as some reader thread may still hold a SortedFilePtr to this
    ///  file, and it may re-load the block into cache right after we remove it here. That's ok and
    ///  should be rare.)
    void removeFromBlockCache(BlockCache * block_cache) const;

private:
    static uint32_t generateFileId();

    [[nodiscard]] std::vector<BlockPtr> loadBlockGroup(uint32_t start_block_idx) const;
};
using SortedFilePtr = std::shared_ptr<SortedFile>;

struct FileDeleteQueue
{
    std::mutex mutex;
    std::deque<std::string> paths;

    void enqueueFileToRemove(std::string path);
};

}
