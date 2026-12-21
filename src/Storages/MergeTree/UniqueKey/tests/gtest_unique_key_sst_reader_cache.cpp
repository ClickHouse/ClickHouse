#include <gtest/gtest.h>

#include "config.h"

#if USE_ROCKSDB

#include <Storages/MergeTree/UniqueKey/UniqueKeyIndexCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTReaderCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>

#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>

#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>

#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/Jemalloc.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/scope_guard_safe.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>

#include <fmt/format.h>

#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace DB;

namespace ProfileEvents
{
    extern const Event CreatedReadBufferOrdinary;
    extern const Event UniqueKeyIndexCacheHits;
}

namespace
{

/// Cache semantics (hit/miss, eviction, failed loads) belong to `CacheBase`;
/// only the reader's own sharing-related behavior is tested here.
class UniqueKeySSTReaderCacheTest : public ::testing::Test
{
protected:
    std::filesystem::path base;
    std::shared_ptr<DiskLocal> disk;
    std::shared_ptr<SingleDiskVolume> volume;

    void SetUp() override
    {
        base = std::filesystem::temp_directory_path()
            / ("gtest_uk_sst_reader_cache_" + std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(base);
        std::filesystem::create_directories(base);
        disk = std::make_shared<DiskLocal>("test_disk", base.string());
        volume = std::make_shared<SingleDiskVolume>("test_volume", disk);

        /// The SST writer streams through the context's temporary storage.
        /// `setTemporaryStoragePath` throws if called twice, so guard on the shared state.
        if (!getContext().context->getSharedTempDataOnDisk())
        {
            auto shared_tmp = std::filesystem::temp_directory_path() / "ck_uk_probe_gtest_tmp";
            std::filesystem::create_directories(shared_tmp);
            getMutableContext().context->setTemporaryStoragePath(shared_tmp.string() + "/", 0);
        }
    }

    void TearDown() override
    {
        volume.reset();
        disk.reset();
        std::filesystem::remove_all(base);
    }

    /// Write `num_keys` entries via the real `SSTIndexWriter`. Keys are fixed-width strings,
    /// so lexicographic order matches the strictly-increasing requirement.
    DataPartStoragePtr writeSST(const String & part_dir, size_t num_keys)
    {
        std::filesystem::create_directories(base / part_dir);
        auto storage = std::make_shared<DataPartStorageOnDiskFull>(volume, "", part_dir);

        SSTIndexWriter writer(*storage, getContext().context);
        for (size_t i = 0; i < num_keys; ++i)
            writer.addEncoded(keyOf(i), static_cast<UInt32>(i));
        MergeTreeDataPartChecksums sst_checksums;
        writer.finish(sst_checksums, /*fsync=*/false);
        return storage;
    }

    static String keyOf(size_t i) { return fmt::format("k{:06}", i); }
};

#if USE_JEMALLOC
/// A cached reader weighs what it frees when dropped, for a small SST (the fixed part) and a large one (the part
/// that grows with the SST). Red if the weight is an estimate, such as index + filter + a constant. The oracle is
/// jemalloc's per-thread counters, hence jemalloc only.
TEST_F(UniqueKeySSTReaderCacheTest, WeightIsWhatTheReaderKeeps)
{
    /// The open is measured by switching this thread's memory tracker, which needs a `ThreadStatus`.
    MainThreadStatus::getInstance();

    /// The first open in the process also allocates RocksDB's statics, which stay.
    openCachedSSTReaderFromStorage(writeSST("part_warm_up", 1), SSTIndexWriter::FILE_NAME);

    const auto allocated = [] { return Jemalloc::getValue<UInt64>("thread.allocated"); };
    const auto deallocated = [] { return Jemalloc::getValue<UInt64>("thread.deallocated"); };

    for (const size_t num_keys : {1, 100000})
    {
        SCOPED_TRACE(fmt::format("{} keys", num_keys));
        /// Held here, as the part holds it, so that dropping the reader does not free it.
        auto storage = writeSST(fmt::format("part_{}", num_keys), num_keys);
        auto reader = openCachedSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME);
        const size_t weight = UniqueKeySSTReaderWeightFunction()(*reader);

        const UInt64 allocated_before_drop = allocated();
        const UInt64 deallocated_before_drop = deallocated();
        reader.reset();
        const size_t kept = (deallocated() - deallocated_before_drop) - (allocated() - allocated_before_drop);

        /// The drop also frees the `shared_ptr` control block, which is not the reader's.
        EXPECT_LE(weight, kept);
        EXPECT_LE(kept, weight + 64);
    }
}
#endif

/// A blocked tracker measures 0, so only the floor gives the weight: the preloaded index and filter blocks.
TEST_F(UniqueKeySSTReaderCacheTest, UnmeasuredOpenWeighsIndexAndFilter)
{
    MainThreadStatus::getInstance();
    auto storage = writeSST("part_unmeasured", 1000);

    MemoryTrackerBlockerInThread measurement_blocked(VariableContext::Thread);
    auto reader = openCachedSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME);

    const auto properties = reader->getProperties();
    EXPECT_GT(properties->index_size + properties->filter_size, 0u);
    EXPECT_GE(UniqueKeySSTReaderWeightFunction()(*reader), properties->index_size + properties->filter_size);
}

/// A data block read through the block cache is served from it on the next lookup, and its bytes are the server's,
/// not charged to the query that read it in. Red without the block cache (cached bytes, hits, storage reads), with
/// lookups charged to the query, or with the read buffer credited to the query when freed (query memory).
TEST_F(UniqueKeySSTReaderCacheTest, DataBlockIsCachedAndServerOwned)
{
    MainThreadStatus::getInstance();
    auto block_cache = std::make_shared<UniqueKeyIndexCache>(
        "SLRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes=*/64 * 1024 * 1024, /*size_ratio=*/0.5);
    auto reader = openCachedSSTReaderFromStorage(writeSST("part_block_cache", 100000), SSTIndexWriter::FILE_NAME, block_cache);

    const String key = keyOf(50000);
    const std::vector<std::string_view> views{key};
    const auto lookup = [&]
    {
        SSTProbeTargetPart target(/*part=*/nullptr, /*pinned_bitmap=*/nullptr, reader);
        std::vector<std::optional<UInt64>> out;
        target.findRowIndexBatch(EncodedKeyBatch(views), out);
        EXPECT_EQ(out[0], 50000u);
    };
    const auto counter = [](ProfileEvents::Event event) { return ProfileEvents::global_counters[event]; };

    MemoryTracker query_tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/false);
    Int64 charged_by_lookup = 0;
    {
        /// Every allocation and free reaches the query's tracker. `held` keeps its balance positive, so a free it was
        /// never charged for shows as a negative charge.
        const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
        SCOPE_EXIT_SAFE(CurrentThread::get().untracked_memory_limit = saved_untracked_limit);
        CurrentThread::get().untracked_memory_limit = 0;
        MemoryTrackerSwitcher charged_to_the_query(&query_tracker);
        const std::vector<char> held(64 * 1024);
        const Int64 charged_before_lookup = query_tracker.get();
        lookup();
        charged_by_lookup = query_tracker.get() - charged_before_lookup;
    }
    /// One data block, which is about `SSTIndexWriter`'s 32 KiB block size: half of it bounds the cached bytes, and an
    /// eighth the query's either way, far below the block that a lookup charged to the query would put on it.
    EXPECT_GE(block_cache->GetUsage(), 16 * 1024u);
    EXPECT_LT(std::abs(charged_by_lookup), 4096);

    const auto hits_before = counter(ProfileEvents::UniqueKeyIndexCacheHits);
    const auto opened_before = counter(ProfileEvents::CreatedReadBufferOrdinary);
    lookup();
    EXPECT_GE(counter(ProfileEvents::UniqueKeyIndexCacheHits) - hits_before, 1u);
    EXPECT_EQ(counter(ProfileEvents::CreatedReadBufferOrdinary) - opened_before, 0u);
}

/// A per-query reader's index and filter blocks are charged to its query as without a block cache, until the reader is
/// dropped. Red if a block cache keeps them off the query, as an allocator of the cache's own would.
TEST_F(UniqueKeySSTReaderCacheTest, PerQueryReaderIsChargedToItsQuery)
{
    MainThreadStatus::getInstance();
    auto block_cache = std::make_shared<UniqueKeyIndexCache>(
        "SLRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes=*/64 * 1024 * 1024, /*size_ratio=*/0.5);
    auto storage = writeSST("part_per_query", 100000);
    /// Those of 100000 keys weigh far more than the bound below. This first open also allocates RocksDB's statics.
    {
        const auto properties = openSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME)->getProperties();
        EXPECT_GE(properties->index_size + properties->filter_size, 64 * 1024u);
    }
    const auto query_charged_by_open = [&](const std::shared_ptr<rocksdb::Cache> & cache)
    {
        MemoryTracker query_tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/false);
        SSTFileReaderPtr per_query_reader;
        {
            MemoryTrackerSwitcher charged_to_the_query(&query_tracker);
            per_query_reader = openSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME, cache);
        }
        const Int64 charged = query_tracker.get();
        {
            MemoryTrackerSwitcher charged_to_the_query(&query_tracker);
            per_query_reader.reset();
        }
        EXPECT_LT(std::abs(query_tracker.get()), 1024);
        return charged;
    };
    EXPECT_LT(std::abs(query_charged_by_open(block_cache) - query_charged_by_open(nullptr)), 4096);
}

/// A disk whose read path allocates memory and keeps it, as a filesystem cache does with its entries.
class DiskKeepingMemoryOnRead : public DiskLocal
{
public:
    using DiskLocal::DiskLocal;

    void prepareRead(const String & path, const ReadSettings & settings, std::optional<size_t> read_hint, ReadPipeline & pipeline) const override
    {
        kept_on_read.emplace_back(64 * 1024, '\0');
        DiskLocal::prepareRead(path, settings, read_hint, pipeline);
    }

    mutable std::vector<String> kept_on_read;
};

/// Memory the storage read path keeps is not the reader's, so it does not change the weight.
TEST_F(UniqueKeySSTReaderCacheTest, WeightExcludesWhatStorageReadsKeep)
{
    MainThreadStatus::getInstance();
    /// The first open in the process also allocates RocksDB's statics, which stay.
    openCachedSSTReaderFromStorage(writeSST("part_warm_up", 1), SSTIndexWriter::FILE_NAME);

    auto storage = writeSST("part_storage_reads", 1000);
    const size_t weight = UniqueKeySSTReaderWeightFunction()(*openCachedSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME));

    auto keeping_disk = std::make_shared<DiskKeepingMemoryOnRead>("keeping_disk", base.string());
    auto keeping_storage = std::make_shared<DataPartStorageOnDiskFull>(
        std::make_shared<SingleDiskVolume>("keeping_volume", keeping_disk), "", "part_storage_reads");
    const size_t weight_with_kept_reads = UniqueKeySSTReaderWeightFunction()(*openCachedSSTReaderFromStorage(keeping_storage, SSTIndexWriter::FILE_NAME));

    EXPECT_FALSE(keeping_disk->kept_on_read.empty());
    /// Within 1 KiB either way, well below one kept 64 KiB allocation.
    EXPECT_LE(weight_with_kept_reads, weight + 1024);
    EXPECT_LE(weight, weight_with_kept_reads + 1024);
}

/// Each probe of a shared reader reads through a buffer of its own, so concurrent probes need no
/// synchronization and must still return every row; the reader also stays usable for verification.
TEST_F(UniqueKeySSTReaderCacheTest, SharedReaderServesConcurrentProbes)
{
    constexpr size_t NUM_KEYS = 64;
    constexpr size_t NUM_THREADS = 8;

    auto storage = writeSST("part_a", NUM_KEYS);
    SSTFileReaderPtr reader = std::make_shared<SSTFileReader>(storage, SSTIndexWriter::FILE_NAME);

    std::vector<String> owned_keys;
    for (size_t i = 0; i < NUM_KEYS; ++i)
        owned_keys.push_back(keyOf(i));
    std::vector<std::string_view> views(owned_keys.begin(), owned_keys.end());

    std::atomic<int> failures = 0;
    std::vector<std::thread> threads;
    for (size_t t = 0; t < NUM_THREADS; ++t)
    {
        threads.emplace_back([&]()
        {
            SSTProbeTargetPart target(/*part=*/nullptr, /*pinned_bitmap=*/nullptr, reader);
            for (size_t iter = 0; iter < 20; ++iter)
            {
                std::vector<std::optional<UInt64>> out;
                target.findRowIndexBatch(EncodedKeyBatch(views), out);
                for (size_t i = 0; i < NUM_KEYS; ++i)
                    if (out[i] != i)
                        failures.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto & thread : threads)
        thread.join();
    EXPECT_EQ(failures.load(), 0);

    EXPECT_TRUE(reader->verifyChecksum().ok());
}

/// Opening a reader opens one buffer, and so do a probe and a read after it, of a cached reader or a private one; both
/// read their key range at open. Red if the open or a probe opens a buffer per read, if a read after a probe reuses the
/// probe's buffer, or if a private reader has no key range.
TEST_F(UniqueKeySSTReaderCacheTest, EveryReaderOpensOneBufferPerCall)
{
    constexpr size_t NUM_KEYS = 4 * PROBE_BATCH_SIZE;

    MainThreadStatus::getInstance();
    auto storage = writeSST("part_a", NUM_KEYS);

    std::vector<String> owned_keys;
    for (size_t i = 0; i < NUM_KEYS; ++i)
        owned_keys.push_back(keyOf(i));
    std::vector<std::string_view> views(owned_keys.begin(), owned_keys.end());

    const auto probe_all = [&](const SSTFileReaderPtr & reader)
    {
        SSTProbeTargetPart target(/*part=*/nullptr, /*pinned_bitmap=*/nullptr, reader);
        std::vector<std::optional<UInt64>> out;
        target.findRowIndexBatch(EncodedKeyBatch(views), out);
    };

    const auto opened_buffers = [] { return ProfileEvents::global_counters[ProfileEvents::CreatedReadBufferOrdinary]; };

    for (const bool cached : {false, true})
    {
        SCOPED_TRACE(cached ? "cached reader" : "private reader");
        const auto opened_before_open = opened_buffers();
        const SSTFileReaderPtr reader = cached ? openCachedSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME)
                                               : openSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME);
        EXPECT_EQ(opened_buffers() - opened_before_open, 1u);
        ASSERT_TRUE(reader->getKeyRange().has_value());
        EXPECT_EQ(reader->getKeyRange()->min_key, keyOf(0));
        EXPECT_EQ(reader->getKeyRange()->max_key, keyOf(NUM_KEYS - 1));

        const auto opened_before_probe = opened_buffers();
        probe_all(reader);
        EXPECT_EQ(opened_buffers() - opened_before_probe, 1u);

        const auto opened_before_read = opened_buffers();
        std::vector<String> values;
        reader->multiGet({rocksdb::Slice(owned_keys[0])}, values);
        EXPECT_EQ(opened_buffers() - opened_before_read, 1u);
    }
}

}

#endif
