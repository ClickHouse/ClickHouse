#include <Columns/IColumn.h>
#include <IO/copyData.h>
#include <Interpreters/FileCache/IFileCachePriority.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <iostream>


#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <mutex>
#include <thread>

#include <base/EnumReflection.h>

#include <Core/ServerUUID.h>
#include <Common/ThreadStatus.h>
#include <Common/iota.h>
#include <Common/randomSeed.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/FileCache/EvictionCandidates.h>
#include <Interpreters/FileCache/SLRUFileCachePriority.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/FileCache/OvercommitFileCachePriority.h>
#endif

#include <Common/DimensionalMetrics.h>
#include <Common/HistogramMetrics.h>
#include <Interpreters/Context.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/Hex.h>
#include <base/clickhouseGetEnv.h>
#include <base/sleep.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/QueryScope.h>
#include <Interpreters/FileCache/FileCacheEfficiency.h>
#include <Interpreters/FileCache/FileSegmentEfficiency.h>
#include <Common/SipHash.h>
#include <Common/filesystemHelpers.h>
#include <Common/scope_guard_safe.h>
#include <Common/tests/gtest_global_context.h>

#include <Poco/ConsoleChannel.h>
#include <Disks/IO/CachedOnDiskWriteBufferFromFile.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>
#include <Disks/IO/ThreadPoolRemoteFSReader.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <IO/BoundedReadBuffer.h>
#include <IO/ChainedBuffers.h>
#include <IO/DiskCacheProvider.h>
#include <Interpreters/FileCache/WriteBufferToFileSegment.h>

#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/DatabaseCatalog.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/Logger.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

namespace CurrentMetrics
{
    extern const Metric FilesystemCachePriorityQueueElements;
    extern const Metric FilesystemCacheInvalidatedElements;
    extern const Metric FilesystemCacheDelayedCleanupElements;
}

namespace ProfileEvents
{
    extern const Event FilesystemCacheDowngradedFileSegments;
    extern const Event FilesystemCachePromotedFileSegments;
    extern const Event FilesystemCacheEvictedFileSegments;
    extern const Event FilesystemCacheEvictedNoHitBytes;
    extern const Event FilesystemCacheReserveAheadRetries;
    extern const Event FilesystemCacheEvictionReusedIterator;
    extern const Event FilesystemCacheSkippedBusyPriorityLock;
    extern const Event ExternalProcessingFilesFallbackFromCache;
    extern const Event FilesystemCacheLoadMetadataMicroseconds;
    extern const Event FilesystemCacheFreeSpaceKeepingThreadRun;
    extern const Event FilesystemCacheFreeSpaceKeepingThreadNothingToEvict;
    extern const Event FilesystemCacheFreeSpaceKeepingThreadNoCandidates;
    extern const Event FilesystemCacheFreeSpaceKeepingThreadErrors;
}

using namespace std::chrono_literals;
namespace fs = std::filesystem;
using namespace DB;

static constexpr auto TEST_LOG_LEVEL = "debug";

/// Diagnostics must go through this logger: the root channel is a `ConsoleChannel` that
/// serialises its writers under a static mutex, which a bare `std::cerr <<` would not take.
/// Must stay lazy: a logger keeps whatever channel the root had when it was created, so one created
/// before `SetUp` installs the channel silently drops every message.
static LoggerPtr testLog()
{
    return getLogger("FileCacheTest");
}

/// For waits which must observe the concurrent download finishing, so they cannot use the
/// (much smaller) timeout a query would pass.
static constexpr size_t TEST_WAIT_FOR_DOWNLOAD_TIMEOUT_MS = 60000;

namespace DB::ErrorCodes
{
    extern const int FILECACHE_ACCESS_DENIED;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_SCHEDULE_TASK;
}
namespace DB::FileCacheSetting
{
    extern const FileCacheSettingsString path;
    extern const FileCacheSettingsUInt64 max_size;
    extern const FileCacheSettingsUInt64 max_elements;
    extern const FileCacheSettingsUInt64 max_file_segment_size;
    extern const FileCacheSettingsUInt64 boundary_alignment;
    extern const FileCacheSettingsUInt64 reserve_granularity;
    extern const FileCacheSettingsFileCachePolicy cache_policy;
    extern const FileCacheSettingsDouble slru_size_ratio;
    extern const FileCacheSettingsBool use_split_cache;
    extern const FileCacheSettingsDouble split_cache_ratio;
    extern const FileCacheSettingsUInt64 max_observed_elements;
    extern const FileCacheSettingsDouble check_cache_probability;
    extern const FileCacheSettingsUInt64 background_download_threads;
    extern const FileCacheSettingsDouble keep_free_space_elements_ratio;
    extern const FileCacheSettingsDouble keep_free_space_size_ratio;
    extern const FileCacheSettingsNonZeroUInt64 keep_free_space_eviction_threads;
    extern const FileCacheSettingsNonZeroUInt64 load_metadata_threads;
    extern const FileCacheSettingsNonZeroUInt64 background_cleanup_threads;
    extern const FileCacheSettingsNonZeroUInt64 background_cleanup_elements_per_thread;
    extern const FileCacheSettingsBool load_metadata_asynchronously;
    extern const FileCacheSettingsBool allow_dynamic_cache_resize;
    extern const FileCacheSettingsUInt64 idle_client_ttl_sec;
    extern const FileCacheSettingsUInt64 idle_client_check_interval_sec;
    extern const FileCacheSettingsBool expose_prometheus_eviction_metrics;
    extern const FileCacheSettingsBool expose_prometheus_eviction_metrics_per_user;
    extern const FileCacheSettingsBool enable_bypass_cache_with_threshold;
    extern const FileCacheSettingsUInt64 bypass_cache_threshold;
    extern const FileCacheSettingsUInt64 efficiency_window_sec;
}

void printRanges(const auto & segments)
{
    String out;
    for (const auto & segment : segments)
        out += fmt::format("\n{} (state: {})", segment->range().toString(), DB::FileSegment::stateToString(segment->state()));
    LOG_DEBUG(testLog(), "Having file segments: {}", out);
}

[[maybe_unused]] static String getFileSegmentPath(const String & base_path, const DB::FileCache::Key & key, size_t offset)
{
    auto key_str = key.toString();
    return fs::path(base_path) / key_str.substr(0, 3) / key_str / DB::toString(offset);
}

static void download(const std::string & cache_base_path, DB::FileSegment & file_segment)
{
    const auto & key = file_segment.key();
    size_t size = file_segment.range().size();

    auto key_str = key.toString();
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) / key_str;
    if (!fs::exists(subdir))
        fs::create_directories(subdir);

    std::string data(size, '0');
    file_segment.write(data.data(), size, file_segment.getCurrentWriteOffset());
}

using Range = FileSegment::Range;
using Ranges = std::vector<Range>;
using State = FileSegment::State;
using States = std::vector<State>;
using Holder = FileSegmentsHolder;
using HolderPtr = FileSegmentsHolderPtr;
using SplitQueue = IFileCachePriority::ObservedQueue::SplitQueue;
using SLRUQueue = IFileCachePriority::ObservedQueue::SLRUQueue;

fs::path caches_dir = fs::current_path() / "lru_cache_test";
std::string cache_base_path = caches_dir / "cache1" / "";
std::string cache_base_path2 = caches_dir / "cache2" / "";
std::string cache_base_path3 = caches_dir / "cache3" / "";


static void assertEqual(const FileSegmentsHolderPtr & file_segments, const Ranges & expected_ranges, const States & expected_states = {})
{
    {
        String got;
        for (const auto & file_segment : *file_segments)
            got += file_segment->range().toString() + ", ";
        String expected;
        for (const auto & r : expected_ranges)
            expected += r.toString() + ", ";
        LOG_DEBUG(testLog(), "File segments: {}\nExpected: {}", got, expected);
    }

    ASSERT_EQ(file_segments->size(), expected_ranges.size());

    if (!expected_states.empty())
        ASSERT_EQ(file_segments->size(), expected_states.size());

    auto get_expected_state = [&](size_t i)
    {
        if (expected_states.empty())
            return State::DOWNLOADED;
        else
            return expected_states[i];
    };

    size_t i = 0;
    for (const auto & file_segment : *file_segments)
    {
        ASSERT_EQ(file_segment->range(), expected_ranges[i]);
        ASSERT_EQ(file_segment->state(), get_expected_state(i));
        ++i;
    }
}

static void assertEqual(const std::vector<FileSegment::Info> & file_segments, const Ranges & expected_ranges, const States & expected_states = {})
{
    {
        String got;
        for (const auto & file_segment : file_segments)
            got += FileSegment::Range(file_segment.range_left, file_segment.range_right).toString() + ", ";
        String expected;
        for (const auto & r : expected_ranges)
            expected += r.toString() + ", ";
        LOG_DEBUG(testLog(), "File segments: {}\nExpected: {}", got, expected);
    }

    ASSERT_EQ(file_segments.size(), expected_ranges.size());

    if (!expected_states.empty())
        ASSERT_EQ(file_segments.size(), expected_states.size());

    auto get_expected_state = [&](size_t i)
    {
        if (expected_states.empty())
            return State::DOWNLOADED;
        else
            return expected_states[i];
    };

    size_t i = 0;
    for (const auto & file_segment : file_segments)
    {
        ASSERT_EQ(FileSegment::Range(file_segment.range_left, file_segment.range_right), expected_ranges[i]);
        ASSERT_EQ(file_segment.state, get_expected_state(i));
        ++i;
    }
}

static void assertEqual(const IFileCachePriority::PriorityDumpPtr & dump, const Ranges & expected_ranges, const States & expected_states = {})
{
    if (const auto * lru = dynamic_cast<const LRUFileCachePriority::IPriorityDump *>(dump.get()))
    {
        assertEqual(lru->infos, expected_ranges, expected_states);
    }
    else
    {
        ASSERT_TRUE(false);
    }
}

static void assertProtectedOrProbationary(const std::vector<FileSegmentInfo> & file_segments, const Ranges & expected, bool assert_protected)
{
    /// Logged before the first assertion, so a failure still reports every segment.
    {
        String got;
        for (const auto & f : file_segments)
        {
            auto range = FileSegment::Range(f.range_left, f.range_right);
            bool is_protected = (f.queue_entry_type == IFileCachePriority::QueueEntryType::SLRU_Protected);
            got += fmt::format("{} (protected: {}), ", range.toString(), is_protected);
        }
        String expected_str;
        for (const auto & range : expected)
            expected_str += range.toString() + ", ";
        LOG_DEBUG(testLog(), "File segments: {}\nExpected: {}", got, expected_str);
    }

    std::vector<Range> res;
    for (const auto & f : file_segments)
    {
        auto range = FileSegment::Range(f.range_left, f.range_right);
        bool is_protected = (f.queue_entry_type == IFileCachePriority::QueueEntryType::SLRU_Protected);
        bool is_probationary = (f.queue_entry_type == IFileCachePriority::QueueEntryType::SLRU_Probationary);
        ASSERT_TRUE(is_probationary || is_protected);

        if ((is_protected && assert_protected) || (!is_protected && !assert_protected))
        {
            res.push_back(range);
        }
    }

    ASSERT_EQ(res.size(), expected.size());
    for (size_t i = 0; i < res.size(); ++i)
    {
        ASSERT_EQ(res[i], expected[i]);
    }
}

static void assertProtected(const std::vector<FileSegmentInfo> & file_segments, const Ranges & expected)
{
    LOG_DEBUG(testLog(), "Assert protected");
    assertProtectedOrProbationary(file_segments, expected, true);
}

static void assertProbationary(const std::vector<FileSegmentInfo> & file_segments, const Ranges & expected)
{
    LOG_DEBUG(testLog(), "Assert probationary");
    assertProtectedOrProbationary(file_segments, expected, false);
}

static void assertProtected(const IFileCachePriority::PriorityDumpPtr & dump, const Ranges & expected)
{
    if (const auto * lru = dynamic_cast<const LRUFileCachePriority::IPriorityDump *>(dump.get()))
    {
        assertProtected(lru->infos, expected);
    }
    else
    {
        ASSERT_TRUE(false);
    }
}

static void assertProbationary(const IFileCachePriority::PriorityDumpPtr & dump, const Ranges & expected)
{
    if (const auto * lru = dynamic_cast<const LRUFileCachePriority::IPriorityDump *>(dump.get()))
    {
        assertProbationary(lru->infos, expected);
    }
    else
    {
        ASSERT_TRUE(false);
    }
}

static FileSegmentPtr get(const HolderPtr & holder, int i)
{
    auto it = std::next(holder->begin(), i);
    if (it == holder->end())
        std::terminate();
    return *it;
}

static void download(FileSegmentPtr file_segment, bool complete = true)
{
    LOG_DEBUG(testLog(), "Downloading range {}", file_segment->range().toString());

    ASSERT_EQ(file_segment->getOrSetDownloader(), FileSegment::getCallerId());
    ASSERT_EQ(file_segment->state(), State::DOWNLOADING);
    ASSERT_EQ(file_segment->getDownloadedSize(), 0);

    std::string failure_reason;
    ASSERT_TRUE(file_segment->reserve(file_segment->range().size(), 1000, failure_reason));
    download(cache_base_path, *file_segment);
    ASSERT_EQ(file_segment->state(), State::DOWNLOADING);

    if (complete)
    {
        FileSegment::complete(FileSegmentPtr(file_segment), /*allow_background_download=*/false, /*force_shrink_to_downloaded_size=*/false);
        ASSERT_EQ(file_segment->state(), State::DOWNLOADED);
    }
}

static void assertDownloadFails(FileSegmentPtr file_segment)
{
    ASSERT_EQ(file_segment->getOrSetDownloader(), FileSegment::getCallerId());
    ASSERT_EQ(file_segment->getDownloadedSize(), 0);
    std::string failure_reason;
    ASSERT_FALSE(file_segment->reserve(file_segment->range().size(), 1000, failure_reason));
    FileSegment::complete(FileSegmentPtr(file_segment), /*allow_background_download=*/false, /*force_shrink_to_downloaded_size=*/false);
}

static void download(const HolderPtr & holder)
{
    for (auto & it : *holder)
    {
        download(it);
    }
}

static void increasePriority(const HolderPtr & holder)
{
    for (auto & it : *holder)
        it->increasePriority();
}

/// A promotion skips its downgrade walk when a writer holds or waits for the priority guard, e.g. the
/// background maintenance task of the cache; the hit is then repeated, as the next read of the segment would do.
static void increasePriorityWhenGuardIsFree(const HolderPtr & holder)
{
    for (size_t attempt = 0; attempt < 1000; ++attempt)
    {
        const auto skipped_before = ProfileEvents::global_counters[ProfileEvents::FilesystemCacheSkippedBusyPriorityLock];
        increasePriority(holder);
        if (ProfileEvents::global_counters[ProfileEvents::FilesystemCacheSkippedBusyPriorityLock] == skipped_before)
            return;
        sleepForMilliseconds(1);
    }
    ADD_FAILURE() << "The promotion was skipped because the priority guard stayed busy";
}

[[maybe_unused]] static void increasePriority(const HolderPtr & holder, size_t pos)
{
    FileSegments::iterator it = holder->begin();
    std::advance(it, pos);
    (*it)->increasePriority();
}

class FileCacheTest : public ::testing::Test
{
public:
    FileCacheTest()
    {
        /// Reset current_thread to avoid conflicts of ThreadStatus with MainThreadStatus
        current_thread = nullptr;

        /// Context has to be created before calling cache.initialize();
        /// Otherwise the tests which run before FileCacheTest.get are failed
        /// It is logical to call destroyContext() at destructor.
        /// But that wouldn't work because for proper initialization and destruction global/static objects
        /// testing::Environment has to be used.
        getContext();
    }

    ~FileCacheTest() override
    {
        /// Reset current_thread back
        current_thread = MainThreadStatus::get();
    }

    static void setupLogs(const std::string & level)
    {
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
        Poco::Logger::root().setChannel(channel);
        Poco::Logger::root().setLevel(level);
    }

    void SetUp() override
    {
        if(const char * test_log_level = clickhouseGetEnv("TEST_LOG_LEVEL"))
            setupLogs(test_log_level);
        else
            setupLogs(TEST_LOG_LEVEL);

        UInt64 seed = randomSeed();
        if (const char * random_seed = clickhouseGetEnv("TEST_RANDOM_SEED"))
            seed = std::stoull(random_seed);
        std::cout << "TEST_RANDOM_SEED=" << seed << std::endl;
        rng = pcg64(seed);

        if (fs::exists(cache_base_path))
            fs::remove_all(cache_base_path);
        if (fs::exists(cache_base_path2))
            fs::remove_all(cache_base_path2);
        if (fs::exists(cache_base_path3))
            fs::remove_all(cache_base_path3);
        fs::create_directories(cache_base_path);
        fs::create_directories(cache_base_path2);
        fs::create_directories(cache_base_path3);
    }

    void TearDown() override
    {
        if (fs::exists(cache_base_path))
            fs::remove_all(cache_base_path);
        if (fs::exists(cache_base_path3))
            fs::remove_all(cache_base_path3);
    }

    pcg64 rng;
};

TEST_F(FileCacheTest, LRUPolicy)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    /// To work with cache need query_id and query context.
    std::string query_id = "query_id";

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 30;
    settings[FileCacheSetting::max_elements] = 5;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    const size_t file_size = INT_MAX; // the value doesn't really matter because boundary_alignment == 1.


    const auto & user = FileCache::getCommonOrigin();
    {
        auto cache = DB::FileCache("1", settings);
        cache.initialize();
        auto key = DB::FileCacheKey::fromPath("key1");

        auto get_or_set = [&](size_t offset, size_t size)
        {
            return cache.getOrSet(key, offset, size, file_size, {}, 0, user);
        };

        {
            auto holder = get_or_set(0, 10); /// Add range [0, 9]
            assertEqual(holder, { Range(0, 9) }, { State::EMPTY });
            download(*holder->begin());
            assertEqual(holder, { Range(0, 9) }, { State::DOWNLOADED });
            increasePriority(holder);
        }

        /// Current cache:    [__________]
        ///                   ^          ^
        ///                   0          9
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9) });
        assertEqual(cache.dumpQueue(), { Range(0, 9) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 1);
        ASSERT_EQ(cache.getUsedCacheSize(), 10);

        {
            /// Want range [5, 14], but [0, 9] already in cache, so only [10, 14] will be put in cache.
            auto holder = get_or_set(5, 10);
            assertEqual(holder, { Range(0, 9), Range(10, 14) }, { State::DOWNLOADED, State::EMPTY });
            download(get(holder, 1));
            assertEqual(holder, { Range(0, 9), Range(10, 14) }, { State::DOWNLOADED, State::DOWNLOADED });
            increasePriority(holder);
        }

        /// Current cache:    [__________][_____]
        ///                   ^          ^^     ^
        ///                   0          910    14
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 2);
        ASSERT_EQ(cache.getUsedCacheSize(), 15);

        /// Get [9, 9]
        {
            auto holder = get_or_set(9, 1);
            assertEqual(holder, { Range(0, 9) }, { State::DOWNLOADED });
            increasePriority(holder);
        }

        assertEqual(cache.dumpQueue(), { Range(10, 14), Range(0, 9) });
        /// Get [9, 10]
        assertEqual(get_or_set(9, 2), {Range(0, 9), Range(10, 14)}, {State::DOWNLOADED, State::DOWNLOADED});

        /// Get [10, 10]
        {
            auto holder = get_or_set(10, 1);
            assertEqual(holder, { Range(10, 14) }, { State::DOWNLOADED });
            increasePriority(holder);
        }

        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 2);
        ASSERT_EQ(cache.getUsedCacheSize(), 15);

        {
            auto holder = get_or_set(17, 4);
            download(holder); /// Get [17, 20]
            increasePriority(holder);
        }

        {
            auto holder = get_or_set(24, 3);
            download(holder); /// Get [24, 26]
            increasePriority(holder);
        }

        {
            auto holder = get_or_set(27, 1);
            download(holder); /// Get [27, 27]
            increasePriority(holder);
        }

        /// Current cache:    [__________][_____]   [____]    [___][]
        ///                   ^          ^^     ^   ^    ^    ^   ^^^
        ///                   0          910    14  17   20   24  2627
        ///
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14), Range(17, 20), Range(24, 26), Range(27, 27) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14), Range(17, 20), Range(24, 26), Range(27, 27) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 23);

        {
            auto holder = get_or_set(0, 26);
            assertEqual(holder,
                        { Range(0, 9),       Range(10, 14),     Range(15, 16),  Range(17, 20),     Range(21, 23), Range(24, 26) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::EMPTY,   State::DOWNLOADED, State::EMPTY,  State::DOWNLOADED });
            download(get(holder, 2)); /// [27, 27] was evicted.
            assertEqual(holder,
                        { Range(0, 9),       Range(10, 14),     Range(15, 16),     Range(17, 20),     Range(21, 23), Range(24, 26) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::EMPTY,  State::DOWNLOADED });
            assertDownloadFails(get(holder, 4));
            assertEqual(holder,
                        { Range(0, 9),       Range(10, 14),     Range(15, 16),     Range(17, 20),     Range(21, 23),     Range(24, 26) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::PARTIALLY_DOWNLOADED_NO_CONTINUATION, State::DOWNLOADED });

            /// Range [27, 27] must be evicted in previous getOrSet [0, 25].
            /// Let's not invalidate pointers to returned segments from range [0, 25] and
            /// as max elements size is reached, next attempt to put something in cache should fail.
            /// This will also check that [27, 27] was indeed evicted.
            auto holder2 = get_or_set(27, 1);
            assertEqual(holder2, { Range(27, 27) }, { State::EMPTY });
            assertDownloadFails(*holder2->begin());
            assertEqual(holder2, { Range(27, 27) }, { State::PARTIALLY_DOWNLOADED_NO_CONTINUATION });

            auto holder3 = get_or_set(28, 3);
            assertEqual(holder3, { Range(28, 30) }, { State::EMPTY });
            assertDownloadFails(*holder3->begin());
            assertEqual(holder3, { Range(28, 30) }, { State::PARTIALLY_DOWNLOADED_NO_CONTINUATION });

            increasePriority(holder);
            increasePriority(holder2);
            increasePriority(holder3);
        }

        /// Current cache:    [__________][_____][   ][____]    [___]
        ///                   ^                            ^    ^
        ///                   0                            20   24
        ///
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14), Range(15, 16), Range(17, 20), Range(24, 26) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14), Range(15, 16), Range(17, 20), Range(24, 26) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 24);

        {
            auto holder = get_or_set(12, 10);
            assertEqual(holder,
                        { Range(10, 14),     Range(15, 16),     Range(17, 20),     Range(21, 21) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::EMPTY });
            download(get(holder, 3));
            assertEqual(holder,
                        { Range(10, 14),     Range(15, 16),     Range(17, 20),     Range(21, 21) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED });
            increasePriority(holder);
        }

        /// Current cache:    [_____][__][____][_]   [___]
        ///                   ^          ^       ^   ^   ^
        ///                   10         17      21  24  26
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(10, 14), Range(15, 16), Range(17, 20), Range(21, 21), Range(24, 26) });
        assertEqual(cache.dumpQueue(), { Range(24, 26), Range(10, 14), Range(15, 16), Range(17, 20), Range(21, 21) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 15);

        {
            auto holder = get_or_set(23, 5);
            assertEqual(holder,
                        { Range(23, 23), Range(24, 26),     Range(27, 27) },
                        { State::EMPTY,  State::DOWNLOADED, State::EMPTY });
            download(get(holder, 0));
            download(get(holder, 2));
            increasePriority(holder);
        }

        /// Current cache:    [____][_]  [][___][__]
        ///                   ^       ^  ^^^   ^^  ^
        ///                   17      21 2324  26  27
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(17, 20), Range(21, 21), Range(23, 23), Range(24, 26), Range(27, 27) });
        assertEqual(cache.dumpQueue(), { Range(17, 20), Range(21, 21), Range(23, 23), Range(24, 26), Range(27, 27) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 10);

        {
            auto holder = get_or_set(2, 3); /// Get [2, 4]
            assertEqual(holder, { Range(2, 4) }, { State::EMPTY });

            auto holder2 = get_or_set(30, 2); /// Get [30, 31]
            assertEqual(holder2, { Range(30, 31) }, { State::EMPTY });

            download(get(holder, 0));
            download(get(holder2, 0));

            auto holder3 = get_or_set(23, 1); /// Get [23, 23]
            assertEqual(holder3, { Range(23, 23) }, { State::DOWNLOADED });

            auto holder4 = get_or_set(24, 3); /// Get [24, 26]
            assertEqual(holder4, { Range(24, 26) }, { State::DOWNLOADED });

            auto holder5 = get_or_set(27, 1); /// Get [27, 27]
            assertEqual(holder5, { Range(27, 27) }, { State::DOWNLOADED });

            auto holder6 = get_or_set(0, 40);
            assertEqual(holder6,
                        { Range(0, 1), Range(2, 4),        Range(5, 22), Range(23, 23),     Range(24, 26),     Range(27, 27),    Range(28, 29), Range(30, 31),     Range(32, 39) },
                        { State::EMPTY, State::DOWNLOADED, State::EMPTY, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::EMPTY, State::DOWNLOADED, State::EMPTY });

            assertDownloadFails(get(holder6, 0));
            assertDownloadFails(get(holder6, 2));
            assertDownloadFails(get(holder6, 6));
            assertDownloadFails(get(holder6, 8));

            increasePriority(holder);
            increasePriority(holder2);
            increasePriority(holder3);
            increasePriority(holder4);
            increasePriority(holder5);
            increasePriority(holder6);
        }

        /// Current cache:    [___]       [_][___][_]   [__]
        ///                   ^   ^       ^  ^   ^  ^   ^  ^
        ///                   2   4       23 24  26 27  30 31
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(2, 4), Range(23, 23), Range(24, 26), Range(27, 27), Range(30, 31) });
        assertEqual(cache.dumpQueue(), { Range(2, 4), Range(23, 23), Range(24, 26), Range(27, 27), Range(30, 31) });

        /// Get [2, 4]
        {
            auto holder = get_or_set(2, 3);
            assertEqual(holder, { Range(2, 4) }, { State::DOWNLOADED });
            increasePriority(holder);
        }


        {
            auto holder = get_or_set(25, 5); /// Get [25, 29]
            assertEqual(holder,
                        { Range(24, 26),     Range(27, 27),     Range(28, 29) },
                        { State::DOWNLOADED, State::DOWNLOADED, State::EMPTY });

            auto file_segment = get(holder, 2);
            ASSERT_TRUE(file_segment->getOrSetDownloader() == FileSegment::getCallerId());
            ASSERT_TRUE(file_segment->state() == State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;

            std::thread other_1([&]
            {
                DB::ThreadStatus thread_status_1;
                auto query_context_1 = DB::Context::createCopy(getContext().context);
                query_context_1->makeQueryContext();
                query_context_1->setCurrentQueryId("query_id_1");
                chassert(&DB::CurrentThread::get() == &thread_status_1);
                auto query_scope_holder_1 = DB::QueryScope::create(query_context_1);

                auto holder2 = get_or_set(25, 5); /// Get [25, 29] once again.
                assertEqual(holder2,
                            { Range(24, 26),     Range(27, 27),     Range(28, 29) },
                            { State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADING });

                auto file_segment2 = get(holder2, 2);
                ASSERT_TRUE(file_segment2->getOrSetDownloader() != FileSegment::getCallerId());
                ASSERT_EQ(file_segment2->state(), State::DOWNLOADING);

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                file_segment2->wait(file_segment2->range().right, TEST_WAIT_FOR_DOWNLOAD_TIMEOUT_MS);
                ASSERT_EQ(file_segment2->getDownloadedSize(), file_segment2->range().size());
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&]{ return lets_start_download; });
            }

            download(file_segment);
            ASSERT_EQ(file_segment->state(), State::DOWNLOADED);

            other_1.join();

            increasePriority(holder);
        }

        /// Current cache:    [___]       [___][_][__][__]
        ///                   ^   ^       ^   ^  ^^  ^^  ^
        ///                   2   4       24  26 27  2930 31
        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(2, 4), Range(24, 26), Range(27, 27), Range(28, 29), Range(30, 31) });
        assertEqual(cache.dumpQueue(), { Range(30, 31), Range(2, 4), Range(24, 26), Range(27, 27), Range(28, 29) });

        {
            /// Now let's check the similar case but getting ERROR state after segment->wait(), when
            /// state is changed not manually via segment->completeWithState(state) but from destructor of holder
            /// and notify_all() is also called from destructor of holder.

            auto holder = get_or_set(3, 23); /// Get [3, 25]
            assertEqual(holder,
                        { Range(2, 4),       Range(5, 23), Range(24, 26) },
                        { State::DOWNLOADED, State::EMPTY, State::DOWNLOADED });

            auto file_segment = get(holder, 1);
            ASSERT_TRUE(file_segment->getOrSetDownloader() == FileSegment::getCallerId());
            ASSERT_TRUE(file_segment->state() == State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;
            std::promise<void> holder_destroyed;

            std::thread other_1([&]
            {
                DB::ThreadStatus thread_status_1;
                auto query_context_1 = DB::Context::createCopy(getContext().context);
                query_context_1->makeQueryContext();
                query_context_1->setCurrentQueryId("query_id_1");
                chassert(&DB::CurrentThread::get() == &thread_status_1);
                auto query_scope_holder_1 = DB::QueryScope::create(query_context_1);

                auto holder2 = get_or_set(3, 23); /// get [3, 25] once again.
                assertEqual(holder,
                            { Range(2, 4),       Range(5, 23),       Range(24, 26) },
                            { State::DOWNLOADED, State::DOWNLOADING, State::DOWNLOADED });

                auto file_segment2 = get(holder, 1);
                ASSERT_TRUE(file_segment2->getDownloader() != FileSegment::getCallerId());

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                file_segment2->wait(file_segment2->range().left, TEST_WAIT_FOR_DOWNLOAD_TIMEOUT_MS);
                ASSERT_EQ(file_segment2->state(), DB::FileSegment::State::EMPTY);
                ASSERT_EQ(file_segment2->getOrSetDownloader(), DB::FileSegment::getCallerId());
                /// The destructor of `holder` wakes this thread while it still holds the key lock,
                /// and an eviction skips the file segments of a locked key.
                holder_destroyed.get_future().wait();
                download(file_segment2);
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&]{ return lets_start_download; });
            }

            holder = nullptr;
            holder_destroyed.set_value();
            other_1.join();
            ASSERT_TRUE(file_segment->state() == DB::FileSegment::State::DOWNLOADED);
        }

        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(2, 4), Range(5, 23), Range(24, 26), Range(27, 27), Range(28, 29) });
        assertEqual(cache.dumpQueue(), { Range(2, 4), Range(24, 26), Range(27, 27), Range(28, 29), Range(5, 23) });
    }

    /// Current cache:    [___][        ][___][_][__]
    ///                   ^   ^^         ^   ^^  ^  ^
    ///                   2   45       24  2627 28 29

    {
        /// Test LRUCache::restore().

        auto cache2 = DB::FileCache("2", settings);
        cache2.initialize();
        auto key = DB::FileCacheKey::fromPath("key1");

        /// Get [2, 29]
        assertEqual(
            cache2.getOrSet(key, 2, 28, file_size, {}, 0, user),
            {Range(2, 4), Range(5, 23), Range(24, 26), Range(27, 27), Range(28, 29)},
            {State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED, State::DOWNLOADED});
    }

    {
        /// Test max file segment size

        auto settings2 = settings;
        settings2[FileCacheSetting::max_file_segment_size] = 10;
        settings2[FileCacheSetting::path] = caches_dir / "cache2";
        settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
        fs::create_directories(settings2[FileCacheSetting::path].value);
        auto cache2 = DB::FileCache("3", settings2);
        cache2.initialize();
        auto key = DB::FileCacheKey::fromPath("key1");

        /// Get [0, 24]
        assertEqual(
            cache2.getOrSet(key, 0, 25, file_size, {}, 0, user),
            {Range(0, 9), Range(10, 19), Range(20, 24)},
            {State::EMPTY, State::EMPTY, State::EMPTY});
    }

    {
        /// Test delayed cleanup

        auto cache = FileCache("4", settings);
        cache.initialize();
        const auto key = FileCacheKey::fromPath("key10");
        const auto key_path = cache.getKeyPath(key, user);

        cache.removeAllReleasable(user.user_id);
        ASSERT_EQ(cache.getUsedCacheSize(), 0);
        ASSERT_TRUE(!fs::exists(key_path));
        ASSERT_TRUE(!fs::exists(fs::path(key_path).parent_path()));

        download(cache.getOrSet(key, 0, 10, file_size, {}, 0, user));
        ASSERT_EQ(cache.getUsedCacheSize(), 10);
        /// A fully downloaded regular segment encodes its size in the file name (`<offset>_<size>`).
        ASSERT_TRUE(fs::exists(cache.getFileSegmentPath(key, 0, FileSegmentKind::Regular, user, /* size */10)));

        cache.removeAllReleasable(user.user_id);
        ASSERT_EQ(cache.getUsedCacheSize(), 0);
        ASSERT_TRUE(!fs::exists(key_path));
        ASSERT_TRUE(!fs::exists(cache.getFileSegmentPath(key, 0, FileSegmentKind::Regular, user, /* size */10)));
    }

    {
        /// Test background thread delated cleanup

        auto cache = DB::FileCache("5", settings);
        cache.initialize();
        const auto key = FileCacheKey::fromPath("key10");
        const auto key_path = cache.getKeyPath(key, user);

        cache.removeAllReleasable(user.user_id);
        ASSERT_EQ(cache.getUsedCacheSize(), 0);
        ASSERT_TRUE(!fs::exists(key_path));
        ASSERT_TRUE(!fs::exists(fs::path(key_path).parent_path()));

        download(cache.getOrSet(key, 0, 10, file_size, {}, 0, user));
        ASSERT_EQ(cache.getUsedCacheSize(), 10);
        ASSERT_TRUE(fs::exists(key_path));

        cache.removeAllReleasable(user.user_id);
        ASSERT_EQ(cache.getUsedCacheSize(), 0);
        sleepForSeconds(2);
        ASSERT_TRUE(!fs::exists(key_path));
    }
}

TEST_F(FileCacheTest, writeBuffer)
{
    ServerUUID::setRandomForUnitTests();
    FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 100;
    settings[FileCacheSetting::max_elements] = 5;
    settings[FileCacheSetting::max_file_segment_size] = 5;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    FileCache cache("6", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    auto write_to_cache = [&, this](const String & key, const Strings & data, bool flush, ReadBufferPtr * out_read_buffer = nullptr)
    {
        CreateFileSegmentSettings segment_settings;
        segment_settings.kind = FileSegmentKind::Ephemeral;
        segment_settings.unbounded = true;

        auto cache_key = FileCacheKey::fromPath(key);
        auto holder = cache.set(cache_key, 0, 3, segment_settings, user);
        /// The same is done in TemporaryDataOnDisk::createStreamToCacheFile.
        std::filesystem::create_directories(cache.getKeyPath(cache_key, user));
        EXPECT_EQ(holder->size(), 1);
        auto & segment = holder->front();
        WriteBufferToFileSegment out(&segment);
        std::list<std::thread> threads;
        std::mutex mu;

        /// get random permutation of indexes
        std::vector<size_t> indexes(data.size());
        iota(indexes.data(), indexes.size(), size_t(0));
        std::shuffle(indexes.begin(), indexes.end(), rng);

        for (auto i : indexes)
        {
            /// Write from diffetent threads to check
            /// that no assertions inside cache related to downloaderId are triggered
            const auto & s = data[i];
            threads.emplace_back([&]
            {
                std::unique_lock lock(mu);
                out.write(s.data(), s.size());
                /// test different buffering scenarios
                if (flush)
                    out.next();
            });
        }
        for (auto & t : threads)
            t.join();

        out.finalize();
        if (out_read_buffer)
            *out_read_buffer = out.tryGetReadBuffer();
        return holder;
    };

    std::vector<fs::path> file_segment_paths;
    {
        auto holder = write_to_cache("key1", {"abc", "defg"}, false);
        file_segment_paths.emplace_back(holder->front().getPath());

        ASSERT_EQ(fs::file_size(file_segment_paths.back()), 7);
        EXPECT_EQ(holder->front().range().size(), 7);
        EXPECT_EQ(holder->front().range().left, 0);
        ASSERT_EQ(cache.getUsedCacheSize(), 7);

        {
            ReadBufferPtr reader = nullptr;

            auto holder2 = write_to_cache("key2", {"22", "333", "4444", "55555", "1"}, true, &reader);
            file_segment_paths.emplace_back(holder2->front().getPath());

            LOG_DEBUG(testLog(), "File segments: {}", holder2->toString());

            ASSERT_EQ(fs::file_size(file_segment_paths.back()), 15);
            EXPECT_TRUE(reader);
            if (reader)
            {
                String result;
                readStringUntilEOF(result, *reader);
                /// sort result to make it independent of the order of writes
                std::sort(result.begin(), result.end());
                EXPECT_EQ(result, "122333444455555");
            }

            EXPECT_EQ(holder2->front().range().size(), 15);
            EXPECT_EQ(holder2->front().range().left, 0);
            ASSERT_EQ(cache.getUsedCacheSize(), 22);
        }
        ASSERT_FALSE(fs::exists(file_segment_paths.back()));
        ASSERT_EQ(cache.getUsedCacheSize(), 7);
    }

    for (const auto & file_segment_path : file_segment_paths)
    {
        ASSERT_FALSE(fs::exists(file_segment_path));
    }
    ASSERT_EQ(cache.getUsedCacheSize(), 0);
}


static Block generateBlock(size_t size = 0)
{
    Block block;
    ColumnWithTypeAndName column;
    column.name = "x";
    column.type = make_intrusive<DataTypeUInt64>();

    {
        MutableColumnPtr mut_col = column.type->createColumn();
        for (size_t i = 0; i < size; ++i)
            mut_col->insert(i);
        column.column = std::move(mut_col);
    }

    block.insert(column);
    return block;
}

static size_t readAllTemporaryData(NativeReader & stream)
{
    Block block;
    size_t read_rows = 0;
    do
    {
        block = stream.read();
        read_rows += block.rows();
    } while (!block.empty());
    return read_rows;
}

TEST_F(FileCacheTest, temporaryData)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    DB::FileCache file_cache("7", settings);
    file_cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, &file_cache);

    auto some_data_holder = file_cache.getOrSet(FileCacheKey::fromPath("some_data"), 0, 5_KiB, 5_KiB, CreateFileSegmentSettings{}, 0, user);

    {
        ASSERT_EQ(some_data_holder->size(), 5);
        std::string failure_reason;
        for (auto & segment : *some_data_holder)
        {
            ASSERT_TRUE(segment->getOrSetDownloader() == DB::FileSegment::getCallerId());
            ASSERT_TRUE(segment->reserve(segment->range().size(), 1000, failure_reason));
            download(segment);
        }
    }

    size_t size_used_before_temporary_data = file_cache.getUsedCacheSize();
    size_t segments_used_before_temporary_data = file_cache.getFileSegmentsNum();
    ASSERT_GT(size_used_before_temporary_data, 0);
    ASSERT_GT(segments_used_before_temporary_data, 0);

    size_t size_used_with_temporary_data = {};
    size_t segments_used_with_temporary_data = {};


    {
        TemporaryBlockStreamHolder stream(std::make_shared<const Block>(generateBlock()), tmp_data_scope);
        ASSERT_TRUE(stream);
        /// Do nothing with stream, just create it and destroy.
    }

    {
        TemporaryBlockStreamHolder stream(std::make_shared<const Block>(generateBlock()), tmp_data_scope);
        ASSERT_GT(stream->write(generateBlock(100)), 0);

        ASSERT_GT(file_cache.getUsedCacheSize(), 0);
        ASSERT_GT(file_cache.getFileSegmentsNum(), 0);

        size_t used_size_before_attempt = file_cache.getUsedCacheSize();
        /// data can't be evicted because it is still held by `some_data_holder`
        ASSERT_THROW({
            stream->write(generateBlock(2000));
            stream.finishWriting();
        }, DB::Exception);

        ASSERT_THROW(stream.finishWriting(), DB::Exception);

        ASSERT_EQ(file_cache.getUsedCacheSize(), used_size_before_attempt);
    }

    {
        size_t before_used_size = file_cache.getUsedCacheSize();
        auto write_buf_stream = std::make_unique<TemporaryDataBuffer>(tmp_data_scope);

        write_buf_stream->write("1234567890", 10);
        write_buf_stream->write("abcde", 5);
        auto read_buf = write_buf_stream->read();

        ASSERT_GT(file_cache.getUsedCacheSize(), before_used_size + 10);

        char buf[15];
        size_t read_size = read_buf->read(buf, 15);
        ASSERT_EQ(read_size, 15);
        ASSERT_EQ(std::string(buf, 15), "1234567890abcde");
        read_size = read_buf->read(buf, 15);
        ASSERT_EQ(read_size, 0);
    }

    {
        TemporaryBlockStreamHolder stream(std::make_shared<const Block>(generateBlock()), tmp_data_scope);

        ASSERT_GT(stream->write(generateBlock(100)), 0);

        some_data_holder = nullptr;

        stream->write(generateBlock(2000));

        stream.finishWriting();

        String file_path = stream.getHolder()->describeFilePath().substr(strlen("fscache://"));

        ASSERT_TRUE(fs::exists(file_path)) << "File " << file_path << " should exist";
        ASSERT_GT(fs::file_size(file_path), 100) << "File " << file_path << " should be larger than 100 bytes";

        ASSERT_EQ(readAllTemporaryData(*stream.getReadStream()), 2100);

        size_used_with_temporary_data = file_cache.getUsedCacheSize();
        segments_used_with_temporary_data = file_cache.getFileSegmentsNum();
        ASSERT_GT(size_used_with_temporary_data, 0);
        ASSERT_GT(segments_used_with_temporary_data, 0);
    }

    /// All temp data should be evicted after removing temporary files
    ASSERT_LE(file_cache.getUsedCacheSize(), size_used_with_temporary_data);
    ASSERT_LE(file_cache.getFileSegmentsNum(), segments_used_with_temporary_data);

    /// Some segments reserved by `some_data_holder` was eviced by temporary data
    ASSERT_LE(file_cache.getUsedCacheSize(), size_used_before_temporary_data);
    ASSERT_LE(file_cache.getFileSegmentsNum(), segments_used_before_temporary_data);
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

/// `getDownloadedContiguousOrEmpty` must inspect the actually downloaded segments even when
/// `enable_bypass_cache_with_threshold` is on and the requested range exceeds the threshold.
/// Otherwise getImpl() would return a synthetic DETACHED placeholder and the helper would
/// wrongly report present-but-large data (e.g. distributed-cache temporary data) as missing.
TEST_F(FileCacheTest, GetDownloadedContiguousIgnoresBypassThreshold)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t bypass_threshold = 100;
    const size_t chunk = bypass_threshold; /// each cached segment stays at/below the threshold

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 100_KiB;
    settings[FileCacheSetting::max_file_segment_size] = chunk;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    /// Any read larger than `bypass_threshold` bytes would normally bypass the cache.
    settings[FileCacheSetting::enable_bypass_cache_with_threshold] = true;
    settings[FileCacheSetting::bypass_cache_threshold] = bypass_threshold;

    DB::FileCache file_cache("bypass-temp", settings);
    file_cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    const auto key = FileCacheKey::fromPath("bypass_temp_key");

    /// Populate several contiguous segments, each no larger than the bypass threshold (a single
    /// write larger than the threshold would itself bypass the cache and never be stored). The
    /// downloaded data covers a range that, when read at once, exceeds the threshold.
    const size_t num_chunks = 3;
    const size_t downloaded_size = num_chunks * chunk;
    for (size_t i = 0; i < num_chunks; ++i)
    {
        auto holder = file_cache.getOrSet(key, i * chunk, chunk, downloaded_size, CreateFileSegmentSettings{}, 0, user);
        download(holder);
    }

    const auto & user_id = user.user_id;

    /// The whole downloaded range is larger than the threshold but must still be reported present.
    EXPECT_FALSE(file_cache.getDownloadedContiguousOrEmpty(key, 0, downloaded_size, user_id)->empty());
    /// A sub-range that also exceeds the threshold is present too.
    EXPECT_FALSE(file_cache.getDownloadedContiguousOrEmpty(key, 10, downloaded_size - 10, user_id)->empty());
    /// A range past the downloaded data is correctly reported as missing.
    EXPECT_TRUE(file_cache.getDownloadedContiguousOrEmpty(key, 0, downloaded_size + 1, user_id)->empty());
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

TEST_F(FileCacheTest, CachedReadBuffer)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    /// To work with cache need query_id and query context.
    std::string query_id = "query_id";

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_file_segment_size] = 5;
    settings[FileCacheSetting::max_size] = 30;
    settings[FileCacheSetting::max_elements] = 10;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    std::string file_path = fs::current_path() / "test";
    auto read_buffer_creator = [&]()
    {
        return createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt);
    };

    auto wb = std::make_unique<WriteBufferFromFile>(file_path, DBMS_DEFAULT_BUFFER_SIZE);
    std::string s(30, '*');
    wb->write(s.data(), s.size());
    wb->next();
    wb->finalize();

    auto cache = std::make_shared<DB::FileCache>("8", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    {
        auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, read_settings.remote_fs_settings.buffer_size, read_settings.local_fs_settings.buffer_size,
            "test", s.size(), false, false, std::nullopt, nullptr);

        WriteBufferFromOwnString result;
        copyData(*cached_buffer, result);
        ASSERT_EQ(result.str(), s);

        assertEqual(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14), Range(15, 19), Range(20, 24), Range(25, 29) });
    }

    {
        auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, /* remote_fs_buffer_size */ 10, /* local_fs_buffer_size */ 10,
            "test", s.size(), false, false, std::nullopt, nullptr);

        cached_buffer->next();
        assertEqual(cache->dumpQueue(), {Range(10, 14), Range(15, 19), Range(20, 24), Range(25, 29), Range(0, 4), Range(5, 9)});

        cached_buffer->position() = cached_buffer->buffer().end();
        cached_buffer->next();
        assertEqual(cache->dumpQueue(), {Range(15, 19), Range(20, 24), Range(25, 29), Range(0, 4), Range(5, 9), Range(10, 14)});
    }
}

namespace
{

/// Behaves like a remote reader (e.g. `ReadBufferFromS3`): supports right-bounded reads (so
/// `getRemoteReadBuffer` uses it as is, without wrapping) and reports the remote object's metadata.
/// The metadata reflects the current size of the underlying file, so a file smaller than the object
/// size the cached buffer was created with imitates a remote object that was overwritten with
/// shorter content between listing and reading.
class FakeRemoteReadBuffer : public BoundedReadBuffer
{
public:
    explicit FakeRemoteReadBuffer(std::unique_ptr<SeekableReadBuffer> impl_) : BoundedReadBuffer(std::move(impl_)) {}

    std::optional<RemoteFileMetadata> getRemoteFileMetadata() const override
    {
        return RemoteFileMetadata{.size = static_cast<size_t>(fs::file_size(getFileName())), .last_modification_time = 0};
    }
};

/// A source that fails on the first read, imitating e.g. a network error in a remote reader.
class FailingReadBuffer : public BoundedReadBuffer
{
public:
    explicit FailingReadBuffer(std::unique_ptr<SeekableReadBuffer> impl_) : BoundedReadBuffer(std::move(impl_)) {}

    bool nextImpl() override
    {
        throw std::runtime_error("Simulated source read failure");
    }
};

/// The query scope required for reading through the cache (a query id and a query context bound to
/// the current thread).
struct TestQueryScope
{
    explicit TestQueryScope(const std::string & query_id = "query_id")
    {
        ServerUUID::setRandomForUnitTests();

        Poco::XML::DOMParser dom_parser;
        std::string xml(R"CONFIG(<clickhouse>
</clickhouse>)CONFIG");
        Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
        getMutableContext().context->setConfig(config);

        query_context = DB::Context::createCopy(getContext().context);
        query_context->makeQueryContext();
        query_context->setCurrentQueryId(query_id);
        chassert(&DB::CurrentThread::get() == &thread_status);
        query_scope = DB::QueryScope::create(query_context);
    }

    DB::ThreadStatus thread_status;
    ContextMutablePtr query_context;
    DB::QueryScope query_scope;
};

void setupCacheSettings(FileCacheSettings & settings, size_t max_file_segment_size)
{
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_file_segment_size] = max_file_segment_size;
    settings[FileCacheSetting::max_size] = 30;
    settings[FileCacheSetting::max_elements] = 10;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
}

void writeSourceFile(const std::string & path, const std::string & data)
{
    WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE);
    wb.write(data.data(), data.size());
    wb.next();
    wb.finalize();
}

std::string makeSourceData(size_t size)
{
    std::string data(size, 0);
    for (size_t i = 0; i < size; ++i)
        data[i] = 'a' + i % 26;
    return data;
}

}

/// The following CachedReadBuffer* tests cover the failure paths of CachedOnDiskReadBufferFromFile
/// on which a downloader releases the file segment while unwinding. A segment's remote reader is
/// shared between the readers of the segment and synchronized only by the downloader election, so
/// before the failing downloader publishes `PARTIALLY_DOWNLOADED_NO_CONTINUATION` (which wakes up
/// the waiters and makes the reader extractable) it must withdraw the reader from the segment with
/// `resetRemoteFileReader` -- otherwise another reader could take it over and mutate it while the
/// unwinding frame still references it. `FileSegment::setDownloadFinishedWithoutContinuation`
/// chasserts that invariant at the publication point, so these tests fail deterministically in
/// debug and sanitizer builds if one of those withdrawals is removed; where the withdrawal is
/// observable in the segment's final state, the tests additionally assert it directly.

/// The remote object was truncated (overwritten with shorter content) between listing and reading,
/// detected in the middle of a plain read (`nextImpl`, the EOF branch of `readFromFileSegment`).
TEST_F(FileCacheTest, CachedReadBufferTruncatedObject)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    /// The object was listed with size 30, but only 24 bytes exist by the time it is read.
    const std::string data = makeSourceData(24);
    const size_t expected_object_size = 30;
    std::string file_path = fs::current_path() / "test_truncated_object";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 5);
    auto cache = std::make_shared<DB::FileCache>("truncated_object", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    /// Pin the segment in which the truncation will be detected (EOF falls into [20, 24]),
    /// to observe its state after the failure.
    auto probe = cache->getOrSet(key, 20, 5, expected_object_size, {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", expected_object_size, false, false, std::nullopt, nullptr);

    WriteBufferFromOwnString result;
    try
    {
        copyData(*cached_buffer, result);
        FAIL() << "Expected CANNOT_READ_ALL_DATA";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_READ_ALL_DATA);
    }

    /// Everything before the truncation point was read and downloaded.
    EXPECT_EQ(result.str(), data);
    EXPECT_EQ(probe->front().getDownloadedSize(), 4);

    /// The failing downloader released the segment so that the readers waiting on it can take over,
    /// and withdrew the shared remote reader beforehand: a woken-up waiter must not be able to grab
    /// a reader that the unwinding frame still references.
    EXPECT_EQ(probe->front().state(), State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
    EXPECT_FALSE(probe->front().extractRemoteFileReader());
}

/// The truncation is detected while predownloading: the second reader seeks into a partially
/// downloaded segment, becomes its downloader, has to predownload the gap [current write offset,
/// seek offset) first, and hits EOF inside it (the seek offset lies beyond the truncated object).
TEST_F(FileCacheTest, CachedReadBufferTruncatedObjectPredownload)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    /// The object was listed with size 10, but only 4 bytes exist by the time it is read.
    const std::string data = makeSourceData(4);
    const size_t expected_object_size = 10;
    std::string file_path = fs::current_path() / "test_truncated_object_predownload";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 10);
    auto cache = std::make_shared<DB::FileCache>("truncated_object_predownload", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    /// Pin the single segment [0, 9] to observe its state after the failure.
    auto probe = cache->getOrSet(key, 0, expected_object_size, expected_object_size, {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    /// The first reader downloads bytes [0, 2) and stops mid-segment, leaving the segment
    /// PARTIALLY_DOWNLOADED with the shared remote reader registered in it for reuse.
    auto first_reader = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, /* remote_fs_buffer_size */ 2, /* local_fs_buffer_size */ 2,
        "test", expected_object_size, false, false, std::nullopt, nullptr);

    ASSERT_TRUE(first_reader->next());
    EXPECT_EQ(std::string(first_reader->buffer().begin(), first_reader->buffer().end()), data.substr(0, 2));
    ASSERT_EQ(probe->front().state(), State::PARTIALLY_DOWNLOADED);
    ASSERT_EQ(probe->front().getCurrentWriteOffset(), 2);

    /// The second reader seeks to offset 5 and becomes the downloader, reusing the reader registered
    /// by the first one. It predownloads bytes [2, 4) and then hits EOF with one more byte to
    /// predownload, because the requested offset lies beyond the truncated object.
    auto second_reader = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, /* remote_fs_buffer_size */ 8, /* local_fs_buffer_size */ 8,
        "test", expected_object_size, /* allow_seeks_after_first_read */ true, false, std::nullopt, nullptr);

    second_reader->seek(5, SEEK_SET);
    try
    {
        second_reader->next();
        FAIL() << "Expected CANNOT_READ_ALL_DATA";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_READ_ALL_DATA);
    }

    /// The bytes that did exist were predownloaded before the failure was detected.
    EXPECT_EQ(probe->front().getDownloadedSize(), 4);

    /// As in the plain-read test: released for waiting readers, with the shared reader withdrawn.
    EXPECT_EQ(probe->front().state(), State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
    EXPECT_FALSE(probe->front().extractRemoteFileReader());
}

/// The truncated object is detected under `readBigAt`, which has its own segment-completion cleanup
/// (its state does not outlive the call, unlike the `nextImpl` path).
TEST_F(FileCacheTest, CachedReadBufferTruncatedObjectReadBigAt)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    /// The object was listed with size 10, but only 4 bytes exist by the time it is read.
    const std::string data = makeSourceData(4);
    const size_t expected_object_size = 10;
    std::string file_path = fs::current_path() / "test_truncated_object_read_big_at";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 10);
    auto cache = std::make_shared<DB::FileCache>("truncated_object_read_big_at", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    /// Pin the single segment [0, 9] to observe its state after the failure.
    auto probe = cache->getOrSet(key, 0, expected_object_size, expected_object_size, {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", expected_object_size, false, false, std::nullopt, nullptr);

    std::vector<char> to(expected_object_size, 0);
    try
    {
        cached_buffer->readBigAt(to.data(), to.size(), 0, {});
        FAIL() << "Expected CANNOT_READ_ALL_DATA";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_READ_ALL_DATA);
    }

    /// Everything before the truncation point was read and downloaded.
    EXPECT_EQ(std::string(to.data(), data.size()), data);
    EXPECT_EQ(probe->front().getDownloadedSize(), 4);

    /// As in the plain-read test: released for waiting readers, with the shared reader withdrawn.
    EXPECT_EQ(probe->front().state(), State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
    EXPECT_FALSE(probe->front().extractRemoteFileReader());
}

/// The source reader of a `readBigAt` call fails mid-read. The unwinding `readBigAt` releases
/// downloader ownership in its cleanup, and must withdraw the shared remote reader from the segment
/// while doing so: the reader still borrows the caller's `to` buffer (the normal un-borrowing is
/// skipped on the exception path precisely because the reader may already be shared), so a new
/// downloader must get a fresh reader instead of one pointing into the unwound caller's memory.
TEST_F(FileCacheTest, CachedReadBufferReadBigAtSourceFailure)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(10);
    std::string file_path = fs::current_path() / "test_read_big_at_source_failure";
    writeSourceFile(file_path, data);

    auto failing_read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FailingReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 10);
    auto cache = std::make_shared<DB::FileCache>("read_big_at_source_failure", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    /// Pin the single segment [0, 9] to observe its state after the failure.
    auto probe = cache->getOrSet(key, 0, data.size(), data.size(), {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, failing_read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", data.size(), false, false, std::nullopt, nullptr);

    std::vector<char> to(data.size(), 0);
    EXPECT_THROW(cached_buffer->readBigAt(to.data(), to.size(), 0, {}), std::runtime_error);

    /// Become the next downloader of the segment, as a reader waiting on it would.
    auto & file_segment = probe->front();
    ASSERT_EQ(file_segment.getOrSetDownloader(), FileSegment::getCallerId());
    EXPECT_FALSE(file_segment.getRemoteFileReader());
    file_segment.completePartAndResetDownloader();

    /// The segment stays usable: a reader with a healthy source reads it end to end.
    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };
    auto recovered_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", data.size(), false, false, std::nullopt, nullptr);
    WriteBufferFromOwnString result;
    copyData(*recovered_buffer, result);
    EXPECT_EQ(result.str(), data);
}

/// The same source failure as above, through the `nextImpl` path.
TEST_F(FileCacheTest, CachedReadBufferSourceFailure)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(10);
    std::string file_path = fs::current_path() / "test_source_failure";
    writeSourceFile(file_path, data);

    auto failing_read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FailingReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 10);
    auto cache = std::make_shared<DB::FileCache>("source_failure", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    /// Pin the single segment [0, 9] to observe its state after the failure.
    auto probe = cache->getOrSet(key, 0, data.size(), data.size(), {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, failing_read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", data.size(), false, false, std::nullopt, nullptr);

    EXPECT_THROW(cached_buffer->next(), std::runtime_error);

    /// Become the next downloader of the segment, as a reader waiting on it would; the failed
    /// downloader must have withdrawn the shared remote reader on its unwind path.
    auto & file_segment = probe->front();
    ASSERT_EQ(file_segment.getOrSetDownloader(), FileSegment::getCallerId());
    EXPECT_FALSE(file_segment.getRemoteFileReader());
    file_segment.completePartAndResetDownloader();

    /// The segment stays usable: a reader with a healthy source reads it end to end.
    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };
    auto recovered_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
        file_path, key, cache, user, read_buffer_creator,
        read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
        "test", data.size(), false, false, std::nullopt, nullptr);
    WriteBufferFromOwnString result;
    copyData(*recovered_buffer, result);
    EXPECT_EQ(result.str(), data);
}

/// A cached read can be issued from a destructor while an unrelated exception is being unwound --
/// e.g. `MergeTreeData::Transaction` rollback reading version metadata from an `s3` disk. The read
/// must succeed: the exception detection in the cleanups of `nextImplStep` and `readBigAt` compares
/// `std::uncaught_exceptions` against the count captured on entry, and a plain `> 0` check would
/// treat every successfully completed step as failed and drop the read state mid-read (an earlier
/// revision of the ownership-handoff fix did exactly that and failed with a null dereference).
TEST_F(FileCacheTest, CachedReadBufferReadDuringExceptionUnwinding)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(30);
    std::string file_path = fs::current_path() / "test_read_during_unwinding";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 5);
    auto cache = std::make_shared<DB::FileCache>("read_during_unwinding", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    auto make_cached_buffer = [&]()
    {
        return std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
            "test", data.size(), false, false, std::nullopt, nullptr);
    };

    std::string remote_read_result;
    std::string cached_read_result;
    std::string read_big_at_result;
    std::string error;
    bool outer_exception_caught = false;

    try
    {
        /// The guard's destructor runs the reads while the exception below is being unwound.
        SCOPE_EXIT({
            try
            {
                {
                    /// The data is not cached yet: REMOTE_FS_READ_AND_PUT_IN_CACHE.
                    auto cached_buffer = make_cached_buffer();
                    WriteBufferFromOwnString result;
                    copyData(*cached_buffer, result);
                    remote_read_result = result.str();
                }
                {
                    /// Now the data is cached: CACHED.
                    auto cached_buffer = make_cached_buffer();
                    WriteBufferFromOwnString result;
                    copyData(*cached_buffer, result);
                    cached_read_result = result.str();
                }
                {
                    std::vector<char> to(data.size(), 0);
                    const size_t size = make_cached_buffer()->readBigAt(to.data(), to.size(), 0, {});
                    read_big_at_result = std::string(to.data(), size);
                }
            }
            catch (...)
            {
                error = getCurrentExceptionMessage(true);
            }
        });
        throw std::runtime_error("The exception being unwound while the cached reads run");
    }
    catch (const std::runtime_error &)
    {
        outer_exception_caught = true;
    }

    EXPECT_TRUE(outer_exception_caught);
    EXPECT_EQ(error, "");
    EXPECT_EQ(remote_read_result, data);
    EXPECT_EQ(cached_read_result, data);
    EXPECT_EQ(read_big_at_result, data);
}

/// `readBigAt` stops at the end of the file: a read running past it returns the bytes up to the end,
/// a read starting at or after it returns nothing.
TEST_F(FileCacheTest, CachedReadBufferReadBigAtPastEndOfFile)
{
    for (bool bypass : {false, true})
    {
        SCOPED_TRACE(fmt::format("read_if_exists_otherwise_bypass = {}", bypass));
        TestQueryScope query_scope;

        ReadSettings read_settings;
        read_settings.enable_filesystem_cache = true;
        read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
        read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = bypass;

        const std::string data = makeSourceData(10);
        std::string file_path = fs::current_path() / fmt::format("test_read_big_at_past_end_of_file_{}", bypass);
        writeSourceFile(file_path, data);

        auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
        };

        DB::FileCacheSettings settings;
        setupCacheSettings(settings, /* max_file_segment_size */ 5);
        auto cache = std::make_shared<DB::FileCache>(fmt::format("read_big_at_past_end_of_file_{}", bypass), settings);
        cache->initialize();

        auto key = DB::FileCacheKey::fromPath(file_path);
        const auto & user = FileCache::getCommonOrigin();

        auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
            "test", data.size(), false, false, std::nullopt, nullptr);

        std::vector<char> to(20, 0);
        ASSERT_EQ(cached_buffer->readBigAt(to.data(), to.size(), 3, {}), data.size() - 3);
        EXPECT_EQ(std::string(to.data(), data.size() - 3), data.substr(3));

        EXPECT_EQ(cached_buffer->readBigAt(to.data(), to.size(), data.size(), {}), 0);
        EXPECT_EQ(cached_buffer->readBigAt(to.data(), to.size(), data.size() + 5, {}), 0);
    }
}

TEST_F(FileCacheTest, CachedReadBufferStopsAtWriteOffset)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(10);
    std::string file_path = fs::current_path() / "test_stops_at_write_offset";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    setupCacheSettings(settings, /* max_file_segment_size */ 10);
    auto cache = std::make_shared<DB::FileCache>("stops_at_write_offset", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);
    const auto & user = FileCache::getCommonOrigin();

    auto make_cached_buffer = [&](size_t buffer_size)
    {
        return std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, /* remote_fs_buffer_size */ buffer_size, /* local_fs_buffer_size */ buffer_size,
            "test", data.size(), false, false, std::nullopt, nullptr);
    };

    /// Pin the single segment [0, 9].
    auto probe = cache->getOrSet(key, 0, data.size(), data.size(), {}, 0, user);
    ASSERT_EQ(probe->size(), 1);

    auto first_reader = make_cached_buffer(2);
    ASSERT_TRUE(first_reader->next());
    ASSERT_EQ(probe->front().state(), State::PARTIALLY_DOWNLOADED);
    ASSERT_EQ(probe->front().getCurrentWriteOffset(), 2);

    /// The file as a reader can see it during the append of the next 4 bytes: it has the new size, but not the data yet.
    const std::string cache_file_path = probe->front().getPath();
    {
        WriteBufferFromFile wb(cache_file_path, DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_APPEND | O_CLOEXEC);
        wb.write(std::string(4, '\0').data(), 4);
        wb.finalize();
    }
    ASSERT_EQ(fs::file_size(cache_file_path), 6);

    auto second_reader = make_cached_buffer(8);

    /// The callback cancels the read after its first step.
    std::vector<char> to(data.size(), '*');
    EXPECT_EQ(second_reader->readBigAt(to.data(), to.size(), 0, [](size_t) { return true; }), 2);
    EXPECT_EQ(std::string(to.data(), 2), data.substr(0, 2));

    ASSERT_TRUE(second_reader->next());
    EXPECT_EQ(std::string(second_reader->buffer().begin(), second_reader->buffer().end()), data.substr(0, 2));

    fs::resize_file(cache_file_path, 2);
    WriteBufferFromOwnString result;
    copyData(*second_reader, result);
    EXPECT_EQ(result.str(), data);
    EXPECT_EQ(probe->front().state(), State::DOWNLOADED);
}

TEST_F(FileCacheTest, TemporaryDataReadBufferSize)
{
    ServerUUID::setRandomForUnitTests();
    /// Temporary data stored in cache
    {
        DB::FileCacheSettings settings;
        settings[FileCacheSetting::max_size] = 10_KiB;
        settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
        settings[FileCacheSetting::path] = cache_base_path;
        settings[FileCacheSetting::load_metadata_asynchronously] = false;
        settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

        DB::FileCache file_cache("cache", settings);
        file_cache.initialize();

        auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, &file_cache);

        auto block = generateBlock(/*size=*/3);
        TemporaryBlockStreamHolder stream(std::make_shared<const Block>(block), tmp_data_scope);

        stream->write(block);
        auto stat = stream.finishWriting();

        /// We allocate buffer of size min(stat.compressed_size, DBMS_DEFAULT_BUFFER_SIZE)
        /// We do care about buffer size because realistic external group by could generate 10^5 temporary files
        ASSERT_EQ(stat.compressed_size, 65);

        auto reader = stream.getReadStream();
        auto * read_buf = reader.getHolder();
        const auto & internal_buffer = static_cast<TemporaryDataReadBuffer *>(read_buf)->compressed_buf.getHolder()->internalBuffer();
        ASSERT_EQ(internal_buffer.size(), 65);
    }

    /// Temporary data stored on disk
    {
        DiskPtr disk;
        SCOPE_EXIT_SAFE(destroyDisk(disk));

        disk = createDisk("temporary_data_read_buffer_size_test_dir");
        VolumePtr volume = std::make_shared<SingleDiskVolume>("volume", disk);

        auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, volume);

        auto block = generateBlock(/*size=*/3);
        TemporaryBlockStreamHolder stream(std::make_shared<const Block>(block), tmp_data_scope);
        stream->write(block);
        auto stat = stream.finishWriting();

        ASSERT_EQ(stat.compressed_size, 65);
    }
}

/// A temporary buffer created with a reservation in the cache: the space is taken before anything is written, the data
/// reads back, and the file and its reservation go with the buffer. A reservation the cache cannot hold is refused with
/// nothing created or reserved.
TEST_F(FileCacheTest, TemporaryDataWithReservation)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    DB::FileCache file_cache("temporary_data_with_reservation", settings);
    file_cache.initialize();

    auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, &file_cache);

    {
        auto reserved = TemporaryDataBuffer::tryCreateWithReservation(tmp_data_scope, 4_KiB);
        ASSERT_EQ(reserved.result, TemporaryDataReserveResult::Reserved);
        ASSERT_TRUE(reserved.buffer);
        ASSERT_GE(file_cache.getUsedCacheSize(), 4_KiB);
        ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 4_KiB);

        reserved.buffer->write("1234567890", 10);
        reserved.buffer->write("abcde", 5);
        auto read_buf = reserved.buffer->read();

        char buf[15];
        ASSERT_EQ(read_buf->read(buf, 15), 15);
        ASSERT_EQ(std::string(buf, 15), "1234567890abcde");
        ASSERT_EQ(read_buf->read(buf, 15), 0);
    }

    ASSERT_EQ(file_cache.getUsedCacheSize(), 0);
    ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 0);

    {
        auto reserved = TemporaryDataBuffer::tryCreateWithReservation(tmp_data_scope, 20_KiB);
        ASSERT_NE(reserved.result, TemporaryDataReserveResult::Reserved);
        ASSERT_FALSE(reserved.buffer);
        ASSERT_EQ(file_cache.getUsedCacheSize(), 0);
        ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 0);
    }
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

/// A limit of temporary data in bytes wins over a ratio; a ratio applies to the root limit capped by the total size, or
/// to the one of them that is known.
TEST(TemporaryDataLimit, BytesOrRatioOfTotalSize)
{
    ASSERT_EQ(getTemporaryDataLimit(100, 0.5, 0, 1000), 100);
    ASSERT_EQ(getTemporaryDataLimit(100, 0.5, 0, std::nullopt), 100);
    ASSERT_EQ(getTemporaryDataLimit(100, 0.5, 10, 1000), 100);
    ASSERT_EQ(getTemporaryDataLimit(0, 0.3, 0, 1000), 300);
    ASSERT_EQ(getTemporaryDataLimit(0, 0.3, 0, std::nullopt), 0);
    ASSERT_EQ(getTemporaryDataLimit(0, 0, 0, 1000), 0);
    ASSERT_EQ(getTemporaryDataLimit(0, 0, 100, 1000), 0);
    /// A ratio that rounds down to nothing still limits, since 0 means no limit.
    ASSERT_EQ(getTemporaryDataLimit(0, 0.001, 0, 10), 1);

    /// A root limit smaller than the total size, larger than it, and with the total size unknown.
    ASSERT_EQ(getTemporaryDataLimit(0, 0.3, 100, 1000), 30);
    ASSERT_EQ(getTemporaryDataLimit(0, 0.3, 10000, 1000), 300);
    ASSERT_EQ(getTemporaryDataLimit(0, 0.3, 100, std::nullopt), 30);
}

/// The reservation of a temporary buffer in the cache grows while it is written. A refusal by a limit of the scopes
/// changes nothing; a refusal by the cache makes the file unwritable, but what it holds is finished and reads back.
TEST_F(FileCacheTest, TemporaryDataReserveMore)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    DB::FileCache file_cache("temporary_data_reserve_more", settings);
    file_cache.initialize();

    /// The limit of the scopes is above the cache's size, so that the cache is the one to refuse at the end.
    TemporaryDataOnDiskSettings root_settings;
    root_settings.max_size_on_disk = 32_KiB;
    auto root_scope = std::make_shared<TemporaryDataOnDiskScope>(root_settings, &file_cache);
    auto tmp_data_scope = root_scope->childScope({});
    /// The limit of the parent counts for the child.
    ASSERT_EQ(tmp_data_scope->getRemainingSize(), 32_KiB);

    const std::string first(100, 'a');
    const std::string second(100, 'b');
    {
        auto reserved = TemporaryDataBuffer::tryCreateWithReservation(tmp_data_scope, 2_KiB);
        ASSERT_EQ(reserved.result, TemporaryDataReserveResult::Reserved);
        auto & buffer = *reserved.buffer;
        ASSERT_EQ(tmp_data_scope->getRemainingSize(), 30_KiB);

        buffer.write(first.data(), first.size());
        buffer.flushToFile();
        ASSERT_EQ(buffer.tryReserveMore(2_KiB), TemporaryDataReserveResult::Reserved);
        ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 4_KiB);
        ASSERT_GE(file_cache.getUsedCacheSize(), 4_KiB);

        /// The limit of the parent refuses before the cache is asked.
        ASSERT_EQ(buffer.tryReserveMore(40_KiB), TemporaryDataReserveResult::NotEnoughSpace);
        ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 4_KiB);

        buffer.write(second.data(), second.size());
        buffer.flushToFile();
        /// More than the cache can hold: the cache refuses, and the segment takes no more writes.
        ASSERT_NE(buffer.tryReserveMore(8_KiB), TemporaryDataReserveResult::Reserved);
        ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 4_KiB);

        auto read_buf = buffer.read();
        std::string read_back(first.size() + second.size(), '\0');
        ASSERT_EQ(read_buf->read(read_back.data(), read_back.size()), read_back.size());
        ASSERT_EQ(read_back, first + second);
        char extra = 0;
        ASSERT_EQ(read_buf->read(&extra, 1), 0);
    }

    ASSERT_EQ(file_cache.getUsedCacheSize(), 0);
    ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 0);
    ASSERT_EQ(root_scope->currentCompressedSize(), 0);
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

namespace
{

/// A local disk that counts the bytes its live reservations hold.
class DiskLocalCountingReservations final : public DiskLocal
{
public:
    using DiskLocal::DiskLocal;
    using DiskLocal::reserve;

    ReservationPtr reserve(UInt64 bytes) override
    {
        auto reservation = DiskLocal::reserve(bytes);
        if (!reservation)
            return {};
        return std::make_unique<CountedReservation>(std::move(reservation), reserved_bytes);
    }

    size_t reserved_bytes = 0;

private:
    class CountedReservation final : public IReservation
    {
    public:
        CountedReservation(ReservationPtr impl_, size_t & counter_) : impl(std::move(impl_)), counter(counter_) { counter += impl->getSize(); }
        ~CountedReservation() override { counter -= impl->getSize(); }

        [[nodiscard]] UInt64 getSize() const override { return impl->getSize(); }
        [[nodiscard]] std::optional<UInt64> getUnreservedSpace() const override { return impl->getUnreservedSpace(); }
        [[nodiscard]] DiskPtr getDisk(size_t i) const override { return impl->getDisk(i); }
        [[nodiscard]] Disks getDisks() const override { return impl->getDisks(); }

        void update(UInt64 new_size) override
        {
            counter -= impl->getSize();
            impl->update(new_size);
            counter += new_size;
        }

    private:
        ReservationPtr impl;
        size_t & counter;
    };
};

}

/// A temporary file on a local disk keeps reserved only what its writes have not used yet, since the disk counts the
/// written bytes as used space already.
TEST(TemporaryDataOnLocalDisk, ReservationShrinksAsWritten)
{
    DiskPtr directory;
    SCOPE_EXIT_SAFE(destroyDisk(directory));
    directory = createDisk("temporary_data_local_reservation_test_dir");

    auto disk = std::make_shared<DiskLocalCountingReservations>("local_disk", directory->getPath());
    VolumePtr volume = std::make_shared<SingleDiskVolume>("volume", disk);
    auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, volume);

    const std::string data(100, 'a');
    {
        auto reserved = TemporaryDataBuffer::tryCreateWithReservation(tmp_data_scope, 2_KiB);
        ASSERT_EQ(reserved.result, TemporaryDataReserveResult::Reserved);
        auto & buffer = *reserved.buffer;
        ASSERT_EQ(disk->reserved_bytes, 2_KiB);

        buffer.write(data.data(), data.size());
        buffer.flushToFile();
        ASSERT_EQ(disk->reserved_bytes, 2_KiB - buffer.getStat().compressed_size);

        /// The unused part of the two reservations stays reserved, in one of them.
        ASSERT_EQ(buffer.tryReserveMore(2_KiB), TemporaryDataReserveResult::Reserved);
        buffer.write(data.data(), data.size());
        buffer.flushToFile();
        ASSERT_EQ(disk->reserved_bytes, 4_KiB - buffer.getStat().compressed_size);

        buffer.finishWriting();
        ASSERT_EQ(disk->reserved_bytes, 0);
    }
    ASSERT_EQ(tmp_data_scope->currentCompressedSize(), 0);
}

/// With a fallback volume, a temporary file is written to the cache while the cache has space for it,
/// and the rest of the file is written to the volume. The file is read as one from both places.
TEST_F(FileCacheTest, TemporaryDataFallbackToVolume)
{
    ServerUUID::setRandomForUnitTests();

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    DB::FileCache file_cache("fallback", settings);
    file_cache.initialize();

    DiskPtr disk;
    SCOPE_EXIT_SAFE(destroyDisk(disk));
    disk = createDisk("temporary_data_fallback_to_volume_test_dir");
    VolumePtr volume = std::make_shared<SingleDiskVolume>("volume", disk);

    /// Small buffers and no compression: a file takes many writes, so the cache fills up in the middle of it.
    TemporaryDataOnDiskSettings tmp_data_settings;
    tmp_data_settings.buffer_size = 1_KiB;
    tmp_data_settings.compression_codec = "NONE";
    auto tmp_data_scope = std::make_shared<TemporaryDataOnDiskScope>(tmp_data_settings, &file_cache, volume);

    auto files_on_volume = [&]
    {
        size_t count = 0;
        for (auto it = disk->iterateDirectory(""); it->isValid(); it->next())
            ++count;
        return count;
    };

    auto generate_data = [&](size_t size)
    {
        String data(size, '\0');
        for (auto & c : data)
            c = static_cast<char>('a' + rng() % 26);
        return data;
    };

    auto read_all = [](ReadBuffer & in)
    {
        String data;
        readStringUntilEOF(data, in);
        return data;
    };

    auto fallbacks = [] { return ProfileEvents::global_counters[ProfileEvents::ExternalProcessingFilesFallbackFromCache]; };
    const auto fallbacks_before = fallbacks();

    /// A file that fits in the cache does not touch the volume.
    {
        TemporaryDataBuffer file(tmp_data_scope);
        const String data = generate_data(4_KiB);
        file.write(data.data(), data.size());

        ASSERT_EQ(read_all(*file.read()), data);
        ASSERT_TRUE(file.describeFilePath().starts_with("fscache://")) << file.describeFilePath();
        ASSERT_EQ(file.describeFilePath().find(" + "), String::npos) << file.describeFilePath();
        ASSERT_FALSE(file.getDisk());
        ASSERT_EQ(files_on_volume(), 0);
        ASSERT_EQ(fallbacks(), fallbacks_before);
    }
    ASSERT_EQ(file_cache.getUsedCacheSize(), 0);

    /// A file that does not fit in the cache has its head in the cache and its tail on the volume.
    {
        TemporaryDataBuffer file(tmp_data_scope);

        /// Three ranges of the file: in the cache, across the end of the data in the cache, and on the volume.
        const String data1 = generate_data(6_KiB);
        const String data2 = generate_data(8_KiB);
        const String data3 = generate_data(8_KiB);

        file.write(data1.data(), data1.size());
        const size_t position2 = file.startNewBlock();
        ASSERT_EQ(files_on_volume(), 0);
        ASSERT_FALSE(file.getDisk());

        file.write(data2.data(), data2.size());
        const size_t position3 = file.startNewBlock();
        ASSERT_EQ(files_on_volume(), 1);
        ASSERT_EQ(file.getDisk().get(), disk.get());
        ASSERT_EQ(fallbacks(), fallbacks_before + 1);

        file.write(data3.data(), data3.size());
        const auto stat = file.finishWriting();
        ASSERT_EQ(stat.uncompressed_size, data1.size() + data2.size() + data3.size());

        ASSERT_TRUE(file.describeFilePath().starts_with("fscache://")) << file.describeFilePath();
        ASSERT_NE(file.describeFilePath().find(" + disk("), String::npos) << file.describeFilePath();
        ASSERT_EQ(files_on_volume(), 1);
        ASSERT_EQ(fallbacks(), fallbacks_before + 1);

        /// The head stays in the cache: it takes most of the cache, and the rest of the file is not there.
        const size_t head_size = file_cache.getUsedCacheSize();
        ASSERT_GT(head_size, position2);
        ASSERT_LE(head_size, 10_KiB);
        ASSERT_LT(head_size, position3);

        auto read_range = [&](size_t position, size_t until_position, size_t size)
        {
            String data(size, '\0');
            auto in = file.readFromPosition(position, until_position);
            in->readStrict(data.data(), size);
            return data;
        };

        ASSERT_EQ(read_range(position3, 0, data3.size()), data3);
        ASSERT_EQ(read_range(position2, position3, data2.size()), data2);
        ASSERT_EQ(read_range(0, position2, data1.size()), data1);

        ASSERT_EQ(read_all(*file.read()), data1 + data2 + data3);

        /// The compressed frames, read at random positions in any order: the seeks go from one of the
        /// two files to the other and within each of them.
        const String raw = read_all(*file.readRaw(1_KiB));
        ASSERT_EQ(raw.size(), stat.compressed_size);

        auto raw_in = file.readRaw(1_KiB);
        for (size_t i = 0; i < 1000; ++i)
        {
            const size_t position = rng() % raw.size();
            const size_t size = std::min<size_t>(1 + rng() % 3_KiB, raw.size() - position);
            if (rng() % 2)
                raw_in->setReadUntilPosition(position + size);
            else
                raw_in->setReadUntilEnd();

            ASSERT_EQ(raw_in->seek(position, SEEK_SET), position);
            ASSERT_EQ(raw_in->getPosition(), position);

            String part(size, '\0');
            ASSERT_EQ(raw_in->readBig(part.data(), size), size);
            ASSERT_EQ(part, raw.substr(position, size)) << "at position " << position << " of size " << size;
            ASSERT_EQ(raw_in->getPosition(), position + size);
        }
    }
    ASSERT_EQ(file_cache.getUsedCacheSize(), 0);
    ASSERT_EQ(files_on_volume(), 0);

    /// A file that the cache has no space for at all is written to the volume as a whole.
    {
        auto cached_data_holder = file_cache.getOrSet(
            FileCacheKey::fromPath("cached_data"), 0, 10_KiB, 10_KiB, CreateFileSegmentSettings{}, 0, FileCache::getCommonOrigin());
        for (auto & segment : *cached_data_holder)
        {
            std::string failure_reason;
            ASSERT_TRUE(segment->getOrSetDownloader() == DB::FileSegment::getCallerId());
            ASSERT_TRUE(segment->reserve(segment->range().size(), 1000, failure_reason));
            download(segment);
        }
        const size_t cached_data_size = file_cache.getUsedCacheSize();
        ASSERT_EQ(cached_data_size, 10_KiB);

        TemporaryDataBuffer file(tmp_data_scope);
        const String data = generate_data(3_KiB);
        file.write(data.data(), data.size());

        ASSERT_EQ(read_all(*file.read()), data);
        ASSERT_NE(file.describeFilePath().find(" + disk("), String::npos) << file.describeFilePath();
        ASSERT_EQ(file.getDisk().get(), disk.get());
        ASSERT_EQ(files_on_volume(), 1);
        ASSERT_EQ(fallbacks(), fallbacks_before + 2);

        /// The data that is in use stays in the cache.
        ASSERT_EQ(file_cache.getUsedCacheSize(), cached_data_size);
    }
    ASSERT_EQ(files_on_volume(), 0);
}

TEST_F(FileCacheTest, SLRUPolicy)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;
    std::string query_id = "query_id"; /// To work with cache need query_id and query context.

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 40;
    settings[FileCacheSetting::max_elements] = 6;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;

    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;

    const size_t file_size = -1; // the value doesn't really matter because boundary_alignment == 1.
    size_t file_cache_name = 0;
    const auto & user = FileCache::getCommonOrigin();

    {
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), settings);
        cache.initialize();
        auto key = FileCacheKey::fromPath("key1");

        auto add_range = [&](size_t offset, size_t size)
        {
            LOG_DEBUG(testLog(), "Add [{}, {}]", offset, offset + size - 1);

            auto holder = cache.getOrSet(key, offset, size, file_size, {}, 0, user);
            assertEqual(holder, { Range(offset, offset + size - 1) }, { State::EMPTY });
            download(*holder->begin());
            assertEqual(holder, { Range(offset, offset + size - 1) }, { State::DOWNLOADED });
        };

        auto check_covering_range = [&](size_t offset, size_t size, const Ranges & covering_ranges)
        {
            auto holder = cache.getOrSet(key, offset, size, file_size, {}, 0, user);
            std::vector<State> states(covering_ranges.size(), State::DOWNLOADED);
            assertEqual(holder, covering_ranges, states);
            increasePriority(holder);
        };

        add_range(0, 10);
        add_range(10, 5);

        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });

        ASSERT_EQ(cache.getFileSegmentsNum(), 2);
        ASSERT_EQ(cache.getUsedCacheSize(), 15);

        assertProbationary(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });
        assertProtected(cache.dumpQueue(), Ranges{});

        check_covering_range(9, 1, { Range(0, 9) });
        assertEqual(cache.dumpQueue(), { Range(10, 14), Range(0, 9) });

        check_covering_range(10, 1, { Range(10, 14) });
        assertEqual(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });

        assertProbationary(cache.dumpQueue(), Ranges{});
        assertProtected(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });

        add_range(17, 4);
        assertEqual(cache.dumpQueue(), { Range(17, 20), Range(0, 9), Range(10, 14) });

        add_range(24, 3);
        assertEqual(cache.dumpQueue(), { Range(17, 20), Range(24, 26), Range(0, 9), Range(10, 14) });

        add_range(27, 1);
        assertEqual(cache.dumpQueue(), { Range(17, 20), Range(24, 26), Range(27, 27), Range(0, 9), Range(10, 14) });

        assertProbationary(cache.dumpQueue(), { Range(17, 20), Range(24, 26), Range(27, 27) });
        assertProtected(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });

        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14), Range(17, 20), Range(24, 26), Range(27, 27) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 23);

        add_range(28, 3);
        assertEqual(cache.dumpQueue(), { Range(24, 26), Range(27, 27), Range(28, 30), Range(0, 9), Range(10, 14) });

        assertProbationary(cache.dumpQueue(), { Range(24, 26), Range(27, 27), Range(28, 30) });
        assertProtected(cache.dumpQueue(), { Range(0, 9), Range(10, 14) });

        check_covering_range(4, 1, { Range(0, 9) });

        assertProbationary(cache.dumpQueue(), { Range(24, 26), Range(27, 27), Range(28, 30) });
        assertProtected(cache.dumpQueue(), { Range(10, 14), Range(0, 9) });

        check_covering_range(27, 3, { Range(27, 27), Range(28, 30) });

        assertProbationary(cache.dumpQueue(), { Range(24, 26), Range(10, 14) });
        assertProtected(cache.dumpQueue(), { Range(0, 9), Range(27, 27), Range(28, 30) });

        assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9), Range(10, 14), Range(24, 26), Range(27, 27), Range(28, 30) });
        ASSERT_EQ(cache.getFileSegmentsNum(), 5);
        ASSERT_EQ(cache.getUsedCacheSize(), 22);
    }

    {
        ReadSettings read_settings;
        read_settings.enable_filesystem_cache = true;
        read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

        auto write_file = [](const std::string & filename, const std::string & s)
        {
            std::string file_path = fs::current_path() / filename;
            auto wb = std::make_unique<WriteBufferFromFile>(file_path, DBMS_DEFAULT_BUFFER_SIZE);
            wb->write(s.data(), s.size());
            wb->next();
            wb->finalize();
            return file_path;
        };

        DB::FileCacheSettings settings2;
        settings2[FileCacheSetting::path] = cache_base_path2;
        settings2[FileCacheSetting::max_file_segment_size] = 5;
        settings2[FileCacheSetting::max_size] = 30;
        settings2[FileCacheSetting::max_elements] = 6;
        settings2[FileCacheSetting::boundary_alignment] = 1;
        settings2[FileCacheSetting::slru_size_ratio] = 0.5;
        settings2[FileCacheSetting::load_metadata_asynchronously] = false;
        settings2[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;

        auto cache = std::make_shared<DB::FileCache>("slru_2", settings2);
        cache->initialize();

        auto read_and_check = [&](const std::string & file, const FileCacheKey & key, const std::string & expect_result)
        {
            auto read_buffer_creator = [&]()
            {
                return createReadBufferFromFileBase(file, read_settings, std::nullopt, std::nullopt);
            };

            auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
                file, key, cache, user, read_buffer_creator,
                read_settings.filesystem_cache_settings, read_settings.remote_fs_settings.buffer_size, read_settings.local_fs_settings.buffer_size,
                "test", expect_result.size(), false, false, std::nullopt, nullptr);

            WriteBufferFromOwnString result;
            copyData(*cached_buffer, result);
            ASSERT_EQ(result.str(), expect_result);
        };

        std::string data1(15, '*');
        auto file1 = write_file("test1", data1);
        auto key1 = DB::FileCacheKey::fromPath(file1);

        read_and_check(file1, key1, data1);

        assertEqual(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });
        assertProbationary(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });
        assertProtected(cache->dumpQueue(), Ranges{});

        read_and_check(file1, key1, data1);

        assertEqual(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });
        assertProbationary(cache->dumpQueue(), Ranges{});
        assertProtected(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });

        std::string data2(10, '*');
        auto file2 = write_file("test2", data2);
        auto key2 = DB::FileCacheKey::fromPath(file2);

        read_and_check(file2, key2, data2);

        auto dump = cache->dumpQueue();
        assertEqual(dump, { Range(0, 4), Range(5, 9), Range(0, 4), Range(5, 9), Range(10, 14) });

        const auto & infos = dynamic_cast<const LRUFileCachePriority::IPriorityDump *>(dump.get())->infos;
        ASSERT_EQ(infos[0].key, key2);
        ASSERT_EQ(infos[1].key, key2);
        ASSERT_EQ(infos[2].key, key1);
        ASSERT_EQ(infos[3].key, key1);
        ASSERT_EQ(infos[4].key, key1);

        assertProbationary(cache->dumpQueue(), { Range(0, 4), Range(5, 9) });
        assertProtected(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });

        read_and_check(file2, key2, data2);

        dump = cache->dumpQueue();
        assertEqual(dump, { Range(0, 4), Range(5, 9), Range(10, 14), Range(0, 4), Range(5, 9)  });

        const auto & infos2 = dynamic_cast<const LRUFileCachePriority::IPriorityDump *>(dump.get())->infos;
        ASSERT_EQ(infos2[0].key, key1);
        ASSERT_EQ(infos2[1].key, key1);
        ASSERT_EQ(infos2[2].key, key1);
        ASSERT_EQ(infos2[3].key, key2);
        ASSERT_EQ(infos2[4].key, key2);

        assertProbationary(cache->dumpQueue(), { Range(0, 4), Range(5, 9) });
        assertProtected(cache->dumpQueue(), { Range(10, 14), Range(0, 4), Range(5, 9)  });
    }
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

TEST_F(FileCacheTest, SLRUDynamicResizeCorrectEviction)
{
    /// Test that SLRU dynamic resize correctly evicts from both sub-queues
    /// after the per-queue stat fix.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    auto write_file = [](const std::string & filename, const std::string & s)
    {
        std::string file_path = fs::current_path() / filename;
        auto wb = std::make_unique<WriteBufferFromFile>(file_path, DBMS_DEFAULT_BUFFER_SIZE);
        wb->write(s.data(), s.size());
        wb->next();
        wb->finalize();
        return file_path;
    };

    /// Create SLRU cache: max_size=30, max_elements=6, ratio=0.5
    /// So protected = 15 bytes / 3 elements, probationary = 15 bytes / 3 elements.
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path2;
    settings[FileCacheSetting::max_file_segment_size] = 5;
    settings[FileCacheSetting::max_size] = 30;
    settings[FileCacheSetting::max_elements] = 6;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::allow_dynamic_cache_resize] = true;

    auto cache = std::make_shared<DB::FileCache>("slru_resize", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();

    auto read_and_check = [&](const std::string & file, const FileCacheKey & key, const std::string & expect_result)
    {
        auto read_buffer_creator = [&]()
        {
            return createReadBufferFromFileBase(file, read_settings, std::nullopt, std::nullopt);
        };
        auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
            file, key, cache, user, read_buffer_creator,
            read_settings.filesystem_cache_settings, read_settings.remote_fs_settings.buffer_size, read_settings.local_fs_settings.buffer_size,
            "test", expect_result.size(), false, false, std::nullopt, nullptr);
        WriteBufferFromOwnString result;
        copyData(*cached_buffer, result);
        ASSERT_EQ(result.str(), expect_result);
    };

    /// Read file1 twice -> 15 bytes in protected (3 segs x 5)
    std::string data1(15, '*');
    auto file1 = write_file("test_resize1", data1);
    auto key1 = DB::FileCacheKey::fromPath(file1);
    read_and_check(file1, key1, data1);
    read_and_check(file1, key1, data1);

    assertProtected(cache->dumpQueue(), { Range(0, 4), Range(5, 9), Range(10, 14) });

    /// Read file2 once -> 10 bytes in probationary (2 segs x 5)
    std::string data2(10, '+');
    auto file2 = write_file("test_resize2", data2);
    auto key2 = DB::FileCacheKey::fromPath(file2);
    read_and_check(file2, key2, data2);

    assertProbationary(cache->dumpQueue(), { Range(0, 4), Range(5, 9) });
    ASSERT_EQ(cache->getUsedCacheSize(), 25);
    ASSERT_EQ(cache->getFileSegmentsNum(), 5);

    /// Resize to max_size=8, max_elements=6.
    /// Protected limit = 4, probationary limit = 4.
    /// Both queues need eviction. Without the fix, the protected pass
    /// would short-circuit and modifySizeLimits would throw LOGICAL_ERROR.
    DB::FileCacheSettings new_settings = settings;
    new_settings[FileCacheSetting::max_size] = 8;
    DB::FileCacheSettings actual_settings = settings;

    /// Must not throw -- this is the core regression test for the bug.
    ASSERT_NO_THROW(cache->applySettingsIfPossible(new_settings, actual_settings));

    /// Verify limits were applied.
    ASSERT_EQ(actual_settings[FileCacheSetting::max_size].value, 8);
    ASSERT_EQ(actual_settings[FileCacheSetting::max_elements].value, 6);

    /// Verify cache usage is within new limits.
    ASSERT_LE(cache->getUsedCacheSize(), 8);
    ASSERT_LE(cache->getFileSegmentsNum(), 6);
}

TEST_F(FileCacheTest, DynamicResizeConcurrentWithReservations)
{
    /// Stress dynamic resize against concurrent reservations: workers keep adding new cache
    /// elements while a resizer keeps shrinking/growing the cache via `applySettingsIfPossible`.
    /// Assert no thread threw, `dumpQueue` does not throw, and a final shrink enforces the new limit.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const std::string cache_path = caches_dir / "cache_dynamic_resize_concurrent" / "";
    if (fs::exists(cache_path))
        fs::remove_all(cache_path);
    fs::create_directories(cache_path);

    constexpr size_t max_size_large = 4096;
    constexpr size_t max_size_small = 512;
    constexpr size_t max_elements = 256;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_path;
    settings[FileCacheSetting::max_size] = max_size_large;
    settings[FileCacheSetting::max_elements] = max_elements;
    settings[FileCacheSetting::boundary_alignment] = 1;
    /// SLRU exercises both sub-queues during resize eviction.
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::allow_dynamic_cache_resize] = true;

    auto cache = std::make_shared<DB::FileCache>("dynamic_resize_concurrent", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = -1;

    std::atomic<size_t> exceptions_caught{0};
    std::atomic<bool> stop_resizer{false};
    std::mutex first_exception_mutex;
    std::string first_exception_message;
    auto record_exception = [&]
    {
        exceptions_caught.fetch_add(1, std::memory_order_relaxed);
        std::lock_guard lock(first_exception_mutex);
        if (first_exception_message.empty())
            first_exception_message = getCurrentExceptionMessage(true);
    };

    constexpr size_t num_reservers = 8;
    constexpr size_t iterations_per_reserver = 2000;

    /// Each reserver uses its own key, so the contention is on the global cache
    /// budget and eviction (racing the resizer), not on downloading the same segment.
    auto reserver = [&](size_t thread_index, UInt64 seed)
    {
        DB::ThreadStatus reserver_thread_status;
        pcg64 local_rng(seed);
        const auto key = DB::FileCacheKey::fromPath("dyn_resize_key_" + std::to_string(thread_index));
        for (size_t iter = 0; iter < iterations_per_reserver; ++iter)
        {
            try
            {
                const size_t offset = (local_rng() % 256) * 16;
                const size_t size = 1 + (local_rng() % 32);
                auto holder = cache->getOrSet(key, offset, size, file_size, {}, 0, user);
                for (auto & segment : *holder)
                {
                    if (segment->state() == State::EMPTY
                        && segment->getOrSetDownloader() == FileSegment::getCallerId())
                    {
                        std::string failure_reason;
                        if (segment->reserve(segment->range().size(), 1000, failure_reason))
                            download(cache_path, *segment);
                        FileSegment::complete(
                            FileSegmentPtr(segment),
                            /*allow_background_download=*/false,
                            /*force_shrink_to_downloaded_size=*/false);
                    }
                }
            }
            catch (...)
            {
                /// Ok: the exception is saved and asserted on after all threads join.
                record_exception();
            }
        }
    };

    /// `resizer_actual_settings` is the authoritative copy: `applySettingsIfPossible` throws unless
    /// the current limits passed in match the cache's real limits, and only the resizer changes them.
    DB::FileCacheSettings resizer_actual_settings = settings;
    auto resizer = [&]
    {
        DB::ThreadStatus resizer_thread_status;
        size_t toggle = 0;
        while (!stop_resizer.load(std::memory_order_relaxed))
        {
            try
            {
                DB::FileCacheSettings new_settings = resizer_actual_settings;
                new_settings[FileCacheSetting::max_size] = (toggle % 2 == 0) ? max_size_small : max_size_large;
                ++toggle;
                cache->applySettingsIfPossible(new_settings, resizer_actual_settings);
            }
            catch (...)
            {
                /// Ok: the exception is saved and asserted on after all threads join.
                record_exception();
            }
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(num_reservers);
    for (size_t i = 0; i < num_reservers; ++i)
        threads.emplace_back(reserver, i, rng());
    std::thread resizer_thread(resizer);

    for (auto & t : threads)
        t.join();
    stop_resizer.store(true, std::memory_order_relaxed);
    resizer_thread.join();

    /// A final deterministic shrink (no concurrency) must bring usage within the smaller limit -
    /// resize must still evict correctly after the storm. Reuses `resizer_actual_settings`.
    {
        DB::FileCacheSettings final_settings = resizer_actual_settings;
        final_settings[FileCacheSetting::max_size] = max_size_small;
        ASSERT_NO_THROW(cache->applySettingsIfPossible(final_settings, resizer_actual_settings));
        ASSERT_EQ(resizer_actual_settings[FileCacheSetting::max_size].value, max_size_small);
    }

    ASSERT_LE(cache->getUsedCacheSize(), static_cast<size_t>(max_size_small));
    ASSERT_LE(cache->getFileSegmentsNum(), static_cast<size_t>(max_elements));
    ASSERT_NO_THROW(cache->dumpQueue());

    if (exceptions_caught.load() != 0u)
        std::cerr << "First exception caught (of " << exceptions_caught.load() << "): "
                  << first_exception_message << std::endl;
    ASSERT_EQ(exceptions_caught.load(), 0u);

    /// Destroy the cache before removing the directory: `~FileCache` runs `assertCacheCorrectness`
    /// (debug/sanitizer builds), which stats the cached files.
    cache.reset();
    if (fs::exists(cache_path))
        fs::remove_all(cache_path);
}

TEST_F(FileCacheTest, SLRUPromotePartiallyDownloadedConcurrent)
{
    /// Stress SLRU promotion of partially downloaded segments: writers leave segments partially
    /// downloaded, promoters hit them (moving them to the protected queue), continuers download
    /// more of them (growth in the protected queue), and a churn thread keeps the protected queue
    /// full (downgrades and evictions). All threads share one key, so they race on the same segments.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const std::string cache_path = caches_dir / "cache_slru_promote_partial_concurrent" / "";
    if (fs::exists(cache_path))
        fs::remove_all(cache_path);
    fs::create_directories(cache_path);

    constexpr size_t max_size = 256;
    constexpr size_t max_elements = 24;
    constexpr size_t segment_size = 16;
    constexpr size_t num_offsets = 32;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_path;
    settings[FileCacheSetting::max_size] = max_size;
    settings[FileCacheSetting::max_elements] = max_elements;
    /// Alignment equal to the segment size, so a released partially downloaded segment is not shrunk.
    settings[FileCacheSetting::max_file_segment_size] = segment_size;
    settings[FileCacheSetting::boundary_alignment] = segment_size;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    /// Only the continuer threads complete partially downloaded segments.
    settings[FileCacheSetting::background_download_threads] = 0;

    auto cache = std::make_shared<DB::FileCache>("slru_promote_partial_concurrent", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = -1;
    const auto shared_key = DB::FileCacheKey::fromPath("slru_promote_partial_shared");
    const auto churn_key = DB::FileCacheKey::fromPath("slru_promote_partial_churn");

    std::atomic<size_t> exceptions_caught{0};
    std::mutex first_exception_mutex;
    std::string first_exception_message;
    auto record_exception = [&]
    {
        exceptions_caught.fetch_add(1, std::memory_order_relaxed);
        std::lock_guard lock(first_exception_mutex);
        if (first_exception_message.empty())
            first_exception_message = getCurrentExceptionMessage(true);
    };

    std::atomic<size_t> promoted_partial{0};
    std::atomic<size_t> grew_in_protected{0};
    const auto promoted_before = ProfileEvents::global_counters[ProfileEvents::FilesystemCachePromotedFileSegments];
    const auto downgraded_before = ProfileEvents::global_counters[ProfileEvents::FilesystemCacheDowngradedFileSegments];

    /// A failed reservation is normal under eviction pressure: the caller stops writing.
    auto reserve_and_write = [](FileSegment & segment, size_t size)
    {
        std::string failure_reason;
        if (!segment.reserve(size, 1000, failure_reason))
            return false;
        std::string data(size, '0');
        segment.write(data.data(), size, segment.getCurrentWriteOffset());
        return true;
    };

    auto complete_segment = [](const FileSegmentPtr & segment)
    {
        FileSegment::complete(
            FileSegmentPtr(segment),
            /*allow_background_download=*/false,
            /*force_shrink_to_downloaded_size=*/false);
    };

    constexpr size_t iterations = 3000;

    auto run = [&](UInt64 seed, auto && iteration)
    {
        DB::ThreadStatus worker_thread_status;
        pcg64 local_rng(seed);
        for (size_t iter = 0; iter < iterations; ++iter)
        {
            try
            {
                iteration(local_rng);
            }
            catch (...)
            {
                /// Ok: the exception is saved and asserted on after all threads join.
                record_exception();
            }
        }
    };

    auto get_shared_segment = [&](pcg64 & local_rng)
    {
        const size_t offset = (local_rng() % num_offsets) * segment_size;
        return cache->getOrSet(shared_key, offset, segment_size, file_size, {}, 0, user);
    };

    /// Downloads a prefix of a new segment and leaves it partially downloaded.
    auto partial_writer = [&](pcg64 & local_rng)
    {
        auto holder = get_shared_segment(local_rng);
        auto segment = holder->getSingleFileSegment();
        if (segment->state() == State::EMPTY && segment->getOrSetDownloader() == FileSegment::getCallerId())
        {
            reserve_and_write(*segment, 1 + local_rng() % (segment_size - 2));
            complete_segment(segment);
        }
    };

    /// Not `FileSegment::getInfo`: `getOrSet` can return a detached copy of an evicting segment.
    auto queue_type = [](const FileSegment & segment)
    {
        auto iterator = segment.getQueueIterator();
        return iterator ? iterator->getNestedOrThis()->getType() : IFileCachePriority::QueueEntryType::None;
    };

    auto promoter = [&](pcg64 & local_rng)
    {
        auto holder = get_shared_segment(local_rng);
        auto segment = holder->getSingleFileSegment();
        const auto state_before = segment->state();
        const auto queue_type_before = queue_type(*segment);
        segment->increasePriority();
        if (state_before == State::PARTIALLY_DOWNLOADED
            && queue_type_before == IFileCachePriority::QueueEntryType::SLRU_Probationary
            && queue_type(*segment) == IFileCachePriority::QueueEntryType::SLRU_Protected)
            promoted_partial.fetch_add(1, std::memory_order_relaxed);
    };

    /// Downloads the rest of a partially downloaded segment in small steps.
    auto continuer = [&](pcg64 & local_rng)
    {
        auto holder = get_shared_segment(local_rng);
        auto segment = holder->getSingleFileSegment();
        if (segment->state() == State::PARTIALLY_DOWNLOADED && segment->getOrSetDownloader() == FileSegment::getCallerId())
        {
            while (segment->getDownloadedSize() < segment_size)
            {
                const bool is_protected = queue_type(*segment) == IFileCachePriority::QueueEntryType::SLRU_Protected;
                if (!reserve_and_write(*segment, std::min<size_t>(4, segment_size - segment->getDownloadedSize())))
                    break;
                if (is_protected)
                    grew_in_protected.fetch_add(1, std::memory_order_relaxed);
            }
            complete_segment(segment);
        }
    };

    /// Downloads and promotes complete segments of another key, so that the protected queue stays full.
    auto churn = [&](pcg64 & local_rng)
    {
        const size_t offset = (local_rng() % num_offsets) * segment_size;
        auto holder = cache->getOrSet(churn_key, offset, segment_size, file_size, {}, 0, user);
        auto segment = holder->getSingleFileSegment();
        if (segment->state() == State::EMPTY && segment->getOrSetDownloader() == FileSegment::getCallerId())
        {
            reserve_and_write(*segment, segment_size);
            complete_segment(segment);
        }
        segment->increasePriority();
    };

    std::vector<std::thread> threads;
    for (size_t i = 0; i < 2; ++i)
    {
        threads.emplace_back(run, rng(), partial_writer);
        threads.emplace_back(run, rng(), promoter);
        threads.emplace_back(run, rng(), continuer);
    }
    threads.emplace_back(run, rng(), churn);
    for (auto & t : threads)
        t.join();

    if (exceptions_caught.load() != 0u)
        std::cerr << "First exception caught (of " << exceptions_caught.load() << "): "
                  << first_exception_message << std::endl;
    ASSERT_EQ(exceptions_caught.load(), 0u);

    ASSERT_LE(cache->getUsedCacheSize(), max_size);
    ASSERT_LE(cache->getFileSegmentsNum(), max_elements);
    ASSERT_NO_THROW(cache->dumpQueue());
    /// Runs `assertCacheCorrectness`, which also checks the size limits of both SLRU queues.
    ASSERT_NO_THROW(cache->getFileSegmentInfos(user.user_id));

    /// The new paths ran: partially downloaded segments were promoted and then grew in the protected queue.
    ASSERT_GT(promoted_partial.load(), 0u);
    ASSERT_GT(grew_in_protected.load(), 0u);
    ASSERT_GT(ProfileEvents::global_counters[ProfileEvents::FilesystemCachePromotedFileSegments], promoted_before);
    ASSERT_GT(ProfileEvents::global_counters[ProfileEvents::FilesystemCacheDowngradedFileSegments], downgraded_before);

    /// Destroy the cache before removing the directory: `~FileCache` runs `assertCacheCorrectness`
    /// (debug/sanitizer builds), which stats the cached files.
    cache.reset();
    if (fs::exists(cache_path))
        fs::remove_all(cache_path);
}

TEST_F(FileCacheTest, SLRUFreeSpaceKeepingProtectedOnly)
{
    /// Regression test for https://github.com/ClickHouse/ClickHouse/issues/104307
    ///
    /// `SLRUFileCachePriority::collectEvictionInfo` is invoked from
    /// `FileCache::freeSpaceRatioKeepingThreadFunc` (driven by the
    /// `keep_free_space_size(elements)_ratio` features) with `is_total_space_cleanup=true`.
    /// With a high enough free-space target the function used to `chassert` that we
    /// evict at least one element/byte from the probationary queue. This is wrong when
    /// entries have all been promoted to the protected queue and the probationary queue
    /// is empty: the function must still be able to evict from the protected queue.
    /// Without the fix, the assertion aborts the server in debug/sanitizer builds and
    /// throws a `LOGICAL_ERROR` in release.
    ///
    /// We exercise `SLRUFileCachePriority::collectEvictionInfo` directly rather than
    /// going through `FileCache::freeSpaceRatioKeepingThreadFunc` to avoid the timing
    /// race with the asynchronous background eviction task that `FileCache` schedules
    /// when `keep_free_space_*_ratio` is set: that task evicts entries between the
    /// populate and assert steps, especially on slow builds (e.g. coverage), which
    /// makes the higher-level test inherently flaky. The unit-level test below
    /// reproduces the exact bug condition deterministically and on every build flavor.

    ServerUUID::setRandomForUnitTests();

    /// Match the parameters of the original repro: 30 bytes / 6 elements with
    /// slru_size_ratio = 0.5 yields protected = 15 bytes / 3 elements and probationary
    /// = 15 bytes / 3 elements.
    const size_t max_size = 30;
    const size_t max_elements = 6;
    const double slru_size_ratio = 0.5;
    SLRUFileCachePriority priority(IFileCachePriority::QueueType::Main, max_size, max_elements, slru_size_ratio, "test_104307");

    const std::string cache_path = caches_dir / "test_slru_104307";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path,
                                 /* background_download_queue_size_limit */0,
                                 /* background_download_threads */0,
                                 /* write_cache_per_user_directory */false,
                                 /* use_real_disk_size */false,
                                 /* background_cleanup_threads */1,
                                 /* background_cleanup_elements_per_thread */1);

    const auto key = DB::FileCacheKey::fromPath("104307_protected_only_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    /// Add 3 entries of 5 bytes each (15 bytes total) directly to the protected queue,
    /// leaving probationary empty. This is the precondition that used to trigger the
    /// chassert in `collectEvictionInfo`.
    {
        auto state_lock = state_guard.lock();
        auto lock = priority.getPriorityGuardForTests().writeLock();
        priority.addForRestore(key_metadata, /* offset */0, /* size */5,
                               IFileCachePriority::QueueEntryType::SLRU_Protected,
                               lock, &state_lock);
        priority.addForRestore(key_metadata, /* offset */5, /* size */5,
                               IFileCachePriority::QueueEntryType::SLRU_Protected,
                               lock, &state_lock);
        priority.addForRestore(key_metadata, /* offset */10, /* size */5,
                               IFileCachePriority::QueueEntryType::SLRU_Protected,
                               lock, &state_lock);
    }

    /// Verify the precondition: 3 entries / 15 bytes total, all in protected,
    /// probationary empty. The total counters alone would still pass if entries
    /// leaked into probationary, so we also assert per-queue contents explicitly --
    /// the empty-probationary assertion is what proves the regression precondition.
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getSize(state_guard.lock()), 15);
    ASSERT_EQ(priority.getProtectedElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getProtectedSize(state_guard.lock()), 15);
    ASSERT_EQ(priority.getProbationaryElementsCount(state_guard.lock()), 0);
    ASSERT_EQ(priority.getProbationarySize(state_guard.lock()), 0);

    /// Call `collectEvictionInfo` with `is_total_space_cleanup=true` and a request
    /// covering everything currently in the cache. This is what the background thread
    /// invokes when `desired_size`/`desired_elements_num` is below the current usage
    /// (i.e. `keep_free_space_size(elements)_ratio` is set high enough to drain the cache).
    ///
    /// Without the fix, this aborts via the chassert in debug/sanitizer builds.
    /// With the fix, the function routes the full request to the protected queue
    /// (since probationary is empty) and returns a valid eviction info.
    EvictionInfoPtr eviction_info;
    ASSERT_NO_THROW({
        eviction_info = priority.collectEvictionInfo(
            /* size */15,
            /* elements */3,
            /* reservee */nullptr,
            /* is_total_space_cleanup */true,
            origin,
            state_guard.lock());
    });

    ASSERT_NE(eviction_info, nullptr);
    ASSERT_TRUE(eviction_info->requiresEviction());
}

TEST_F(FileCacheTest, FileCacheGetOrSet)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 30;
    settings[FileCacheSetting::max_elements] = 5;
    settings[FileCacheSetting::max_file_segment_size] = 25;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;

    const auto & user = FileCache::getCommonOrigin();
    const auto key = DB::FileCacheKey::fromPath("key1");

    auto cache = DB::FileCache("1", settings);
    cache.initialize();

    {
        auto holder = cache.getOrSet(key, 0, 20, /* file_size */25, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder, { Range(0, 24) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 20, /* file_size */25, {}, 0, user, /* boundary_alignment */22);
        assertEqual(holder, { Range(0, 21) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 20, /* file_size */25, {}, 0, user, /* boundary_alignment */3);
        assertEqual(holder, { Range(0, 20) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 20, /* file_size */25, {}, 0, user, /* boundary_alignment */5);
        assertEqual(holder, { Range(0, 19) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 20, /* file_size */25, {}, 0, user, /* boundary_alignment */1);
        assertEqual(holder, { Range(0, 19) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 22, /* file_size */25, {}, 0, user, /* boundary_alignment */7);
        assertEqual(holder, { Range(0, 24) }, { State::EMPTY });

        auto holder2 = cache.getOrSet(key, 0, 26, /* file_size */27, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder2, { Range(0, 24), Range(25, 26) }, { State::EMPTY, State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 22, /* file_size */25, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder, { Range(0, 24) }, { State::EMPTY });

        auto holder2 = cache.getOrSet(key, 0, 19, /* file_size */27, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder2, { Range(0, 24) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 25, /* file_size */26, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder, { Range(0, 24) }, { State::EMPTY });
    }
    {
        auto holder = cache.getOrSet(key, 0, 25, /* file_size */20, {}, 0, user, /* boundary_alignment */30);
        assertEqual(holder, { Range(0, 19) }, { State::EMPTY });
    }
}

TEST_F(FileCacheTest, GetOrSetSplitIntoCells)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 1_GiB;
    settings[FileCacheSetting::max_elements] = 100;
    settings[FileCacheSetting::max_file_segment_size] = 32_MiB;
    settings[FileCacheSetting::boundary_alignment] = 1_MiB;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;

    const auto & origin = FileCache::getCommonOrigin();
    const size_t file_size = 10_MiB;

    auto cache = DB::FileCache("split_into_cells", settings);
    cache.initialize();

    {
        /// A hole that starts off the grid ends at the next cell line (cell = 4 MiB over the 1 MiB alignment).
        const auto key = DB::FileCacheKey::fromPath("key1");
        auto first = cache.getOrSet(key, 0, 100, file_size, {}, 0, origin, /* boundary_alignment */0);
        assertEqual(first, { Range(0, 99) }, { State::EMPTY });

        auto holder = cache.getOrSet(key, 0, file_size, file_size, {}, 0, origin, std::nullopt, /* split_into_cells */true);
        assertEqual(
            holder,
            { Range(0, 99), Range(100, 4_MiB - 1), Range(4_MiB, 8_MiB - 1), Range(8_MiB, file_size - 1) },
            { State::EMPTY, State::EMPTY, State::EMPTY, State::EMPTY });
    }
    {
        const auto key = DB::FileCacheKey::fromPath("key2");
        auto holder = cache.getOrSet(key, 0, file_size, file_size, {}, 0, origin, std::nullopt, /* split_into_cells */true);
        assertEqual(
            holder,
            { Range(0, 4_MiB - 1), Range(4_MiB, 8_MiB - 1), Range(8_MiB, file_size - 1) },
            { State::EMPTY, State::EMPTY, State::EMPTY });
    }
    {
        const auto key = DB::FileCacheKey::fromPath("key3");
        auto first = cache.getOrSet(key, 0, 100, file_size, {}, 0, origin, /* boundary_alignment */0);
        assertEqual(first, { Range(0, 99) }, { State::EMPTY });

        auto holder = cache.getOrSet(key, 0, file_size, file_size, {}, 0, origin);
        assertEqual(holder, { Range(0, 99), Range(100, file_size - 1) }, { State::EMPTY, State::EMPTY });
    }
    {
        /// An alignment of at least 4 MiB is the cell itself.
        const auto key = DB::FileCacheKey::fromPath("key4");
        auto holder = cache.getOrSet(key, 0, file_size, file_size, {}, 0, origin, 8_MiB, /* split_into_cells */true);
        assertEqual(holder, { Range(0, 8_MiB - 1), Range(8_MiB, file_size - 1) }, { State::EMPTY, State::EMPTY });
    }
}

TEST_F(FileCacheTest, ContinueEvictionPos)
{
    ServerUUID::setRandomForUnitTests();

    size_t max_size = 50;
    size_t max_elements = 3;

    /// In production every file segment in a cache has its `FileCache`. The test uses its own queue and metadata below,
    /// so this cache only gives the file segments one.
    FileCacheSettings file_cache_settings;
    file_cache_settings[FileCacheSetting::max_size] = max_size;
    file_cache_settings[FileCacheSetting::max_elements] = max_elements;
    file_cache_settings[FileCacheSetting::path] = caches_dir / "test_eviction_pos_file_cache";
    file_cache_settings[FileCacheSetting::load_metadata_asynchronously] = false;
    file_cache_settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    FileCache file_cache("test_eviction_pos", file_cache_settings);
    file_cache.initialize();

    LRUFileCachePriority priority(IFileCachePriority::QueueType::Main, max_size, max_elements);

    std::string cache_path = std::filesystem::path(caches_dir) / "test_eviction_pos";
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    auto key = DB::FileCacheKey::fromPath("evict_key");
    auto origin = FileCache::getCommonOrigin();

    CacheStateGuard state_guard;
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    auto add_file_segment = [&](size_t offset, size_t size)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            it = priority.add(key_metadata, offset, size, &state_lock);
        }
        auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, origin);

        if (std::filesystem::exists(path))
            std::filesystem::remove(path);

        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        std::string data(size, '0');
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(data, wb);
        wb.finalize();

        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED,
            CreateFileSegmentSettings{}, false, &file_cache, key_metadata, it);

        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));

        return it;
    };

    auto it1 = add_file_segment(0, 10);
    auto it2 = add_file_segment(10, 10);

    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 2);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 2); /// queue.end()

    FileCacheReserveStat stat;
    auto evicted = std::make_unique<EvictionCandidates>(IFileCachePriority::OnEvictCallback{});

    auto eviction_info = priority.collectEvictionInfo(10, 1, nullptr, false, origin, state_guard.lock());
    priority.collectCandidatesForEviction(*eviction_info, stat, *evicted, nullptr, IFileCachePriority::EvictionCursor::Reserve, 0, false, origin, state_guard);
    eviction_info.reset();

    ASSERT_EQ(evicted->size(), 0); /// Nothing is evicted.
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 2);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 2); /// queue.end()

    auto it3 = add_file_segment(20, 10);

    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 3); /// queue.end()

    evicted = std::make_unique<EvictionCandidates>(IFileCachePriority::OnEvictCallback{});
    stat = {};
    eviction_info = priority.collectEvictionInfo(10, 1, nullptr, false, origin, state_guard.lock());
    priority.collectCandidatesForEviction(*eviction_info, stat, *evicted, nullptr, IFileCachePriority::EvictionCursor::Reserve, 0, false, origin, state_guard);

    ASSERT_EQ(evicted->size(), 1);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 0); /// queue.begin()

    {
        evicted->evict();
        evicted->afterEvictState(state_guard.lock());
        evicted->afterEvictWrite();
        evicted.reset();
    }
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 2);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 0); /// still queue.begin(), but it2

    auto get_file_segment = [&](size_t offset)
    {
        return LockedKey(key_metadata).getByOffset(offset)->file_segment;
    };

    /// Make fs2 (it2) non-evictable.
    auto fs2 = get_file_segment(10);
    ASSERT_EQ(it2->getEntry()->offset, fs2->offset());
    /// Make fs3 (it3) non-evictable.
    auto fs3 = get_file_segment(20);
    ASSERT_EQ(it3->getEntry()->offset, fs3->offset());

    auto it4 = add_file_segment(30, 10);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 0);

    evicted = std::make_unique<EvictionCandidates>(IFileCachePriority::OnEvictCallback{});
    stat = {};
    eviction_info = priority.collectEvictionInfo(10, 1, nullptr, false, origin, state_guard.lock());
    priority.collectCandidatesForEviction(*eviction_info, stat, *evicted, nullptr, IFileCachePriority::EvictionCursor::Reserve, 0, false, origin, state_guard);

    ASSERT_EQ(evicted->size(), 1);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 3);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 3); /// 3 and not 2, because 1 entry is invalidated.

    fs2.reset();
    fs3.reset();

    priority.resetEvictionPos(IFileCachePriority::EvictionCursor::Reserve);
    ASSERT_EQ(priority.getEvictionPosCount(IFileCachePriority::EvictionCursor::Reserve), 0); /// queue.begin()
}

TEST_F(FileCacheTest, MoveEvictionPos)
{
    ServerUUID::setRandomForUnitTests();

    /// Two independent LRU queues, modelling SLRU's protected/probationary sub-queues
    /// between which `LRUFileCachePriority::move` transfers entries.
    LRUFileCachePriority src(IFileCachePriority::QueueType::Main, /* max_size */100, /* max_elements */10, "src");
    LRUFileCachePriority dst(IFileCachePriority::QueueType::Main, /* max_size */100, /* max_elements */10, "dst");

    std::string cache_path = std::filesystem::path(caches_dir) / "test_move_eviction_pos";
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    auto key = DB::FileCacheKey::fromPath("move_key");
    auto origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    /// Both queues must share one structural guard:
    /// `LRUFileCachePriority::move` splices both lists under a single write lock.
    auto & cache_guard = src.getPriorityGuard();
    dst.setPriorityGuard(cache_guard);

    using Entry = IFileCachePriority::Entry;
    auto add_to_src = [&](size_t offset, size_t size)
    {
        auto write_lock = cache_guard.writeLock();
        auto state_lock = state_guard.lock();
        return src.add(std::make_shared<Entry>(key, offset, size, key_metadata), write_lock, &state_lock);
    };

    /// src queue: [offset 0, offset 10, offset 20].
    add_to_src(0, 10);
    auto it_middle = add_to_src(10, 10);
    add_to_src(20, 10);

    /// Point `src`'s eviction position at the middle entry - the one we are about to move out.
    {
        auto read_lock = cache_guard.readLock();
        src.setEvictionPos(IFileCachePriority::EvictionCursor::Reserve, it_middle.get(), read_lock);
    }
    ASSERT_EQ((*src.getEvictionPos(IFileCachePriority::EvictionCursor::Reserve, cache_guard.readLock()))->offset, 10u);

    /// Move the middle entry out of `src` into `dst` (as an SLRU upgrade/downgrade would).
    /// `move` is called on the destination queue; `src` is the source.
    {
        auto write_lock = cache_guard.writeLock();
        auto state_lock = state_guard.lock();
        dst.move(it_middle, src, write_lock, state_lock);
    }

    /// The moved node was spliced out of src, so src's eviction position must advance to the
    /// next surviving src entry (offset 20). Before the fix it kept pointing at the moved node,
    /// which now lives in `dst` (offset 10) — a dangling cross-queue eviction position.
    ASSERT_EQ((*src.getEvictionPos(IFileCachePriority::EvictionCursor::Reserve, cache_guard.readLock()))->offset, 20u);
}

TEST_F(FileCacheTest, LoadMetadataParallelism)
{
    /// Test that loading cache metadata with different numbers of threads produces
    /// correct results. We build a complex structure — many keys spread across
    /// different 3-char prefix directories, each with multiple segments at
    /// non-overlapping offsets — and then reload it with 1, 3, and 32 threads.

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_keys = 50;
    const size_t segments_per_key = 3;
    const size_t segment_size = 50;
    const size_t file_size = segments_per_key * segment_size;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = num_keys * segments_per_key * segment_size * 2;
    settings[FileCacheSetting::max_elements] = num_keys * segments_per_key * 2;
    settings[FileCacheSetting::max_file_segment_size] = segment_size;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::load_metadata_threads] = 1;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    /// Use diverse paths so keys hash to many different 3-char prefix directories,
    /// exercising parallel listing across multiple prefix dirs.
    std::vector<FileCacheKey> keys;
    keys.reserve(num_keys);
    for (size_t i = 0; i < num_keys; ++i)
        keys.push_back(FileCacheKey::fromPath("test/dir/subdir_" + std::to_string(i * 7) + "/file_" + std::to_string(i)));

    const auto & user = FileCache::getCommonOrigin();

    /// Phase 1: populate cache with the full key/segment structure and download everything.
    {
        auto cache = DB::FileCache("LoadMetadataParallelism_init", settings);
        cache.initialize();

        for (size_t k = 0; k < num_keys; ++k)
        {
            for (size_t s = 0; s < segments_per_key; ++s)
            {
                auto holder = cache.getOrSet(keys[k], s * segment_size, segment_size, file_size, {}, 0, user);
                ASSERT_EQ(holder->size(), 1);
                download(*holder->begin());
            }
        }
    }

    /// Phase 2: reload with different thread counts and verify all segments are intact.
    for (UInt64 thread_count : {1u, 3u, 32u})
    {
        const UInt64 expected_listing = std::max(UInt64(1), thread_count / 2);
        const UInt64 expected_loading = thread_count - expected_listing;

        settings[FileCacheSetting::load_metadata_threads] = thread_count;

        testing::internal::CaptureStderr();
        auto cache = DB::FileCache("LoadMetadataParallelism_" + std::to_string(thread_count), settings);
        cache.initialize();
        const auto log_output = testing::internal::GetCapturedStderr();

        const auto expected_log = fmt::format(
            "using {} listing thread(s) and {} loading thread(s)",
            expected_listing, expected_loading);
        ASSERT_NE(log_output.find(expected_log), std::string::npos)
            << "Expected log message not found for load_metadata_threads=" << thread_count
            << "\nExpected substring: " << expected_log;

        size_t total_loaded = 0;
        for (size_t k = 0; k < num_keys; ++k)
        {
            auto infos = cache.getFileSegmentInfos(keys[k], user.user_id);
            ASSERT_EQ(infos.size(), segments_per_key)
                << "key_index=" << k << " load_metadata_threads=" << thread_count;

            std::sort(infos.begin(), infos.end(), [](const auto & a, const auto & b)
            {
                return a.range_left < b.range_left;
            });

            for (size_t s = 0; s < segments_per_key; ++s)
            {
                ASSERT_EQ(infos[s].state, State::DOWNLOADED)
                    << "key_index=" << k << " segment=" << s << " load_metadata_threads=" << thread_count;
                ASSERT_EQ(infos[s].range_left, s * segment_size);
                ASSERT_EQ(infos[s].range_right, (s + 1) * segment_size - 1);
            }
            total_loaded += infos.size();
        }

        ASSERT_EQ(total_loaded, num_keys * segments_per_key)
            << "load_metadata_threads=" << thread_count;
    }
}

TEST_F(FileCacheTest, PartiallyDownloadedDynamicResizeAssertion)
{
    /// Regression: dynamic resize temporarily clears the queue iterator before
    /// evicting a `PARTIALLY_DOWNLOADED` segment. The invariant must allow that
    /// delayed-removal state.

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse></clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("partial_dl_dynamic_resize");
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 16;
    settings[FileCacheSetting::max_elements] = 4;
    settings[FileCacheSetting::max_file_segment_size] = 8;
    settings[FileCacheSetting::boundary_alignment] = 8;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    settings[FileCacheSetting::allow_dynamic_cache_resize] = true;

    auto cache = std::make_shared<DB::FileCache>("partial_dl_resize", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = DB::FileCacheKey::fromPath("partial_dl_resize_key");

    /// Segment 1: `PARTIALLY_DOWNLOADED` with reserved size 8 and downloaded size 3.
    {
        auto holder = cache->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
        ASSERT_EQ(holder->size(), 1u);
        auto seg = *holder->begin();
        ASSERT_EQ(seg->state(), State::EMPTY);

        ASSERT_EQ(seg->getOrSetDownloader(), FileSegment::getCallerId());
        ASSERT_EQ(seg->state(), State::DOWNLOADING);

        std::string failure_reason;
        ASSERT_TRUE(seg->reserve(/*size_to_reserve=*/8, /*lock_wait_timeout_milliseconds=*/1000, failure_reason));

        /// `seg->write` expects the key directory to exist, as in `download`.
        auto key_str = key.toString();
        auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) / key_str;
        if (!fs::exists(subdir))
            fs::create_directories(subdir);
        std::string data(3, 'a');
        seg->write(data.data(), data.size(), seg->getCurrentWriteOffset());

        FileSegment::complete(
            FileSegmentPtr(seg),
            /*allow_background_download=*/false,
            /*force_shrink_to_downloaded_size=*/false);

        ASSERT_EQ(seg->state(), State::PARTIALLY_DOWNLOADED)
            << "Test setup did not produce a PARTIALLY_DOWNLOADED segment; "
               "got: " << FileSegment::stateToString(seg->state());
        ASSERT_EQ(seg->getReservedSize(), 8u);
        ASSERT_EQ(seg->getDownloadedSize(), 3u);
    }

    /// Segment 2: a `DOWNLOADED` segment to make resize evict real entries.
    {
        auto holder = cache->getOrSet(key, 8, 8, /*file_size=*/16, {}, 0, user);
        ASSERT_EQ(holder->size(), 1u);
        auto seg = *holder->begin();
        ASSERT_EQ(seg->state(), State::EMPTY);
        download(seg, /*complete=*/true);
        ASSERT_EQ(seg->state(), State::DOWNLOADED);
    }

    /// Sanity: the partial segment is still in `PARTIALLY_DOWNLOADED`.
    {
        auto infos = cache->getFileSegmentInfos(key, user.user_id);
        ASSERT_EQ(infos.size(), 2u);
        bool found_partial = false;
        for (const auto & info : infos)
        {
            if (info.range_left == 0 && info.range_right == 7)
            {
                ASSERT_EQ(info.state, State::PARTIALLY_DOWNLOADED);
                ASSERT_EQ(info.downloaded_size, 3u);
                found_partial = true;
            }
        }
        ASSERT_TRUE(found_partial);
    }

    /// Trigger resize while the partial segment is in delayed-removal state.
    DB::FileCacheSettings new_settings = settings;
    new_settings[FileCacheSetting::max_size] = 4;
    DB::FileCacheSettings actual_settings = settings;

    ASSERT_NO_THROW(cache->applySettingsIfPossible(new_settings, actual_settings));

    ASSERT_LE(cache->getUsedCacheSize(), 4u);
}

TEST_F(FileCacheTest, FailedEvictionRestorePreservesInvariants)
{
    /// Regression: failed eviction must restore queue entries with reserved size
    /// and clear delayed-removal state on the segment.

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse></clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("failed_eviction_restore");
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 16;
    settings[FileCacheSetting::max_elements] = 4;
    settings[FileCacheSetting::max_file_segment_size] = 8;
    settings[FileCacheSetting::boundary_alignment] = 8;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    settings[FileCacheSetting::allow_dynamic_cache_resize] = true;

    auto cache = std::make_shared<DB::FileCache>("failed_eviction_restore", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = DB::FileCacheKey::fromPath("failed_eviction_restore_key");

    /// `PARTIALLY_DOWNLOADED` segment, reserved size 8 and downloaded size 3.
    {
        auto holder = cache->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
        auto seg = *holder->begin();
        ASSERT_EQ(seg->getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        ASSERT_TRUE(seg->reserve(/*size_to_reserve=*/8, /*lock_wait_timeout_milliseconds=*/1000, failure_reason));

        auto key_str = key.toString();
        auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) / key_str;
        if (!fs::exists(subdir))
            fs::create_directories(subdir);
        std::string data(3, 'a');
        seg->write(data.data(), data.size(), seg->getCurrentWriteOffset());

        FileSegment::complete(FileSegmentPtr(seg), false, false);
        ASSERT_EQ(seg->state(), State::PARTIALLY_DOWNLOADED);
        /// The holder is still alive, so the segment is not shrunk yet and keeps its full
        /// reservation; the reserve-ahead surplus (8 reserved vs 3 downloaded) is reclaimed
        /// once the holder below is destroyed and the last-holder completion shrinks it.
        ASSERT_EQ(seg->getReservedSize(), 8u);
        ASSERT_EQ(seg->getDownloadedSize(), 3u);
    }

    /// Second segment to keep the cache full and force eviction during resize.
    {
        auto holder = cache->getOrSet(key, 8, 8, /*file_size=*/16, {}, 0, user);
        auto seg = *holder->begin();
        download(seg, /*complete=*/true);
        ASSERT_EQ(seg->state(), State::DOWNLOADED);
    }

    /// seg1's surplus was reclaimed when its holder was released (3 reserved) and seg2 is
    /// fully downloaded (8 reserved).
    ASSERT_EQ(cache->getUsedCacheSize(), 11u);
    ASSERT_EQ(cache->getFileSegmentsNum(), 2u);

    /// Force the failed-eviction restore loop to run.
    {
        DB::FailPointInjection::enableFailPoint("file_cache_dynamic_resize_fail_to_evict");
        SCOPE_EXIT({
            DB::FailPointInjection::disableFailPoint("file_cache_dynamic_resize_fail_to_evict");
        });

        /// Trigger resize. The restore path must keep the total queue size at 11.
        DB::FileCacheSettings new_settings = settings;
        new_settings[FileCacheSetting::max_size] = 4;
        DB::FileCacheSettings actual_settings = settings;

        ASSERT_NO_THROW(cache->applySettingsIfPossible(new_settings, actual_settings));

        /// Failed eviction reverts limits to the previous value.
        ASSERT_EQ(actual_settings[FileCacheSetting::max_size].value, 16u);

        /// Release-visible check for restored reserved-size accounting.
        ASSERT_EQ(cache->getUsedCacheSize(), 11u);
        ASSERT_EQ(cache->getFileSegmentsNum(), 2u);

        /// All segments must still be reachable from the priority queue.
        {
            auto infos = cache->getFileSegmentInfos(key, user.user_id);
            ASSERT_EQ(infos.size(), 2u);
            for (const auto & info : infos)
                ASSERT_NE(info.queue_entry_type, IFileCachePriority::QueueEntryType::None);
        }
    }

    /// A second resize verifies delayed-removal state was cleared.
    {
        DB::FileCacheSettings second_new_settings = settings;
        second_new_settings[FileCacheSetting::max_size] = 4;
        DB::FileCacheSettings second_actual = settings;

        ASSERT_NO_THROW(cache->applySettingsIfPossible(second_new_settings, second_actual));
        ASSERT_LE(cache->getUsedCacheSize(), 4u);
    }
}

TEST_F(FileCacheTest, DynamicResizeEvictsManyFileSegmentsOfOneKey)
{
    /// More candidates of one key than `EvictionCandidates::evict` handles per key lock hold.
    const size_t file_segments_num = 1500;
    const size_t file_segments_num_after_resize = 10;

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse></clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("resize_evicts_many_file_segments");
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = file_segments_num;
    settings[FileCacheSetting::max_elements] = file_segments_num;
    settings[FileCacheSetting::max_file_segment_size] = 1;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    settings[FileCacheSetting::allow_dynamic_cache_resize] = true;

    auto cache = std::make_shared<DB::FileCache>("resize_evicts_many_file_segments", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = DB::FileCacheKey::fromPath("resize_evicts_many_file_segments_key");

    {
        auto holder = cache->getOrSet(key, 0, file_segments_num, /*file_size=*/file_segments_num, {}, 0, user);
        ASSERT_EQ(holder->size(), file_segments_num);
        download(holder);
    }
    ASSERT_EQ(cache->getFileSegmentsNum(), file_segments_num);

    DB::FileCacheSettings new_settings = settings;
    new_settings[FileCacheSetting::max_size] = file_segments_num_after_resize;
    new_settings[FileCacheSetting::max_elements] = file_segments_num_after_resize;
    DB::FileCacheSettings actual_settings = settings;

    ASSERT_NO_THROW(cache->applySettingsIfPossible(new_settings, actual_settings));
    ASSERT_EQ(actual_settings[FileCacheSetting::max_elements].value, file_segments_num_after_resize);

    const auto infos = cache->getFileSegmentInfos(key, user.user_id);
    ASSERT_EQ(infos.size(), file_segments_num_after_resize);

    /// Exactly the files of the remaining file segments are left on disk.
    const auto key_str = key.toString();
    const auto key_directory = fs::path(cache_base_path) / key_str.substr(0, 3) / key_str;
    ASSERT_EQ(std::distance(fs::directory_iterator(key_directory), fs::directory_iterator{}), file_segments_num_after_resize);
    for (const auto & info : infos)
        ASSERT_TRUE(fs::exists(info.path));
}

TEST_F(FileCacheTest, EvictionMetricsTryIncreasePriority)
{
    /// Regression: when tryIncreasePriority promotes a probationary entry and the
    /// protected queue is full, some protected entries are downgraded to probationary.
    /// If probationary is also full at that point (the promoted entry still holds its
    /// slot with a Moving flag), real probationary entries are evicted to make room.
    /// Those evictions must fire onSegmentEvicted and advance the metric counter.

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"(<clickhouse></clickhouse>)");
    getMutableContext().context->setConfig(new Poco::Util::XMLConfiguration(document));
    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("eviction_metrics_promotion_test");
    auto query_scope_holder = DB::QueryScope::create(query_context);

    auto sum_dim = [](const std::string & name)
    {
        double total = 0;
        ::DimensionalMetrics::Factory::instance().forEachFamily([&](::DimensionalMetrics::MetricFamily & f)
        {
            if (f.getName() != name) return;
            f.forEachMetric([&](const ::DimensionalMetrics::LabelValues &, const ::DimensionalMetrics::Metric & m) { total += m.get(); });
        });
        return total;
    };

    /// SLRU: probationary = 10 B, protected = 10 B; five 5-byte segments fit exactly.
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 20;
    settings[FileCacheSetting::max_elements] = 10;
    settings[FileCacheSetting::max_file_segment_size] = 5;
    settings[FileCacheSetting::boundary_alignment] = 5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::expose_prometheus_eviction_metrics] = true;

    auto cache = DB::FileCache("eviction_metrics_promotion", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("eviction_metrics_promotion_key");

    /// A and B go to probationary, get promoted to protected, then their holders
    /// are released so they become releasable eviction/downgrade candidates.
    {
        auto holderA = cache.getOrSet(key, 0, 5, /*file_size=*/20, {}, 0, user);
        ASSERT_EQ(holderA->size(), 1u);
        download(*holderA->begin());

        auto holderB = cache.getOrSet(key, 5, 5, /*file_size=*/20, {}, 0, user);
        ASSERT_EQ(holderB->size(), 1u);
        download(*holderB->begin());

        increasePriority(holderA);
        increasePriority(holderB);
    }
    /// Protected: {A=5, B=5} = 10/10 full. Probationary: empty.
    /// A and B are releasable: no live holders, so they can be downgraded.

    /// C and D fill probationary. D's holder is released so it is evictable.
    auto holderC = cache.getOrSet(key, 10, 5, /*file_size=*/20, {}, 0, user);
    ASSERT_EQ(holderC->size(), 1u);
    download(*holderC->begin());

    {
        auto holderD = cache.getOrSet(key, 15, 5, /*file_size=*/20, {}, 0, user);
        ASSERT_EQ(holderD->size(), 1u);
        download(*holderD->begin());
    }
    /// Protected: {A, B} = 10/10. Probationary: {C, D} = 10/10.
    /// D is releasable: no live holder.

    const auto evictions_before = sum_dim("filesystem_cache_evictions_total");

    /// Promote C: protected full → downgrade A (releasable) → probationary has no
    /// room (C holds its slot with a Moving flag) → D (releasable) is evicted.
    increasePriorityWhenGuardIsFree(holderC);

    EXPECT_GT(sum_dim("filesystem_cache_evictions_total") - evictions_before, 0.0)
        << "Promotion-induced probationary eviction must be counted in the metric";
}

TEST_F(FileCacheTest, ExposeEvictionMetrics)
{
    /// Verify that `filesystem_cache_*` metric families update iff the
    /// `expose_prometheus_eviction_metrics` / `_per_user`
    /// flags are set on the cache.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"(<clickhouse></clickhouse>)");
    getMutableContext().context->setConfig(new Poco::Util::XMLConfiguration(document));
    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("eviction_metrics_test");
    auto query_scope_holder = DB::QueryScope::create(query_context);

    auto sum_dim = [](const std::string & name)
    {
        double total = 0;
        ::DimensionalMetrics::Factory::instance().forEachFamily([&](::DimensionalMetrics::MetricFamily & f)
        {
            if (f.getName() != name) return;
            f.forEachMetric([&](const ::DimensionalMetrics::LabelValues &, const ::DimensionalMetrics::Metric & m) { total += m.get(); });
        });
        return total;
    };
    auto sum_hist = [](const std::string & name)
    {
        /// Each observation increments exactly one bucket (or the +Inf overflow),
        /// so summing every bucket counter gives the total observation count.
        uint64_t total = 0;
        ::HistogramMetrics::Factory::instance().forEachFamily([&](::HistogramMetrics::MetricFamily & f)
        {
            if (f.getName() != name) return;
            const auto & buckets = f.getBuckets();
            f.forEachMetric([&](const ::HistogramMetrics::LabelValues &, const ::HistogramMetrics::Metric & m)
            {
                for (size_t i = 0; i <= buckets.size(); ++i)
                    total += m.getCounter(i);
            });
        });
        return total;
    };
    auto dim_value_for_labels = [](const std::string & name, ::DimensionalMetrics::Labels expected_labels, ::DimensionalMetrics::LabelValues expected_label_values)
    {
        bool found_family = false;
        bool found_metric = false;
        double value = 0;
        ::DimensionalMetrics::Factory::instance().forEachFamily([&](::DimensionalMetrics::MetricFamily & f)
        {
            if (f.getName() != name)
                return;

            found_family = true;
            EXPECT_EQ(f.getLabels(), expected_labels);
            f.forEachMetric([&](const ::DimensionalMetrics::LabelValues & label_values, const ::DimensionalMetrics::Metric & m)
            {
                if (label_values == expected_label_values)
                {
                    found_metric = true;
                    value += m.get();
                }
            });
        });

        EXPECT_TRUE(found_family) << "Missing dimensional metric family " << name;
        EXPECT_TRUE(found_metric) << "Missing dimensional metric row " << name;
        return value;
    };
    auto hist_observations_for_labels = [](const std::string & name, ::HistogramMetrics::Labels expected_labels, ::HistogramMetrics::LabelValues expected_label_values)
    {
        bool found_family = false;
        bool found_metric = false;
        uint64_t total = 0;
        ::HistogramMetrics::Factory::instance().forEachFamily([&](::HistogramMetrics::MetricFamily & f)
        {
            if (f.getName() != name)
                return;

            found_family = true;
            EXPECT_EQ(f.getLabels(), expected_labels);
            const auto & buckets = f.getBuckets();
            f.forEachMetric([&](const ::HistogramMetrics::LabelValues & label_values, const ::HistogramMetrics::Metric & m)
            {
                if (label_values == expected_label_values)
                {
                    found_metric = true;
                    for (size_t i = 0; i <= buckets.size(); ++i)
                        total += m.getCounter(i);
                }
            });
        });

        EXPECT_TRUE(found_family) << "Missing histogram metric family " << name;
        EXPECT_TRUE(found_metric) << "Missing histogram metric row " << name;
        return total;
    };

    const FileCacheOriginInfo origin("eviction_metrics_test_user", 0);
    const auto & user_id = origin.user_id;

    auto run_workload = [&](const std::string & cache_name, bool expose, bool per_user)
    {
        DB::FileCacheSettings settings;
        settings[FileCacheSetting::path] = cache_base_path;
        settings[FileCacheSetting::max_size] = 40;
        settings[FileCacheSetting::max_elements] = 6;
        settings[FileCacheSetting::boundary_alignment] = 1;
        settings[FileCacheSetting::load_metadata_asynchronously] = false;
        settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
        settings[FileCacheSetting::slru_size_ratio] = 0.5;
        settings[FileCacheSetting::expose_prometheus_eviction_metrics] = expose;
        settings[FileCacheSetting::expose_prometheus_eviction_metrics_per_user] = per_user;

        auto cache = DB::FileCache(cache_name, settings);
        cache.initialize();
        auto key = FileCacheKey::fromPath(cache_name);
        /// max_size=40, max_elements=6; 8 segments of size 5 forces evictions.
        for (size_t i = 0; i < 8; ++i)
        {
            auto holder = cache.getOrSet(key, i * 10, 5, static_cast<size_t>(-1), {}, 0, origin);
            ASSERT_EQ(holder->size(), 1u);
            download(*holder->begin());
        }
    };

    const std::string aggregate_cache_name = "cache_with_eviction_metrics";
    const std::string per_user_cache_name = "cache_with_eviction_metrics_per_user";

    const auto evictions_off_before = sum_dim("filesystem_cache_evictions_total");
    const auto by_user_off_before = sum_dim("filesystem_cache_evictions_by_user_total");
    run_workload("eviction_metrics_off", /*expose=*/false, /*per_user=*/false);
    EXPECT_EQ(sum_dim("filesystem_cache_evictions_total"), evictions_off_before);
    EXPECT_EQ(sum_dim("filesystem_cache_evictions_by_user_total"), by_user_off_before);

    const auto evictions_before = sum_dim("filesystem_cache_evictions_total");
    const auto bytes_before = sum_dim("filesystem_cache_evicted_bytes_total");
    const auto hits_before = sum_hist("filesystem_cache_evicted_segment_hits");
    const auto size_before = sum_hist("filesystem_cache_evicted_segment_size_bytes");
    const auto by_user_before = sum_dim("filesystem_cache_evictions_by_user_total");
    run_workload(aggregate_cache_name, /*expose=*/true, /*per_user=*/false);
    const auto evictions_delta = sum_dim("filesystem_cache_evictions_total") - evictions_before;
    EXPECT_GT(evictions_delta, 0.0);
    EXPECT_GT(sum_dim("filesystem_cache_evicted_bytes_total") - bytes_before, 0.0);
    EXPECT_EQ(static_cast<uint64_t>(evictions_delta), sum_hist("filesystem_cache_evicted_segment_hits") - hits_before);
    EXPECT_EQ(static_cast<uint64_t>(evictions_delta), sum_hist("filesystem_cache_evicted_segment_size_bytes") - size_before);
    EXPECT_EQ(sum_dim("filesystem_cache_evictions_by_user_total"), by_user_before);
    EXPECT_GT(dim_value_for_labels("filesystem_cache_evictions_total", {"cache_name"}, {aggregate_cache_name}), 0.0);
    EXPECT_GT(dim_value_for_labels("filesystem_cache_evicted_bytes_total", {"cache_name"}, {aggregate_cache_name}), 0.0);
    EXPECT_GT(hist_observations_for_labels("filesystem_cache_evicted_segment_hits", {"cache_name"}, {aggregate_cache_name}), 0u);
    EXPECT_GT(hist_observations_for_labels("filesystem_cache_evicted_segment_size_bytes", {"cache_name"}, {aggregate_cache_name}), 0u);

    const auto by_user_pre = sum_dim("filesystem_cache_evictions_by_user_total");
    run_workload(per_user_cache_name, /*expose=*/true, /*per_user=*/true);
    EXPECT_GT(sum_dim("filesystem_cache_evictions_by_user_total") - by_user_pre, 0.0);
    EXPECT_GT(dim_value_for_labels("filesystem_cache_evictions_by_user_total", {"cache_name", "user_id"}, {per_user_cache_name, user_id}), 0.0);
    EXPECT_GT(dim_value_for_labels("filesystem_cache_evicted_bytes_by_user_total", {"cache_name", "user_id"}, {per_user_cache_name, user_id}), 0.0);
    EXPECT_GT(hist_observations_for_labels("filesystem_cache_evicted_segment_hits_by_user", {"cache_name", "user_id"}, {per_user_cache_name, user_id}), 0u);
    EXPECT_GT(hist_observations_for_labels("filesystem_cache_evicted_segment_size_bytes_by_user", {"cache_name", "user_id"}, {per_user_cache_name, user_id}), 0u);
}

TEST_F(FileCacheTest, EvictionMetricsRuntimeToggle)
{
    /// The eviction-metric settings are advertised as runtime-reloadable
    /// (SYSTEM RELOAD CONFIG -> applySettingsIfPossible). Exercise the full cycle
    /// on a live cache: disabled -> no delta, enable -> metric advances,
    /// disable again -> no further delta. Guards against a regression where
    /// applySettingsIfPossible stops propagating these flags to the atomics.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"(<clickhouse></clickhouse>)");
    getMutableContext().context->setConfig(new Poco::Util::XMLConfiguration(document));
    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("eviction_metrics_runtime_toggle_test");
    auto query_scope_holder = DB::QueryScope::create(query_context);

    auto sum_dim = [](const std::string & name)
    {
        double total = 0;
        ::DimensionalMetrics::Factory::instance().forEachFamily([&](::DimensionalMetrics::MetricFamily & f)
        {
            if (f.getName() != name) return;
            f.forEachMetric([&](const ::DimensionalMetrics::LabelValues &, const ::DimensionalMetrics::Metric & m) { total += m.get(); });
        });
        return total;
    };

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 40;
    settings[FileCacheSetting::max_elements] = 6;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::expose_prometheus_eviction_metrics] = false;

    auto cache = DB::FileCache("eviction_metrics_runtime_toggle", settings);
    cache.initialize();

    /// max_size=40, max_elements=6; 8 segments of size 5 force evictions.
    /// A fresh key per round avoids hits/promotions, so each round evicts anew.
    size_t round = 0;
    auto force_evictions = [&]
    {
        auto key = FileCacheKey::fromPath("toggle_key_" + std::to_string(round));
        ++round;
        for (size_t i = 0; i < 8; ++i)
        {
            auto holder = cache.getOrSet(key, i * 10, 5, static_cast<size_t>(-1), {}, 0, FileCache::getCommonOrigin());
            ASSERT_EQ(holder->size(), 1u);
            download(*holder->begin());
        }
    };

    /// Flip the flag through the reload path. `current` tracks applied state,
    /// as applySettingsIfPossible updates its second (actual) argument in place.
    DB::FileCacheSettings current = settings;
    auto reload_expose = [&](bool value)
    {
        DB::FileCacheSettings new_settings = current;
        new_settings[FileCacheSetting::expose_prometheus_eviction_metrics] = value;
        ASSERT_NO_THROW(cache.applySettingsIfPossible(new_settings, current));
    };

    /// 1) Disabled: evictions happen, but the metric must not move.
    const auto before_disabled = sum_dim("filesystem_cache_evictions_total");
    force_evictions();
    EXPECT_EQ(sum_dim("filesystem_cache_evictions_total"), before_disabled);

    /// 2) Enable at runtime: the metric must now advance.
    reload_expose(true);
    const auto before_enabled = sum_dim("filesystem_cache_evictions_total");
    force_evictions();
    EXPECT_GT(sum_dim("filesystem_cache_evictions_total") - before_enabled, 0.0);

    /// 3) Disable again at runtime: the metric must stop advancing.
    reload_expose(false);
    const auto before_redisabled = sum_dim("filesystem_cache_evictions_total");
    force_evictions();
    EXPECT_EQ(sum_dim("filesystem_cache_evictions_total"), before_redisabled);
}

namespace
{
    /// Creators for SplitFileCachePriority inner queues used by the split-cache tests below.
    std::unique_ptr<IFileCachePriority> makeLRUInner(
        IFileCachePriority::QueueType queue_type, size_t max_size, size_t max_elements,
        double /* size_ratio */, size_t /* overcommit_step */, const String & desc)
    {
        return std::make_unique<LRUFileCachePriority>(queue_type, max_size, max_elements, desc);
    }

    std::unique_ptr<IFileCachePriority> makeSLRUInner(
        IFileCachePriority::QueueType queue_type, size_t max_size, size_t max_elements,
        double size_ratio, size_t /* overcommit_step */, const String & desc)
    {
        return std::make_unique<SLRUFileCachePriority>(queue_type, max_size, max_elements, size_ratio, desc);
    }
}

TEST_F(FileCacheTest, SLRUModifySizeLimitsRollbackOnThrow)
{
    /// `modifySizeLimits` must be all-or-nothing: when the probationary update throws
    /// (injected via failpoint), the already-applied protected limit is rolled back.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 30;
    const size_t max_elements = 6;
    const double slru_size_ratio = 0.5; /// protected 15/3, probationary 15/3
    SLRUFileCachePriority priority(IFileCachePriority::QueueType::Main, max_size, max_elements, slru_size_ratio, "test_slru_modify_rollback");

    const std::string cache_path = caches_dir / "test_slru_modify_rollback";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    const auto key = DB::FileCacheKey::fromPath("slru_modify_rollback_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    /// One small 5-byte entry in each sub-queue, fitting comfortably under old and new limits.
    {
        auto state_lock = state_guard.lock();
        auto lock = priority.getPriorityGuardForTests().writeLock();
        priority.addForRestore(key_metadata, 0, 5,
            IFileCachePriority::QueueEntryType::SLRU_Protected, lock, &state_lock);
        priority.addForRestore(key_metadata, 100, 5,
            IFileCachePriority::QueueEntryType::SLRU_Probationary, lock, &state_lock);
    }
    ASSERT_EQ(priority.getProtectedSize(state_guard.lock()), 5);
    ASSERT_EQ(priority.getProbationarySize(state_guard.lock()), 5);
    ASSERT_EQ(priority.getProtectedSizeLimit(state_guard.lock()), 15);

    /// Resize total to 20 (ratio 0.5 -> protected limit 10). The resize is valid by itself
    /// (current 5/1 fit 10/3); the only thing that throws is the injected failpoint.
    DB::FailPointInjection::enableFailPoint("file_cache_modify_size_limits_fail");
    SCOPE_EXIT({
        DB::FailPointInjection::disableFailPoint("file_cache_modify_size_limits_fail");
    });
    {
        auto state_lock = state_guard.lock();
        ASSERT_ANY_THROW(priority.modifySizeLimits(20, max_elements, slru_size_ratio, state_lock));
    }

    /// With the bug the protected limit was already shrunk to 10; with the fix it is
    /// rolled back to the original 15.
    ASSERT_EQ(priority.getProtectedSizeLimit(state_guard.lock()), 15);
}

TEST_F(FileCacheTest, LRUDecrementSizeToZeroDropsElement)
{
    /// An entry is counted as one element while its size is > 0 (`incrementSize`
    /// adds an element on a 0 -> size transition). `decrementSize` used to subtract
    /// only the size, so emptying an entry left it counted as an element; a later
    /// `remove` then saw size 0, assumed the element was already accounted, and
    /// leaked the count. `decrementSize` must drop the element when it empties the
    /// entry. No production path decrements an entry to exactly 0 today (the shrink
    /// path keeps at least `downloaded_size > 0`), so this exercises the invariant
    /// directly.
    ServerUUID::setRandomForUnitTests();

    LRUFileCachePriority priority(IFileCachePriority::QueueType::Main, /* max_size */100, /* max_elements */10, "lru_decrement_to_zero_test");

    const std::string cache_path = caches_dir / "test_lru_decrement_to_zero";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path,
                                 /* background_download_queue_size_limit */0,
                                 /* background_download_threads */0,
                                 /* write_cache_per_user_directory */false,
                                 /* use_real_disk_size */false,
                                 /* background_cleanup_threads */1,
                                 /* background_cleanup_elements_per_thread */1);

    const auto key = DB::FileCacheKey::fromPath("lru_decrement_to_zero_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;
    CachePriorityGuard cache_guard;

    IFileCachePriority::IteratorPtr it;
    {
        auto state_lock = state_guard.lock();
        it = priority.add(key_metadata, /* offset */0, /* size */5, &state_lock);
    }

    ASSERT_EQ(priority.getSize(state_guard.lock()), 5);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 1);

    /// Emptying the entry must drop its element immediately (the invariant).
    it->decrementSize(5);
    ASSERT_EQ(priority.getSize(state_guard.lock()), 0);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 0);

    /// Removing the now-empty entry must not double-subtract (would underflow).
    {
        auto write_lock = cache_guard.writeLock();
        it->remove(write_lock);
    }
    ASSERT_EQ(priority.getSize(state_guard.lock()), 0);
    ASSERT_EQ(priority.getElementsCount(state_guard.lock()), 0);
}

TEST_F(FileCacheTest, SplitTotalSpaceCleanupReclaimsSystemQueue)
{
    /// Total-space cleanup must reclaim from the System sub-queue too. The bug dispatched
    /// by origin (General -> data), so keep-free-space never freed System-only space.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 100;
    const size_t max_elements = 100;
    SplitFileCachePriority priority(
        IFileCachePriority::QueueType::Main, makeLRUInner, max_size, max_elements,
        /* slru_size_ratio */ 0.5, /* split_cache_ratio */ 0.5,
        "test_split_total_cleanup");

    const std::string cache_path = caches_dir / "test_split_total_cleanup";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    FileCacheOriginInfo system_origin(FileCache::getCommonOrigin().user_id, 0, FileSegmentKeyType::System);
    auto key = DB::FileCacheKey::fromPath("split_total_cleanup_system_key");
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(system_origin), &cache_metadata);

    CacheStateGuard state_guard;

    /// Add entries only to the System sub-queue.
    {
        auto state_lock = state_guard.lock();
        priority.add(key_metadata, 0, 10, &state_lock);
        priority.add(key_metadata, 10, 10, &state_lock);
    }
    ASSERT_EQ(priority.getSize(state_guard.lock()), 20);

    /// Total-space cleanup wants to evict everything. The background thread invokes this
    /// with `getInternalOrigin()` (segment type `General`).
    EvictionInfoPtr eviction_info = priority.collectEvictionInfo(
        /* size */ 20, /* elements */ 2, /* reservee */ nullptr,
        /* is_total_space_cleanup */ true, FileCache::getInternalOrigin(), state_guard.lock());

    /// With the bug, dispatch goes to the empty data sub-queue and nothing is targeted.
    ASSERT_TRUE(eviction_info->requiresEviction());
    ASSERT_EQ(eviction_info->getSizeToEvict(), 20u);
}

TEST_F(FileCacheTest, SplitResizeCollectsSystemCandidates)
{
    /// During resize, collectEvictionInfoForResize targets both sub-queues, but
    /// collectCandidatesForEviction dispatched by origin (General -> data), so System
    /// eviction targets were ignored and the resize could not free System-held space.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 100;
    const size_t max_elements = 100;
    SplitFileCachePriority priority(
        IFileCachePriority::QueueType::Main, makeLRUInner, max_size, max_elements,
        /* slru_size_ratio */ 0.5, /* split_cache_ratio */ 0.5,
        "test_split_resize");

    const std::string cache_path = caches_dir / "test_split_resize";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    FileCacheOriginInfo system_origin(FileCache::getCommonOrigin().user_id, 0, FileSegmentKeyType::System);
    auto key = DB::FileCacheKey::fromPath("split_resize_system_key");
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(system_origin), &cache_metadata);

    CacheStateGuard state_guard;

    auto add_system_segment = [&](size_t offset, size_t size)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            it = priority.add(key_metadata, offset, size, &state_lock);
        }
        auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, system_origin);
        if (std::filesystem::exists(path))
            std::filesystem::remove(path);
        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        std::string data(size, '0');
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(data, wb);
        wb.finalize();
        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED,
            CreateFileSegmentSettings{}, false, nullptr, key_metadata, it);
        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));
        return it;
    };

    add_system_segment(0, 10);
    add_system_segment(10, 10);
    ASSERT_EQ(priority.getSize(state_guard.lock()), 20);

    /// Resize down so the System sub-queue must shed space.
    EvictionInfoPtr eviction_info;
    {
        auto state_lock = state_guard.lock();
        eviction_info = priority.collectEvictionInfoForResize(
            /* desired_max_size */ 4, /* desired_max_elements */ max_elements,
            FileCache::getInternalOrigin(), state_lock);
    }
    ASSERT_TRUE(eviction_info->requiresEviction());

    FileCacheReserveStat stat;
    EvictionCandidates evicted(IFileCachePriority::OnEvictCallback{});
    priority.collectCandidatesForEviction(
        *eviction_info, stat, evicted, /* reservee */ nullptr,
        IFileCachePriority::EvictionCursor::FromHead, /* max_candidates_size */ 0,
        /* is_total_space_cleanup */ true, FileCache::getInternalOrigin(), state_guard);

    /// With the bug, dispatch goes to the empty data sub-queue and no System candidates
    /// are collected. With the fix the System segments are collected for eviction.
    ASSERT_GT(evicted.size(), 0u);
}

TEST_F(FileCacheTest, SLRUDowngradeRollbackResetsEvictingOnSkippedFinalization)
{
    /// If the downgrade's state finalization is skipped (an exception between
    /// afterEvictWrite and afterEvictState), the rollback must reset the old protected
    /// entries from `Evicting` back to `Active` instead of leaving them stranded.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 30;
    const size_t max_elements = 6;
    const double slru_size_ratio = 0.5; /// protected 15/3, probationary 15/3
    SLRUFileCachePriority priority(IFileCachePriority::QueueType::Main, max_size, max_elements, slru_size_ratio, "test_slru_downgrade_rollback");

    const std::string cache_path = caches_dir / "test_slru_downgrade_rollback";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    const auto key = DB::FileCacheKey::fromPath("slru_downgrade_rollback_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    /// Fill the protected sub-queue with 3 releasable 5-byte entries (15 bytes = limit).
    std::vector<IFileCachePriority::IteratorPtr> protected_iters;
    auto add_protected_segment = [&](size_t offset, size_t size)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            auto lock = priority.getPriorityGuardForTests().writeLock();
            it = priority.addForRestore(key_metadata, offset, size,
                IFileCachePriority::QueueEntryType::SLRU_Protected, lock, &state_lock);
        }
        auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, origin);
        if (std::filesystem::exists(path))
            std::filesystem::remove(path);
        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        std::string data(size, '0');
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(data, wb);
        wb.finalize();
        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED,
            CreateFileSegmentSettings{}, false, nullptr, key_metadata, it);
        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));
        protected_iters.push_back(it);
        return it;
    };

    add_protected_segment(0, 5);
    add_protected_segment(5, 5);
    auto reservee = add_protected_segment(10, 5);
    ASSERT_EQ(priority.getProtectedSize(state_guard.lock()), 15);

    /// Reserve 5 more bytes for a protected entry: protected is full, so the eviction
    /// path must downgrade the oldest protected entry into probationary.
    EvictionInfoPtr eviction_info = priority.collectEvictionInfo(
        /* size */ 5, /* elements */ 0, reservee.get(),
        /* is_total_space_cleanup */ false, origin, state_guard.lock());
    ASSERT_TRUE(eviction_info->requiresEviction());

    FileCacheReserveStat stat;
    {
        auto evicted = std::make_unique<EvictionCandidates>(IFileCachePriority::OnEvictCallback{});
        priority.collectCandidatesForEviction(
            *eviction_info, stat, *evicted, reservee,
            IFileCachePriority::EvictionCursor::FromHead, /* max_candidates_size */ 0,
            /* is_total_space_cleanup */ false, origin, state_guard);

        /// Run only the write phase, then drop the candidates WITHOUT running the state
        /// phase -- simulating an exception between `afterEvictWrite` and `afterEvictState`.
        evicted->afterEvictWrite();
        eviction_info.reset();
        evicted.reset();
    }

    /// No protected entry must be left stuck in `Evicting`: with the bug, the downgraded
    /// entry stays `Evicting`; with the fix the rollback resets it to `Active`.
    for (const auto & it : protected_iters)
    {
        EXPECT_NE(it->getEntry()->getState(), IFileCachePriority::Entry::State::Evicting)
            << "A protected entry was left stuck in Evicting after a skipped downgrade finalization";
    }
}

TEST_F(FileCacheTest, SLRUCollectForProtectedQueueWithoutReservee)
{
    /// A caller that cannot pass the reservee names its queue with `reservee_queue_type`.
    /// With a full protected queue, both `collectEvictionInfo` and `collectCandidatesForEviction`
    /// must make room in protected by a downgrade, and must not measure probationary, which has room.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 20;
    const size_t max_elements = 10;
    const double slru_size_ratio = 0.5; /// protected 10/5, probationary 10/5
    SLRUFileCachePriority priority(IFileCachePriority::QueueType::Main, max_size, max_elements, slru_size_ratio, "test_slru_protected_without_reservee");

    const std::string cache_path = caches_dir / "test_slru_protected_without_reservee";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    const auto key = DB::FileCacheKey::fromPath("slru_protected_without_reservee_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    auto add_segment = [&](size_t offset, size_t size, IFileCachePriority::QueueEntryType queue_type)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            auto lock = priority.getPriorityGuardForTests().writeLock();
            it = priority.addForRestore(key_metadata, offset, size, queue_type, lock, &state_lock);
        }
        auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, origin);
        if (std::filesystem::exists(path))
            std::filesystem::remove(path);
        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        std::string data(size, '0');
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(data, wb);
        wb.finalize();
        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED,
            CreateFileSegmentSettings{}, false, nullptr, key_metadata, it);
        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));
    };

    /// Protected is full (5 + 5 bytes), probationary has room (3 of 10 bytes).
    add_segment(0, 5, IFileCachePriority::QueueEntryType::SLRU_Protected);
    add_segment(5, 5, IFileCachePriority::QueueEntryType::SLRU_Protected);
    add_segment(10, 3, IFileCachePriority::QueueEntryType::SLRU_Probationary);
    ASSERT_EQ(priority.getProtectedSize(state_guard.lock()), 10);
    ASSERT_EQ(priority.getProbationarySize(state_guard.lock()), 3);

    EvictionInfoPtr eviction_info = priority.collectEvictionInfo(
        /* size */ 2, /* elements */ 0, /* reservee */ nullptr,
        /* is_total_space_cleanup */ false, origin, state_guard.lock(),
        IFileCachePriority::QueueEntryType::SLRU_Protected);
    ASSERT_TRUE(eviction_info->requiresEviction());

    FileCacheReserveStat stat;
    EvictionCandidates evicted(IFileCachePriority::OnEvictCallback{});
    ASSERT_TRUE(priority.collectCandidatesForEviction(
        *eviction_info, stat, evicted, /* reservee */ nullptr,
        IFileCachePriority::EvictionCursor::FromHead, /* max_candidates_size */ 0,
        /* is_total_space_cleanup */ false, origin, state_guard,
        IFileCachePriority::QueueEntryType::SLRU_Protected));

    evicted.evict();
    evicted.afterEvictWrite();
    {
        auto lock = state_guard.lock();
        eviction_info->releaseHoldSpace(lock);
        evicted.afterEvictState(lock);

        /// The oldest protected entry moved to probationary, so protected has room for the 2 bytes.
        EXPECT_LE(priority.getProtectedSize(lock) + 2, priority.getProtectedSizeLimit(lock));
        EXPECT_EQ(priority.getProbationarySize(lock), 8);
    }
}

TEST_F(FileCacheTest, SplitSLRUTotalSpaceCleanupSystemOnly)
{
    /// Regression for the default split-cache config (SLRU inner priorities). When only the
    /// System sub-queue has entries, total-space cleanup must not throw: the empty Data SLRU
    /// contributes no eviction info, and collectCandidatesForEviction must treat its absent
    /// queues as "nothing to collect" instead of throwing on a missing queue id. The other
    /// split tests only use LRU inners (which always register a queue id), so they miss this.
    ServerUUID::setRandomForUnitTests();

    const size_t max_size = 100;
    const size_t max_elements = 100;
    SplitFileCachePriority priority(
        IFileCachePriority::QueueType::Main, makeSLRUInner, max_size, max_elements,
        /* slru_size_ratio */ 0.5, /* split_cache_ratio */ 0.5,
        "test_split_slru_total_cleanup");

    const std::string cache_path = caches_dir / "test_split_slru_total_cleanup";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);

    FileCacheOriginInfo system_origin(FileCache::getCommonOrigin().user_id, 0, FileSegmentKeyType::System);
    auto key = DB::FileCacheKey::fromPath("split_slru_total_cleanup_system_key");
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(system_origin), &cache_metadata);

    CacheStateGuard state_guard;

    auto add_system_segment = [&](size_t offset, size_t size)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            it = priority.add(key_metadata, offset, size, &state_lock);
        }
        auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, system_origin);
        if (std::filesystem::exists(path))
            std::filesystem::remove(path);
        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        std::string data(size, '0');
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(data, wb);
        wb.finalize();
        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED,
            CreateFileSegmentSettings{}, false, nullptr, key_metadata, it);
        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));
        return it;
    };

    /// Entries only in the System sub-queue; the Data sub-queue stays empty.
    add_system_segment(0, 10);
    add_system_segment(10, 10);
    ASSERT_EQ(priority.getSize(state_guard.lock()), 20);

    EvictionInfoPtr eviction_info = priority.collectEvictionInfo(
        /* size */ 20, /* elements */ 2, /* reservee */ nullptr,
        /* is_total_space_cleanup */ true, FileCache::getInternalOrigin(), state_guard.lock());
    ASSERT_TRUE(eviction_info->requiresEviction());

    FileCacheReserveStat stat;
    EvictionCandidates evicted(IFileCachePriority::OnEvictCallback{});
    /// Must not throw on the empty Data SLRU's absent queue ids.
    ASSERT_NO_THROW(priority.collectCandidatesForEviction(
        *eviction_info, stat, evicted, /* reservee */ nullptr,
        IFileCachePriority::EvictionCursor::FromHead, /* max_candidates_size */ 0,
        /* is_total_space_cleanup */ true, FileCache::getInternalOrigin(), state_guard));

    ASSERT_GT(evicted.size(), 0u);
}

TEST_F(FileCacheTest, PriorityQueueElementsMetrics)
{
    ServerUUID::setRandomForUnitTests();

    const auto cache_path = caches_dir / "test_queue_metrics";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);
    const auto key = DB::FileCacheKey::fromPath("metrics_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    const auto elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCachePriorityQueueElements);
    const auto invalidated_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheInvalidatedElements);

    /// Only the Main queue contributes to the global gauges; the Query queue must not.
    auto run_cycle = [&](IFileCachePriority::QueueType queue_type)
    {
        const int delta = queue_type == IFileCachePriority::QueueType::Main ? 1 : 0;
        LRUFileCachePriority priority(queue_type, 100, 10);

        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            it = priority.add(key_metadata, 0, 10, &state_lock);
        }
        ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::FilesystemCachePriorityQueueElements), elements_before + delta);

        it->invalidate();
        ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::FilesystemCacheInvalidatedElements), invalidated_before + delta);

        it->remove();
        ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::FilesystemCachePriorityQueueElements), elements_before);
        ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::FilesystemCacheInvalidatedElements), invalidated_before);
    };

    run_cycle(IFileCachePriority::QueueType::Main);
    run_cycle(IFileCachePriority::QueueType::Query);
}

TEST_F(FileCacheTest, SLRUDowngradeMetric)
{
    ServerUUID::setRandomForUnitTests();

    /// protected = 10 bytes / 1 element, probationary = 20 bytes / 2 elements.
    SLRUFileCachePriority priority(IFileCachePriority::QueueType::Main, 30, 3, 1.0 / 3, "test_downgrade");

    const auto cache_path = caches_dir / "test_slru_downgrade";
    fs::create_directories(cache_path);
    CacheMetadata cache_metadata(cache_path, 0, 0, false, false, 1, 1);
    const auto key = DB::FileCacheKey::fromPath("downgrade_key");
    const auto & origin = FileCache::getCommonOrigin();
    auto key_metadata = std::make_shared<KeyMetadata>(key, std::make_shared<const FileCacheOriginInfo>(origin), &cache_metadata);

    CacheStateGuard state_guard;

    auto add_segment = [&](size_t offset, size_t size, IFileCachePriority::QueueEntryType qtype)
    {
        IFileCachePriority::IteratorPtr it;
        {
            auto state_lock = state_guard.lock();
            auto lock = priority.getPriorityGuardForTests().writeLock();
            it = priority.addForRestore(key_metadata, offset, size, qtype, lock, &state_lock);
        }
        const auto path = cache_metadata.getFileSegmentPath(key, offset, FileSegmentKind::Regular, origin);
        /// The cache directory survives across runs and the file is opened with
        /// `O_APPEND`, so a leftover file from a previous run would double in size
        /// and fail the size check in the `FileSegment` constructor.
        if (fs::exists(path))
            fs::remove(path);
        fs::create_directories(fs::path(path).parent_path());
        WriteBufferFromFile wb(path, DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        DB::writeString(std::string(size, '0'), wb);
        wb.finalize();
        auto file_segment = std::make_shared<FileSegment>(
            key, offset, size, FileSegment::State::DOWNLOADED, CreateFileSegmentSettings{}, false, nullptr, key_metadata, it);
        LockedKey(key_metadata).emplace(offset, std::make_shared<FileSegmentMetadata>(std::move(file_segment)));
        return it;
    };

    add_segment(0, 10, IFileCachePriority::QueueEntryType::SLRU_Protected);   /// fills protected
    auto prob_it = add_segment(10, 10, IFileCachePriority::QueueEntryType::SLRU_Probationary);

    auto & events = CurrentThread::getProfileEvents();
    const auto downgraded_before = events[ProfileEvents::FilesystemCacheDowngradedFileSegments];
    const auto evicted_before = events[ProfileEvents::FilesystemCacheEvictedFileSegments];

    /// Protected is full, so promoting the probationary entry downgrades (moves) the protected one, not evicts it.
    ASSERT_TRUE(priority.tryIncreasePriority(*prob_it, /* is_space_reservation_complete */true, state_guard));

    ASSERT_EQ(events[ProfileEvents::FilesystemCacheDowngradedFileSegments], downgraded_before + 1);
    ASSERT_EQ(events[ProfileEvents::FilesystemCacheEvictedFileSegments], evicted_before);
}

TEST_F(FileCacheTest, RenameToIncludeSizeInNameFailureKeepsSegmentConsistent)
{
    /// Regression: encoding the segment size in the file name (`<offset>` -> `<offset>_<size>`) is a
    /// best-effort startup optimization done from `setDownloadedUnlocked` while the segment is still
    /// `DOWNLOADING` with its downloader set. If the `rename` were allowed to throw, completion would
    /// abort before clearing the downloader, leaving the segment owned by the unwinding query (no other
    /// reader could acquire it), and `FileSegmentsHolder::reset` would hit its `chassert(false)`.
    /// Here we force the rename to fail and assert the segment still completes consistently: it becomes
    /// `DOWNLOADED`, the downloader is cleared, and the file keeps its legacy `<offset>` name.

    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse></clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("rename_size_in_name_failure");
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 16;
    settings[FileCacheSetting::max_elements] = 4;
    settings[FileCacheSetting::max_file_segment_size] = 8;
    settings[FileCacheSetting::boundary_alignment] = 8;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("rename_size_in_name_failure", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = DB::FileCacheKey::fromPath("rename_size_in_name_failure_key");

    auto holder = cache->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
    ASSERT_EQ(holder->size(), 1u);
    auto seg = *holder->begin();
    ASSERT_EQ(seg->state(), State::EMPTY);

    /// Fully download the segment but do not complete yet, so completion will trigger the rename.
    download(seg, /*complete=*/false);
    ASSERT_EQ(seg->state(), State::DOWNLOADING);
    ASSERT_EQ(seg->getDownloadedSize(), 8u);

    /// Make `fs::rename` fail: occupy the target `<offset>_<size>` name with a directory, so renaming
    /// the regular file onto it is rejected by the filesystem.
    const auto new_path = cache->getFileSegmentPath(key, 0, FileSegmentKind::Regular, user, /* size */8);
    const auto legacy_path = cache->getFileSegmentPath(key, 0, FileSegmentKind::Regular, user, /* size */std::nullopt);
    ASSERT_NE(new_path, legacy_path);
    fs::create_directories(new_path);

    /// Completion must not propagate the rename failure.
    ASSERT_NO_THROW(FileSegment::complete(FileSegmentPtr(seg), /*allow_background_download=*/false, /*force_shrink_to_downloaded_size=*/false));

    /// The segment is fully completed and not stranded under a stale downloader.
    ASSERT_EQ(seg->state(), State::DOWNLOADED);
    ASSERT_TRUE(seg->getDownloader().empty());

    /// The size could not be encoded, so the file keeps its legacy `<offset>` name.
    ASSERT_FALSE(seg->hasSizeInFileName());
    ASSERT_EQ(seg->getPath(), legacy_path);
    ASSERT_TRUE(fs::is_regular_file(legacy_path));
    ASSERT_EQ(fs::file_size(legacy_path), 8u);

    /// Drop all in-memory references and destroy the first cache instance before reopening the same
    /// directory below. `FileCache::initialize` acquires an exclusive `status` lock on the cache
    /// directory (and holds it for the cache's lifetime); a second live `FileCache` on the same path
    /// would otherwise fail with "Another server instance in same directory is already running".
    /// Destroying the cache only releases the lock — it keeps the persisted files on disk — which is
    /// exactly the restart we want to model here.
    /// `holder` is a `FileSegmentsHolderPtr` (a `std::unique_ptr<FileSegmentsHolder>`) whose pointee
    /// also has a `reset` method, so a bare `holder.reset()` is an ambiguous call (flagged by
    /// `readability-ambiguous-smartptr-reset-call`); assign `nullptr` to unambiguously destroy the
    /// holder (which completes and releases its segments via `~FileSegmentsHolder`).
    holder = nullptr;
    seg.reset();
    cache.reset();

    /// Reopen the cache from disk (a real restart). The persisted state is now the real segment under
    /// its legacy `<offset>` name next to the stale `<offset>_<size>` directory. `loadMetadataForKey`
    /// must restore the segment from the legacy file and must not treat the directory as a second
    /// segment for the same offset — otherwise it hits the duplicate-offset `chassert(false)` in
    /// debug/sanitizer builds or nondeterministically deletes the real file in release.
    auto reloaded = std::make_shared<DB::FileCache>("rename_size_in_name_failure_reload", settings);
    reloaded->initialize();

    /// Exactly one segment is restored (from the legacy file); the directory artifact is ignored.
    ASSERT_EQ(reloaded->getFileSegmentsNum(), 1u);
    ASSERT_EQ(reloaded->getUsedCacheSize(), 8u);

    /// Startup kept the legacy `<offset>` file intact.
    ASSERT_TRUE(fs::is_regular_file(legacy_path));
    ASSERT_EQ(fs::file_size(legacy_path), 8u);

    /// The restored segment is fully downloaded and reusable.
    auto reloaded_holder = reloaded->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
    ASSERT_EQ(reloaded_holder->size(), 1u);
    ASSERT_EQ((*reloaded_holder->begin())->state(), State::DOWNLOADED);
}

TEST_F(FileCacheTest, ReserveUndoneWhenKeyDirectoryCannotBeCreated)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse></clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId("reserve_key_directory_failure");
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 16;
    settings[FileCacheSetting::max_elements] = 4;
    settings[FileCacheSetting::max_file_segment_size] = 8;
    settings[FileCacheSetting::boundary_alignment] = 8;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("reserve_key_directory_failure", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = DB::FileCacheKey::fromPath("reserve_key_directory_failure_key");

    /// A regular file at the key directory path makes `create_directories` fail, even as root.
    const fs::path key_path = cache->getKeyPath(key, user);
    fs::create_directories(key_path.parent_path());
    std::ofstream(key_path) << "x";

    auto holder = cache->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
    ASSERT_EQ(holder->size(), 1u);
    auto seg = *holder->begin();
    ASSERT_EQ(seg->getOrSetDownloader(), FileSegment::getCallerId());

    std::string failure_reason;
    ASSERT_FALSE(seg->reserve(8, 1000, failure_reason));
    ASSERT_TRUE(failure_reason.contains("base directory")) << failure_reason;
    ASSERT_EQ(seg->getReservedSize(), 0u);
    ASSERT_EQ(cache->getUsedCacheSize(), 0u);

    /// Before the release, which queues the emptied key for the cleanup thread that also removes `key_path`.
    fs::remove(key_path);
    /// The failed segment is `PARTIALLY_DOWNLOADED_NO_CONTINUATION`; releasing its last holder removes it,
    /// so the same offset gets a new segment, which caches normally once the directory can be created.
    seg.reset();
    holder = nullptr;
    auto next_holder = cache->getOrSet(key, 0, 8, /*file_size=*/8, {}, 0, user);
    ASSERT_EQ(next_holder->size(), 1u);
    download(*next_holder->begin());
    ASSERT_EQ(cache->getUsedCacheSize(), 8u);
}

TEST(FileCacheReserveAhead, GrowsUpToLimitAndResets)
{
    DB::FileCacheReserveAhead reserve_ahead;

    /// Exact first, then doubling up to the limit.
    ASSERT_EQ(reserve_ahead.getReserveSize(/* size_to_reserve */ 2, /* max_reserve_size */ 100, /* limit */ 16), 2u);
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 16), 4u);
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 16), 8u);
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 16), 16u);
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 16), 16u);

    /// Capped by `max_reserve_size`, but never less than the request.
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 10, 16), 10u);
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 1, 16), 2u);
    ASSERT_EQ(reserve_ahead.getReserveSize(32, 100, 16), 32u);

    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 4), 4u);

    /// Limit 0 disables reserve-ahead.
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 0), 2u);

    reserve_ahead.reset();
    ASSERT_EQ(reserve_ahead.getReserveSize(6, 100, 16), 6u);
    ASSERT_EQ(reserve_ahead.getReserveSize(6, 100, 16), 12u);

    reserve_ahead.reset();
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 100, 16), 2u);

    /// A short first request does not keep the reserve-ahead small for later, larger requests.
    reserve_ahead.reset();
    ASSERT_EQ(reserve_ahead.getReserveSize(2, 1000, 1024), 2u);
    ASSERT_EQ(reserve_ahead.getReserveSize(100, 1000, 1024), 100u);
    ASSERT_EQ(reserve_ahead.getReserveSize(100, 1000, 1024), 200u);
}

TEST_F(FileCacheTest, DynamicReserveGranularity)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 1000;
    settings[FileCacheSetting::max_elements] = 10;
    settings[FileCacheSetting::max_file_segment_size] = 100;
    settings[FileCacheSetting::boundary_alignment] = 100;
    settings[FileCacheSetting::reserve_granularity] = 16;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("dynamic_reserve_granularity", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    std::string failure_reason;
    std::string data(100, '0');

    auto reserve_and_write = [&](DB::FileSegment & segment, size_t size, DB::FileCacheReserveAhead * reserve_ahead)
    {
        EXPECT_TRUE(segment.reserve(size, 1000, failure_reason, nullptr, std::nullopt, reserve_ahead)) << failure_reason;
        segment.write(data.data(), size, segment.getCurrentWriteOffset());
        return segment.getReservedSize();
    };

    {
        auto holder = cache->getOrSet(DB::FileCacheKey::fromPath("no_reserve_ahead"), 0, 100, /*file_size=*/100, {}, 0, user);
        auto segment = *holder->begin();
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
        ASSERT_EQ(reserve_and_write(*segment, 2, nullptr), 2u);
        ASSERT_EQ(reserve_and_write(*segment, 2, nullptr), 4u);
        ASSERT_EQ(reserve_and_write(*segment, 2, nullptr), 6u);
    }

    {
        auto holder = cache->getOrSet(DB::FileCacheKey::fromPath("reserve_ahead"), 0, 100, /*file_size=*/100, {}, 0, user);
        auto segment = *holder->begin();
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());

        DB::FileCacheReserveAhead reserve_ahead;
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 2u);
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 2u + 4);
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 6u);
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 6u + 8);
        for (size_t downloaded = 10; downloaded <= 14; downloaded += 2)
            ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 14u);
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 14u + 16);
        for (size_t downloaded = 18; downloaded <= 30; downloaded += 2)
            ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 30u);
        ASSERT_EQ(reserve_and_write(*segment, 2, &reserve_ahead), 30u + 16);
    }
}

TEST_F(FileCacheTest, ReserveAheadFallsBackToExactSize)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    /// The cache is smaller than the reserve-ahead limit.
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 12;
    settings[FileCacheSetting::max_elements] = 10;
    settings[FileCacheSetting::max_file_segment_size] = 20;
    settings[FileCacheSetting::boundary_alignment] = 20;
    settings[FileCacheSetting::reserve_granularity] = 16;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("reserve_ahead_fallback", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto holder = cache->getOrSet(DB::FileCacheKey::fromPath("reserve_ahead_fallback"), 0, 20, /*file_size=*/20, {}, 0, user);
    auto segment = *holder->begin();
    ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());

    std::string failure_reason;
    std::string data(20, '0');
    DB::FileCacheReserveAhead reserve_ahead;
    auto & events = CurrentThread::getProfileEvents();
    const auto retries_before = events[ProfileEvents::FilesystemCacheReserveAheadRetries];
    auto reserve_and_write = [&]()
    {
        EXPECT_TRUE(segment->reserve(2, 1000, failure_reason, nullptr, std::nullopt, &reserve_ahead)) << failure_reason;
        segment->write(data.data(), 2, segment->getCurrentWriteOffset());
        return segment->getReservedSize();
    };

    ASSERT_EQ(reserve_and_write(), 2u);
    ASSERT_EQ(reserve_and_write(), 6u);
    ASSERT_EQ(reserve_and_write(), 6u);
    ASSERT_EQ(events[ProfileEvents::FilesystemCacheReserveAheadRetries], retries_before);
    ASSERT_EQ(reserve_and_write(), 8u);  /// +8 does not fit, falls back to exact +2 and resets
    ASSERT_EQ(events[ProfileEvents::FilesystemCacheReserveAheadRetries], retries_before + 1);
    ASSERT_EQ(reserve_and_write(), 10u);
    ASSERT_EQ(reserve_and_write(), 12u); /// +4 does not fit, falls back to exact +2, the cache is full
    ASSERT_EQ(events[ProfileEvents::FilesystemCacheReserveAheadRetries], retries_before + 2);

    ASSERT_FALSE(segment->reserve(2, 1000, failure_reason, nullptr, std::nullopt, &reserve_ahead));
    ASSERT_EQ(events[ProfileEvents::FilesystemCacheReserveAheadRetries], retries_before + 2);
    ASSERT_EQ(segment->getReservedSize(), 12u);
    ASSERT_EQ(cache->getUsedCacheSize(), 12u);
}

/// Concurrent readBigAt calls on AsynchronousBoundedReadBuffer over a cached buffer, with a
/// prefetch in flight: the callers must not race on consuming it.
TEST_F(FileCacheTest, CachedReadBufferConcurrentReadBigAtWithPrefetch)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(300);
    std::string file_path = fs::current_path() / "test_concurrent_read_big_at";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_file_segment_size] = 16;
    settings[FileCacheSetting::max_size] = 1000;
    settings[FileCacheSetting::max_elements] = 100;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("concurrent_read_big_at", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);

    ThreadPoolRemoteFSReader remote_fs_reader(4, 0);

    constexpr size_t num_threads = 4;
    constexpr size_t num_iterations = 100;
    /// Smaller than the file, so the prefetch is usually still in flight when the reads run.
    constexpr size_t buffer_size = 64;

    for (size_t iteration = 0; iteration < num_iterations; ++iteration)
    {
        auto cached_buffer = std::make_unique<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, FileCache::getCommonOrigin(), read_buffer_creator,
            read_settings.filesystem_cache_settings, buffer_size, buffer_size,
            "test", data.size(), false, false, std::nullopt, nullptr);

        AsynchronousBoundedReadBuffer read_buffer(
            std::move(cached_buffer), remote_fs_reader, buffer_size,
            /* min_bytes_for_seek */ 0, Priority{0}, /* page_cache_block_size */ 0, /* enable_prefetches_log */ false);

        read_buffer.prefetch(Priority{0});

        std::atomic<size_t> ready{0};
        std::array<std::string, num_threads> errors;
        std::vector<std::thread> threads;

        for (size_t t = 0; t < num_threads; ++t)
        {
            threads.emplace_back([&, t]
            {
                /// Barrier, to maximize the chance that the readBigAt calls overlap.
                ready.fetch_add(1);
                while (ready.load() < num_threads)
                    ;

                try
                {
                    /// Threads read different, partially overlapping ranges.
                    const size_t offset = (t < 2) ? 10 * (t + 1) : 50 * t;
                    const size_t count = 150;
                    std::string buf(count, 0);
                    size_t total = 0;
                    while (total < count)
                    {
                        size_t read = read_buffer.readBigAt(buf.data() + total, count - total, offset + total, nullptr);
                        if (read == 0)
                            break;
                        total += read;
                    }
                    if (total != count)
                        errors[t] = fmt::format("short read: {} instead of {}", total, count);
                    else if (memcmp(buf.data(), data.data() + offset, count) != 0)
                        errors[t] = "read data does not match file contents";
                }
                catch (...)
                {
                    errors[t] = getCurrentExceptionMessage(true);
                }
            });
        }

        for (auto & thread : threads)
            thread.join();

        for (size_t t = 0; t < num_threads; ++t)
            ASSERT_EQ(errors[t], "") << "thread " << t << ", iteration " << iteration;
    }
}

/// Concurrent readBigAt calls on a cached buffer constructed with unknown file size: they race
/// on the lazy initialization of file_size (tryGetFileSize), which must be synchronized.
TEST_F(FileCacheTest, CachedReadBufferConcurrentReadBigAtUnknownFileSize)
{
    TestQueryScope query_scope;

    ReadSettings read_settings;
    read_settings.enable_filesystem_cache = true;
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

    const std::string data = makeSourceData(300);
    std::string file_path = fs::current_path() / "test_concurrent_read_big_at_unknown_size";
    writeSourceFile(file_path, data);

    auto read_buffer_creator = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<FakeRemoteReadBuffer>(createReadBufferFromFileBase(file_path, read_settings, std::nullopt, std::nullopt));
    };

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_file_segment_size] = 16;
    settings[FileCacheSetting::max_size] = 1000;
    settings[FileCacheSetting::max_elements] = 100;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;

    auto cache = std::make_shared<DB::FileCache>("concurrent_read_big_at_unknown_size", settings);
    cache->initialize();

    auto key = DB::FileCacheKey::fromPath(file_path);

    constexpr size_t num_threads = 4;
    constexpr size_t num_iterations = 100;

    for (size_t iteration = 0; iteration < num_iterations; ++iteration)
    {
        /// Zero size is treated as unknown: the first readBigAt calls resolve it lazily.
        auto cached_buffer = std::make_shared<CachedOnDiskReadBufferFromFile>(
            file_path, key, cache, FileCache::getCommonOrigin(), read_buffer_creator,
            read_settings.filesystem_cache_settings, DBMS_DEFAULT_BUFFER_SIZE, DBMS_DEFAULT_BUFFER_SIZE,
            "test", /* file_size */ 0, false, false, std::nullopt, nullptr);

        std::atomic<size_t> ready{0};
        std::array<std::string, num_threads> errors;
        std::vector<std::thread> threads;

        for (size_t t = 0; t < num_threads; ++t)
        {
            threads.emplace_back([&, t]
            {
                /// Barrier, to maximize the chance that the readBigAt calls overlap.
                ready.fetch_add(1);
                while (ready.load() < num_threads)
                    ;

                try
                {
                    const size_t offset = 50 * t;
                    const size_t count = 150;
                    std::string buf(count, 0);
                    size_t total = 0;
                    while (total < count)
                    {
                        size_t read = cached_buffer->readBigAt(buf.data() + total, count - total, offset + total, nullptr);
                        if (read == 0)
                            break;
                        total += read;
                    }
                    if (total != count)
                        errors[t] = fmt::format("short read: {} instead of {}", total, count);
                    else if (memcmp(buf.data(), data.data() + offset, count) != 0)
                        errors[t] = "read data does not match file contents";
                }
                catch (...)
                {
                    errors[t] = getCurrentExceptionMessage(true);
                }
            });
        }

        for (auto & thread : threads)
            thread.join();

        for (size_t t = 0; t < num_threads; ++t)
            ASSERT_EQ(errors[t], "") << "thread " << t << ", iteration " << iteration;
    }
}

TEST_F(FileCacheTest, ObserveFilesystemCache)
try
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;
    std::string query_id = "query_id"; /// To work with cache need query_id and query context.

    Poco::XML::DOMParser dom_parser;
    std::string xml(R"CONFIG(<clickhouse>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    getMutableContext().context->setConfig(config);

    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    chassert(&DB::CurrentThread::get() == &thread_status);
    auto query_scope_holder = DB::QueryScope::create(query_context);

    using Order = IFileCachePriority::IterationOrder;
    const size_t file_size = -1; /// the value doesn't really matter because boundary_alignment == 1.
    size_t file_cache_name = 0;
    const auto & user = FileCache::getCommonOrigin();

    /// Every cache has its own directory under `cache_base_path`, which `TearDown` removes.
    auto make_settings = [&](const String & name, FileCachePolicy policy, bool use_split_cache)
    {
        DB::FileCacheSettings settings;
        settings[FileCacheSetting::path] = fs::path(cache_base_path) / name;
        settings[FileCacheSetting::max_size] = 100;
        settings[FileCacheSetting::max_elements] = 10;
        settings[FileCacheSetting::boundary_alignment] = 1;
        settings[FileCacheSetting::load_metadata_asynchronously] = false;
        settings[FileCacheSetting::cache_policy] = policy;
        settings[FileCacheSetting::slru_size_ratio] = 0.5;
        settings[FileCacheSetting::use_split_cache] = use_split_cache;
        settings[FileCacheSetting::split_cache_ratio] = 0.5;
        return settings;
    };

    /// cache miss, init with EMPTY state
    auto add_range = [&](FileCache & cache, const FileCacheKey & key, const FileCacheOriginInfo & origin, size_t offset, size_t size)
    {
        auto holder = cache.getOrSet(key, offset, size, file_size, {}, 0, origin);
        assertEqual(holder, {Range(offset, offset + size - 1)}, {State::EMPTY});
        download(*holder->begin());
    };

    /// A cache hit
    auto hit_range = [&](FileCache & cache, const FileCacheKey & key, const FileCacheOriginInfo & origin, size_t offset, size_t size)
    {
        auto holder = cache.getOrSet(key, offset, size, file_size, {}, 0, origin);
        assertEqual(holder, {Range(offset, offset + size - 1)}, {State::DOWNLOADED});
        increasePriority(holder);
    };

    struct ExpectedSegment
    {
        FileCacheKey key;
        Range range;
        /// `Data` or `System` in a split cache, which is also the directory of the segment there.
        SplitQueue split_queue = SplitQueue::None;
        /// `Protected` or `Probationary` with the SLRU policy.
        SLRUQueue slru_queue = SLRUQueue::None;
    };

    auto assert_observed = [&](const FileSegmentSummaryInfoList & infos, const std::vector<ExpectedSegment> & expected)
    {
        ASSERT_EQ(infos.size(), expected.size());
        for (size_t i = 0; i < infos.size(); ++i)
        {
            const auto & info = infos[i];
            const auto & segment = expected[i];
            ASSERT_EQ(info.priority_rank, i + 1);
            ASSERT_EQ(info.key, segment.key.toString());
            ASSERT_EQ(info.offset, segment.range.left);
            ASSERT_EQ(info.size, segment.range.size());
            ASSERT_EQ(info.state, State::DOWNLOADED);
            ASSERT_EQ(info.user_id, user.user_id);
            ASSERT_EQ(info.split_queue, segment.split_queue);
            ASSERT_EQ(info.slru_queue, segment.slru_queue);
            ASSERT_TRUE(info.path.ends_with(fmt::format("/{}_{}", segment.range.left, segment.range.size())));
            /// For the split cache, checks that the segment is in the directory of its queue.
            ASSERT_TRUE(
                segment.split_queue == SplitQueue::None
                || info.path.contains(fmt::format("/{}/", magic_enum::enum_name(segment.split_queue))));
            ASSERT_TRUE(fs::exists(info.path));
        }
    };

    /// The position of the segment of `info` in `segments`, or `segments.size()` if it is not there.
    auto position_in = [](const std::vector<ExpectedSegment> & segments, const FileSegmentSummaryInfo & info)
    {
        for (size_t i = 0; i < segments.size(); ++i)
            if (info.key == segments[i].key.toString() && info.offset == segments[i].range.left)
                return i;
        return segments.size();
    };

    /// `RANDOM` returns the segments in random order: puts them into the order of `coldest`, and renumbers their ranks,
    /// so that `assert_observed` can compare them with `coldest`.
    auto sorted_as = [&](FileSegmentSummaryInfoList infos, const std::vector<ExpectedSegment> & coldest)
    {
        std::ranges::sort(infos, {}, [&](const FileSegmentSummaryInfo & info) { return position_in(coldest, info); });
        for (size_t i = 0; i < infos.size(); ++i)
            infos[i].priority_rank = i + 1;
        return infos;
    };

    /// Checks a `RANDOM` sample: at most `query_max_elements` distinct segments of `coldest` within `query_max_total_size`,
    /// with distinct ranks.
    auto assert_random_sample
        = [&](FileCache & cache, UInt64 query_max_elements, UInt64 query_max_total_size, const std::vector<ExpectedSegment> & coldest)
    {
        const auto infos = cache.observeFilesystemCache(query_max_elements, query_max_total_size, Order::RANDOM);
        ASSERT_LE(infos.size(), query_max_elements);
        UInt64 total_size = 0;
        std::vector<bool> is_segment_seen(coldest.size());
        std::vector<bool> is_rank_seen(coldest.size() + 1);
        for (const auto & info : infos)
        {
            ASSERT_GE(info.priority_rank, 1);
            ASSERT_LE(info.priority_rank, coldest.size());
            ASSERT_FALSE(is_rank_seen[info.priority_rank]) << "duplicate rank " << info.priority_rank;
            is_rank_seen[info.priority_rank] = true;
            const size_t position = position_in(coldest, info);
            ASSERT_LT(position, coldest.size()) << "unexpected segment " << info.key << ":" << info.offset;
            ASSERT_FALSE(is_segment_seen[position]) << "duplicate segment " << info.key << ":" << info.offset;
            is_segment_seen[position] = true;
            const auto & segment = coldest[position];
            ASSERT_EQ(info.size, segment.range.size());
            ASSERT_EQ(info.split_queue, segment.split_queue);
            ASSERT_EQ(info.slru_queue, segment.slru_queue);
            total_size += info.size;
        }
        ASSERT_LE(total_size, query_max_total_size);
    };

    /// Every segment is in a `RANDOM` sample of `query_max_elements` segments with the probability `query_max_elements / coldest.size()`.
    auto assert_uniform = [&](FileCache & cache, UInt64 query_max_elements, const std::vector<ExpectedSegment> & coldest)
    {
        constexpr size_t trials = 2000;
        std::vector<size_t> hits(coldest.size());
        for (size_t trial = 0; trial < trials; ++trial)
        {
            const auto infos = cache.observeFilesystemCache(query_max_elements, 100, Order::RANDOM);
            ASSERT_EQ(infos.size(), query_max_elements);
            for (const auto & info : infos)
            {
                const size_t position = position_in(coldest, info);
                ASSERT_LT(position, coldest.size());
                ++hits[position];
            }
        }
        /// The standard deviation of a count is at most `sqrt(trials) / 2`, about 22: the tolerance is about 7 of them.
        const double expected = static_cast<double>(trials * query_max_elements) / static_cast<double>(coldest.size());
        for (size_t i = 0; i < hits.size(); ++i)
            ASSERT_NEAR(static_cast<double>(hits[i]), expected, 150) << "segment " << i + 1 << " of `coldest`";
    };

    /// LRU
    {
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), make_settings("observe_lru", FileCachePolicy::LRU, false));
        cache.initialize();
        const auto key = FileCacheKey::fromPath("observe_lru_key");

        add_range(cache, key, user, 0, 10);
        add_range(cache, key, user, 10, 5);
        add_range(cache, key, user, 15, 5);
        hit_range(cache, key, user, 0, 10);
        assertEqual(cache.dumpQueue(), {Range(10, 14), Range(15, 19), Range(0, 9)});

        const ExpectedSegment first{key, Range(10, 14)};
        const ExpectedSegment second{key, Range(15, 19)};
        const ExpectedSegment third{key, Range(0, 9)};

        assert_observed(cache.observeFilesystemCache(10, 100, Order::COLDEST), {first, second, third});
        assert_observed(cache.observeFilesystemCache(10, 100, Order::HOTTEST), {third, second, first});

        /// The walk stops after `query_max_elements` segments.
        assert_observed(cache.observeFilesystemCache(2, 100, Order::COLDEST), {first, second});
        /// The walk stops before the segment which would exceed `query_max_total_size`, even if a later one would fit.
        assert_observed(cache.observeFilesystemCache(10, 9, Order::COLDEST), {first});
        assert_observed(cache.observeFilesystemCache(10, 9, Order::HOTTEST), {});
        /// A segment which fills `query_max_total_size` exactly is returned.
        assert_observed(cache.observeFilesystemCache(10, 10, Order::COLDEST), {first, second});
        assert_observed(cache.observeFilesystemCache(10, 10, Order::HOTTEST), {third});
        assert_observed(cache.observeFilesystemCache(10, 20, Order::COLDEST), {first, second, third});
        assert_observed(cache.observeFilesystemCache(10, 0, Order::COLDEST), {});
        /// Whichever limit is reached first stops the walk.
        assert_observed(cache.observeFilesystemCache(1, 100, Order::HOTTEST), {third});
        assert_observed(cache.observeFilesystemCache(2, 5, Order::COLDEST), {first});

        /// A sample of everything is the whole queue.
        assert_observed(sorted_as(cache.observeFilesystemCache(10, 100, Order::RANDOM), {first, second, third}), {first, second, third});
        assert_observed(cache.observeFilesystemCache(10, 0, Order::RANDOM), {});
        for (size_t i = 0; i < 100; ++i)
        {
            assert_random_sample(cache, 2, 100, {first, second, third});
            /// Only `first` or `second` alone fits.
            assert_random_sample(cache, 10, 9, {first, second, third});
            assert_random_sample(cache, 10, 10, {first, second, third});
        }
        assert_uniform(cache, 1, {first, second, third});
        assert_uniform(cache, 2, {first, second, third});

        /// A cancelled walk returns nothing; one that is not cancelled is not affected by the flag.
        std::atomic<bool> cancelled{true};
        for (const auto order : {Order::COLDEST, Order::HOTTEST, Order::RANDOM})
            assert_observed(cache.observeFilesystemCache(10, 100, order, &cancelled), {});
        cancelled = false;
        assert_observed(cache.observeFilesystemCache(10, 100, Order::COLDEST, &cancelled), {first, second, third});
    }

    /// `max_observed_elements`: requesting more segments throws, unless the cache holds fewer.
    /// `RANDOM` throws if the cache holds more, however few segments are requested.
    {
        auto settings = make_settings("observe_lru_limit", FileCachePolicy::LRU, false);
        settings[FileCacheSetting::max_observed_elements] = 2;
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), settings);
        cache.initialize();
        const auto key = FileCacheKey::fromPath("observe_lru_limit_key");

        add_range(cache, key, user, 0, 5);
        add_range(cache, key, user, 5, 5);
        /// The cache holds only 2 segments, so the request is effectively for 2.
        ASSERT_EQ(cache.observeFilesystemCache(100, 100, Order::COLDEST).size(), 2);
        ASSERT_EQ(cache.observeFilesystemCache(1, 100, Order::RANDOM).size(), 1);

        add_range(cache, key, user, 10, 5);
        ASSERT_EQ(cache.observeFilesystemCache(2, 100, Order::COLDEST).size(), 2);
        ASSERT_EQ(cache.observeFilesystemCache(2, 100, Order::HOTTEST).size(), 2);
        ASSERT_THROW(cache.observeFilesystemCache(1, 100, Order::RANDOM), Exception);
        for (const auto order : {Order::COLDEST, Order::HOTTEST, Order::RANDOM})
            ASSERT_THROW(cache.observeFilesystemCache(3, 100, order), Exception);
    }

    /// SLRU
    {
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), make_settings("observe_slru", FileCachePolicy::SLRU, false));
        cache.initialize();
        const auto key = FileCacheKey::fromPath("observe_slru_key");

        add_range(cache, key, user, 0, 10);
        add_range(cache, key, user, 10, 5);
        add_range(cache, key, user, 15, 5);
        add_range(cache, key, user, 20, 5);
        hit_range(cache, key, user, 0, 10);
        hit_range(cache, key, user, 10, 5);
        assertProbationary(cache.dumpQueue(), {Range(15, 19), Range(20, 24)});
        assertProtected(cache.dumpQueue(), {Range(0, 9), Range(10, 14)});

        const ExpectedSegment probationary_head{key, Range(15, 19), SplitQueue::None, SLRUQueue::Probationary};
        const ExpectedSegment probationary_tail{key, Range(20, 24), SplitQueue::None, SLRUQueue::Probationary};
        const ExpectedSegment protected_head{key, Range(0, 9), SplitQueue::None, SLRUQueue::Protected};
        const ExpectedSegment protected_tail{key, Range(10, 14), SplitQueue::None, SLRUQueue::Protected};

        /// The probationary queue is colder than the protected one.
        assert_observed(
            cache.observeFilesystemCache(10, 100, Order::COLDEST), {probationary_head, probationary_tail, protected_head, protected_tail});
        assert_observed(
            cache.observeFilesystemCache(10, 100, Order::HOTTEST), {protected_tail, protected_head, probationary_tail, probationary_head});

        /// The limits and the ranks continue from the first sub-queue to the second one.
        assert_observed(cache.observeFilesystemCache(3, 100, Order::COLDEST), {probationary_head, probationary_tail, protected_head});
        assert_observed(cache.observeFilesystemCache(3, 100, Order::HOTTEST), {protected_tail, protected_head, probationary_tail});

        /// `query_max_total_size` is filled exactly by the first sub-queue.
        assert_observed(cache.observeFilesystemCache(10, 10, Order::COLDEST), {probationary_head, probationary_tail});
        assert_observed(cache.observeFilesystemCache(10, 15, Order::HOTTEST), {protected_tail, protected_head});
        /// `query_max_total_size` is filled exactly in the second sub-queue.
        assert_observed(cache.observeFilesystemCache(10, 20, Order::COLDEST), {probationary_head, probationary_tail, protected_head});
        assert_observed(cache.observeFilesystemCache(10, 20, Order::HOTTEST), {protected_tail, protected_head, probationary_tail});
        assert_observed(cache.observeFilesystemCache(10, 0, Order::HOTTEST), {});
        /// The first sub-queue stops on `protected_head` (5 + 10 > 14), so the second one is not walked,
        /// even though `probationary_tail` would fit.
        assert_observed(cache.observeFilesystemCache(10, 14, Order::HOTTEST), {protected_tail});

        /// A sample of everything is both queues.
        const std::vector<ExpectedSegment> coldest{probationary_head, probationary_tail, protected_head, protected_tail};
        assert_observed(sorted_as(cache.observeFilesystemCache(10, 100, Order::RANDOM), coldest), coldest);
        for (size_t i = 0; i < 100; ++i)
        {
            assert_random_sample(cache, 2, 100, coldest);
            assert_random_sample(cache, 10, 14, coldest);
        }
        /// The sample is uniform across both sub-queues.
        assert_uniform(cache, 1, coldest);
        assert_uniform(cache, 2, coldest);
        assert_uniform(cache, 3, coldest);
    }

    /// SplitFileCachePriority (with LRU sub-queues)
    {
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), make_settings("observe_split", FileCachePolicy::LRU, true));
        cache.initialize();
        const auto data_key = FileCacheKey::fromPath("observe_split_data_key");
        const auto system_key = FileCacheKey::fromPath("observe_split_system_key");
        const auto data_origin = cache.getCommonOriginWithSegmentKeyType(FileSegmentKeyType::Data);
        const auto system_origin = cache.getCommonOriginWithSegmentKeyType(FileSegmentKeyType::System);

        add_range(cache, data_key, data_origin, 0, 10);
        add_range(cache, data_key, data_origin, 10, 10);
        add_range(cache, system_key, system_origin, 0, 5);
        add_range(cache, system_key, system_origin, 5, 5);
        hit_range(cache, data_key, data_origin, 0, 10);

        const ExpectedSegment data_head{data_key, Range(10, 19), SplitQueue::Data};
        const ExpectedSegment data_tail{data_key, Range(0, 9), SplitQueue::Data};
        const ExpectedSegment system_head{system_key, Range(0, 4), SplitQueue::System};
        const ExpectedSegment system_tail{system_key, Range(5, 9), SplitQueue::System};

        /// The system queue is more important one: 'hottest' walks it first, 'coldest' last, so one order is the reverse of the other.
        assert_observed(cache.observeFilesystemCache(10, 100, Order::COLDEST), {data_head, data_tail, system_head, system_tail});
        assert_observed(cache.observeFilesystemCache(10, 100, Order::HOTTEST), {system_tail, system_head, data_tail, data_head});

        /// The limits and the ranks continue from the first queue to the second one.
        assert_observed(cache.observeFilesystemCache(3, 100, Order::COLDEST), {data_head, data_tail, system_head});
        assert_observed(cache.observeFilesystemCache(3, 100, Order::HOTTEST), {system_tail, system_head, data_tail});
        /// The data queue stops on its second segment (10 + 10 > 15), so the system queue is not walked,
        /// even though `system_head` would fit.
        assert_observed(cache.observeFilesystemCache(10, 15, Order::COLDEST), {data_head});
        /// The data queue stops on its first segment (5 + 5 + 10 > 15).
        assert_observed(cache.observeFilesystemCache(10, 15, Order::HOTTEST), {system_tail, system_head});
        assert_observed(cache.observeFilesystemCache(10, 25, Order::COLDEST), {data_head, data_tail, system_head});
        assert_observed(cache.observeFilesystemCache(10, 25, Order::HOTTEST), {system_tail, system_head, data_tail});
        /// The first queue fills `query_max_total_size` exactly, so the second one is not walked.
        assert_observed(cache.observeFilesystemCache(10, 20, Order::COLDEST), {data_head, data_tail});
        assert_observed(cache.observeFilesystemCache(10, 10, Order::HOTTEST), {system_tail, system_head});
        assert_observed(cache.observeFilesystemCache(10, 30, Order::HOTTEST), {system_tail, system_head, data_tail, data_head});
        assert_observed(cache.observeFilesystemCache(10, 0, Order::COLDEST), {});

        /// A sample of everything is both queues.
        const std::vector<ExpectedSegment> coldest{data_head, data_tail, system_head, system_tail};
        assert_observed(sorted_as(cache.observeFilesystemCache(10, 100, Order::RANDOM), coldest), coldest);
        for (size_t i = 0; i < 100; ++i)
        {
            assert_random_sample(cache, 2, 100, coldest);
            assert_random_sample(cache, 10, 15, coldest);
        }
        /// The sample is uniform across both sub-queues.
        assert_uniform(cache, 1, coldest);
        assert_uniform(cache, 2, coldest);
        assert_uniform(cache, 3, coldest);
    }

    /// SplitFileCachePriority with SLRU sub-queues: both the split and the SLRU queue are reported.
    {
        ++file_cache_name;
        auto cache = DB::FileCache(std::to_string(file_cache_name), make_settings("observe_split_slru", FileCachePolicy::SLRU, true));
        cache.initialize();
        const auto data_key = FileCacheKey::fromPath("observe_split_slru_data_key");
        const auto system_key = FileCacheKey::fromPath("observe_split_slru_system_key");
        const auto data_origin = cache.getCommonOriginWithSegmentKeyType(FileSegmentKeyType::Data);
        const auto system_origin = cache.getCommonOriginWithSegmentKeyType(FileSegmentKeyType::System);

        add_range(cache, data_key, data_origin, 0, 5);
        add_range(cache, data_key, data_origin, 5, 5);
        add_range(cache, system_key, system_origin, 0, 5);
        hit_range(cache, data_key, data_origin, 0, 5);

        const ExpectedSegment data_probationary{data_key, Range(5, 9), SplitQueue::Data, SLRUQueue::Probationary};
        const ExpectedSegment data_protected{data_key, Range(0, 4), SplitQueue::Data, SLRUQueue::Protected};
        const ExpectedSegment system_probationary{system_key, Range(0, 4), SplitQueue::System, SLRUQueue::Probationary};

        assert_observed(
            cache.observeFilesystemCache(10, 100, Order::COLDEST), {data_probationary, data_protected, system_probationary});
        assert_observed(
            cache.observeFilesystemCache(10, 100, Order::HOTTEST), {system_probationary, data_protected, data_probationary});
    }
}
catch (...)
{
    LOG_ERROR(testLog(), "{}", getCurrentExceptionMessage(true));
    throw;
}

TEST_F(FileCacheTest, SLRUPromotionSkippedWhilePriorityGuardIsBusy)
{
    /// Making room in the protected queue walks it under the priority read lock. The walk is
    /// best-effort: while a writer holds the guard the hit is not promoted and nothing blocks.
    /// Before that, the promotion below waited for the lock held by this thread.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 100;
    settings[FileCacheSetting::max_elements] = 20;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    /// Protected: 50 bytes / 10 elements.
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    /// The random correctness check takes the priority read lock, which this thread holds below.
    settings[FileCacheSetting::check_cache_probability] = 0;

    auto cache = std::make_shared<DB::FileCache>("slru_promotion_busy_guard", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = -1;
    const auto key = DB::FileCacheKey::fromPath("promotion_busy_guard_key");

    auto add_range = [&](size_t offset, size_t size)
    {
        auto holder = cache->getOrSet(key, offset, size, file_size, {}, 0, user);
        download(holder);
        return holder;
    };
    auto hit = [&](size_t offset, size_t size)
    {
        auto holder = cache->getOrSet(key, offset, size, file_size, {}, 0, user);
        increasePriority(holder);
        return holder;
    };
    const auto skipped_event = ProfileEvents::FilesystemCacheSkippedBusyPriorityLock;

    auto first = add_range(0, 10);
    auto & priority_guard = first->front().getQueueIterator()->getPriorityGuard();
    /// Released, so that [0, 9] stays releasable for the downgrade at the end.
    first = nullptr;

    /// Fill protected to its 50-byte limit, so that the next promotion has to walk it.
    add_range(10, 20);
    add_range(30, 20);
    hit(0, 10);
    hit(10, 20);
    hit(30, 20);
    assertProtected(cache->dumpQueue(), { Range(0, 9), Range(10, 29), Range(30, 49) });

    add_range(50, 10);
    {
        const auto skipped_before = ProfileEvents::global_counters[skipped_event];
        auto busy_guard = priority_guard.writeLock();
        hit(50, 10);
        ASSERT_EQ(ProfileEvents::global_counters[skipped_event], skipped_before + 1);
    }
    assertProtected(cache->dumpQueue(), { Range(0, 9), Range(10, 29), Range(30, 49) });
    assertProbationary(cache->dumpQueue(), { Range(50, 59) });

    /// With the guard free the same hit downgrades [0, 9] and promotes.
    increasePriorityWhenGuardIsFree(cache->getOrSet(key, 50, 10, file_size, {}, 0, user));
    assertProtected(cache->dumpQueue(), { Range(10, 29), Range(30, 49), Range(50, 59) });
    assertProbationary(cache->dumpQueue(), { Range(0, 9) });
}

TEST_F(FileCacheTest, SLRUConcurrentPromotionsResumeProtectedWalk)
{
    /// Concurrent promotions share the `Promotion` cursor over the protected queue: the second
    /// one resumes after the in-use entries the first one skipped instead of rescanning the head.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 100;
    settings[FileCacheSetting::max_elements] = 20;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::SLRU;
    /// Protected: 50 bytes / 10 elements.
    settings[FileCacheSetting::slru_size_ratio] = 0.5;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;

    auto cache = std::make_shared<DB::FileCache>("slru_promotion_cursor", settings);
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = -1;
    const auto key = DB::FileCacheKey::fromPath("promotion_cursor_key");

    auto add_range = [&](size_t offset, size_t size)
    {
        auto holder = cache->getOrSet(key, offset, size, file_size, {}, 0, user);
        download(holder);
    };
    auto hit = [&](size_t offset, size_t size)
    {
        auto holder = cache->getOrSet(key, offset, size, file_size, {}, 0, user);
        increasePriority(holder);
        return holder;
    };

    /// Fill protected to its 50-byte limit. The holders keep [0, 19] and [30, 49] in use,
    /// so every downgrade walk has to skip them.
    add_range(0, 20);
    add_range(20, 10);
    add_range(30, 20);
    auto held_head = hit(0, 20);
    hit(20, 10);
    auto held_third = hit(30, 20);
    assertProtected(cache->dumpQueue(), { Range(0, 19), Range(20, 29), Range(30, 49) });

    add_range(50, 10);
    add_range(60, 10);
    add_range(70, 10);
    assertProbationary(cache->dumpQueue(), { Range(50, 59), Range(60, 69), Range(70, 79) });

    const auto reused_before = ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictionReusedIterator];

    /// The first promoter parks inside the move, so the two promotions below count as concurrent.
    const std::string pause_point = "file_cache_slru_pause_promotion_before_downgrade";
    FailPointInjection::enableFailPoint(pause_point);
    std::thread parked_promoter([&]
    {
        DB::ThreadStatus parked_thread_status;
        hit(50, 10);
    });
    SCOPE_EXIT({
        FailPointInjection::disableFailPoint(pause_point);
        if (parked_promoter.joinable())
            parked_promoter.join();
    });
    FailPointInjection::waitForPause(pause_point);

    /// Walks from the head: skips [0, 19], downgrades [20, 29] and leaves the cursor on it.
    hit(60, 10);
    assertProtected(cache->dumpQueue(), { Range(0, 19), Range(30, 49), Range(60, 69) });
    ASSERT_EQ(ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictionReusedIterator], reused_before);

    /// Resumes from the cursor: skips [30, 49] and downgrades [60, 69] without revisiting [0, 19].
    hit(70, 10);
    assertProtected(cache->dumpQueue(), { Range(0, 19), Range(30, 49), Range(70, 79) });
    ASSERT_EQ(ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictionReusedIterator], reused_before + 1);

    /// Alone again, the parked promoter walks from the head and downgrades [70, 79].
    FailPointInjection::disableFailPoint(pause_point);
    parked_promoter.join();
    assertProtected(cache->dumpQueue(), { Range(0, 19), Range(30, 49), Range(50, 59) });
    ASSERT_EQ(ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictionReusedIterator], reused_before + 1);
}

TEST_F(FileCacheTest, FreeSpaceKeepingWhenQueueDrainedConcurrently)
{
    /// Queue size decrements do not take the cache state lock, so the queue can be drained while the
    /// free space keeping task holds it between its size read and its eviction info: nothing to evict.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const std::string stall_point = "file_cache_stall_free_space_ratio_keeping_thread";
    const std::string pause_point = "file_cache_pause_free_space_keeping_after_size_read";

    auto counter = [](ProfileEvents::Event event) { return ProfileEvents::global_counters[event]; };

    auto check = [&](FileCachePolicy policy, const std::string & path, const std::string & name)
    {
        DB::FileCacheSettings settings;
        settings[FileCacheSetting::path] = path;
        settings[FileCacheSetting::max_size] = 100;
        settings[FileCacheSetting::max_elements] = 20;
        settings[FileCacheSetting::boundary_alignment] = 1;
        settings[FileCacheSetting::cache_policy] = policy;
        settings[FileCacheSetting::slru_size_ratio] = 0.5;
        /// Desired size is 20 bytes, no elements target.
        settings[FileCacheSetting::keep_free_space_size_ratio] = 0.8;
        settings[FileCacheSetting::keep_free_space_eviction_threads] = 1;
        settings[FileCacheSetting::check_cache_probability] = 0;
        settings[FileCacheSetting::load_metadata_asynchronously] = false;

        /// The first run of the task waits until the cache is filled.
        FailPointInjection::enableFailPoint(stall_point);
        auto cache = std::make_shared<DB::FileCache>(name, settings);
        SCOPE_EXIT({
            FailPointInjection::disableFailPoint(pause_point);
            FailPointInjection::disableFailPoint(stall_point);
        });
        cache->initialize();

        const auto & user = FileCache::getCommonOrigin();
        const size_t file_size = -1;
        const auto key = DB::FileCacheKey::fromPath(name);
        for (size_t offset = 0; offset < 40; offset += 10)
        {
            auto holder = cache->getOrSet(key, offset, 10, file_size, {}, 0, user);
            download(holder);
        }
        ASSERT_EQ(cache->getUsedCacheSize(), 40);

        /// The task now holds the state lock with a size target of 20 bytes.
        FailPointInjection::enableFailPoint(pause_point);
        FailPointInjection::disableFailPoint(stall_point);
        FailPointInjection::waitForPause(pause_point);

        const auto nothing_to_evict_before = counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadNothingToEvict);
        const auto runs_before = counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadRun);
        const auto no_candidates_before = counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadNoCandidates);
        const auto errors_before = counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadErrors);

        for (size_t offset = 0; offset < 40; offset += 10)
            cache->removeFileSegment(key, offset, user.user_id);
        ASSERT_EQ(cache->getUsedCacheSize(), 0);

        FailPointInjection::disableFailPoint(pause_point);

        Stopwatch watch;
        while (counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadNothingToEvict) == nothing_to_evict_before
               && counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadRun) == runs_before
               && counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadErrors) == errors_before)
        {
            ASSERT_LT(watch.elapsedSeconds(), 30) << "The free space keeping task did not finish its run";
            sleepForMilliseconds(10);
        }
        ASSERT_EQ(counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadErrors), errors_before);
        ASSERT_EQ(counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadRun), runs_before);
        ASSERT_EQ(counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadNothingToEvict), nothing_to_evict_before + 1);
        ASSERT_EQ(counter(ProfileEvents::FilesystemCacheFreeSpaceKeepingThreadNoCandidates), no_candidates_before);
    };

    {
        SCOPED_TRACE("LRU");
        check(FileCachePolicy::LRU, cache_base_path, "free_space_drained_lru");
    }
    ASSERT_FALSE(HasFatalFailure());
    {
        SCOPED_TRACE("SLRU");
        check(FileCachePolicy::SLRU, cache_base_path2, "free_space_drained_slru");
    }
}

namespace
{

/// One efficiency granule, and a file segment of 8 granules: reads in whole granules give exact values.
constexpr size_t G = FileSegmentEfficiency::GRANULE_SIZE;
constexpr size_t S = 8 * G;
/// An efficiency window that the real time of a test never reaches the end of: the tests move to
/// the next window only with `shiftTimeForTesting`.
constexpr UInt64 W = 3600;

/// A small LRU cache that holds 8 file segments of `S` bytes.
FileCacheSettings efficiencyCacheSettings(UInt64 window_sec)
{
    FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = 8 * S;
    settings[FileCacheSetting::max_elements] = 16;
    settings[FileCacheSetting::max_file_segment_size] = S;
    settings[FileCacheSetting::boundary_alignment] = S;
    settings[FileCacheSetting::reserve_granularity] = 2 * G;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    settings[FileCacheSetting::efficiency_window_sec] = window_sec;
    return settings;
}

DB::ContextMutablePtr makeEfficiencyQueryContext(const String & query_id)
{
    ServerUUID::setRandomForUnitTests();
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"(<clickhouse></clickhouse>)");
    getMutableContext().context->setConfig(new Poco::Util::XMLConfiguration(document));
    auto query_context = DB::Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    return query_context;
}

/// Counts the reads of a held file segment in the cache counters, as `system.filesystem_cache` does. Without it,
/// they count at the release of the holder.
void countReads(const FileSegmentPtr & segment)
{
    FileSegment::getInfo(segment);
}

}

TEST_F(FileCacheTest, EfficiencyWindow)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_window_test"));
    auto cache = DB::FileCache("efficiency_window", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_window_key");
    auto next_window = [&]
    {
        cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
        return cache.getEfficiency().getSnapshot();
    };
    auto expect = [&](const FileCacheEfficiency::Snapshot & snapshot, UInt64 active, UInt64 passive)
    {
        EXPECT_EQ(snapshot.active_bytes, active);
        EXPECT_EQ(snapshot.passive_bytes, passive);
        EXPECT_EQ(snapshot.active_bytes + snapshot.passive_bytes + snapshot.idle_bytes, cache.getSegmentSizes().getBytes());
    };

    auto holder_a = cache.getOrSet(key, 0, S, 8 * S, {}, 0, user);
    auto a = get(holder_a, 0);
    download(a);
    auto holder_b = cache.getOrSet(key, S, S, 8 * S, {}, 0, user);
    auto b = get(holder_b, 0);
    download(b);
    EXPECT_FALSE(FileSegment::getInfo(b).efficiency->last_hit_windows_ago.has_value());

    /// Window 0: A is read in full; B is not read and stays idle.
    a->markRead(0, S);
    EXPECT_EQ(FileSegment::getInfo(a).efficiency->active_bytes, S);
    expect(next_window(), /*active=*/S, /*passive=*/0);
    EXPECT_EQ(FileSegment::getInfo(a).efficiency->idle_bytes, S);
    EXPECT_EQ(FileSegment::getInfo(a).efficiency->last_hit_windows_ago, 1);

    /// Window 1: a 16-byte read of A counts its whole granule.
    a->markRead(G + 10, 16);
    countReads(a);
    expect(next_window(), G, 7 * G);

    /// Window 2: no reads.
    expect(next_window(), 0, 0);

    /// Window 3: removing an unread file segment does not change the window.
    a->markRead(0, G);
    countReads(a);
    holder_b = nullptr;
    b.reset();
    cache.removeFileSegment(key, S, user.user_id);
    expect(next_window(), G, 7 * G);

    /// Window 4: a read file segment leaves the window when it is removed.
    a->markRead(0, G);
    holder_a = nullptr;
    a.reset();
    cache.removeFileSegment(key, 0, user.user_id);
    expect(next_window(), 0, 0);

    /// Window 5: reserve-ahead growth and the shrink at completion of a read file segment.
    {
        auto holder_c = cache.getOrSet(key, 2 * S, S, 8 * S, {}, 0, user);
        auto c = get(holder_c, 0);
        ASSERT_EQ(c->getOrSetDownloader(), FileSegment::getCallerId());
        auto key_str = key.toString();
        fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
        auto write_granule = [&]
        {
            std::string data(G, '0');
            c->write(data.data(), G, c->getCurrentWriteOffset());
        };
        std::string failure_reason;
        FileCacheReserveAhead reserve_ahead;
        auto reserve_granule = [&]
        {
            return c->reserve(G, 1000, failure_reason, /*reserve_stat=*/nullptr, /*reserve_hint=*/std::nullopt, &reserve_ahead);
        };
        ASSERT_TRUE(reserve_granule());   /// the first reservation is exact: G
        write_granule();
        c->markRead(2 * S, G);            /// active G, passive 0
        ASSERT_TRUE(reserve_granule());   /// reserves ahead 2 * G (`reserve_granularity`): passive 2 * G
        write_granule();
        ASSERT_EQ(c->getReservedSize(), 3 * G);
    }
    /// The shrink at completion returns the G bytes that were not written: passive G.
    expect(next_window(), G, G);

    /// Window 6: a read past the end of a file segment of `G + 100` bytes stops at its end.
    auto short_key = FileCacheKey::fromPath("efficiency_window_short");
    auto holder_d = cache.getOrSet(short_key, 0, G + 100, /*file_size=*/G + 100, {}, 0, user);
    auto d = get(holder_d, 0);
    ASSERT_EQ(d->range().size(), G + 100);
    download(d);
    d->markRead(G + 90, 110);
    EXPECT_EQ(FileSegment::getInfo(d).efficiency->active_bytes, 100);
    expect(next_window(), 100, G);

    /// Window 7: eviction (of C, then D) removes the share of a read file segment.
    d->markRead(0, G + 100);
    holder_d = nullptr;
    d.reset();
    auto filler_key = FileCacheKey::fromPath("efficiency_window_filler");
    for (size_t i = 0; i < 8; ++i)
    {
        auto holder = cache.getOrSet(filler_key, i * S, S, /*file_size=*/8 * S, {}, 0, user);
        download(get(holder, 0));
    }
    expect(next_window(), 0, 0);
}

TEST_F(FileCacheTest, EfficiencyConcurrentFirstRead)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_concurrent_test"));
    auto cache = DB::FileCache("efficiency_concurrent", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_concurrent_key");
    auto holder = cache.getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    download(segment);

    /// The first reads create the tracker concurrently, while another thread counts the reads.
    std::atomic<bool> done = false;
    std::thread counting([&]
    {
        while (!done.load())
            countReads(segment);
    });
    std::vector<std::thread> threads;
    for (size_t i = 0; i < 8; ++i)
        threads.emplace_back([&, i] { segment->markRead(i * G, G); });
    for (auto & thread : threads)
        thread.join();
    done = true;
    counting.join();
    holder = nullptr;

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, S);
    EXPECT_EQ(snapshot.passive_bytes, 0);
}

TEST_F(FileCacheTest, EfficiencyReadsCountAtRelease)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_release_test"));
    auto cache = DB::FileCache("efficiency_release", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_release_key");
    auto holder = cache.getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    download(segment);

    /// A read in window 0 counts when its holder releases the file segment, in window 1.
    segment->markRead(0, G);
    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    EXPECT_EQ(cache.getEfficiency().getSnapshot().active_bytes, 0);
    holder = nullptr;

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, G);
    EXPECT_EQ(snapshot.passive_bytes, S - G);
}

TEST_F(FileCacheTest, EfficiencyIdleExcludesTemporaryData)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_temporary_test"));
    auto cache = DB::FileCache("efficiency_temporary", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto holder = cache.getOrSet(FileCacheKey::fromPath("efficiency_temporary_key"), 0, S, /*file_size=*/S, {}, 0, user);
    download(get(holder, 0));

    auto temporary_key = FileCacheKey::fromPath("efficiency_temporary_data");
    auto temporary_holder = cache.set(temporary_key, 0, G, CreateFileSegmentSettings(FileSegmentKind::Ephemeral), user);
    auto & temporary = temporary_holder->front();
    ASSERT_EQ(temporary.getOrSetDownloader(), FileSegment::getCallerId());
    std::string failure_reason;
    ASSERT_TRUE(temporary.reserve(G, 1000, failure_reason));
    fs::create_directories(cache.getKeyPath(temporary_key, user));
    std::string data(G, '0');
    temporary.write(data.data(), data.size(), temporary.getCurrentWriteOffset());
    EXPECT_EQ(cache.getUsedCacheSize(), S + G);

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    EXPECT_EQ(cache.getEfficiency().getSnapshot().idle_bytes, S);
}

TEST_F(FileCacheTest, EfficiencyDisabled)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_disabled_test"));
    auto cache = DB::FileCache("efficiency_disabled", efficiencyCacheSettings(0));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_disabled_key");
    auto holder = cache.getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    download(segment);
    segment->markRead(0, S);

    EXPECT_FALSE(FileSegment::getInfo(segment).efficiency.has_value());
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes + snapshot.passive_bytes + snapshot.idle_bytes, 0);
}

TEST_F(FileCacheTest, EfficiencyLastGranuleCut)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_granule_test"));
    /// Alignment 1 makes the shrink exact.
    auto settings = efficiencyCacheSettings(W);
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::reserve_granularity] = 0;
    auto cache = DB::FileCache("efficiency_granule", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    /// A file segment that shrinks to 10 bytes before its first read counts 10 bytes.
    auto shrunk_key = FileCacheKey::fromPath("efficiency_granule_shrunk");
    {
        auto holder = cache.getOrSet(shrunk_key, 0, S, /*file_size=*/4 * S, {}, 0, user);
        auto segment = get(holder, 0);
        ASSERT_EQ(segment->range().size(), S);
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        ASSERT_TRUE(segment->reserve(10, 1000, failure_reason));
        auto key_str = shrunk_key.toString();
        fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
        std::string data(10, '0');
        segment->write(data.data(), 10, segment->getCurrentWriteOffset());
    }
    auto holder_shrunk = cache.getOrSet(shrunk_key, 0, 10, /*file_size=*/4 * S, {}, 0, user);
    auto shrunk = get(holder_shrunk, 0);
    ASSERT_EQ(shrunk->range().size(), 10);
    ASSERT_EQ(shrunk->state(), State::DOWNLOADED);
    shrunk->markRead(0, 10);
    EXPECT_EQ(FileSegment::getInfo(shrunk).efficiency->active_bytes, 10);

    /// The last granule of a file segment of `2 * G + 1001` bytes is cut at its end.
    auto odd_key = FileCacheKey::fromPath("efficiency_granule_odd");
    auto holder_odd = cache.getOrSet(odd_key, 0, 2 * G + 1001, /*file_size=*/2 * G + 1001, {}, 0, user);
    auto odd = get(holder_odd, 0);
    ASSERT_EQ(odd->range().size(), 2 * G + 1001);
    download(odd);
    odd->markRead(0, 2 * G + 1001);
    EXPECT_EQ(FileSegment::getInfo(odd).efficiency->active_bytes, 2 * G + 1001);
}

TEST_F(FileCacheTest, EfficiencyStaleClockCountsInCurrentWindow)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_stale_clock_test"));
    auto cache = DB::FileCache("efficiency_stale_clock", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_stale_clock_key");
    auto holder = cache.getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    download(segment);

    /// Another reader rotates to window 1.
    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    cache.getEfficiency().getSnapshot();

    /// A release that reads the clock before the rotation counts in the current window: it starts window 1 for
    /// the file segment, and a later count adds to it.
    cache.getEfficiency().shiftTimeForTesting(-std::chrono::seconds(W / 2));
    segment->markRead(0, G);
    segment->markRead(G, G);
    holder = nullptr;

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W / 2));
    segment->markRead(2 * G, G);
    EXPECT_EQ(FileSegment::getInfo(segment).efficiency->active_bytes, 3 * G);

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, 3 * G);
    EXPECT_EQ(snapshot.passive_bytes, 5 * G);
}

TEST_F(FileCacheTest, EfficiencyEvictedNoHitBytes)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_no_hit_test"));
    auto cache = DB::FileCache("efficiency_no_hit", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_no_hit_key");
    auto no_hit_bytes = [] { return ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictedNoHitBytes]; };

    /// A: filled and entered again by its filler, which `hits_count` counts as a hit; never served from the cache.
    {
        auto holder = cache.getOrSet(key, 0, S, 8 * S, {}, 0, user);
        auto a = get(holder, 0);
        download(a);
        a->increasePriority();
        ASSERT_EQ(a->getHitsCount(), 1);
    }
    /// B: served from the cache.
    {
        auto holder = cache.getOrSet(key, S, S, 8 * S, {}, 0, user);
        auto b = get(holder, 0);
        download(b);
        b->markRead(S, S);
    }

    /// Eight new file segments fill the cache: LRU evicts A, then B.
    const auto before = no_hit_bytes();
    auto filler_key = FileCacheKey::fromPath("efficiency_no_hit_filler");
    for (size_t i = 0; i < 8; ++i)
    {
        auto holder = cache.getOrSet(filler_key, i * S, S, /*file_size=*/8 * S, {}, 0, user);
        download(get(holder, 0));
        if (i == 6)
            EXPECT_EQ(no_hit_bytes() - before, S);   /// A is evicted.
    }
    EXPECT_EQ(no_hit_bytes() - before, S);   /// B was served, so it adds nothing.
}

TEST_F(FileCacheTest, EfficiencyEvictedNoHitBytesAfterReload)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_no_hit_reload_test"));
    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_no_hit_reload_key");
    auto no_hit_bytes = [] { return ProfileEvents::global_counters[ProfileEvents::FilesystemCacheEvictedNoHitBytes]; };

    /// A file segment served from the cache before a restart.
    {
        auto cache = DB::FileCache("efficiency_no_hit_reload", efficiencyCacheSettings(W));
        cache.initialize();
        auto holder = cache.getOrSet(key, 0, S, /*file_size=*/S, {}, 0, user);
        auto segment = get(holder, 0);
        download(segment);
        segment->markRead(0, S);
    }

    /// The cache loads it on startup as not served, so its eviction counts as no-hit.
    auto cache = DB::FileCache("efficiency_no_hit_reload", efficiencyCacheSettings(W));
    cache.initialize();
    ASSERT_EQ(cache.getUsedCacheSize(), S);
    const auto before = no_hit_bytes();
    auto filler_key = FileCacheKey::fromPath("efficiency_no_hit_reload_filler");
    for (size_t i = 0; i < 8; ++i)
    {
        auto holder = cache.getOrSet(filler_key, i * S, S, /*file_size=*/8 * S, {}, 0, user);
        download(get(holder, 0));
    }
    EXPECT_EQ(no_hit_bytes() - before, S);
}

TEST_F(FileCacheTest, EfficiencySegmentWindows)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_segment_windows_test"));
    auto cache = DB::FileCache("efficiency_segment_windows", efficiencyCacheSettings(W));
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_segment_windows_key");
    auto holder = cache.getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    download(segment);
    auto expect = [&](UInt64 active, UInt64 passive, UInt64 idle, std::optional<UInt64> last_hit_windows_ago, UInt64 last_hit_active,
        UInt64 last_hit_passive)
    {
        const auto info = FileSegment::getInfo(segment).efficiency.value();
        EXPECT_EQ(info.active_bytes, active);
        EXPECT_EQ(info.passive_bytes, passive);
        EXPECT_EQ(info.idle_bytes, idle);
        EXPECT_EQ(info.last_hit_windows_ago, last_hit_windows_ago);
        EXPECT_EQ(info.last_hit_active_bytes, last_hit_active);
        EXPECT_EQ(info.last_hit_passive_bytes, last_hit_passive);
    };

    /// Window 0: read in full.
    segment->markRead(0, S);
    expect(S, 0, 0, std::nullopt, 0, 0);

    /// Window 1: a narrow read; the earlier hit window is window 0.
    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    segment->markRead(0, G);
    expect(G, 7 * G, 0, 1, S, 0);

    /// Window 2: no read; the latest hit window is window 1.
    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    expect(0, 0, S, 1, G, 7 * G);
}

TEST_F(FileCacheTest, EfficiencyCacheWriterCountsOnlyAnotherFill)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_cache_writer_test"));
    auto cache = std::make_shared<DB::FileCache>("efficiency_cache_writer", efficiencyCacheSettings(W));
    cache->initialize();

    const auto & user = FileCache::getCommonOrigin();
    auto key = FileCacheKey::fromPath("efficiency_cache_writer_key");
    auto holder = cache->getOrSet(key, 0, S, S, {}, 0, user);
    auto segment = get(holder, 0);
    FileSegmentsHolderSharedPtr shared_holder = std::move(holder);
    auto key_str = key.toString();
    fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);

    auto chain = [](size_t offset, size_t size)
    {
        auto buffer = std::make_shared<OwnedChainedBuffer>(size);
        memset(buffer->data(), '0', size);
        ChainedBuffers chained;
        chained.append(ChainedBufferNode{std::move(buffer), 0, size, offset});
        return chained;
    };
    auto fill = [&](DiskCacheWriter & writer, size_t offset, size_t size)
    {
        auto role = writer.takeFillRole();
        ASSERT_TRUE(role);
        ASSERT_EQ(writer.write(chain(offset, size), role), size);
    };
    auto active = [&] { return FileSegment::getInfo(segment).efficiency->active_bytes; };

    const DB::FilesystemCacheSettings settings;
    DiskCacheWriter a(cache, /*object_file_offset=*/0, settings, shared_holder, ByteRange{0, S});
    DiskCacheWriter b(cache, /*object_file_offset=*/0, settings, shared_holder, ByteRange{0, S});

    /// A writer that serves its own fill does not reuse the cache.
    fill(a, 0, 2 * G);
    EXPECT_EQ(a.read(ByteRange{0, 2 * G}).totalBytes(), 2 * G);
    EXPECT_EQ(active(), 0);

    /// The bytes of another writer are a cache hit; own ones are still not.
    fill(b, 2 * G, G);
    EXPECT_EQ(a.read(ByteRange{0, 3 * G}).totalBytes(), 3 * G);
    EXPECT_EQ(active(), G);
    EXPECT_EQ(b.read(ByteRange{0, 3 * G}).totalBytes(), 3 * G);
    EXPECT_EQ(active(), 3 * G);

    /// After another writer, a new fill of A does not cover the bytes of B.
    fill(a, 3 * G, G);
    cache->getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    EXPECT_EQ(a.read(ByteRange{2 * G, 2 * G}).totalBytes(), 2 * G);
    EXPECT_EQ(active(), G);
}

TEST_F(FileCacheTest, EfficiencyShrinkWithinWindow)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_shrink_test"));
    /// Alignment 1 makes the shrink exact.
    auto settings = efficiencyCacheSettings(W);
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::reserve_granularity] = 0;
    auto cache = DB::FileCache("efficiency_shrink", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    /// A hit before the shrink starts the window while the segment is still `S` bytes.
    auto key = FileCacheKey::fromPath("efficiency_shrink_key");
    uintptr_t before_shrink = 0;
    {
        auto holder = cache.getOrSet(key, 0, S, /*file_size=*/4 * S, {}, 0, user);
        auto segment = get(holder, 0);
        before_shrink = reinterpret_cast<uintptr_t>(segment.get());
        ASSERT_EQ(segment->range().size(), S);
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        ASSERT_TRUE(segment->reserve(2 * G + 100, 1000, failure_reason));
        auto key_str = key.toString();
        fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
        std::string data(2 * G + 100, '0');
        segment->write(data.data(), data.size(), segment->getCurrentWriteOffset());
        segment->markRead(0, G);
    }

    /// The last holder shrank the same segment to its downloaded size. A hit on the new tail in the
    /// same window counts only the bytes up to the new end.
    auto holder = cache.getOrSet(key, 0, 2 * G + 100, /*file_size=*/4 * S, {}, 0, user);
    auto segment = get(holder, 0);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(segment.get()), before_shrink);
    ASSERT_EQ(segment->range().size(), 2 * G + 100);
    segment->markRead(2 * G, 100);
    EXPECT_EQ(FileSegment::getInfo(segment).efficiency->active_bytes, G + 100);

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, G + 100);
    EXPECT_EQ(snapshot.passive_bytes, G);
}

TEST_F(FileCacheTest, EfficiencyShrinkAfterTailHit)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_shrink_tail_test"));
    /// Alignment 1 makes the shrink exact.
    auto settings = efficiencyCacheSettings(W);
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::reserve_granularity] = 0;
    auto cache = DB::FileCache("efficiency_shrink_tail", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    /// The hit counts a whole granule, which becomes the cut last granule when the segment shrinks to its
    /// 100 downloaded bytes.
    auto key = FileCacheKey::fromPath("efficiency_shrink_tail_key");
    {
        auto holder = cache.getOrSet(key, 0, S, /*file_size=*/4 * S, {}, 0, user);
        auto segment = get(holder, 0);
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        ASSERT_TRUE(segment->reserve(G, 1000, failure_reason));
        auto key_str = key.toString();
        fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
        std::string data(100, '0');
        segment->write(data.data(), data.size(), segment->getCurrentWriteOffset());
        segment->markRead(0, 100);
    }

    /// The removal takes back what the hit and the shrink left, so the empty cache has no active bytes.
    cache.removeAllReleasable(user.user_id);
    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, 0);
    EXPECT_EQ(snapshot.passive_bytes, 0);
    EXPECT_EQ(snapshot.idle_bytes, 0);
}

TEST(FileCacheSegmentSizes, Buckets)
{
    const FileCacheSegmentSizes sizes(4_MiB);
    auto expect = [&](size_t range_size, UInt8 bucket, bool large)
    {
        const auto size_class = sizes.getClass(range_size);
        EXPECT_EQ(size_class.bucket, bucket) << range_size;
        EXPECT_EQ(size_class.large, large) << range_size;
    };
    expect(1, 0, false);
    expect(512_KiB, 0, false);
    expect(512_KiB + 1, 1, false);
    expect(4_MiB, 3, false);
    expect(4_MiB + 1, 4, true);
    expect(16_MiB, 5, true);
    expect(16_MiB + 1, 6, true);
    expect(32_MiB, 6, true);

    EXPECT_EQ(FileCacheSegmentSizes::getBucketName(0), "524288");
    EXPECT_EQ(FileCacheSegmentSizes::getBucketName(5), "16777216");
    EXPECT_EQ(FileCacheSegmentSizes::getBucketName(6), "inf");
}

namespace
{

void expectSegmentSizes(FileCache & cache, const std::map<size_t, FileCacheSegmentSizes::Bucket> & expected, UInt64 large_bytes)
{
    const auto buckets = cache.getSegmentSizes().getBuckets();
    for (size_t i = 0; i < buckets.size(); ++i)
    {
        const auto it = expected.find(i);
        const auto bucket = it == expected.end() ? FileCacheSegmentSizes::Bucket{} : it->second;
        EXPECT_EQ(buckets[i].segments, bucket.segments) << "bucket " << FileCacheSegmentSizes::getBucketName(i);
        EXPECT_EQ(buckets[i].bytes, bucket.bytes) << "bucket " << FileCacheSegmentSizes::getBucketName(i);
    }
    EXPECT_EQ(cache.getSegmentSizes().getLargeBytes(), large_bytes);
}

}

TEST_F(FileCacheTest, SegmentSizes)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("segment_sizes_test"));
    /// File segments up to `4 * S` (2 MiB), aligned to `S` (512 KiB, the first bucket bound).
    auto settings = efficiencyCacheSettings(0);
    settings[FileCacheSetting::max_size] = 32 * S;
    settings[FileCacheSetting::max_file_segment_size] = 4 * S;
    settings[FileCacheSetting::reserve_granularity] = 0;
    const auto & user = FileCache::getCommonOrigin();
    const size_t bucket_512k = 0;
    const size_t bucket_2m = 2;

    {
        auto cache = DB::FileCache("segment_sizes", settings);
        cache.initialize();

        /// A file segment counts when its downloader releases it, not at each reservation.
        auto key = FileCacheKey::fromPath("segment_sizes_key");
        {
            auto holder = cache.getOrSet(key, 0, 4 * S, /*file_size=*/4 * S, {}, 0, user);
            auto segment = get(holder, 0);
            ASSERT_EQ(segment->range().size(), 4 * S);
            expectSegmentSizes(cache, {}, 0);

            ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
            std::string failure_reason;
            ASSERT_TRUE(segment->reserve(3 * G, 1000, failure_reason));
            expectSegmentSizes(cache, {}, 0);

            auto key_str = key.toString();
            fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
            std::string data(3 * G, '0');
            segment->write(data.data(), data.size(), segment->getCurrentWriteOffset());
        }
        /// The last holder shrinks it to `S` (the downloaded size rounded up to the alignment),
        /// so it moves to the 512 KiB bucket and is not large anymore.
        expectSegmentSizes(cache, {{bucket_512k, {1, 3 * G}}}, 0);

        auto small_key = FileCacheKey::fromPath("segment_sizes_small");
        auto small_holder = cache.getOrSet(small_key, 0, G + 100, /*file_size=*/G + 100, {}, 0, user);
        download(get(small_holder, 0));
        expectSegmentSizes(cache, {{bucket_512k, {2, 4 * G + 100}}}, 0);

        auto big_key = FileCacheKey::fromPath("segment_sizes_big");
        auto big_holder = cache.getOrSet(big_key, 0, 4 * S, /*file_size=*/4 * S, {}, 0, user);
        download(get(big_holder, 0));
        big_holder = nullptr;
        expectSegmentSizes(cache, {{bucket_512k, {2, 4 * G + 100}}, {bucket_2m, {1, 4 * S}}}, 4 * S);
        EXPECT_EQ(cache.getUsedCacheSize(), 4 * G + 100 + 4 * S);

        /// Temporary data does not count.
        {
            auto temporary_key = FileCacheKey::fromPath("segment_sizes_temporary");
            auto temporary_holder = cache.set(temporary_key, 0, G, CreateFileSegmentSettings(FileSegmentKind::Ephemeral), user);
            auto & temporary = temporary_holder->front();
            ASSERT_EQ(temporary.getOrSetDownloader(), FileSegment::getCallerId());
            std::string failure_reason;
            ASSERT_TRUE(temporary.reserve(G, 1000, failure_reason));
            /// Write the reservation: an empty segment must not keep its queue entry on removal.
            fs::create_directories(cache.getKeyPath(temporary_key, user));
            std::string data(G, '0');
            temporary.write(data.data(), data.size(), temporary.getCurrentWriteOffset());
            EXPECT_EQ(cache.getUsedCacheSize(), 5 * G + 100 + 4 * S);
            expectSegmentSizes(cache, {{bucket_512k, {2, 4 * G + 100}}, {bucket_2m, {1, 4 * S}}}, 4 * S);
        }

        /// Removal subtracts the file segment.
        small_holder = nullptr;
        cache.removeFileSegment(small_key, 0, user.user_id);
        expectSegmentSizes(cache, {{bucket_512k, {1, 3 * G}}, {bucket_2m, {1, 4 * S}}}, 4 * S);
    }

    /// On startup the file segments count with the sizes of their files.
    auto cache = DB::FileCache("segment_sizes", settings);
    cache.initialize();
    expectSegmentSizes(cache, {{bucket_512k, {1, 3 * G}}, {bucket_2m, {1, 4 * S}}}, 4 * S);
}

TEST_F(FileCacheTest, SegmentSizesCountAtTheEndOfDownload)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("segment_sizes_end_of_download_test"));
    auto cache = DB::FileCache("segment_sizes_end_of_download", efficiencyCacheSettings(W));
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    /// A downloader that finishes the download before the release, as the legacy reader does, counts its
    /// reservation at the end of the download: the release of a downloaded file segment takes no lock.
    auto holder = cache.getOrSet(FileCacheKey::fromPath("segment_sizes_end_of_download_key"), 0, S, /*file_size=*/S, {}, 0, user);
    auto segment = get(holder, 0);
    ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
    std::string failure_reason;
    ASSERT_TRUE(segment->reserve(S, 1000, failure_reason));
    download(cache_base_path, *segment);
    EXPECT_EQ(cache.getSegmentSizes().getBytes(), 0);
    segment->resetDownloader();
    ASSERT_EQ(segment->state(), State::DOWNLOADED);
    EXPECT_EQ(cache.getSegmentSizes().getBytes(), S);

    holder = nullptr;
    EXPECT_EQ(cache.getSegmentSizes().getBytes(), S);
}

TEST_F(FileCacheTest, EfficiencyLargeSegments)
{
    DB::ThreadStatus thread_status;
    auto query_scope_holder = DB::QueryScope::create(makeEfficiencyQueryContext("efficiency_large_test"));
    /// File segments up to `4 * S`, aligned to `S`: a segment of `4 * S` is large, one of `S` is not.
    auto settings = efficiencyCacheSettings(W);
    settings[FileCacheSetting::max_size] = 32 * S;
    settings[FileCacheSetting::max_file_segment_size] = 4 * S;
    settings[FileCacheSetting::reserve_granularity] = 0;
    auto cache = DB::FileCache("efficiency_large", settings);
    cache.initialize();
    const auto & user = FileCache::getCommonOrigin();

    auto large_holder = cache.getOrSet(FileCacheKey::fromPath("efficiency_large_key"), 0, 4 * S, /*file_size=*/4 * S, {}, 0, user);
    auto large = get(large_holder, 0);
    download(large);
    large->markRead(0, G);
    large_holder = nullptr;

    auto short_holder = cache.getOrSet(FileCacheKey::fromPath("efficiency_short_key"), 0, S, /*file_size=*/S, {}, 0, user);
    auto short_segment = get(short_holder, 0);
    download(short_segment);
    short_segment->markRead(0, G);
    short_holder = nullptr;

    /// A hit on a large file segment, which then shrinks to `S` (the downloaded size rounded up to the
    /// alignment) and is not large anymore: its bytes leave the large class.
    auto shrink_key = FileCacheKey::fromPath("efficiency_shrink_to_short_key");
    {
        auto holder = cache.getOrSet(shrink_key, 0, 4 * S, /*file_size=*/4 * S, {}, 0, user);
        auto segment = get(holder, 0);
        ASSERT_EQ(segment->getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        ASSERT_TRUE(segment->reserve(3 * G, 1000, failure_reason));
        auto key_str = shrink_key.toString();
        fs::create_directories(fs::path(cache_base_path) / key_str.substr(0, 3) / key_str);
        std::string data(3 * G, '0');
        segment->write(data.data(), data.size(), segment->getCurrentWriteOffset());
        segment->markRead(0, G);
    }
    EXPECT_EQ(cache.getSegmentSizes().getLargeBytes(), 4 * S);

    cache.getEfficiency().shiftTimeForTesting(std::chrono::seconds(W));
    const auto snapshot = cache.getEfficiency().getSnapshot();
    EXPECT_EQ(snapshot.active_bytes, 3 * G);
    EXPECT_EQ(snapshot.passive_bytes, (4 * S - G) + (S - G) + 2 * G);
    EXPECT_EQ(snapshot.idle_bytes, 0);
    EXPECT_EQ(snapshot.large_active_bytes, G);
    EXPECT_EQ(snapshot.large_passive_bytes, 4 * S - G);
    EXPECT_EQ(snapshot.large_idle_bytes, 0);
}

namespace
{

/// Without a holder: releasing one on the downloader's thread would complete the segment.
ChainedBuffers bytesAt(size_t offset, const String & data)
{
    auto block = std::make_shared<OwnedChainedBuffer>(data.size());
    memcpy(block->data(), data.data(), data.size());
    ChainedBuffers chain;
    chain.append(ChainedBufferNode{std::move(block), 0, data.size(), offset});
    return chain;
}

}

TEST_F(FileCacheTest, TemporarySegmentRemovedAtLastReleaseUnlessUsed)
{
    /// A segment created as temporary leaves the cache at its last release, unless a reader or writer
    /// outside the temporary-cache mode used it.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;
    FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::boundary_alignment] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    auto cache = std::make_shared<FileCache>("temporary_segments", settings);
    cache->initialize();
    const auto & user = FileCache::getCommonOrigin();

    CreateFileSegmentSettings temporary;
    temporary.temporary = true;
    String data(1_KiB, 'x');
    /// Fills the whole segment; a temporary-mode writer passes `keep_temporary`.
    auto fill = [&](const FileCacheKey & key, bool keep_temporary)
    {
        auto holder = cache->getOrSet(key, 0, data.size(), data.size(), temporary, 0, user);
        auto & segment = holder->front();
        EXPECT_EQ(segment.getOrSetDownloader(), FileSegment::getCallerId());
        std::string failure_reason;
        EXPECT_TRUE(segment.reserve(data.size(), 1000, failure_reason));
        fs::create_directories(cache->getKeyPath(key, user));
        segment.write(data.data(), data.size(), 0, keep_temporary);
        return holder;
    };
    auto cached = [&](const FileCacheKey & key) { return !cache->tryGetFileSegmentInfos(key, user.user_id).empty(); };

    const auto unused = FileCacheKey::fromPath("temporary_unused");
    {
        auto holder = fill(unused, /*keep_temporary=*/true);
    }
    EXPECT_FALSE(cached(unused));

    const auto written = FileCacheKey::fromPath("temporary_written_by_normal_writer");
    {
        auto holder = fill(written, /*keep_temporary=*/false);
    }
    EXPECT_TRUE(cached(written));

    const auto read = FileCacheKey::fromPath("temporary_read_by_normal_reader");
    {
        auto holder = fill(read, /*keep_temporary=*/true);
        holder->front().increasePriority();
    }
    EXPECT_TRUE(cached(read));

    /// Another holder delays the removal until its own release.
    const auto held = FileCacheKey::fromPath("temporary_held_by_other");
    {
        auto holder = fill(held, /*keep_temporary=*/true);
        auto other = cache->getOrSet(held, 0, data.size(), data.size(), CreateFileSegmentSettings{}, 0, user);
        holder = nullptr;
        EXPECT_TRUE(cached(held));
    }
    EXPECT_FALSE(cached(held));
}

TEST_F(FileCacheTest, DiskCacheProviderTemporaryModeDropsUnusedSegments)
{
    /// In the temporary-cache mode a segment that the reader created leaves the cache at its last release,
    /// unless a reader or writer outside the mode used it.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;
    FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::boundary_alignment] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    auto cache = std::make_shared<FileCache>("disk_cache_provider_temporary", settings);
    cache->initialize();

    const String data(1_KiB, 'x');
    FilesystemCacheSettings temporary_settings;
    temporary_settings.read_if_exists_otherwise_bypass = true;
    temporary_settings.cache_temporarily = true;
    DiskCacheProvider temporary(cache, temporary_settings);
    DiskCacheProvider regular(cache, FilesystemCacheSettings{});

    /// Fills `[0, size)` of the object through a temporary writer and returns its cells.
    auto fill = [&](const StoredObject & object, size_t size)
    {
        auto cells = temporary.resolve(object, 0, ByteRange{0, data.size()});
        CacheWriter & writer = *cells.back().writer;
        auto role = writer.takeFillRole();
        EXPECT_EQ(writer.write(bytesAt(0, data.substr(0, size)), role), size);
        return cells;
    };
    /// Takes no holder: releasing one can be the last release.
    auto cached = [&](const StoredObject & object)
    {
        return !cache->tryGetFileSegmentInfos(FileCacheKey::fromPath(object.remote_path), FileCache::getCommonOrigin().user_id).empty();
    };

    const StoredObject unused("temporary_unused", "", data.size());
    fill(unused, data.size());
    EXPECT_FALSE(cached(unused));

    const StoredObject read_by_normal_reader("temporary_read_by_normal_reader", "", data.size());
    {
        auto cells = fill(read_by_normal_reader, data.size());
        auto normal_cells = regular.resolve(read_by_normal_reader, 0, ByteRange{0, data.size()});
        EXPECT_EQ(normal_cells.front().reader->read(ByteRange{0, data.size()}).totalBytes(), data.size());
    }
    EXPECT_TRUE(cached(read_by_normal_reader));

    const StoredObject held_by_normal_reader("temporary_held_by_normal_reader", "", data.size());
    {
        auto cells = fill(held_by_normal_reader, data.size());
        auto normal_cells = regular.resolve(held_by_normal_reader, 0, ByteRange{0, data.size()});
        cells.clear();
        EXPECT_TRUE(cached(held_by_normal_reader));
    }
    EXPECT_FALSE(cached(held_by_normal_reader));

    const StoredObject written_by_normal_writer("temporary_written_by_normal_writer", "", data.size());
    {
        auto cells = fill(written_by_normal_writer, data.size() / 2);
        auto normal_cells = regular.resolve(written_by_normal_writer, 0, ByteRange{0, data.size()});
        CacheWriter & normal_writer = *normal_cells.back().writer;
        auto role = normal_writer.takeFillRole();
        ASSERT_TRUE(role);
        EXPECT_EQ(normal_writer.write(bytesAt(data.size() / 2, data.substr(data.size() / 2)), role), data.size() / 2);
    }
    EXPECT_TRUE(cached(written_by_normal_writer));
}

TEST_F(FileCacheTest, DiskCacheProviderTemporaryModeEfficiency)
{
    /// In the temporary-cache mode a read of a temporary file segment does not count in the cache efficiency: the segment
    /// leaves the cache at its last release. A read of a file segment that stays in the cache counts, through a reader
    /// and through a writer.
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;
    FileCacheSettings settings;
    settings[FileCacheSetting::max_size] = 10_KiB;
    settings[FileCacheSetting::max_file_segment_size] = 1_KiB;
    settings[FileCacheSetting::boundary_alignment] = 1_KiB;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    auto cache = std::make_shared<FileCache>("disk_cache_provider_temporary_efficiency", settings);
    cache->initialize();

    const String data(1_KiB, 'x');
    FilesystemCacheSettings temporary_settings;
    temporary_settings.read_if_exists_otherwise_bypass = true;
    temporary_settings.cache_temporarily = true;
    DiskCacheProvider temporary(cache, temporary_settings);
    DiskCacheProvider regular(cache, FilesystemCacheSettings{});

    auto active_bytes = [&](const StoredObject & object)
    {
        auto infos = cache->tryGetFileSegmentInfos(FileCacheKey::fromPath(object.remote_path), FileCache::getCommonOrigin().user_id);
        EXPECT_EQ(infos.size(), 1);
        return infos.at(0).efficiency.value().active_bytes;
    };
    auto resolve_writer = [&](DiskCacheProvider & provider, const StoredObject & object)
    {
        auto cells = provider.resolve(object, 0, ByteRange{0, data.size()});
        EXPECT_TRUE(cells.back().writer);
        return cells;
    };
    /// Fills the object through `provider`; the returned cells hold its file segment.
    auto fill = [&](DiskCacheProvider & provider, const StoredObject & object)
    {
        auto cells = resolve_writer(provider, object);
        CacheWriter & writer = *cells.back().writer;
        auto role = writer.takeFillRole();
        EXPECT_TRUE(role);
        EXPECT_EQ(writer.write(bytesAt(0, data), role), data.size());
        return cells;
    };
    auto read_through_temporary_reader = [&](const StoredObject & object)
    {
        auto cells = temporary.resolve(object, 0, ByteRange{0, data.size()});
        EXPECT_EQ(cells.front().reader->read(ByteRange{0, data.size()}).totalBytes(), data.size());
    };

    /// A reader on a file segment that a regular writer cached.
    const StoredObject cached_object("temporary_mode_reads_cached", "", data.size());
    fill(regular, cached_object);
    /// Filling the cache is not a read from it.
    ASSERT_EQ(active_bytes(cached_object), 0);
    read_through_temporary_reader(cached_object);
    EXPECT_EQ(active_bytes(cached_object), data.size());

    /// A reader on a temporary file segment, which its writer still holds.
    const StoredObject temporary_object("temporary_mode_reads_temporary", "", data.size());
    {
        auto cells = fill(temporary, temporary_object);
        read_through_temporary_reader(temporary_object);
        EXPECT_EQ(active_bytes(temporary_object), 0);
    }

    /// A temporary writer that serves the bytes another writer commits.
    for (const bool temporary_fill : {false, true})
    {
        const StoredObject object(
            temporary_fill ? "temporary_mode_serves_temporary_fill" : "temporary_mode_serves_regular_fill", "", data.size());
        auto filler_cells = resolve_writer(temporary_fill ? temporary : regular, object);
        auto served_cells = resolve_writer(temporary, object);
        CacheWriter & filler = *filler_cells.back().writer;
        auto role = filler.takeFillRole();
        ASSERT_TRUE(role);
        EXPECT_EQ(filler.write(bytesAt(0, data), role), data.size());
        EXPECT_EQ(served_cells.back().writer->read(ByteRange{0, data.size()}).totalBytes(), data.size());
        EXPECT_EQ(active_bytes(object), temporary_fill ? 0 : data.size()) << "temporary fill: " << temporary_fill;
    }
}

namespace
{

DB::FileCacheSettings getSettingsForLoadTests(size_t max_size)
{
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    settings[FileCacheSetting::max_size] = max_size;
    settings[FileCacheSetting::max_elements] = 100000;
    settings[FileCacheSetting::max_file_segment_size] = 50;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    settings[FileCacheSetting::load_metadata_threads] = 4;
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    return settings;
}

fs::path getKeyDirectory(const FileCacheKey & key)
{
    const auto key_str = key.toString();
    return fs::path(cache_base_path) / key_str.substr(0, 3) / key_str;
}

/// The queue is empty once the metric is back at the value it had before the cache was created.
void waitForCleanupQueue(Int64 delayed_cleanup_elements_before)
{
    Stopwatch watch;
    while (CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements) != delayed_cleanup_elements_before)
    {
        ASSERT_LT(watch.elapsedSeconds(), 60) << "The cleanup queue did not become empty";
        sleepForMilliseconds(10);
    }
}

size_t countFilesInKeyDirectories()
{
    size_t count = 0;
    /// Depth 0 is the key prefix directories, depth 1 is the key directories, depth 2 is their files.
    for (auto it = fs::recursive_directory_iterator(cache_base_path); it != fs::recursive_directory_iterator(); ++it)
        count += it.depth() == 2 && it->is_regular_file();
    return count;
}

/// Loads the cache from `cache_base_path` and returns the final line of the load progress log.
std::string loadCacheAndGetProgressLine(std::optional<DB::FileCache> & cache, const std::string & name, const DB::FileCacheSettings & settings)
{
    /// The progress line is logged at the information level.
    FileCacheTest::setupLogs("information");

    std::string log_output;
    testing::internal::CaptureStderr();
    {
        /// A capture which is left open makes the next one abort the whole test binary.
        SCOPE_EXIT({ log_output = testing::internal::GetCapturedStderr(); });
        cache.emplace(name, settings);
        cache->initialize();
    }

    const auto pos = log_output.find("Loaded filesystem cache");
    if (pos == std::string::npos)
        return {};
    return log_output.substr(pos, log_output.find('\n', pos) - pos);
}

}

TEST_F(FileCacheTest, LoadMetadataLeavesEmptyKeyDirectoriesToCleanupThread)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_loaded_keys = 3;
    const size_t num_empty_keys = 5;
    const size_t segment_size = 50;
    const auto settings = getSettingsForLoadTests(/* max_size */ 100 * segment_size);
    const auto & user = FileCache::getCommonOrigin();

    std::vector<FileCacheKey> loaded_keys;
    for (size_t i = 0; i < num_loaded_keys; ++i)
        loaded_keys.push_back(FileCacheKey::fromPath("loaded_" + std::to_string(i)));

    {
        auto cache = DB::FileCache("LeavesEmptyKeyDirectories_init", settings);
        cache.initialize();
        for (const auto & key : loaded_keys)
            download(cache.getOrSet(key, 0, segment_size, segment_size, {}, 0, user));
    }

    std::vector<fs::path> empty_key_directories;
    for (size_t i = 0; i < num_empty_keys; ++i)
    {
        empty_key_directories.push_back(getKeyDirectory(FileCacheKey::fromPath("empty_" + std::to_string(i))));
        fs::create_directories(empty_key_directories.back());
    }

    /// Empty key directories which share the key prefix directory with a loaded key: one cleanup task takes them all.
    for (const char last_character : {'0', '1', '2'})
    {
        auto key_string = loaded_keys[0].toString();
        key_string.back() = key_string.back() == last_character ? 'f' : last_character;
        empty_key_directories.push_back(getKeyDirectory(FileCacheKey::fromKeyString(key_string)));
        fs::create_directories(empty_key_directories.back());
    }

    /// A key which is used again after the load: its empty directory is either skipped by the cleanup
    /// or removed and created again, and the key keeps its file in both cases.
    const auto returning_key = FileCacheKey::fromPath("returning");
    fs::create_directories(getKeyDirectory(returning_key));

    fs::path empty_key_prefix_directory;
    for (size_t i = 0; empty_key_prefix_directory.empty(); ++i)
    {
        auto candidate = fs::path(cache_base_path) / fmt::format("{:03x}", i);
        if (!fs::exists(candidate))
            empty_key_prefix_directory = candidate;
    }
    fs::create_directories(empty_key_prefix_directory);

    const auto delayed_cleanup_elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements);

    std::optional<DB::FileCache> cache;
    const auto progress_line = loadCacheAndGetProgressLine(cache, "LeavesEmptyKeyDirectories", settings);

    ASSERT_TRUE(progress_line.contains(", 1 empty key prefix directories removed")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 3 keys with 3 file segments loaded")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 0 keys removed because no file segment was loaded for them")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 0 file segments removed because they do not fit")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 9 empty key directories left for background cleanup")) << progress_line;
    ASSERT_FALSE(fs::exists(empty_key_prefix_directory));

    download(cache->getOrSet(returning_key, 0, segment_size, segment_size, {}, 0, user));

    ASSERT_NO_FATAL_FAILURE(waitForCleanupQueue(delayed_cleanup_elements_before));
    /// Joins the cleanup thread, so a removal that it has already taken from the queue is finished.
    cache.reset();

    for (const auto & directory : empty_key_directories)
        ASSERT_FALSE(fs::exists(directory)) << directory;
    for (const auto & key : loaded_keys)
        ASSERT_FALSE(fs::is_empty(getKeyDirectory(key))) << key.toString();
    ASSERT_FALSE(fs::is_empty(getKeyDirectory(returning_key)));
    ASSERT_EQ(countFilesInKeyDirectories(), num_loaded_keys + 1);
}

TEST_F(FileCacheTest, LoadMetadataRemovesEmptyKeyDirectoriesOverMemoryLimit)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_empty_keys = 5;
    std::vector<fs::path> empty_key_directories;
    for (size_t i = 0; i < num_empty_keys; ++i)
    {
        empty_key_directories.push_back(getKeyDirectory(FileCacheKey::fromPath("empty_" + std::to_string(i))));
        fs::create_directories(empty_key_directories.back());
    }

    setupLogs("debug");
    std::string log_output;
    testing::internal::CaptureStderr();
    {
        SCOPE_EXIT({ log_output = testing::internal::GetCapturedStderr(); });

        /// The fail point makes queueing of each empty key directory throw `MEMORY_LIMIT_EXCEEDED`.
        const String fail_point = "file_cache_empty_key_directory_queue_memory_limit";
        DB::FailPointInjection::enableFailPoint(fail_point);
        SCOPE_EXIT({ DB::FailPointInjection::disableFailPoint(fail_point); });

        auto cache = DB::FileCache("RemovesEmptyKeyDirectoriesOverMemoryLimit", getSettingsForLoadTests(/* max_size */ 1000));
        cache.initialize();

        /// The cache is still alive, so the directories were removed by the load and not by the cleanup.
        for (const auto & directory : empty_key_directories)
            ASSERT_FALSE(fs::exists(directory)) << directory;
    }

    ASSERT_TRUE(log_output.contains(", 0 empty key directories left for background cleanup")) << log_output;
    ASSERT_TRUE(log_output.contains(", 5 empty key directories removed during the load because of the memory limit")) << log_output;
    for (const auto & directory : empty_key_directories)
        ASSERT_TRUE(log_output.contains("Removed empty key directory: " + directory.string())) << log_output;
}

TEST_F(FileCacheTest, LoadMetadataRemovesEmptyDirectoryWhichIsNotNamedByKey)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const auto key_directory = getKeyDirectory(FileCacheKey::fromPath("empty"));
    const auto other_directory = key_directory.parent_path() / "tmp";
    /// The right length, but a key is printed in lower case, so the cleanup would look for another name.
    const auto upper_case_directory = key_directory.parent_path() / std::string(FileCacheKey::KEY_STRING_SIZE, 'A');
    fs::create_directories(key_directory);
    fs::create_directories(other_directory);
    fs::create_directories(upper_case_directory);

    auto cache = DB::FileCache("RemovesEmptyDirectoryWhichIsNotNamedByKey", getSettingsForLoadTests(/* max_size */ 1000));
    cache.initialize();

    /// The cache is still alive, so the directories were removed by the load and not by the cleanup.
    ASSERT_FALSE(fs::exists(other_directory));
    ASSERT_FALSE(fs::exists(upper_case_directory));
}

TEST_F(FileCacheTest, FailedLoadDoesNotLeaveEmptyKeyDirectoriesInCleanupQueue)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_empty_keys = 5;
    const auto settings = getSettingsForLoadTests(/* max_size */ 1000);

    std::vector<fs::path> empty_key_directories;
    for (size_t i = 0; i < num_empty_keys; ++i)
    {
        empty_key_directories.push_back(getKeyDirectory(FileCacheKey::fromPath("empty_" + std::to_string(i))));
        fs::create_directories(empty_key_directories.back());
    }

    /// A directory which is not empty and not named by a key fails the load.
    const auto bad_directory = empty_key_directories[0].parent_path() / "not_a_key";
    fs::create_directories(bad_directory);
    std::ofstream(bad_directory / "0").close();

    const auto delayed_cleanup_elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements);
    {
        auto cache = DB::FileCache("FailedLoad", settings);
        ASSERT_THROW(cache.initialize(), DB::Exception);
        /// The cache is still alive, so the queue was emptied by the failed load and not by the shutdown.
        ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements), delayed_cleanup_elements_before);
    }
    for (const auto & directory : empty_key_directories)
        ASSERT_TRUE(fs::exists(directory)) << directory;

    fs::remove_all(bad_directory);

    std::optional<DB::FileCache> cache;
    const auto progress_line = loadCacheAndGetProgressLine(cache, "FailedLoad_retry", settings);
    ASSERT_TRUE(progress_line.contains(", 5 empty key directories left for background cleanup")) << progress_line;

    ASSERT_NO_FATAL_FAILURE(waitForCleanupQueue(delayed_cleanup_elements_before));
    cache.reset();
    for (const auto & directory : empty_key_directories)
        ASSERT_FALSE(fs::exists(directory)) << directory;
}

TEST_F(FileCacheTest, FailedAsynchronousLoadDoesNotLeakIntoGlobalThreadPool)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    /// A directory which is not empty and not named by a key fails the load.
    const auto bad_directory = getKeyDirectory(FileCacheKey::fromPath("key")).parent_path() / "not_a_key";
    fs::create_directories(bad_directory);
    std::ofstream(bad_directory / "0").close();

    /// Take an error which an earlier test may have left in the global thread pool.
    {
        CannotAllocateThreadFaultInjector::setFaultProbability(1.0);
        SCOPE_EXIT({ CannotAllocateThreadFaultInjector::setFaultProbability(0.0); });
        try
        {
            ThreadFromGlobalPool([] {}).join();
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: only the error of the failed load below is checked
        {
        }
    }

    auto settings = getSettingsForLoadTests(/* max_size */ 1000);
    settings[FileCacheSetting::load_metadata_asynchronously] = true;
    const auto load_metadata_microseconds_before = ProfileEvents::global_counters[ProfileEvents::FilesystemCacheLoadMetadataMicroseconds];
    {
        auto cache = DB::FileCache("FailedAsynchronousLoad", settings);
        cache.initialize();

        /// The cache shutdown stops the load, so it must fail before the cache is destroyed.
        Stopwatch watch;
        while (ProfileEvents::global_counters[ProfileEvents::FilesystemCacheLoadMetadataMicroseconds] == load_metadata_microseconds_before)
        {
            ASSERT_LT(watch.elapsedSeconds(), 60) << "The metadata load did not finish";
            sleepForMilliseconds(10);
        }
        ASSERT_THROW(cache.getEvictionPolicyType(), DB::Exception);
    }

    /// The pool worker keeps the error of a finished job only after `join` returns.
    sleepForMilliseconds(100);

    /// A thread which fails to start must report its own error and not the one of the failed load.
    CannotAllocateThreadFaultInjector::setFaultProbability(1.0);
    SCOPE_EXIT({ CannotAllocateThreadFaultInjector::setFaultProbability(0.0); });
    try
    {
        ThreadFromGlobalPool([] {}).join();
        FAIL() << "Expected CANNOT_SCHEDULE_TASK";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), DB::ErrorCodes::CANNOT_SCHEDULE_TASK) << e.displayText();
    }
}

TEST_F(FileCacheTest, LoadMetadataCountsKeysWithoutFileSegments)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_keys = 4;
    const size_t num_fitting_keys = 2;
    const size_t segment_size = 50;
    const auto & user = FileCache::getCommonOrigin();

    {
        auto cache = DB::FileCache("CountsKeysWithoutFileSegments_init", getSettingsForLoadTests(/* max_size */ num_keys * segment_size));
        cache.initialize();
        for (size_t i = 0; i < num_keys; ++i)
            download(cache.getOrSet(FileCacheKey::fromPath("key_" + std::to_string(i)), 0, segment_size, segment_size, {}, 0, user));
    }

    /// A key directory which holds only a file of zero size: the file is removed and no file segment is loaded.
    const auto key_directory_with_empty_file = getKeyDirectory(FileCacheKey::fromPath("only_empty_file"));
    fs::create_directories(key_directory_with_empty_file);
    std::ofstream(key_directory_with_empty_file / "0").close();

    std::optional<DB::FileCache> cache;
    const auto progress_line = loadCacheAndGetProgressLine(
        cache, "CountsKeysWithoutFileSegments", getSettingsForLoadTests(/* max_size */ num_fitting_keys * segment_size));

    ASSERT_TRUE(progress_line.contains(", 2 keys with 2 file segments loaded")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 3 keys removed because no file segment was loaded for them")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 2 file segments removed because they do not fit")) << progress_line;
    ASSERT_TRUE(progress_line.contains(", 0 empty key directories left for background cleanup")) << progress_line;

    ASSERT_FALSE(fs::exists(key_directory_with_empty_file));
    ASSERT_EQ(countFilesInKeyDirectories(), num_fitting_keys);
    ASSERT_EQ(cache->getUsedCacheSize(), num_fitting_keys * segment_size);
}

TEST_F(FileCacheTest, EmptiedKeyDirectoryWithUntrackedFileIsRemoved)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t segment_size = 50;
    const auto & user = FileCache::getCommonOrigin();
    const auto key_with_untracked_file = FileCacheKey::fromPath("with_untracked_file");
    const auto plain_key = FileCacheKey::fromPath("plain");
    const auto untracked_file = getKeyDirectory(key_with_untracked_file) / "untracked";

    const auto delayed_cleanup_elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements);
    {
        auto cache = DB::FileCache("EmptiedKeyDirectoryWithUntrackedFile", getSettingsForLoadTests(/* max_size */ 100 * segment_size));
        cache.initialize();

        download(cache.getOrSet(key_with_untracked_file, 0, segment_size, segment_size, {}, 0, user));
        download(cache.getOrSet(plain_key, 0, segment_size, segment_size, {}, 0, user));
        std::ofstream(untracked_file).close();

        cache.removeFileSegment(key_with_untracked_file, 0, user.user_id);
        cache.removeFileSegment(plain_key, 0, user.user_id);

        ASSERT_NO_FATAL_FAILURE(waitForCleanupQueue(delayed_cleanup_elements_before));
    }

    ASSERT_FALSE(fs::exists(getKeyDirectory(plain_key)));
    ASSERT_FALSE(fs::exists(getKeyDirectory(key_with_untracked_file)));
    /// A key prefix directory goes with its last key.
    ASSERT_FALSE(fs::exists(getKeyDirectory(plain_key).parent_path()));
    ASSERT_FALSE(fs::exists(getKeyDirectory(key_with_untracked_file).parent_path()));
    ASSERT_EQ(countFilesInKeyDirectories(), 0);
}

TEST_F(FileCacheTest, ManyEmptiedKeysAreRemovedInBackground)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    /// Helper cleanup threads start only if the keys are queued faster than one thread removes them,
    /// which these settings make likely but do not guarantee.
    const size_t num_keys = 3000;
    const size_t segment_size = 10;
    const auto & user = FileCache::getCommonOrigin();

    std::vector<FileCacheKey> keys;
    for (size_t i = 0; i < num_keys; ++i)
        keys.push_back(FileCacheKey::fromPath("emptied_" + std::to_string(i)));

    const auto delayed_cleanup_elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements);
    {
        auto settings = getSettingsForLoadTests(/* max_size */ num_keys * segment_size);
        settings[FileCacheSetting::background_cleanup_threads] = 4;
        settings[FileCacheSetting::background_cleanup_elements_per_thread] = 1;
        auto cache = DB::FileCache("ManyEmptiedKeys", settings);
        cache.initialize();

        for (const auto & key : keys)
            download(cache.getOrSet(key, 0, segment_size, segment_size, {}, 0, user));
        for (const auto & key : keys)
            cache.removeFileSegment(key, 0, user.user_id);

        ASSERT_NO_FATAL_FAILURE(waitForCleanupQueue(delayed_cleanup_elements_before));
    }

    for (const auto & key : keys)
        ASSERT_FALSE(fs::exists(getKeyDirectory(key))) << key.toString();
    ASSERT_EQ(countFilesInKeyDirectories(), 0);
}

TEST_F(FileCacheTest, EmptyKeyDirectoriesFromStartupStartHelperCleanupThreads)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t num_empty_keys = 100;
    auto settings = getSettingsForLoadTests(/* max_size */ 1000);
    settings[FileCacheSetting::background_cleanup_threads] = 4;
    /// All the directories are queued before the cleanup thread starts, so its first task sees the others waiting.
    settings[FileCacheSetting::background_cleanup_elements_per_thread] = 1;

    std::vector<fs::path> empty_key_directories;
    for (size_t i = 0; i < num_empty_keys; ++i)
    {
        empty_key_directories.push_back(getKeyDirectory(FileCacheKey::fromPath("empty_" + std::to_string(i))));
        fs::create_directories(empty_key_directories.back());
    }

    const auto delayed_cleanup_elements_before = CurrentMetrics::get(CurrentMetrics::FilesystemCacheDelayedCleanupElements);

    /// The start of a helper thread is logged at the debug level by the logger of `CacheMetadata`. All caches
    /// share it, and it keeps the level and the channel which the root logger had when it was created.
    setupLogs("debug");
    auto & metadata_logger = Poco::Logger::get("CacheMetadata");
    /// Owns the channel: `setChannel` releases the old one, and this logger may be its last owner.
    Poco::AutoPtr<Poco::Channel> previous_channel(metadata_logger.getChannel(), /* shared */ true);
    const auto previous_level = metadata_logger.getLevel();
    SCOPE_EXIT({
        metadata_logger.setChannel(previous_channel.get());
        metadata_logger.setLevel(previous_level);
    });
    metadata_logger.setChannel(Poco::Logger::root().getChannel());
    metadata_logger.setLevel("debug");

    std::string log_output;
    testing::internal::CaptureStderr();
    {
        SCOPE_EXIT({ log_output = testing::internal::GetCapturedStderr(); });
        auto cache = DB::FileCache("StartHelperCleanupThreads", settings);
        cache.initialize();
        ASSERT_NO_FATAL_FAILURE(waitForCleanupQueue(delayed_cleanup_elements_before));
    }

    ASSERT_TRUE(log_output.contains("Started a helper cleanup thread")) << log_output;
    for (const auto & directory : empty_key_directories)
        ASSERT_FALSE(fs::exists(directory)) << directory;
}

TEST_F(FileCacheTest, RemovedKeyDoesNotComeBackFromDuplicateFile)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    const size_t segment_size = 50;
    const auto settings = getSettingsForLoadTests(/* max_size */ 100 * segment_size);
    const auto & user = FileCache::getCommonOrigin();
    const auto key = FileCacheKey::fromPath("with_duplicate_file");

    {
        auto cache = DB::FileCache("DuplicateFile_init", settings);
        cache.initialize();
        download(cache.getOrSet(key, 0, segment_size, segment_size, {}, 0, user));
    }

    /// Two files for one offset: the load keeps the one without the size in its name and ignores the other.
    const auto file_with_size = getKeyDirectory(key) / "0_50";
    const auto file_without_size = getKeyDirectory(key) / "0";
    ASSERT_NE(fs::exists(file_with_size), fs::exists(file_without_size));
    if (fs::exists(file_with_size))
        fs::copy_file(file_with_size, file_without_size);
    else
        fs::copy_file(file_without_size, file_with_size);

    {
        auto cache = DB::FileCache("DuplicateFile_remove", settings);
        cache.initialize();
        ASSERT_EQ(cache.getUsedCacheSize(), segment_size);

        cache.removeKeyIfExists(key, user.user_id);
        ASSERT_EQ(cache.getUsedCacheSize(), 0);
        ASSERT_FALSE(fs::exists(getKeyDirectory(key)));
    }

    /// The ignored file must not be loaded as a file segment by the next start.
    auto cache = DB::FileCache("DuplicateFile_restart", settings);
    cache.initialize();
    ASSERT_EQ(cache.getUsedCacheSize(), 0);
    ASSERT_EQ(countFilesInKeyDirectories(), 0);
}

namespace
{

/// More than the removal and the walks handle per key lock hold.
constexpr size_t MANY_FILE_SEGMENTS = 2500;

DB::FileCacheSettings getSettingsForManyFileSegments()
{
    DB::FileCacheSettings settings;
    settings[FileCacheSetting::path] = cache_base_path;
    /// All file segments are held at once, which would not fit into the probationary queue of SLRU.
    settings[FileCacheSetting::cache_policy] = FileCachePolicy::LRU;
    settings[FileCacheSetting::max_size] = 2 * MANY_FILE_SEGMENTS;
    settings[FileCacheSetting::max_elements] = 2 * MANY_FILE_SEGMENTS;
    settings[FileCacheSetting::max_file_segment_size] = 1;
    settings[FileCacheSetting::boundary_alignment] = 1;
    settings[FileCacheSetting::load_metadata_asynchronously] = false;
    return settings;
}

/// Drops the cache in another thread, which stops at `pause_point` until `finish` is called.
class PausedCacheDrop
{
public:
    PausedCacheDrop(DB::FileCache & cache, const std::string & pause_point_)
        : pause_point(pause_point_)
    {
        FailPointInjection::enableFailPoint(pause_point);
        thread = std::thread([&cache]
        {
            DB::ThreadStatus thread_status;
            cache.removeAllReleasable(FileCache::getCommonOrigin().user_id);
        });
        FailPointInjection::waitForPause(pause_point);
    }

    ~PausedCacheDrop() { finish(); }

    void finish()
    {
        FailPointInjection::disableFailPoint(pause_point);
        if (thread.joinable())
            thread.join();
    }

private:
    const std::string pause_point;
    std::thread thread;
};

/// Downloads the first file segment of a key whose directory does not exist.
void downloadToNewKeyDirectory(DB::FileCache & cache, const FileCacheKey & key, size_t size, size_t file_size)
{
    auto holder = cache.getOrSet(key, 0, size, file_size, {}, 0, FileCache::getCommonOrigin());
    auto file_segment = get(holder, 0);
    ASSERT_EQ(file_segment->getOrSetDownloader(), FileSegment::getCallerId());
    std::string failure_reason;
    ASSERT_TRUE(file_segment->reserve(size, 1000, failure_reason)) << failure_reason;
    /// The reservation creates the directory. Checked before `download`, which would create a missing one itself.
    ASSERT_TRUE(fs::exists(getKeyDirectory(key)));
    download(cache_base_path, *file_segment);
}

}

TEST_F(FileCacheTest, DropCacheRemovesManyFileSegmentsExceptHeld)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    auto cache = DB::FileCache("drop_many_file_segments", getSettingsForManyFileSegments());
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    const auto key = DB::FileCacheKey::fromPath("drop_many_file_segments");
    download(cache.getOrSet(key, 0, MANY_FILE_SEGMENTS, MANY_FILE_SEGMENTS, {}, 0, user));
    ASSERT_EQ(cache.getFileSegmentsNum(), MANY_FILE_SEGMENTS);

    const size_t held_offset = MANY_FILE_SEGMENTS / 2;
    auto held = cache.getOrSet(key, held_offset, 1, MANY_FILE_SEGMENTS, {}, 0, user);
    cache.removeAllReleasable(user.user_id);

    assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(held_offset, held_offset) });
    ASSERT_EQ(cache.getUsedCacheSize(), 1);
    ASSERT_EQ(countFilesInKeyDirectories(), 1);

    held = nullptr;
    cache.removeAllReleasable(user.user_id);
    ASSERT_EQ(cache.getUsedCacheSize(), 0);
    ASSERT_FALSE(fs::exists(getKeyDirectory(key)));
}

TEST_F(FileCacheTest, KeyIsUsedAgainWhileDropCacheRemovesIt)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    auto settings = getSettingsForManyFileSegments();
    settings[FileCacheSetting::max_file_segment_size] = 10;
    auto cache = DB::FileCache("reuse_key_during_drop", settings);
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = 100;
    const auto key = DB::FileCacheKey::fromPath("reuse_key_during_drop");
    download(cache.getOrSet(key, 0, 10, file_size, {}, 0, user));

    PausedCacheDrop drop(cache, "file_cache_pause_key_removal_after_deleting_directory");
    ASSERT_FALSE(fs::exists(getKeyDirectory(key)));

    ASSERT_NO_FATAL_FAILURE(downloadToNewKeyDirectory(cache, key, 10, file_size));
    drop.finish();

    assertEqual(cache.getFileSegmentInfos(key, user.user_id), { Range(0, 9) });
    ASSERT_EQ(countFilesInKeyDirectories(), 1);
}

TEST_F(FileCacheTest, KeyIsUsedAndEmptiedAgainWhileDropCacheRemovesIt)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    auto settings = getSettingsForManyFileSegments();
    settings[FileCacheSetting::max_file_segment_size] = 10;
    auto cache = DB::FileCache("empty_key_again_during_drop", settings);
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    const size_t file_size = 100;
    const auto key = DB::FileCacheKey::fromPath("empty_key_again_during_drop");
    download(cache.getOrSet(key, 0, 10, file_size, {}, 0, user));

    /// Keeps the key in metadata until the drop has checked it.
    const std::string cleanup_pause_point = "file_cache_pause_cleanup_of_emptied_key";
    FailPointInjection::enableFailPoint(cleanup_pause_point);
    SCOPE_EXIT({ FailPointInjection::disableFailPoint(cleanup_pause_point); });

    PausedCacheDrop drop(cache, "file_cache_pause_key_removal_after_deleting_directory");
    ASSERT_NO_FATAL_FAILURE(downloadToNewKeyDirectory(cache, key, 10, file_size));
    cache.removeFileSegment(key, 0, user.user_id);
    drop.finish();

    /// The drop must leave the key to the cleanup thread, or nobody would remove the new directory.
    FailPointInjection::disableFailPoint(cleanup_pause_point);
    Stopwatch watch;
    while (fs::exists(getKeyDirectory(key)))
    {
        ASSERT_LT(watch.elapsedSeconds(), 60) << "The key directory was not removed";
        sleepForMilliseconds(10);
    }
}

TEST_F(FileCacheTest, WalkAndSyncManyFileSegments)
{
    ServerUUID::setRandomForUnitTests();
    DB::ThreadStatus thread_status;

    auto cache = DB::FileCache("walk_many_file_segments", getSettingsForManyFileSegments());
    cache.initialize();

    const auto & user = FileCache::getCommonOrigin();
    const auto key = DB::FileCacheKey::fromPath("walk_many_file_segments");
    const auto other_key = DB::FileCacheKey::fromPath("walk_many_file_segments_other");
    download(cache.getOrSet(key, 0, MANY_FILE_SEGMENTS, MANY_FILE_SEGMENTS, {}, 0, user));
    download(cache.getOrSet(other_key, 0, 1, 1, {}, 0, user));

    std::set<std::pair<FileCacheKey, size_t>> visited;
    cache.iterate([&](const FileSegmentInfo & info) { ASSERT_TRUE(visited.emplace(info.key, info.offset).second); }, user.user_id);
    ASSERT_EQ(visited.size(), MANY_FILE_SEGMENTS + 1);

    const size_t offset_without_file = 5;
    const size_t offset_with_wrong_size = MANY_FILE_SEGMENTS - 5;
    /// Taken before the file is removed: `getOrSet` randomly checks that the files of all file segments exist.
    auto held = cache.getOrSet(key, offset_without_file, 1, MANY_FILE_SEGMENTS, {}, 0, user);
    fs::remove(cache.getFileSegmentPath(key, offset_without_file, FileSegmentKind::Regular, user, /* size */1));
    fs::resize_file(cache.getFileSegmentPath(key, offset_with_wrong_size, FileSegmentKind::Regular, user, /* size */1), 3);

    /// A broken file segment in use is left until it is released.
    assertEqual(cache.sync(), { Range(offset_with_wrong_size, offset_with_wrong_size) });
    held = nullptr;
    assertEqual(cache.sync(), { Range(offset_without_file, offset_without_file) });
    ASSERT_EQ(cache.getFileSegmentsNum(), MANY_FILE_SEGMENTS - 1);
    ASSERT_TRUE(cache.sync().empty());
}
