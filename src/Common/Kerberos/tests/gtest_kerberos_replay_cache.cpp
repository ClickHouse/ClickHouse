#include <Common/Exception.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/OpenSSLHelpers.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>

#include <atomic>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <thread>
#include <vector>

#include <sys/resource.h>
#include <sys/stat.h>

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr Int64 NOW = 1800000000;
constexpr Int64 WINDOW = GSSReplayCache::MAX_CLOCK_SKEW;
constexpr size_t HEADER_SIZE = 24;
constexpr size_t RECORD_SIZE = 40;

#define EXPECT_ERROR(statement, text) \
    do \
    { \
        try \
        { \
            statement; \
            ADD_FAILURE() << "no exception"; \
        } \
        catch (const DB::Exception & e) \
        { \
            EXPECT_NE(e.message().find(text), String::npos) << e.message(); \
        } \
    } while (false)

String readFile(const std::filesystem::path & path)
{
    std::ifstream in(path, std::ios::binary);
    return String(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

void writeFile(const std::filesystem::path & path, std::string_view data)
{
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
}

/// The file format, written independently of the code under test.
String header(Int64 removed_before = std::numeric_limits<Int64>::min())
{
    String out("CHKRB5RC");
    char bytes[8];
    unalignedStoreLittleEndian<UInt32>(bytes, 1);
    out.append(bytes, 4);
    unalignedStoreLittleEndian<UInt32>(bytes, 40);
    out.append(bytes, 4);
    unalignedStoreLittleEndian<Int64>(bytes, removed_before);
    out.append(bytes, 8);
    return out;
}

String recordOf(std::string_view ciphertext, Int64 time)
{
    String out = encodeSHA256(ciphertext);
    char bytes[8];
    unalignedStoreLittleEndian<Int64>(bytes, time);
    out.append(bytes, 8);
    return out;
}

/// A file with `old_count` records `old N` at `NOW` and `live_count` records `live N` at `NOW + WINDOW`,
/// written directly: recording them one by one costs a sync each.
String fileWithOldAndLive(size_t old_count, size_t live_count)
{
    String out = header();
    for (size_t i = 0; i < old_count; ++i)
        out += recordOf("old " + std::to_string(i), NOW);
    for (size_t i = 0; i < live_count; ++i)
        out += recordOf("live " + std::to_string(i), NOW + WINDOW);
    return out;
}

class KerberosReplayCache : public ::testing::Test
{
protected:
    void SetUp() override
    {
        String pattern = (std::filesystem::temp_directory_path() / "kerberos_replay_cache_test_XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory = pattern;
        path = (directory / "replay_cache").string();
    }

    void TearDown() override
    {
        std::error_code ignored;
        std::filesystem::remove_all(directory, ignored);
    }

    std::filesystem::path directory;
    String path;
};

}

TEST_F(KerberosReplayCache, ReplayAfterRestartRefused)
{
    {
        GSSReplayCache cache(path, 100);
        cache.record("a", NOW, NOW);
        EXPECT_ERROR(cache.record("a", NOW, NOW + 1), "Request is a replay");
    }
    struct stat status;
    ASSERT_EQ(::stat(path.c_str(), &status), 0);
    EXPECT_EQ(status.st_mode & 077, 0u);
    EXPECT_EQ(readFile(path), header() + recordOf("a", NOW));

    GSSReplayCache restarted(path, 100);
    EXPECT_ERROR(restarted.record("a", NOW, NOW + 1), "Request is a replay");
    restarted.record("b", NOW, NOW + 1);
    EXPECT_EQ(restarted.size(), 2u);
}

TEST_F(KerberosReplayCache, ReplayAfterRaisingSkewRefused)
{
    /// The entry lives for the whole window, not only for the clock skew of the acceptor that recorded it.
    GSSReplayCache cache(path, 100);
    cache.record("a", NOW, NOW);
    cache.record("b", NOW + 400, NOW + 400);
    EXPECT_ERROR(cache.record("a", NOW, NOW + 400), "Request is a replay");
    EXPECT_ERROR(cache.record("a", NOW, NOW + WINDOW), "Request is a replay");
    /// After the window the authenticator is refused as too old, whatever the skew.
    cache.record("c", NOW + WINDOW + 1, NOW + WINDOW + 1);
    EXPECT_ERROR(cache.record("a", NOW, NOW + WINDOW + 1), "too old to check for a replay");

    /// An acceptor refuses a skew larger than the window.
    auto keytab = std::make_shared<const Keytab>(Keytab::parse(String("\x05\x02", 2)));
    auto memory_cache = std::make_shared<GSSReplayCache>();
    EXPECT_ERROR(GSSKerberosAcceptor(keytab, {}, GSSReplayCache::MAX_CLOCK_SKEW + 1, memory_cache), "at most 900 are allowed");
    GSSKerberosAcceptor(keytab, {}, GSSReplayCache::MAX_CLOCK_SKEW, memory_cache);
}

TEST_F(KerberosReplayCache, TruncatedTailIsCutOff)
{
    {
        GSSReplayCache cache(path, 100);
        cache.record("a", NOW, NOW);
        cache.record("b", NOW, NOW);
    }
    /// A crash in the middle of an append.
    writeFile(path, readFile(path) + String(17, 'x'));

    {
        GSSReplayCache cache(path, 100);
        EXPECT_ERROR(cache.record("a", NOW, NOW), "Request is a replay");
        EXPECT_EQ(readFile(path).size(), HEADER_SIZE + 2 * RECORD_SIZE);
        cache.record("c", NOW, NOW);
    }
    GSSReplayCache cache(path, 100);
    EXPECT_ERROR(cache.record("b", NOW, NOW), "Request is a replay");
    EXPECT_ERROR(cache.record("c", NOW, NOW), "Request is a replay");
    EXPECT_EQ(cache.fileRecords(), 3u);
}

TEST_F(KerberosReplayCache, CorruptedFileRefusesEverything)
{
    {
        GSSReplayCache cache(path, 100);
        cache.record("a", NOW, NOW);
    }
    const String valid = readFile(path);

    auto expect_refused = [&](const String & bytes, std::string_view text)
    {
        writeFile(path, bytes);
        GSSReplayCache cache(path, 100);
        EXPECT_ERROR(cache.record("new", NOW, NOW), text);
        /// Every attempt reads the file again and refuses again, and the file is left as it was.
        EXPECT_ERROR(cache.record("new", NOW, NOW), path);
        EXPECT_EQ(readFile(path), bytes);
    };

    expect_refused("", "less than its header");
    expect_refused(valid.substr(0, 10), "less than its header");
    String bad_magic = valid;
    bad_magic[0] = 'X';
    expect_refused(bad_magic, "magic bytes");
    String bad_version = valid;
    bad_version[8] = 2;
    expect_refused(bad_version, "format version 2");
    String bad_record_size = valid;
    bad_record_size[12] = 41;
    expect_refused(bad_record_size, "records of 41 bytes");
    String bad_time = valid;
    unalignedStoreLittleEndian<Int64>(bad_time.data() + HEADER_SIZE + 32, std::numeric_limits<Int64>::max());
    expect_refused(bad_time, "record 0 has the time");
    String bad_bound = valid;
    unalignedStoreLittleEndian<Int64>(bad_bound.data() + 16, std::numeric_limits<Int64>::max());
    expect_refused(bad_bound, "in its header is out of range");

    /// Not a regular file.
    std::filesystem::remove(path);
    std::filesystem::create_directory(path);
    GSSReplayCache cache(path, 100);
    EXPECT_ERROR(cache.record("new", NOW, NOW), path);
}

TEST_F(KerberosReplayCache, UnpersistedRecordFailsAuthentication)
{
    /// The file cannot be created: its directory is a regular file. Unlike a read only directory, also as root.
    writeFile(directory / "not_a_directory", "");
    GSSReplayCache uncreatable((directory / "not_a_directory" / "replay_cache").string(), 100);
    EXPECT_ERROR(uncreatable.record("a", NOW, NOW), "Cannot");
    EXPECT_EQ(uncreatable.size(), 0u);

    GSSReplayCache cache(path, 100);
    cache.record("a", NOW, NOW);

    /// The append fails: the file may not grow. `RLIMIT_FSIZE` applies to root too.
    {
        struct rlimit old_limit;
        ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &old_limit), 0);
        auto old_handler = ::signal(SIGXFSZ, SIG_IGN);
        struct rlimit limit = old_limit;
        limit.rlim_cur = HEADER_SIZE + RECORD_SIZE;
        ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &limit), 0);
        bool failed = false;
        try
        {
            cache.record("b", NOW, NOW);
        }
        catch (const DB::Exception & e)
        {
            failed = e.message().find("Cannot write the Kerberos replay cache file") != String::npos;
        }
        ::setrlimit(RLIMIT_FSIZE, &old_limit);
        ::signal(SIGXFSZ, old_handler);
        EXPECT_TRUE(failed);
    }
    /// The cache read the file again: `a` is still refused, `b` was never accepted, so it is accepted now.
    EXPECT_ERROR(cache.record("a", NOW, NOW), "Request is a replay");
    cache.record("b", NOW, NOW);
    EXPECT_EQ(readFile(path).size(), HEADER_SIZE + 2 * RECORD_SIZE);
}

TEST_F(KerberosReplayCache, FailedCompactionFailsAuthentication)
{
    const String bytes = fileWithOldAndLive(5000, 1);
    writeFile(path, bytes);
    GSSReplayCache cache(path, 100000);
    /// The new file cannot be written.
    std::filesystem::create_directory(path + ".tmp");
    EXPECT_ERROR(cache.record("new", NOW + WINDOW + 1, NOW + WINDOW + 1), "Cannot create the Kerberos replay cache file");
    EXPECT_EQ(readFile(path), bytes);
    std::filesystem::remove(path + ".tmp");
    EXPECT_ERROR(cache.record("live 0", NOW + WINDOW, NOW + WINDOW + 1), "Request is a replay");
    cache.record("new", NOW + WINDOW + 1, NOW + WINDOW + 1);
    EXPECT_EQ(cache.fileRecords(), 2u);
}

TEST_F(KerberosReplayCache, FullCacheRefusal)
{
    {
        GSSReplayCache cache(path, 3);
        cache.record("a", NOW, NOW);
        cache.record("b", NOW, NOW);
        cache.record("c", NOW + 10, NOW);
        EXPECT_ERROR(cache.record("d", NOW, NOW), "replay cache is full");
    }
    GSSReplayCache cache(path, 3);
    EXPECT_ERROR(cache.record("d", NOW, NOW + 1), "replay cache is full");
    /// After the window of `a` and `b`.
    cache.record("d", NOW + WINDOW + 1, NOW + WINDOW + 1);
    EXPECT_ERROR(cache.record("c", NOW + 10, NOW + WINDOW + 1), "Request is a replay");

    /// A file with more live entries than the limit is refused, and accepted once they expired.
    std::filesystem::copy_file(path, path + "2");
    GSSReplayCache smaller(path + "2", 1);
    EXPECT_ERROR(smaller.record("e", NOW + WINDOW + 1, NOW + WINDOW + 1), "more than 1 live entries");
    /// Once `c` expired, only `d` is left.
    EXPECT_ERROR(smaller.record("d", NOW + WINDOW + 1, NOW + WINDOW + 11), "Request is a replay");
    EXPECT_EQ(smaller.size(), 1u);
}

TEST_F(KerberosReplayCache, CompactionKeepsLiveEntries)
{
    writeFile(path, fileWithOldAndLive(4990, 10));
    {
        GSSReplayCache cache(path, 100000);
        /// Nothing expired yet: no rewrite.
        cache.record("live 10", NOW + WINDOW, NOW + WINDOW);
        EXPECT_EQ(cache.fileRecords(), 5001u);
        EXPECT_EQ(cache.size(), 5001u);
        /// The old entries expired: the next record rewrites the file with the live ones, then appends.
        cache.record("new", NOW + WINDOW + 1, NOW + WINDOW + 1);
        EXPECT_EQ(cache.fileRecords(), 12u);
        EXPECT_EQ(readFile(path).size(), HEADER_SIZE + 12 * RECORD_SIZE);
        /// The bound of the removed entries is in the header.
        EXPECT_EQ(readFile(path).substr(0, HEADER_SIZE), header(NOW + WINDOW + 1));
        EXPECT_ERROR(cache.record("live 3", NOW + WINDOW, NOW + WINDOW + 1), "Request is a replay");
    }
    GSSReplayCache cache(path, 100000);
    EXPECT_ERROR(cache.record("live 7", NOW + WINDOW, NOW + WINDOW + 2), "Request is a replay");
    EXPECT_ERROR(cache.record("new", NOW + WINDOW + 1, NOW + WINDOW + 2), "Request is a replay");
    EXPECT_EQ(cache.size(), 12u);
    /// The bound of the removed entries survives the rewrite and the restart, also when the clock is stepped back.
    EXPECT_ERROR(cache.record("old 42", NOW, NOW), "too old to check for a replay");
    EXPECT_ERROR(cache.record("old 4989", NOW, NOW + WINDOW + 2), "too old to check for a replay");
}

TEST_F(KerberosReplayCache, ExpiredEntriesDroppedOnLoad)
{
    {
        GSSReplayCache cache(path, 100);
        cache.record("a", NOW, NOW);
        cache.record("b", NOW + 100, NOW + 100);
    }
    GSSReplayCache cache(path, 100);
    /// `a` expired before the restart, `b` did not.
    EXPECT_ERROR(cache.record("b", NOW + 100, NOW + WINDOW + 1), "Request is a replay");
    EXPECT_EQ(cache.size(), 1u);
    /// `a` is still refused after the clock is stepped back, because the load moved the bound.
    EXPECT_ERROR(cache.record("a", NOW, NOW), "too old to check for a replay");
}

TEST_F(KerberosReplayCache, ConcurrentRecords)
{
    constexpr size_t keys = 300;
    constexpr size_t threads = 8;
    std::atomic<size_t> accepted = 0;
    std::atomic<size_t> refused = 0;
    std::atomic<size_t> other_errors = 0;
    {
        GSSReplayCache cache(path, 100000);
        std::vector<std::thread> workers;
        for (size_t t = 0; t < threads; ++t)
        {
            workers.emplace_back([&cache, &accepted, &refused, &other_errors, t]
            {
                for (size_t i = 0; i < keys; ++i)
                {
                    const size_t key = (i * 7 + t * 131) % keys;
                    try
                    {
                        cache.record("key " + std::to_string(key), NOW, NOW);
                        ++accepted;
                    }
                    catch (const DB::Exception & e)
                    {
                        if (e.message().find("Request is a replay") != String::npos)
                            ++refused;
                        else
                            ++other_errors;
                    }
                }
            });
        }
        for (auto & worker : workers)
            worker.join();
        EXPECT_EQ(cache.fileRecords(), keys);
    }
    EXPECT_EQ(accepted.load(), keys);
    EXPECT_EQ(refused.load(), keys * (threads - 1));
    EXPECT_EQ(other_errors.load(), 0u);
    EXPECT_EQ(readFile(path).size(), HEADER_SIZE + keys * RECORD_SIZE);

    GSSReplayCache cache(path, 100000);
    for (size_t key = 0; key < keys; ++key)
        EXPECT_ERROR(cache.record("key " + std::to_string(key), NOW, NOW), "Request is a replay");
    EXPECT_EQ(cache.size(), keys);
}

TEST_F(KerberosReplayCache, SecondUserOfTheFileRefused)
{
    GSSReplayCache first(path, 100);
    first.record("a", NOW, NOW);
    GSSReplayCache second(path, 100);
    EXPECT_ERROR(second.record("b", NOW, NOW), "is used by another process");
}

TEST_F(KerberosReplayCache, ProcessWideNeedsAFile)
{
    /// The unit tests never initialize it, as programs other than the server.
    EXPECT_ERROR(GSSReplayCache::getProcessWide(), "Kerberos acceptors work only in the server");
    EXPECT_THROW(GSSReplayCache("", 100), DB::Exception);
}

TEST_F(KerberosReplayCache, OversizedFileIsNotScanned)
{
    /// More records than this server ever writes (it compacts first), for example a large sparse file: refused at once.
    writeFile(path, header());
    ASSERT_EQ(::truncate(path.c_str(), static_cast<off_t>(HEADER_SIZE + (2 * 100 + 4096 + 1) * RECORD_SIZE)), 0);
    GSSReplayCache cache(path, 100);
    EXPECT_ERROR(cache.record("a", NOW, NOW), "more than the 4296 that this server writes");
}

TEST_F(KerberosReplayCache, ReplacedFileIsOpenedAgain)
{
    /// The file at the path is read, not one that the path named before (a compaction replaces it by a rename).
    writeFile(path, header() + recordOf("a", NOW));
    {
        GSSReplayCache cache(path, 100);
        EXPECT_ERROR(cache.record("a", NOW, NOW), "Request is a replay");
    }
    writeFile(path + ".new", header() + recordOf("a", NOW) + recordOf("b", NOW));
    std::filesystem::rename(path + ".new", path);
    GSSReplayCache cache(path, 100);
    EXPECT_ERROR(cache.record("b", NOW, NOW), "Request is a replay");
}
