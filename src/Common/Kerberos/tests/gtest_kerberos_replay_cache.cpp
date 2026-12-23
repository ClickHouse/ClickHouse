#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>
#include <Common/OpenSSLHelpers.h>
#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr UInt32 NOW = 1800000000;
constexpr UInt32 SKEW = 300;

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

String unhex(std::string_view hex)
{
    String result;
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        result.push_back(static_cast<char>(std::stoi(String(hex.substr(i, 2)), nullptr, 16)));
    return result;
}

String hex(std::string_view data)
{
    static constexpr char digits[] = "0123456789abcdef";
    String result;
    for (unsigned char c : data)
    {
        result.push_back(digits[c >> 4]);
        result.push_back(digits[c & 15]);
    }
    return result;
}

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

String sha256Hex(std::string_view data)
{
    return hex(encodeSHA256(data));
}

/// A file written by MIT krb5 1.19 (`python3-gssapi` acceptor with `KRB5RCACHENAME=file2:<path>`) for three AP-REQ
/// tokens whose authenticators were encrypted with aes256-cts-hmac-sha1-96, aes128-cts-hmac-sha256-128 and
/// aes256-cts-hmac-sha384-192. The file is the seed, zeros, and the records below.
constexpr std::string_view MIT_SEED = "958f1d81f037714cca2d4cc389cb8ede";
constexpr size_t MIT_FILE_SIZE = 13392;
constexpr std::string_view MIT_FILE_SHA256 = "ed76a41e8c55bad593cbb93e31e642e4a701f8108aa334852f9da58f00002b04";
constexpr UInt32 MIT_STAMP = 1798032370;

struct MITToken
{
    Int32 encryption_type;
    /// The last 32 bytes of the token, which are the end of the authenticator ciphertext.
    std::string_view tail;
    /// Where MIT stored the record, and its tag.
    size_t offset;
    std::string_view tag;
};

constexpr MITToken MIT_TOKENS[] = {
    {18, "c32ea3ea2c207747aa190981d36bf358f1994cfb2b61d263a506a7308cd18e22", 9888, "2b61d263a506a7308cd18e22"},
    {19, "cdc054a589154a4e33283c38af4ad170dd30cb487417ef342268429ccb261f4b", 12432, "dd30cb487417ef342268429c"},
    {20, "803dbaac882962dac0364e34e57fd831d1356a8450231968d74e01e4654a3fde", 13376, "c0364e34e57fd831d1356a84"},
};

String mitFile()
{
    String file(MIT_FILE_SIZE, '\0');
    const String seed = unhex(MIT_SEED);
    file.replace(0, seed.size(), seed);
    for (const auto & token : MIT_TOKENS)
    {
        String record = unhex(token.tag);
        char stamp[4];
        unalignedStoreBigEndian<UInt32>(stamp, MIT_STAMP);
        record.append(stamp, 4);
        file.replace(token.offset, record.size(), record);
    }
    return file;
}

/// The same algorithm as `nextTable`, written independently: the offsets and sizes of the tables of the format.
std::vector<std::pair<Int64, Int64>> tables()
{
    std::vector<std::pair<Int64, Int64>> result{{16, 1023}, {16 + 1023 * 16, 2048}};
    while (true)
    {
        auto [offset, records] = result.back();
        Int64 next_offset = offset + records * 16;
        Int64 next_records = records * 2;
        if (next_offset + next_records * 16 > std::numeric_limits<Int32>::max())
            return result;
        result.emplace_back(next_offset, next_records);
    }
}

struct EnvironmentGuard
{
    EnvironmentGuard(const char * name_, const char * value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name_))
            saved = old;
        if (value)
            ::setenv(name_, value, 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name_);
    }

    ~EnvironmentGuard()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * name;
    std::optional<String> saved;
};

/// `GSSReplayCache::record` at the time `now`, which is also the time of the authenticator.
void recordAt(const GSSReplayCache & cache, Int32 encryption_type, std::string_view ciphertext, Int64 now, UInt32 skew)
{
    setTimeSourceForTests([now] { return Time{now, 0}; });
    cache.record(encryption_type, ciphertext, now, skew);
}

class KerberosReplayCache : public ::testing::Test
{
protected:
    void TearDown() override { setTimeSourceForTests({}); }

    TemporaryReplayCache temporary;
    const std::filesystem::path directory = temporary.getDirectory();
    const String path = (directory / "test.rcache2").string();

    /// Calls `GSSReplayCache::store` on the file, as the fuzzer and MIT `k5_rcfile2_store` do.
    void store(std::string_view tag, UInt32 now, UInt32 reuse_after) const
    {
        int fd = ::open(path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
        ASSERT_GE(fd, 0);
        SCOPE_EXIT(::close(fd));
        GSSReplayCache::store(fd, path, tag, now, reuse_after);
    }

    bool storeReportsReplay(std::string_view tag, UInt32 now, UInt32 reuse_after) const
    {
        try
        {
            store(tag, now, reuse_after);
            return false;
        }
        catch (const DB::Exception & e)
        {
            EXPECT_NE(e.message().find("Request is a replay"), String::npos) << e.message();
            return true;
        }
    }
};

}

/// SipHash-2-4 of the paper (Aumasson, Bernstein, appendix A), and a value of MIT `k5_siphash24` from `libkrb5support`.
TEST_F(KerberosReplayCache, SipHashMatchesMIT)
{
    UInt8 key[16];
    String message;
    for (size_t i = 0; i < 16; ++i)
        key[i] = static_cast<UInt8>(i);
    for (size_t i = 0; i < 15; ++i)
        message.push_back(static_cast<char>(i));
    EXPECT_EQ(GSSReplayCache::sipHash(message, key), 0xa129ca6149be45e5ULL);

    const UInt8 zero_key[16] = {};
    EXPECT_EQ(GSSReplayCache::sipHash(message.substr(0, 12), zero_key), 0x1176313427ceaaf0ULL);
}

/// Records written by MIT before an upgrade refuse the replay after it.
TEST_F(KerberosReplayCache, MITRecordsAreHonoured)
{
    const String file = mitFile();
    ASSERT_EQ(sha256Hex(file), MIT_FILE_SHA256);
    writeFile(path, file);

    GSSReplayCache cache(path);
    for (const auto & token : MIT_TOKENS)
    {
        SCOPED_TRACE(token.encryption_type);
        EXPECT_ERROR(recordAt(cache, token.encryption_type, unhex(token.tail), MIT_STAMP + 10, SKEW), "Request is a replay");
    }
    /// Also when the records are old enough to be reused: a record is only overwritten by another store.
    EXPECT_ERROR(recordAt(cache, 18, unhex(MIT_TOKENS[0].tail), MIT_STAMP + 100000, SKEW), "Request is a replay");
    EXPECT_EQ(readFile(path), file);

    /// Another authenticator is stored.
    recordAt(cache, 18, unhex("00112233445566778899aabbccddeeff"), MIT_STAMP + 10, SKEW);
    EXPECT_ERROR(recordAt(cache, 18, unhex("ffffffff445566778899aabbccddeeff"), MIT_STAMP + 11, SKEW), "Request is a replay");
}

/// Our records are what MIT writes, so that a downgrade and MIT processes on the host see them.
TEST_F(KerberosReplayCache, WritesWhatMITWrites)
{
    writeFile(path, unhex(MIT_SEED));
    GSSReplayCache cache(path);
    for (const auto & token : MIT_TOKENS)
        recordAt(cache, token.encryption_type, unhex(token.tail), MIT_STAMP, SKEW);
    EXPECT_EQ(sha256Hex(readFile(path)), MIT_FILE_SHA256);

    /// A new file is created with mode 0600 and gets a new random seed.
    const String created = (directory / "created").string();
    recordAt(GSSReplayCache(created), 18, unhex(MIT_TOKENS[0].tail), MIT_STAMP, SKEW);
    struct stat status;
    ASSERT_EQ(::stat(created.c_str(), &status), 0);
    EXPECT_EQ(status.st_mode & 0777, 0600u);
    EXPECT_NE(readFile(created).substr(0, 16), unhex(MIT_SEED));
}

/// 6000 stores replayed by MIT's `rc_file2.c` compiled from the MIT source with a deterministic seed: three tables,
/// slots reused after expiry, short and long tags, a replay every seventh store. With `reuse_after` equal to the
/// clock skew our algorithm is that of MIT, so the file is identical byte for byte.
TEST_F(KerberosReplayCache, SequenceIdenticalToMIT)
{
    String seed;
    for (size_t i = 0; i < 16; ++i)
        seed.push_back(static_cast<char>(i));
    writeFile(path, seed);

    size_t replays = 0;
    for (UInt32 i = 0; i < 6000; ++i)
    {
        const UInt32 j = (6 == i % 7) ? i - 3 : i;
        String tag(4, '\0');
        unalignedStoreBigEndian<UInt32>(tag.data(), j);
        tag.append(8, '\xa5');
        if (5 == j % 11)
            tag.resize(5);
        else if (4 == j % 13)
            tag.append(12, static_cast<char>(j & 0xff));

        const bool replay = storeReportsReplay(tag, 1000000 + i / 4, SKEW);
        EXPECT_EQ(replay, 6 == i % 7) << i;
        replays += replay;
    }
    EXPECT_EQ(replays, 857u);
    const String file = readFile(path);
    EXPECT_EQ(file.size(), 111200u);
    EXPECT_EQ(sha256Hex(file), "a2af64b6e773804892f659525a48e2b26d9ea012db8f1571c26d3a5a395584ed");
}

/// A slot is reused only when its record is older than twice the clock skew: the authenticator accepted at the time of
/// the record can pass the time check until then.
TEST_F(KerberosReplayCache, SlotsReusedAfterTwiceTheSkew)
{
    writeFile(path, String(16, '\0'));
    GSSReplayCache cache(path);

    /// Tags of the same slot of the first table.
    const UInt8 seed[16] = {};
    std::vector<String> tags;
    const UInt64 slot = GSSReplayCache::sipHash(String(12, 'a'), seed) % 1023;
    for (UInt32 i = 0; tags.size() < 4; ++i)
    {
        String tag(12, 'a');
        unalignedStoreBigEndian<UInt32>(tag.data(), i);
        if (GSSReplayCache::sipHash(tag, seed) % 1023 == slot)
            tags.push_back(tag);
    }

    recordAt(cache, 18, tags[0], NOW, SKEW);
    recordAt(cache, 18, tags[1], NOW, SKEW);
    const size_t one_table = readFile(path).size();
    /// MIT would reuse the slot of `tags[0]` here; we store in the next table instead.
    recordAt(cache, 18, tags[2], NOW + SKEW + 1, SKEW);
    EXPECT_GT(readFile(path).size(), 16 + 1023 * 16u);
    EXPECT_LE(one_table, 16 + 1023 * 16u);
    EXPECT_ERROR(recordAt(cache, 18, tags[0], NOW + 2 * SKEW, SKEW), "Request is a replay");

    /// After twice the skew the slot of `tags[0]` is reused, and `tags[0]`, which no acceptor takes any more, is forgotten.
    recordAt(cache, 18, tags[3], NOW + 2 * SKEW + 1, SKEW);
    recordAt(cache, 18, tags[0], NOW + 2 * SKEW + 2, SKEW);
    EXPECT_ERROR(recordAt(cache, 18, tags[2], NOW + 2 * SKEW + 2, SKEW), "Request is a replay");
}

/// A file whose length is not a seed and whole records is a cut off store or damage: refused, and left as it is.
/// MIT would write a new seed after a short one, or ignore a partial record.
TEST_F(KerberosReplayCache, DamagedFileRefused)
{
    for (const String & content : {String("abcde"), String(15, 'a'), String(16 + 5, 'a'), String(16 + 16 * 3 + 1, 'a')})
    {
        writeFile(path, content);
        EXPECT_ERROR(recordAt(GSSReplayCache(path), 18, String(12, 'x'), NOW, SKEW), "is damaged");
        EXPECT_EQ(readFile(path), content);
    }
    /// An empty file is new, and a seed alone is a cache without records.
    writeFile(path, "");
    store("tag of a test", NOW, SKEW);
    EXPECT_EQ(readFile(path).size() % 16, 0u);
    EXPECT_TRUE(storeReportsReplay("tag of a test", NOW, SKEW));
    writeFile(path, String(16, 's'));
    EXPECT_FALSE(storeReportsReplay("tag of a test", NOW, SKEW));
    EXPECT_TRUE(storeReportsReplay("tag of a test", NOW, SKEW));
}

/// The Unix path tokens of MIT `k5_expand_path_tokens` in `default_rcache_name`.
TEST_F(KerberosReplayCache, PathTokens)
{
    EnvironmentGuard name_guard("KRB5RCACHENAME", nullptr);
    EnvironmentGuard type_guard("KRB5RCACHETYPE", nullptr);
    EnvironmentGuard temporary_guard("TMPDIR", "/tmp/t");
    auto resolve = [](std::string_view value)
    {
        return GSSReplayCache::resolveDefault(*Config::parse(fmt::format("[libdefaults]\n default_rcache_name = file2:{}\n", value)))->getPath();
    };
    struct passwd storage{};
    struct passwd * entry = nullptr;
    char buffer[16384];
    ASSERT_EQ(::getpwuid_r(::geteuid(), &storage, buffer, sizeof(buffer), &entry), 0);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(resolve("/a/%{username}.rc"), fmt::format("/a/{}.rc", entry->pw_name));
    EXPECT_EQ(resolve("/a/%{uid}_%{USERID}_%{euid}"), fmt::format("/a/{}_{}_{}", ::getuid(), ::getuid(), ::geteuid()));
    EXPECT_EQ(resolve("%{TEMP}/rc%{null}"), "/tmp/t/rc");
    for (std::string_view token : {"LIBDIR", "BINDIR", "SBINDIR"})
        EXPECT_ERROR(resolve(fmt::format("%{{{}}}/rc", token)), "is not supported");
    EXPECT_ERROR(resolve("/a/%{unknown}"), "Unknown token");
    EXPECT_ERROR(resolve("/a/%{uid"), "Missing closing brace");
}

/// When every probed slot of every table is taken, the file would grow beyond 2 GiB: MIT returns `EOVERFLOW`.
TEST_F(KerberosReplayCache, FullFileRefuses)
{
    UInt8 seed[16] = {};
    const String tag = "full tag 123";
    String other = "other tag 12";
    char stamp[4];
    unalignedStoreBigEndian<UInt32>(stamp, NOW);
    const String record = other + String(stamp, 4) + other + String(stamp, 4);

    int fd = ::open(path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT(::close(fd));
    ASSERT_EQ(::pwrite(fd, seed, 16, 0), 16);
    /// A sparse file: only the two slots that the tag probes in each table are written.
    for (const auto & [offset, records] : tables())
    {
        const Int64 slot = offset + static_cast<Int64>(GSSReplayCache::sipHash(tag, seed) % static_cast<UInt64>(records)) * 16;
        ASSERT_EQ(::pwrite(fd, record.data(), record.size(), slot), static_cast<ssize_t>(record.size()));
        ++seed[0];
    }
    EXPECT_ERROR(GSSReplayCache::store(fd, path, tag, NOW, SKEW), "is full");
}

TEST_F(KerberosReplayCache, ConcurrentStoresOfTwoCaches)
{
    constexpr size_t keys = 300;
    constexpr size_t threads = 8;
    std::atomic<size_t> accepted = 0;
    std::atomic<size_t> refused = 0;
    std::atomic<size_t> other_errors = 0;
    setTimeSourceForTests([] { return Time{NOW, 0}; });
    GSSReplayCache first(path);
    GSSReplayCache second(path);
    std::vector<std::thread> workers;
    for (size_t t = 0; t < threads; ++t)
    {
        GSSReplayCache & cache = (t % 2) ? first : second;
        workers.emplace_back([&cache, &accepted, &refused, &other_errors, t]
        {
            for (size_t i = 0; i < keys; ++i)
            {
                const size_t key = (i * 7 + t * 131) % keys;
                try
                {
                    cache.record(18, fmt::format("key {:08}", key), NOW, SKEW);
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
    EXPECT_EQ(accepted.load(), keys);
    EXPECT_EQ(refused.load(), keys * (threads - 1));
    EXPECT_EQ(other_errors.load(), 0u);
}

TEST_F(KerberosReplayCache, FailuresRefuse)
{
    /// Cannot be opened.
    EXPECT_ERROR(recordAt(GSSReplayCache((directory / "missing" / "file").string()), 18, String(12, 'x'), NOW, SKEW), "Cannot open");
    EXPECT_ERROR(recordAt(GSSReplayCache(directory.string()), 18, String(12, 'x'), NOW, SKEW), "Cannot open");
    /// Not a regular file.
    const String fifo = (directory / "fifo").string();
    ASSERT_EQ(::mkfifo(fifo.c_str(), 0600), 0);
    EXPECT_ERROR(recordAt(GSSReplayCache(fifo), 18, String(12, 'x'), NOW, SKEW), "is not a regular file");
    /// A ciphertext shorter than its checksum, and times that the file cannot hold.
    GSSReplayCache cache(path);
    EXPECT_ERROR(recordAt(cache, 20, String(23, 'x'), NOW, SKEW), "shorter than its checksum");
    EXPECT_ERROR(recordAt(cache, 18, String(12, 'x'), 0, SKEW), "cannot be stored");
    EXPECT_ERROR(recordAt(cache, 18, String(12, 'x'), Int64(1) << 32, SKEW), "cannot be stored");
    /// An unwritable file.
    writeFile(path, "");
    ASSERT_EQ(::chmod(path.c_str(), 0400), 0);
    if (0 != ::geteuid())
        EXPECT_ERROR(recordAt(cache, 18, String(12, 'x'), NOW, SKEW), "Cannot open");
}

TEST_F(KerberosReplayCache, Resolve)
{
    EXPECT_EQ(GSSReplayCache::resolve("dfl:", "test")->getType(), GSSReplayCache::Type::Default);
    EXPECT_EQ(GSSReplayCache::resolve("dfl:ignored", "test")->getType(), GSSReplayCache::Type::Default);
    EXPECT_EQ(GSSReplayCache::resolve("file2:/a/b:c", "test")->getPath(), "/a/b:c");
    EXPECT_ERROR(GSSReplayCache::resolve("none:", "the setting X"), "`none` of the setting X disables replay detection");
    EXPECT_ERROR(GSSReplayCache::resolve("none:anything", "test"), "disables replay detection");
    EXPECT_ERROR(GSSReplayCache::resolve("FILE:/x", "test"), "Unsupported Kerberos replay cache type `FILE`");
    EXPECT_ERROR(GSSReplayCache::resolve("dfl", "test"), "expected `type:residual`");
    EXPECT_ERROR(GSSReplayCache::resolve("file2:", "test"), "is empty");
}

/// The order of MIT `k5_rc_default` and the file name of `dfl`.
TEST_F(KerberosReplayCache, ResolveDefault)
{
    const String euid = std::to_string(::geteuid());
    EnvironmentGuard name_guard("KRB5RCACHENAME", nullptr);
    EnvironmentGuard type_guard("KRB5RCACHETYPE", nullptr);
    EnvironmentGuard directory_guard("KRB5RCACHEDIR", nullptr);
    EnvironmentGuard temporary_guard("TMPDIR", nullptr);

    auto empty = Config::parse("");
    auto configured = Config::parse("[libdefaults]\n default_rcache_name = file2:/configured/rc_%{euid}\n");
    auto configured_none = Config::parse("[libdefaults]\n default_rcache_name = none:\n");

    EXPECT_EQ(GSSReplayCache::resolveDefault(*empty)->getPath(), "/var/tmp/krb5_" + euid + ".rcache2");
    {
        EnvironmentGuard guard("TMPDIR", "/tmp/a");
        EXPECT_EQ(GSSReplayCache::resolveDefault(*empty)->getPath(), "/tmp/a/krb5_" + euid + ".rcache2");
        EnvironmentGuard second_guard("KRB5RCACHEDIR", "/tmp/b");
        EXPECT_EQ(GSSReplayCache::resolveDefault(*empty)->getPath(), "/tmp/b/krb5_" + euid + ".rcache2");
    }
    EXPECT_EQ(GSSReplayCache::resolveDefault(*configured)->getPath(), "/configured/rc_" + euid);
    EXPECT_ERROR(GSSReplayCache::resolveDefault(*configured_none), "`default_rcache_name` of the Kerberos configuration");
    {
        EnvironmentGuard guard("KRB5RCACHETYPE", "none");
        EXPECT_ERROR(GSSReplayCache::resolveDefault(*configured), "`none` of the environment variable `KRB5RCACHETYPE`");
        EnvironmentGuard second_guard("KRB5RCACHENAME", "file2:/from/env");
        EXPECT_EQ(GSSReplayCache::resolveDefault(*configured)->getPath(), "/from/env");
    }
    {
        EnvironmentGuard guard("KRB5RCACHETYPE", "dfl");
        EXPECT_EQ(GSSReplayCache::resolveDefault(*configured)->getType(), GSSReplayCache::Type::Default);
    }
    {
        EnvironmentGuard guard("KRB5RCACHENAME", "none:");
        EXPECT_ERROR(GSSReplayCache::resolveDefault(*empty), "`none` of the environment variable `KRB5RCACHENAME`");
    }
}

/// `dfl` does not follow a link in the shared directory, as MIT.
TEST_F(KerberosReplayCache, DefaultRefusesLink)
{
    EnvironmentGuard guard("KRB5RCACHEDIR", directory.c_str());
    GSSReplayCache cache;
    const String file = cache.getPath();
    EXPECT_EQ(file, (directory / ("krb5_" + std::to_string(::geteuid()) + ".rcache2")).string());
    recordAt(cache, 18, String(12, 'x'), NOW, SKEW);
    EXPECT_ERROR(recordAt(cache, 18, String(12, 'x'), NOW, SKEW), "Request is a replay");

    const String target = (directory / "target").string();
    std::filesystem::rename(file, target);
    std::filesystem::create_symlink(target, file);
    EXPECT_ERROR(recordAt(cache, 18, String(12, 'y'), NOW, SKEW), "Cannot open");
    /// `file2` follows links, as MIT.
    EXPECT_ERROR(recordAt(GSSReplayCache(file), 18, String(12, 'x'), NOW, SKEW), "Request is a replay");
}

/// Without an entry limit in memory, the old upper bound of the clock skew is gone.
TEST_F(KerberosReplayCache, LargeClockSkewAccepted)
{
    auto keytab = std::make_shared<const Keytab>(Keytab::parse(String("\x05\x02", 2)));
    GSSKerberosAcceptor(keytab, {}, 3600, temporary.get());
}

/// The time is checked again under the lock: a duplicate that waited for the lock beyond the skew is refused, also when
/// the slot of the original was reused meanwhile.
TEST_F(KerberosReplayCache, TimeCheckedUnderTheLock)
{
    GSSReplayCache cache(path);
    recordAt(cache, 18, String(12, 'a'), NOW, SKEW);
    /// The acceptor checked the time at `NOW`, then the store ran later.
    setTimeSourceForTests([] { return Time{NOW + SKEW + 1, 0}; });
    EXPECT_ERROR(cache.record(18, String(12, 'b'), NOW, SKEW), "Clock skew too great");
    setTimeSourceForTests([] { return Time{NOW - SKEW - 1, 0}; });
    EXPECT_ERROR(cache.record(18, String(12, 'b'), NOW, SKEW), "Clock skew too great");
    /// Within the skew it is stored, and the duplicate is a replay.
    setTimeSourceForTests([] { return Time{NOW + SKEW, 0}; });
    cache.record(18, String(12, 'b'), NOW, SKEW);
    EXPECT_ERROR(cache.record(18, String(12, 'b'), NOW, SKEW), "Request is a replay");
}
