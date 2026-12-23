#include <base/clickhouseGetEnv.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/FileLock.h>
#include <base/scope_guard.h>

#include <Common/Exception.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <chrono>
#include <climits>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

using namespace DB;
using namespace DB::Kerberos;

namespace
{

/// Produced by `ktutil`: alice kvno 1 aes128; HTTP/host.example.com kvno 2 aes256, kvno 3 aes256, kvno 3 rc4; bob kvno 7 aes128.
constexpr std::string_view MIT_KEYTAB_HEX =
    "0502000000370001000b4558414d504c452e434f4d0005616c696365000000016b2b104e0100110010111111111111111111"
    "1111111111111100000001000000580002000b4558414d504c452e434f4d0004485454500010686f73742e6578616d706c65"
    "2e636f6d000000016b2b104e0200120020222222222222222222222222222222222222222222222222222222222222222200"
    "000002000000580002000b4558414d504c452e434f4d0004485454500010686f73742e6578616d706c652e636f6d00000001"
    "6b2b104e03001200203333333333333333333333333333333333333333333333333333333333333333000000030000004800"
    "02000b4558414d504c452e434f4d0004485454500010686f73742e6578616d706c652e636f6d000000016b2b104e03001700"
    "104444444444444444444444444444444400000003000000350001000b4558414d504c452e434f4d0003626f62000000016b"
    "2b104e07001100105555555555555555555555555555555500000007";


String fromHex(std::string_view hex)
{
    auto digit = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
    String result;
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        result.push_back(static_cast<char>(digit(hex[i]) * 16 + digit(hex[i + 1])));
    return result;
}

void put16(String & out, UInt16 value)
{
    out.push_back(static_cast<char>(value >> 8));
    out.push_back(static_cast<char>(value));
}

void put32(String & out, UInt32 value)
{
    put16(out, static_cast<UInt16>(value >> 16));
    put16(out, static_cast<UInt16>(value));
}

void putName(String & out, const String & value)
{
    put16(out, static_cast<UInt16>(value.size()));
    out += value;
}

/// One entry without the record length.
String makeEntry(
    const String & realm, const std::vector<String> & components, UInt32 kvno8, Int16 enctype, const String & key,
    std::optional<UInt32> kvno32 = {})
{
    String entry;
    put16(entry, static_cast<UInt16>(components.size()));
    putName(entry, realm);
    for (const auto & component : components)
        putName(entry, component);
    put32(entry, 1);
    put32(entry, 1700000000);
    entry.push_back(static_cast<char>(kvno8));
    put16(entry, static_cast<UInt16>(enctype));
    putName(entry, key);
    if (kvno32)
        put32(entry, *kvno32);
    return entry;
}

String record(const String & entry)
{
    String out;
    put32(out, static_cast<UInt32>(entry.size()));
    return out + entry;
}

String keytabOf(const std::vector<String> & records)
{
    String out = "\x05\x02";
    for (const auto & item : records)
        out += item;
    return out;
}

/// A new directory with an unpredictable name.
std::filesystem::path makeTemporaryDirectory()
{
    String pattern = (std::filesystem::temp_directory_path() / "kerberos_keytab_test_XXXXXX").string();
    if (::mkdtemp(pattern.data()) == nullptr)
        throw std::runtime_error("mkdtemp failed");
    return pattern;
}

PrincipalName http()
{
    return PrincipalName::parse("HTTP/host.example.com@EXAMPLE.COM");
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

}

TEST(KerberosKeytab, ParseMitFile)
{
    Keytab keytab = Keytab::parse(fromHex(MIT_KEYTAB_HEX));
    const auto & entries = keytab.getEntries();
    ASSERT_EQ(entries.size(), 5u);

    EXPECT_EQ(entries[0].principal.toString(), "alice@EXAMPLE.COM");
    EXPECT_EQ(entries[0].principal.type, NameType::PRINCIPAL);
    EXPECT_EQ(entries[0].kvno, 1u);
    EXPECT_EQ(entries[0].timestamp, 0x6b2b104eu);
    EXPECT_EQ(entries[0].key.type, 17);
    EXPECT_EQ(entries[0].key.value, String(16, '\x11'));

    EXPECT_EQ(entries[1].principal.toString(), "HTTP/host.example.com@EXAMPLE.COM");
    EXPECT_EQ(entries[1].kvno, 2u);
    EXPECT_EQ(entries[1].key.type, 18);
    EXPECT_EQ(entries[1].key.value, String(32, '\x22'));
    EXPECT_EQ(entries[3].key.type, 23);
    EXPECT_EQ(entries[4].principal.toString(), "bob@EXAMPLE.COM");

    EXPECT_EQ(keytab.getPrincipals().size(), 3u);
    EXPECT_TRUE(keytab.hasAnySupportedKey());
}

TEST(KerberosKeytab, LookupSkipsUnsupportedAndOrdersByVersion)
{
    Keytab keytab = Keytab::parse(fromHex(MIT_KEYTAB_HEX));

    auto keys = keytab.findKeys(http());
    ASSERT_EQ(keys.size(), 2u);
    EXPECT_EQ(keys[0]->kvno, 3u);
    EXPECT_EQ(keys[1]->kvno, 2u);
    for (const auto * key : keys)
        EXPECT_EQ(key->key.type, 18);

    EXPECT_EQ(keytab.findKeys(http(), 18, 2).size(), 1u);
    EXPECT_EQ(keytab.findKeys(http(), 18, 2)[0]->kvno, 2u);
    EXPECT_TRUE(keytab.findKeys(http(), 17).empty());
    EXPECT_TRUE(keytab.findKeys(http(), 23).empty());
    EXPECT_TRUE(keytab.findKeys(http(), 0, 4).empty());

    auto types = keytab.getEncryptionTypes(http());
    ASSERT_EQ(types.size(), 2u);
    EXPECT_EQ(types[0], 18);
    EXPECT_EQ(types[1], 23);

    EXPECT_TRUE(keytab.hasSupportedKey(http()));
    EXPECT_FALSE(keytab.hasSupportedKey(PrincipalName::parse("HTTP/other.example.com@EXAMPLE.COM")));
    EXPECT_FALSE(keytab.hasSupportedKey(PrincipalName::parse("HTTP/host.example.com@OTHER.COM")));

    EXPECT_EQ(keytab.findAllKeys().size(), 4u);
    EXPECT_EQ(keytab.findAllKeys(17).size(), 2u);
    EXPECT_EQ(keytab.findAllKeys()[0]->kvno, 7u);
}

TEST(KerberosKeytab, NameTypeIsIgnored)
{
    Keytab keytab = Keytab::parse(fromHex(MIT_KEYTAB_HEX));
    PrincipalName principal = http();
    principal.type = NameType::SRV_HST;
    EXPECT_EQ(keytab.findKeys(principal).size(), 2u);
}

TEST(KerberosKeytab, OnlyUnsupportedKeys)
{
    String data = keytabOf({record(makeEntry("EXAMPLE.COM", {"rc4"}, 1, 23, String(16, 'k')))});
    Keytab keytab = Keytab::parse(data);
    ASSERT_EQ(keytab.getEntries().size(), 1u);
    EXPECT_FALSE(keytab.hasAnySupportedKey());
    EXPECT_FALSE(keytab.hasSupportedKey(PrincipalName::parse("rc4@EXAMPLE.COM")));
    EXPECT_EQ(keytab.getEncryptionTypes(PrincipalName::parse("rc4@EXAMPLE.COM")).at(0), 23);
}

TEST(KerberosKeytab, HolesAndEmptyKeytab)
{
    EXPECT_TRUE(Keytab::parse(String("\x05\x02", 2)).getEntries().empty());

    String hole;
    put32(hole, static_cast<UInt32>(-10));
    hole += String(10, '\0');
    String data = keytabOf({hole, record(makeEntry("EXAMPLE.COM", {"a"}, 5, 18, String(32, 'x'))), hole});
    Keytab keytab = Keytab::parse(data);
    ASSERT_EQ(keytab.getEntries().size(), 1u);
    EXPECT_EQ(keytab.getEntries()[0].kvno, 5u);
}

TEST(KerberosKeytab, EntryShorterThanItsRecord)
{
    /// An entry that replaced a larger hole is followed by zero fill; the zero 32-bit key version changes nothing.
    String entry = makeEntry("EXAMPLE.COM", {"a"}, 5, 18, String(32, 'x')) + String(9, '\0');
    Keytab keytab = Keytab::parse(keytabOf({record(entry), record(makeEntry("EXAMPLE.COM", {"b"}, 6, 18, String(32, 'y')))}));
    ASSERT_EQ(keytab.getEntries().size(), 2u);
    EXPECT_EQ(keytab.getEntries()[0].kvno, 5u);
    EXPECT_EQ(keytab.getEntries()[1].kvno, 6u);
}

TEST(KerberosKeytab, FullKeyVersionOverrides)
{
    Keytab keytab = Keytab::parse(keytabOf({record(makeEntry("EXAMPLE.COM", {"a"}, 44, 18, String(32, 'x'), 300))}));
    EXPECT_EQ(keytab.getEntries().at(0).kvno, 300u);

    /// A request for the version 300 finds it, a request for 44 does not, as the version is 300.
    PrincipalName principal = PrincipalName::parse("a@EXAMPLE.COM");
    EXPECT_EQ(keytab.findKeys(principal, 0, 300).size(), 1u);
    EXPECT_TRUE(keytab.findKeys(principal, 0, 44).empty());

    /// The truncated 8-bit version of a long key version is accepted when no exact match exists.
    Keytab truncated = Keytab::parse(keytabOf({record(makeEntry("EXAMPLE.COM", {"a"}, 44, 18, String(32, 'x')))}));
    EXPECT_EQ(truncated.findKeys(principal, 0, 300).size(), 1u);
}

TEST(KerberosKeytab, ZeroLengthEndsTheList)
{
    String data = keytabOf({record(makeEntry("EXAMPLE.COM", {"a"}, 1, 18, String(32, 'x')))});
    put32(data, 0);
    data += "garbage after the end";
    EXPECT_EQ(Keytab::parse(data).getEntries().size(), 1u);
}

TEST(KerberosKeytab, WrongVersions)
{
    EXPECT_THROW(Keytab::parse(""), Exception);
    EXPECT_THROW(Keytab::parse("\x05"), Exception);
    EXPECT_THROW(Keytab::parse(String("\x04\x02", 2)), Exception);
    EXPECT_THROW(Keytab::parse(String("\x05\x03", 2)), Exception);
    EXPECT_THROW(Keytab::parse(String("\x05\x00", 2)), Exception);
    try
    {
        Keytab::parse(String("\x05\x01", 2));
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_NE(String(e.what()).find("0x0501"), String::npos);
    }
}

TEST(KerberosKeytab, MalformedRecords)
{
    String valid = makeEntry("EXAMPLE.COM", {"a"}, 1, 18, String(32, 'x'));

    /// Length beyond the file.
    String too_long;
    put32(too_long, 1000);
    EXPECT_THROW(Keytab::parse(keytabOf({too_long + valid})), Exception);
    String huge;
    put32(huge, INT_MAX);
    EXPECT_THROW(Keytab::parse(keytabOf({huge + valid})), Exception);

    /// Negative lengths beyond the file and the minimal one.
    String negative;
    put32(negative, static_cast<UInt32>(-1000));
    EXPECT_THROW(Keytab::parse(keytabOf({negative + valid})), Exception);
    String minimal;
    put32(minimal, static_cast<UInt32>(INT_MIN));
    EXPECT_THROW(Keytab::parse(keytabOf({minimal + valid})), Exception);

    /// A partial length at the end.
    EXPECT_THROW(Keytab::parse(keytabOf({record(valid), String("\x00\x00", 2)})), Exception);

    /// The record is shorter than its content: the content must not be read from the next record.
    String cut = record(valid);
    cut[3] = static_cast<char>(valid.size() - 5);
    EXPECT_THROW(Keytab::parse(keytabOf({cut, record(valid)})), Exception);

    /// A component count that does not fit the record.
    String many;
    put16(many, 65535);
    many += valid.substr(2);
    EXPECT_THROW(Keytab::parse(keytabOf({record(many)})), Exception);
    String no_components = valid;
    no_components[0] = 0;
    no_components[1] = 0;
    EXPECT_THROW(Keytab::parse(keytabOf({record(no_components)})), Exception);

    /// A key longer than the record, and an empty key.
    String long_key = makeEntry("EXAMPLE.COM", {"a"}, 1, 18, String(32, 'x'));
    long_key[long_key.size() - 33] = 0x7f;
    EXPECT_THROW(Keytab::parse(keytabOf({record(long_key)})), Exception);
    EXPECT_THROW(Keytab::parse(keytabOf({record(makeEntry("EXAMPLE.COM", {"a"}, 1, 18, ""))})), Exception);
    EXPECT_THROW(Keytab::parse(keytabOf({record(makeEntry("", {"a"}, 1, 18, "k"))})), Exception);
}

TEST(KerberosKeytab, EveryTruncationIsSafe)
{
    String data = fromHex(MIT_KEYTAB_HEX);
    size_t full = Keytab::parse(data).getEntries().size();
    for (size_t size = 0; size < data.size(); ++size)
    {
        /// An allocation of the exact size, so that a read past the end is seen by AddressSanitizer.
        std::unique_ptr<char[]> prefix(new char[size]);
        std::copy_n(data.data(), size, prefix.get());
        try
        {
            Keytab keytab = Keytab::parse(std::string_view(prefix.get(), size));
            /// A cut on a record boundary is a valid shorter keytab.
            EXPECT_LT(keytab.getEntries().size(), full) << size;
        }
        catch (const Exception &)
        {
        }
    }
}

TEST(KerberosKeytab, SizeLimit)
{
    String data = "\x05\x02";
    data.resize(16 * 1024 * 1024 + 1, '\0');
    EXPECT_THROW(Keytab::parse(data), Exception);
}

TEST(KerberosKeytab, LoadFromFile)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTemporaryDirectory();
    String path = (directory / "test.keytab").string();
    {
        String data = fromHex(MIT_KEYTAB_HEX);
        std::ofstream out(path, std::ios::binary);
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
    }

    EXPECT_EQ(Keytab::loadFromFile(path).getEntries().size(), 5u);
    EXPECT_EQ(Keytab::loadFromFile("FILE:" + path).getEntries().size(), 5u);
    EXPECT_EQ(Keytab::loadFromFile("WRFILE:" + path).getEntries().size(), 5u);

    EXPECT_THROW(Keytab::loadFromFile("MEMORY:test"), Exception);
    EXPECT_THROW(Keytab::loadFromFile("SRVTAB:" + path), Exception);
    EXPECT_THROW(Keytab::loadFromFile("FILE:"), Exception);
    EXPECT_THROW(Keytab::loadFromFile((directory / "missing").string()), Exception);
    EXPECT_THROW(Keytab::loadFromFile(directory.string()), Exception);

    /// A NUL byte would cut the name and open another file.
    EXPECT_THROW(Keytab::loadFromFile(path + String(1, '\0') + "suffix"), Exception);

    /// A FIFO without a writer is refused at once, the open does not wait for a writer.
    String fifo = (directory / "fifo.keytab").string();
    ASSERT_EQ(::mkfifo(fifo.c_str(), 0600), 0);
    EXPECT_THROW(Keytab::loadFromFile(fifo), Exception);

    /// A keytab readable by the group, as some setups have, is accepted: there is no mode check, as in MIT.
    ASSERT_EQ(::chmod(path.c_str(), 0640), 0);
    EXPECT_EQ(Keytab::loadFromFile(path).getEntries().size(), 5u);

    /// A symbolic link is followed.
    fs::create_symlink(path, directory / "link.keytab");
    EXPECT_EQ(Keytab::loadFromFile((directory / "link.keytab").string()).getEntries().size(), 5u);
    try
    {
        Keytab::loadFromFile("MEMORY:test");
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_NE(String(e.what()).find("MEMORY"), String::npos);
    }

    fs::remove_all(directory);
}

/// A writer such as `ktutil` that keeps the exclusive lock makes the read fail at the deadline instead of blocking the
/// thread; a reader with a shared lock does not stop us, as in MIT.
TEST(KerberosKeytab, LockWaitEndsAtTheDeadline)
{
    if (!hasOpenFileDescriptionLocks())
        GTEST_SKIP() << "a POSIX lock of this process does not conflict with our own lock";
    namespace fs = std::filesystem;
    fs::path directory = makeTemporaryDirectory();
    String path = (directory / "test.keytab").string();
    {
        String data = fromHex(MIT_KEYTAB_HEX);
        std::ofstream out(path, std::ios::binary);
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
    }
    setFileLockTimeoutForTesting(std::chrono::milliseconds(300));
    SCOPE_EXIT({ setFileLockTimeoutForTesting(DEFAULT_FILE_LOCK_TIMEOUT); });

    {
        /// Another open file description, so its lock conflicts with ours as the lock of another process would.
        const int holder = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
        ASSERT_GE(holder, 0);
        SCOPE_EXIT({ ::close(holder); });
        lockWholeFile(holder, F_WRLCK, path, "keytab file");
        const auto start = std::chrono::steady_clock::now();
        try
        {
            Keytab::loadFromFile(path);
            FAIL() << "the keytab was read while it was locked";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
            EXPECT_NE(e.message().find("Timeout waiting for the lock of the keytab file " + path), String::npos) << e.message();
        }
        const auto waited = std::chrono::steady_clock::now() - start;
        EXPECT_GE(waited, std::chrono::milliseconds(250));
        EXPECT_LT(waited, std::chrono::seconds(5));
    }
    {
        const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        ASSERT_GE(reader, 0);
        SCOPE_EXIT({ ::close(reader); });
        lockWholeFile(reader, F_RDLCK, path, "keytab file");
        EXPECT_EQ(Keytab::loadFromFile(path).getEntries().size(), 5u);
    }
    /// The lock is released with its descriptor.
    EXPECT_EQ(Keytab::loadFromFile(path).getEntries().size(), 5u);
    fs::remove_all(directory);
}

TEST(KerberosKeytab, DefaultName)
{
    auto configured = Config::parse("[libdefaults]\n default_keytab_name = FILE:/configured\n");
    auto unconfigured = Config::parse("");
    /// A malformed token is not expanded when the environment variable has priority.
    auto malformed = Config::parse("[libdefaults]\n default_keytab_name = /k/%{uid\n");
    {
        EnvironmentGuard guard("KRB5_KTNAME", "FILE:/from/env");
        EXPECT_EQ(resolveDefaultKeytabName(*configured), "FILE:/from/env");
        EXPECT_EQ(resolveDefaultKeytabName(*malformed), "FILE:/from/env");
    }
    EnvironmentGuard guard("KRB5_KTNAME", nullptr);
    EXPECT_EQ(resolveDefaultKeytabName(*configured), "FILE:/configured");
    EXPECT_EQ(resolveDefaultKeytabName(*unconfigured), "FILE:/etc/krb5.keytab");
    EXPECT_THROW(resolveDefaultKeytabName(*malformed), Exception);
    /// Set but empty is an error, as in MIT, not the next source.
    ::setenv("KRB5_KTNAME", "", 1); // NOLINT(concurrency-mt-unsafe)
    EXPECT_THROW(resolveDefaultKeytabName(*unconfigured), Exception);
    EXPECT_THROW(resolveDefaultKeytabName(*configured), Exception);
    unsetEnvironmentVariable("KRB5_KTNAME");
    EXPECT_THROW(resolveDefaultKeytabName(*Config::parse("[libdefaults]\n default_keytab_name = \"\"\n")), Exception);
}

TEST(KerberosKeytab, ComponentCountLimit)
{
    std::vector<String> components(256, "c");
    EXPECT_EQ(Keytab::parse(keytabOf({record(makeEntry("EXAMPLE.COM", components, 1, 18, String(32, 'x')))}))
        .getEntries().at(0).principal.components.size(), 256u);
    components.push_back("c");
    EXPECT_THROW(Keytab::parse(keytabOf({record(makeEntry("EXAMPLE.COM", components, 1, 18, String(32, 'x')))})), Exception);
}

TEST(KerberosKeytab, KeyVersionMatchOrder)
{
    PrincipalName principal = PrincipalName::parse("a@EXAMPLE.COM");
    String exact = record(makeEntry("EXAMPLE.COM", {"a"}, 44, 18, String(32, 'e'), 300));
    String truncated = record(makeEntry("EXAMPLE.COM", {"a"}, 44, 18, String(32, 't')));
    String wildcard = record(makeEntry("EXAMPLE.COM", {"a"}, 0, 18, String(32, 'w')));
    String other = record(makeEntry("EXAMPLE.COM", {"a"}, 9, 18, String(32, 'o')));

    /// An exact match wins over a truncated one, which wins over the version 0, in any order of the entries.
    /// The pointers are valid while the keytab lives.
    for (const auto & entries : {std::vector{wildcard, truncated, exact, other}, std::vector{exact, truncated, wildcard}})
    {
        Keytab keytab = Keytab::parse(keytabOf(entries));
        auto keys = keytab.findKeys(principal, 0, 300);
        ASSERT_EQ(keys.size(), 1u);
        EXPECT_EQ(keys[0]->key.value, String(32, 'e'));
    }
    for (const auto & entries : {std::vector{wildcard, truncated, other}, std::vector{truncated, wildcard}})
    {
        Keytab keytab = Keytab::parse(keytabOf(entries));
        auto keys = keytab.findKeys(principal, 0, 300);
        ASSERT_EQ(keys.size(), 1u);
        EXPECT_EQ(keys[0]->key.value, String(32, 't'));
    }
    Keytab with_wildcard = Keytab::parse(keytabOf({other, wildcard}));
    auto keys = with_wildcard.findKeys(principal, 0, 300);
    ASSERT_EQ(keys.size(), 1u);
    EXPECT_EQ(keys[0]->key.value, String(32, 'w'));
    EXPECT_TRUE(Keytab::parse(keytabOf({other})).findKeys(principal, 0, 300).empty());

    /// Without a requested version every entry matches.
    EXPECT_EQ(Keytab::parse(keytabOf({wildcard, truncated, exact, other})).findKeys(principal).size(), 4u);

    /// `findAllKeys` returns every kind of match, the best kind first; truncated matches are not ignored.
    Keytab every_kind = Keytab::parse(keytabOf({wildcard, truncated, exact, other}));
    auto all = every_kind.findAllKeys(0, 300);
    ASSERT_EQ(all.size(), 3u);
    EXPECT_EQ(all[0]->key.value, String(32, 'e'));
    EXPECT_EQ(all[1]->key.value, String(32, 't'));
    EXPECT_EQ(all[2]->key.value, String(32, 'w'));
}

TEST(KerberosKeytab, DistinctPrincipalsAndTypes)
{
    std::vector<String> records;
    for (size_t i = 0; i < 2000; ++i)
    {
        records.push_back(record(makeEntry("EXAMPLE.COM", {"p" + std::to_string(i % 100)}, 1, static_cast<Int16>(17 + i % 2), String(16, 'x'))));
        /// The same components in another realm, and a split that gives the same concatenation, are other principals.
        records.push_back(record(makeEntry("EXAMPLE.CO", {"Mp" + std::to_string(i % 100)}, 1, 23, String(16, 'x'))));
    }
    Keytab keytab = Keytab::parse(keytabOf(records));
    auto principals = keytab.getPrincipals();
    ASSERT_EQ(principals.size(), 200u);
    EXPECT_EQ(principals[0].toString(), "p0@EXAMPLE.COM");
    EXPECT_EQ(principals[1].toString(), "Mp0@EXAMPLE.CO");
    auto types = keytab.getEncryptionTypes(PrincipalName::parse("p1@EXAMPLE.COM"));
    ASSERT_EQ(types.size(), 1u);
    EXPECT_EQ(types[0], 18);
    EXPECT_EQ(keytab.getEncryptionTypes(PrincipalName::parse("p2@EXAMPLE.COM")), VectorWithMemoryTracking<Int32>{17});
}
