#include <Common/Kerberos/Config.h>

#include <Common/Kerberos/Types.h>

#include <Common/Exception.h>
#include <base/clickhouseGetEnv.h>

#include <base/scope_guard.h>
#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <filesystem>
#include <fstream>

#include <stdlib.h>
#include <unistd.h>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace
{

using namespace DB;
using namespace DB::Kerberos;

namespace fs = std::filesystem;

template <typename Function>
void expectKerberosError(Function && function, std::string_view message_part = {})
{
    try
    {
        function();
        ADD_FAILURE() << "No exception, expected KERBEROS_ERROR containing '" << message_part << "'";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
        EXPECT_NE(e.message().find(message_part), std::string::npos) << e.message();
    }
}

/// A fresh directory for the files of one test, removed at the end.
class TemporaryDirectory
{
public:
    TemporaryDirectory()
    {
        /// An unpredictable name, so that nobody can prepare the files of the test.
        String pattern = (fs::temp_directory_path() / "kerberos_config_test_XXXXXX").string();
        if (::mkdtemp(pattern.data()) == nullptr)
            throw std::runtime_error("mkdtemp failed");
        path = pattern;
    }

    ~TemporaryDirectory()
    {
        std::error_code error;
        fs::remove_all(path, error);
    }

    String write(const String & name, const String & content) const
    {
        fs::path file = path / name;
        fs::create_directories(file.parent_path());
        std::ofstream stream(file, std::ios::binary);
        stream << content;
        return file.string();
    }

    String file(const String & name) const { return (path / name).string(); }
    String directory() const { return path.string(); }

private:
    fs::path path;
};

/// The file of the integration test `test_kerberos_auth`.
constexpr const char * integration_test_config = R"(
[logging]
 default = FILE:/var/log/kerberos/krb5libs.log
 kdc = FILE:/var/log/kerberos/krb5kdc.log
 admin_server = FILE:/var/log/kerberos/kadmind.log

[libdefaults]
 default_realm = TEST.CLICKHOUSE.TECH
 dns_lookup_realm = false
 dns_lookup_kdc = false
 ticket_lifetime = 15s
 renew_lifetime = 15s
 forwardable = true

[realms]
 TEST.CLICKHOUSE.TECH = {
  kdc = kerberoskdc
  admin_server = kerberoskdc
 }

[domain_realm]
 .test.clickhouse.com = TEST.CLICKHOUSE.TECH
 test.clickhouse.com = TEST.CLICKHOUSE.TECH
)";

/// The file of the integration test `test_storage_kerberized_kafka`, with a weak enctypes pin as the image script writes.
constexpr const char * kafka_test_config = R"(
[logging]
 default = FILE:/var/log/kerberos/krb5libs.log

[libdefaults]
 default_realm = TEST.CLICKHOUSE.TECH
 dns_lookup_realm = false
 dns_lookup_kdc = false
 ticket_lifetime = 15s
 renew_lifetime = 15s
 forwardable = true
 rdns = false
 # WARNING: We use weaker key types to simplify testing as stronger key types
 default_tkt_enctypes = des-cbc-md5 des-cbc-crc des3-cbc-sha1
 default_tgs_enctypes = des-cbc-md5 des-cbc-crc des3-cbc-sha1
 permitted_enctypes = des-cbc-md5 des-cbc-crc des3-cbc-sha1

[realms]
 TEST.CLICKHOUSE.TECH = {
  kdc = kafka_kerberos
  admin_server = kafka_kerberos
 }

[domain_realm]
 .TEST.CLICKHOUSE.TECH = TEST.CLICKHOUSE.TECH
 TEST.CLICKHOUSE.TECH = TEST.CLICKHOUSE.TECH
)";

VectorWithMemoryTracking<String> strings(std::initializer_list<const char *> values)
{
    VectorWithMemoryTracking<String> result;
    for (const char * value : values)
        result.emplace_back(value);
    return result;
}

}

/// The syntax of the file.

TEST(KerberosConfig, EmptyAndComments)
{
    auto config = Config::parse("");
    EXPECT_TRUE(config->getValues({"libdefaults", "a"}).empty());
    EXPECT_FALSE(config->getString({"libdefaults", "a"}));

    config = Config::parse("# comment\n; another\n\n   \n[libdefaults]\n  # c\n ; c\n a = 1\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "1");
}

TEST(KerberosConfig, LinesBeforeTheFirstSectionAreIgnored)
{
    /// MIT ignores everything before the first line that starts with `[` in the first column.
    auto config = Config::parse("garbage without equals\nfoo = bar\n  [libdefaults]\n[realms]\n a = 1\n");
    EXPECT_FALSE(config->getString({"libdefaults", "foo"}));
    EXPECT_EQ(config->getString({"realms", "a"}), "1");
}

TEST(KerberosConfig, RelationsAndWhitespace)
{
    auto config = Config::parse(
        "[libdefaults]\n"
        "a=1\n"
        "  b  =   two words   \n"
        "\tc\t=\tvalue # not a comment ; neither\n"
        "d = a=b\n"
        "e = {x\n"
        "f = }\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "1");
    EXPECT_EQ(config->getString({"libdefaults", "b"}), "two words");
    EXPECT_EQ(config->getString({"libdefaults", "c"}), "value # not a comment ; neither");
    EXPECT_EQ(config->getString({"libdefaults", "d"}), "a=b");
    EXPECT_EQ(config->getString({"libdefaults", "e"}), "{x");
    EXPECT_EQ(config->getString({"libdefaults", "f"}), "}");
}

TEST(KerberosConfig, CRLFLineEndings)
{
    auto config = Config::parse("[libdefaults]\r\n a = 1\r\n b = {\r\n  c = 2\r\n }\r\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "1");
    EXPECT_EQ(config->getString({"libdefaults", "b", "c"}), "2");
}

TEST(KerberosConfig, QuotedValues)
{
    auto config = Config::parse(
        "[libdefaults]\n"
        "a = \"  spaces kept  \"\n"
        "b = \"tab\\tnew\\nline\\bback\\\\slash\\\"quote\\x\"\n"
        "c = \"text\" ignored after the quote\n"
        "d = \"\"\n"
        "e = \"unterminated\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "  spaces kept  ");
    EXPECT_EQ(config->getString({"libdefaults", "b"}), "tab\tnew\nline\bback\\slash\"quotex");
    EXPECT_EQ(config->getString({"libdefaults", "c"}), "text");
    EXPECT_EQ(config->getString({"libdefaults", "d"}), "");
    EXPECT_EQ(config->getString({"libdefaults", "e"}), "unterminated");
}

TEST(KerberosConfig, Subsections)
{
    auto config = Config::parse(
        "[realms]\n"
        "A.COM = {\n"
        "  kdc = k1\n"
        "  nested = {\n"
        "    deep = yes\n"
        "  }\n"
        "  kdc = k2\n"
        "}\n"
        "B.COM =\n"
        "{\n"
        "  kdc = k3\n"
        "}\n"
        "C.COM = { \n"
        "  kdc = k4\n"
        "}\n");
    EXPECT_EQ(config->getValues({"realms", "A.COM", "kdc"}), strings({"k1", "k2"}));
    EXPECT_EQ(config->getString({"realms", "A.COM", "nested", "deep"}), "yes");
    EXPECT_EQ(config->getString({"realms", "B.COM", "kdc"}), "k3");
    EXPECT_EQ(config->getString({"realms", "C.COM", "kdc"}), "k4");
    /// A relation is not a section and the other way round.
    EXPECT_TRUE(config->getValues({"realms", "A.COM", "nested"}).empty());
    EXPECT_TRUE(config->getValues({"realms", "A.COM", "kdc", "x"}).empty());
}

TEST(KerberosConfig, RepeatedRelationsAndSectionsMerge)
{
    auto config = Config::parse(
        "[realms]\n"
        "A = {\n"
        " kdc = one\n"
        "}\n"
        "[libdefaults]\n"
        " x = 1\n"
        " x = 2\n"
        "[realms]\n"
        "A = {\n"
        " kdc = two\n"
        " admin = a\n"
        "}\n"
        "[libdefaults]\n"
        " x = 3\n");
    EXPECT_EQ(config->getValues({"realms", "A", "kdc"}), strings({"one", "two"}));
    EXPECT_EQ(config->getValues({"libdefaults", "x"}), strings({"1", "2", "3"}));
    EXPECT_EQ(config->getString({"libdefaults", "x"}), "1");
}

TEST(KerberosConfig, FinalMarkers)
{
    /// A final relation drops the later relations of the same name.
    auto config = Config::parse("[libdefaults]\n a* = 1\n a = 2\n b = 3\n b = 4\n");
    EXPECT_EQ(config->getValues({"libdefaults", "a"}), strings({"1"}));
    EXPECT_EQ(config->getValues({"libdefaults", "b"}), strings({"3", "4"}));

    /// A final section: later definitions of the same section are discarded.
    config = Config::parse("[libdefaults]* \n a = 1\n[libdefaults]\n a = 2\n b = 3\n[realms]\n x = y\n");
    EXPECT_EQ(config->getValues({"libdefaults", "a"}), strings({"1"}));
    EXPECT_TRUE(config->getValues({"libdefaults", "b"}).empty());
    EXPECT_EQ(config->getString({"realms", "x"}), "y");

    /// A final subsection, marked at the opening and at the closing brace.
    config = Config::parse(
        "[realms]\n A* = {\n  kdc = one\n }\n A = {\n  kdc = two\n  inner = {\n   z = 1\n  }\n }\n B = {\n  k = 1\n }*\n B = {\n  k = 2\n }\n");
    EXPECT_EQ(config->getValues({"realms", "A", "kdc"}), strings({"one"}));
    EXPECT_TRUE(config->getValues({"realms", "A", "inner", "z"}).empty());
    EXPECT_EQ(config->getValues({"realms", "B", "k"}), strings({"1"}));
}

TEST(KerberosConfig, FinalSectionHidesLaterFiles)
{
    TemporaryDirectory directory;
    String first = directory.write("a.conf", "[libdefaults]*\n x = 1\n[realms]\n R = {\n  kdc = k1\n }\n");
    String second = directory.write("b.conf", "[libdefaults]\n x = 2\n y = 3\n[realms]\n R = {\n  kdc = k2\n }\n");
    auto config = Config::loadFromFiles({first, second});
    EXPECT_EQ(config->getValues({"libdefaults", "x"}), strings({"1"}));
    /// The final section hides the second file.
    EXPECT_TRUE(config->getValues({"libdefaults", "y"}).empty());
    /// Without the marker the files add up, in order.
    EXPECT_EQ(config->getValues({"realms", "R", "kdc"}), strings({"k1", "k2"}));

    /// A final relation also stops the search in later files.
    String third = directory.write("c.conf", "[libdefaults]\n x* = 1\n");
    config = Config::loadFromFiles({third, second});
    EXPECT_EQ(config->getValues({"libdefaults", "x"}), strings({"1"}));
    /// Only the relations that are found are final: `y` is not in the third file.
    EXPECT_EQ(config->getValues({"libdefaults", "y"}), strings({"3"}));
}

TEST(KerberosConfig, FinalTagWithStarInName)
{
    /// The name is cut at the first star.
    auto config = Config::parse("[libdefaults]\n a*b = 1\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "1");
}

/// Malformed files. MIT rejects each of these, except the last two of the list, which we reject while MIT accepts.

TEST(KerberosConfig, MalformedFiles)
{
    expectKerberosError([] { Config::parse("[libdefaults\n"); }, "`]` expected");
    expectKerberosError([] { Config::parse("[libdefaults] trailing\n"); }, "unexpected text");
    expectKerberosError([] { Config::parse("[libdefaults]\n garbage line\n"); }, "relation");
    expectKerberosError([] { Config::parse("[libdefaults]\n = value\n"); }, "relation");
    expectKerberosError([] { Config::parse("[libdefaults]\n two words = value\n"); }, "blanks");
    expectKerberosError([] { Config::parse("[libdefaults]\n }\n"); }, "`}` without");
    expectKerberosError([] { Config::parse("[realms]\n A = {\n  k = 1\n }\n }\n"); }, "`}` without");
    expectKerberosError([] { Config::parse("[realms]\n A = {\n  k = 1\n[libdefaults]\n"); }, "section starts");
    expectKerberosError([] { Config::parse("[realms]\n A =\n  k = 1\n"); }, "`{` expected");
    expectKerberosError([] { Config::parse("[realms]\n A =\n"); }, "`{` expected");
    expectKerberosError([] { Config::parse("[realms]\n A =\n\n{\n"); }, "`{` expected");
    /// MIT silently accepts these.
    expectKerberosError([] { Config::parse("[realms]\n A = {\n  k = 1\n"); }, "not closed");
    expectKerberosError([] { Config::parse("module foo\n"); }, "module");
}

TEST(KerberosConfig, MalformedBytes)
{
    expectKerberosError([] { Config::parse(String("[libdefaults]\n a = b\0c\n", 22)); }, "zero byte");
    String long_line = "[libdefaults]\n a = " + String(Config::max_line_length, 'x') + "\n";
    expectKerberosError([&] { Config::parse(long_line); }, "too long");
    String fits = "[libdefaults]\n a = " + String(Config::max_line_length - 5, 'x') + "\n";
    EXPECT_EQ(Config::parse(fits)->getString({"libdefaults", "a"})->size(), Config::max_line_length - 5);
}

TEST(KerberosConfig, NestingDepthLimit)
{
    String text = "[realms]\n";
    for (size_t i = 0; i < Config::max_nesting; ++i)
        text += "a = {\n";
    expectKerberosError([&] { Config::parse(text); }, "nested deeper");

    String ok = "[realms]\n";
    for (size_t i = 0; i < Config::max_nesting - 1; ++i)
        ok += "a = {\n";
    for (size_t i = 0; i < Config::max_nesting - 1; ++i)
        ok += "}\n";
    EXPECT_NO_THROW(Config::parse(ok));
}

/// Include files.

TEST(KerberosConfig, Include)
{
    TemporaryDirectory directory;
    String extra = directory.write("extra.conf", "[libdefaults]\n b = from extra\n[realms]\n R = {\n kdc = included\n }\n");
    auto config = Config::parse(
        "[libdefaults]\n a = main\n"
        "include " + extra + "\n"
        "[libdefaults]\n c = after\n");
    EXPECT_EQ(config->getString({"libdefaults", "a"}), "main");
    EXPECT_EQ(config->getString({"libdefaults", "b"}), "from extra");
    EXPECT_EQ(config->getString({"libdefaults", "c"}), "after");
    EXPECT_EQ(config->getString({"realms", "R", "kdc"}), "included");

    /// An included file is syntactically independent: it needs its own section.
    String bare = directory.write("bare.conf", "a = 1\n[libdefaults]\n z = 1\n");
    config = Config::parse("include " + bare + "\n");
    EXPECT_EQ(config->getString({"libdefaults", "z"}), "1");
    String bad = directory.write("bad.conf", "[libdefaults]\n a = {\n");
    expectKerberosError([&] { Config::parse("[libdefaults]\ninclude " + bad + "\n"); }, "bad.conf");
}

TEST(KerberosConfig, IncludeIsRecognisedAtTheStartOfTheLineOnly)
{
    TemporaryDirectory directory;
    String extra = directory.write("extra.conf", "[libdefaults]\n b = 1\n");
    /// Inside a section, at the start of the line.
    auto config = Config::parse("[libdefaults]\n a = 0\ninclude " + extra + "\n");
    EXPECT_EQ(config->getString({"libdefaults", "b"}), "1");
    /// With a leading blank it is a malformed relation.
    expectKerberosError([&] { Config::parse("[libdefaults]\n include " + extra + "\n"); });
    /// `include` without a blank after it is not a directive.
    config = Config::parse("[libdefaults]\n includex = 1\ninclude_x = 2\n");
    EXPECT_EQ(config->getString({"libdefaults", "includex"}), "1");
}

TEST(KerberosConfig, IncludeErrors)
{
    TemporaryDirectory directory;
    expectKerberosError([&] { Config::parse("include " + directory.file("missing.conf") + "\n"); }, "cannot read the included file");
    expectKerberosError([&] { Config::parse("includedir " + directory.file("missing") + "\n"); }, "cannot read the directory");
    expectKerberosError([&] { Config::parse("include\n"); }, "empty");
    /// A directory is not a file.
    expectKerberosError([&] { Config::parse("include " + directory.directory() + "\n"); }, "not a regular file");
}

TEST(KerberosConfig, IncludeCycleAndDepthLimit)
{
    TemporaryDirectory directory;
    String self = directory.file("self.conf");
    directory.write("self.conf", "[libdefaults]\n a = 1\ninclude " + self + "\n");
    expectKerberosError([&] { Config::loadFromFiles({self}); }, "nested deeper");

    String first = directory.file("a.conf");
    String second = directory.file("b.conf");
    directory.write("a.conf", "[libdefaults]\ninclude " + second + "\n");
    directory.write("b.conf", "[libdefaults]\ninclude " + first + "\n");
    expectKerberosError([&] { Config::loadFromFiles({first}); }, "nested deeper");

    /// A chain exactly at the limit works, one more level fails.
    auto chain = [&](size_t length)
    {
        for (size_t i = 0; i < length; ++i)
        {
            String content = "[libdefaults]\n level" + std::to_string(i) + " = 1\n";
            if (i + 1 < length)
                content += "include " + directory.file("chain" + std::to_string(i + 1) + ".conf") + "\n";
            directory.write("chain" + std::to_string(i) + ".conf", content);
        }
        return directory.file("chain0.conf");
    };
    auto config = Config::loadFromFiles({chain(Config::max_include_depth + 1)});
    EXPECT_EQ(config->getString({"libdefaults", "level" + String("0")}), "1");
    EXPECT_TRUE(config->getString({"libdefaults", "level" + std::to_string(Config::max_include_depth)}));
    expectKerberosError([&] { Config::loadFromFiles({chain(Config::max_include_depth + 2)}); }, "nested deeper");
}

TEST(KerberosConfig, IncludeFanOutIsLimited)
{
    TemporaryDirectory directory;
    /// Each file includes the next one many times: the number of files read is bounded.
    String text = "[libdefaults]\n";
    String leaf = directory.write("leaf.conf", "[libdefaults]\n a = 1\n");
    for (size_t i = 0; i < Config::max_total_files + 1; ++i)
        text += "include " + leaf + "\n";
    expectKerberosError([&] { Config::parse(text); }, "Too many");
}

TEST(KerberosConfig, FileSizeLimit)
{
    TemporaryDirectory directory;
    String big = directory.write("big.conf", "[libdefaults]\n a = " + String(Config::max_file_size, 'x') + "\n");
    expectKerberosError([&] { Config::loadFromFiles({big}); }, "larger than");
}

TEST(KerberosConfig, IncludeDirectoryNames)
{
    TemporaryDirectory directory;
    directory.write("conf.d/20-second.conf", "[libdefaults]\n second = 1\n order = b\n");
    directory.write("conf.d/10-first.conf", "[libdefaults]\n first = 1\n order = a\n");
    directory.write("conf.d/plain_name-1", "[libdefaults]\n plain = 1\n");
    directory.write("conf.d/.hidden.conf", "[libdefaults]\n hidden = 1\n");
    directory.write("conf.d/backup.rpmsave", "[libdefaults]\n rpmsave = 1\n");
    directory.write("conf.d/editor~", "[libdefaults]\n tilde = 1\n");
    directory.write("conf.d/with space.txt", "[libdefaults]\n space = 1\n");
    directory.write("conf.d/.conf", "[libdefaults]\n dotconf = 1\n");
    directory.write("conf.d/a.CONF", "[libdefaults]\n upper = 1\n");
    fs::create_directories(directory.file("conf.d/subdir.conf"));
    directory.write("conf.d/subdir.conf/inner.conf", "[libdefaults]\n inner = 1\n");

    auto config = Config::parse("[libdefaults]\n main = 1\nincludedir " + directory.file("conf.d") + "/\n");
    EXPECT_EQ(config->getString({"libdefaults", "first"}), "1");
    EXPECT_EQ(config->getString({"libdefaults", "second"}), "1");
    EXPECT_EQ(config->getString({"libdefaults", "plain"}), "1");
    for (const char * name : {"hidden", "rpmsave", "tilde", "space", "dotconf", "upper", "inner"})
        EXPECT_FALSE(config->getString({"libdefaults", name})) << name;
    /// Alphanumeric order of the file names.
    EXPECT_EQ(config->getValues({"libdefaults", "order"}), strings({"a", "b"}));
}

TEST(KerberosConfig, RedHatStyleFile)
{
    TemporaryDirectory directory;
    directory.write("krb5.conf.d/crypto-policies", "[libdefaults]\npermitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n");
    directory.write("krb5.conf.d/kcm_default_ccache", "[libdefaults]\n    default_ccache_name = KCM:\n");
    directory.write("krb5.conf.d/enable_passkey", "# a comment only file\n");
    String main = directory.write(
        "krb5.conf",
        "# To opt out of the system crypto-policies configuration of krb5, remove the\n"
        "# symlink at /etc/krb5.conf.d/crypto-policies.\n"
        "includedir " + directory.file("krb5.conf.d") + "/\n"
        "\n"
        "[logging]\n"
        "    default = FILE:/var/log/krb5libs.log\n"
        "\n"
        "[libdefaults]\n"
        "    dns_lookup_realm = false\n"
        "    ticket_lifetime = 24h\n"
        "    renew_lifetime = 7d\n"
        "    forwardable = true\n"
        "    rdns = false\n"
        "    pkinit_anchors = FILE:/etc/pki/tls/certs/ca-bundle.crt\n"
        "    spake_preauth_groups = edwards25519\n"
        "    dns_canonicalize_hostname = fallback\n"
        "    qualify_shortname = \"\"\n"
        "    default_realm = EXAMPLE.COM\n"
        "\n"
        "[realms]\n"
        " EXAMPLE.COM = {\n"
        "     kdc = kerberos.example.com\n"
        "     admin_server = kerberos.example.com\n"
        " }\n"
        "\n"
        "[domain_realm]\n"
        " .example.com = EXAMPLE.COM\n"
        " example.com = EXAMPLE.COM\n");

    auto config = Config::loadFromFiles({main});
    EXPECT_EQ(config->getDefaultRealm(), "EXAMPLE.COM");
    EXPECT_EQ(config->getKDCs("EXAMPLE.COM"), (VectorWithMemoryTracking<HostAndPort>{{"kerberos.example.com", 88}}));
    EXPECT_EQ(config->getRealmForHost("host.example.com"), "EXAMPLE.COM");
    EXPECT_EQ(config->getTicketLifetime(), 24 * 3600);
    EXPECT_EQ(config->getRenewLifetime(), 7 * 24 * 3600);
    EXPECT_EQ(config->getDefaultCredentialCacheName(), "KCM:");
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17}));
    EXPECT_TRUE(config->shouldLookupKDCInDNS());
}

TEST(KerberosConfig, ActiveDirectoryStyleFile)
{
    auto config = Config::parse(
        "[libdefaults]\n"
        "    default_realm = CORP.EXAMPLE.COM\n"
        "    dns_lookup_realm = true\n"
        "    dns_lookup_kdc = true\n"
        "    ticket_lifetime = 10h\n"
        "    renew_lifetime = 7d\n"
        "    rdns = false\n"
        "    default_tkt_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96 rc4-hmac\n"
        "    default_tgs_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96 rc4-hmac\n"
        "    permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96 rc4-hmac\n"
        "    clockskew = 300\n"
        "    default_keytab_name = FILE:/etc/krb5.keytab\n"
        "\n"
        "[realms]\n"
        "    CORP.EXAMPLE.COM = {\n"
        "        kdc = dc1.corp.example.com:88\n"
        "        kdc = dc2.corp.example.com\n"
        "        admin_server = dc1.corp.example.com\n"
        "        default_domain = corp.example.com\n"
        "    }\n"
        "\n"
        "[domain_realm]\n"
        "    .corp.example.com = CORP.EXAMPLE.COM\n"
        "    corp.example.com = CORP.EXAMPLE.COM\n"
        "\n"
        "[appdefaults]\n"
        "    pam = {\n"
        "        debug = false\n"
        "        ticket_lifetime = 36000\n"
        "    }\n"
        "[capaths]\n"
        "    CORP.EXAMPLE.COM = {\n"
        "        PARTNER.COM = .\n"
        "    }\n"
        "[plugins]\n"
        "    ccselect = {\n"
        "        disable = k5identity\n"
        "    }\n");

    EXPECT_EQ(config->getDefaultRealm(), "CORP.EXAMPLE.COM");
    EXPECT_EQ(
        config->getKDCs("CORP.EXAMPLE.COM"),
        (VectorWithMemoryTracking<HostAndPort>{{"dc1.corp.example.com", 88}, {"dc2.corp.example.com", 88}}));
    EXPECT_TRUE(config->shouldLookupKDCInDNS());
    EXPECT_EQ(config->getRealmForHost("DB1.Corp.Example.COM."), "CORP.EXAMPLE.COM");
    EXPECT_EQ(config->getRealmForHost("corp.example.com"), "CORP.EXAMPLE.COM");
    EXPECT_EQ(config->getRealmForHost("db1.other.com"), "");
    EXPECT_EQ(config->getTicketLifetime(), 36000);
    EXPECT_EQ(config->getDefaultKeytabName(), "FILE:/etc/krb5.keytab");
    /// rc4-hmac is known and refused.
    EXPECT_EQ(config->getDefaultTicketEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17}));
    EXPECT_EQ(config->getDefaultTGSEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17}));
    EXPECT_EQ(config->getClockSkew(), 300);
}

TEST(KerberosConfig, IntegrationTestFiles)
{
    auto config = Config::parse(integration_test_config);
    EXPECT_EQ(config->getDefaultRealm(), "TEST.CLICKHOUSE.TECH");
    EXPECT_EQ(config->getKDCs("TEST.CLICKHOUSE.TECH"), (VectorWithMemoryTracking<HostAndPort>{{"kerberoskdc", 88}}));
    EXPECT_FALSE(config->shouldLookupKDCInDNS());
    EXPECT_EQ(config->getTicketLifetime(), 15);
    EXPECT_EQ(config->getRenewLifetime(), 15);
    EXPECT_EQ(config->getRealmForHost("instance1.test.clickhouse.com"), "TEST.CLICKHOUSE.TECH");
    EXPECT_EQ(config->getRealmForHost("test.clickhouse.com"), "TEST.CLICKHOUSE.TECH");
    EXPECT_EQ(config->getRealmForHost("instance1"), "");
    EXPECT_EQ(config->getRealmForHost("clickhouse.com"), "");
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17, 20, 19}));
    EXPECT_EQ(config->getDefaultCredentialCacheName(), "");
    EXPECT_EQ(config->getDefaultKeytabName(), "");

    config = Config::parse(kafka_test_config);
    EXPECT_EQ(config->getDefaultRealm(), "TEST.CLICKHOUSE.TECH");
    EXPECT_EQ(config->getKDCs("TEST.CLICKHOUSE.TECH"), (VectorWithMemoryTracking<HostAndPort>{{"kafka_kerberos", 88}}));
    /// Host names are lowercased before the lookup and the keys are compared as written, so uppercase keys never match.
    EXPECT_EQ(config->getRealmForHost("a.TEST.CLICKHOUSE.TECH"), "");
    /// The weak enctypes of the image script leave nothing that we support.
    expectKerberosError([&] { config->getDefaultTicketEncryptionTypes(); }, "default_tkt_enctypes = des-cbc-md5 des-cbc-crc des3-cbc-sha1");
    expectKerberosError([&] { config->getDefaultTGSEncryptionTypes(); }, "default_tgs_enctypes");
    expectKerberosError([&] { config->getPermittedEncryptionTypes(); }, "permitted_enctypes");
}

/// Typed getters.

TEST(KerberosConfig, Booleans)
{
    for (const char * yes : {"y", "yes", "true", "t", "1", "on", "YES", "True", "ON", "T"})
        EXPECT_TRUE(parseBoolean(yes)) << yes;
    for (const char * no : {"n", "no", "false", "nil", "0", "off", "NO", "False", "NIL", "OFF"})
        EXPECT_FALSE(parseBoolean(no)) << no;
    for (const char * bad : {"", "2", "enabled", "yess", " true", "true "})
        expectKerberosError([&] { parseBoolean(bad); }, "boolean");

    auto config = Config::parse("[libdefaults]\n a = yes\n b = off\n c = maybe\n");
    EXPECT_TRUE(config->getBoolean({"libdefaults", "a"}, false));
    EXPECT_FALSE(config->getBoolean({"libdefaults", "b"}, true));
    EXPECT_TRUE(config->getBoolean({"libdefaults", "missing"}, true));
    EXPECT_FALSE(config->getBoolean({"libdefaults", "missing"}, false));
    expectKerberosError([&] { config->getBoolean({"libdefaults", "c"}, false); }, "'maybe'");
}

TEST(KerberosConfig, Durations)
{
    constexpr Int64 day = 24 * 3600;
    constexpr Int64 hour = 3600;
    /// The cases of the test of MIT, `t_deltat.c`.
    struct Good
    {
        const char * text;
        Int64 seconds;
    };
    const Good good[] = {
        {"3d", 3 * day},
        {"3h", 3 * hour},
        {"3m", 3 * 60},
        {"3s", 3},
        {"3d4m    42s", 3 * day + 4 * 60 + 42},
        {"3d-1h", 3 * day - hour},
        {"3d -1h", 3 * day - hour},
        {"3d4h5m6s", 3 * day + 4 * hour + 5 * 60 + 6},
        {"12345s", 12345},
        {"1m 12345s", 60 + 12345},
        {"1m12345s", 60 + 12345},
        {"3d 0m", 3 * day},
        {"3d 0m  ", 3 * day},
        {"3d \n\t 0m  ", 3 * day},
        {"42-13:42:47", 42 * day + 13 * hour + 42 * 60 + 47},
        {"12:34", 12 * hour + 34 * 60},
        {"1:02:03", hour + 2 * 60 + 3},
        {"3:4", 3 * hour + 4 * 60},
        {"42", 42},
        {"  42", 42},
        {"2147483647s", 2147483647},
        {"24855d", 24855 * day},
        {"24855d 3h", 24855 * day + 3 * hour},
        {"24855d 11647s", 24855 * day + 11647},
        {"24855d 194m 7s", 24855 * day + 194 * 60 + 7},
        {"24855d 3h 14m 7s", 24855 * day + 3 * hour + 14 * 60 + 7},
        {"596523h", 596523 * hour},
        {"596523h 847s", 596523 * hour + 847},
        {"35791394m", 35791394LL * 60},
        {"-2147483647s", -2147483647},
        {"-24855d", -24855 * day},
        {"-596523h -848s", -596523 * hour - 848},
        {"0", 0},
        {"10h", 10 * hour},
        {"7d", 7 * day},
        {"1d 2h", day + 2 * hour},
        {"15s", 15},
    };
    for (const auto & [text, seconds] : good)
        EXPECT_EQ(parseDuration(text), seconds) << text;

    for (const char * bad :
         {"", " ", "3dd", "3d4m5h", "3: 4", "13:0003", "3:-4", "1-2", "2147483648s", "24856d", "24855d 100000000h", "24855d 4h",
          "24855d 11648s", "24855d 195m", "596524h", "596523h 848s", "35791394m8s", "-24856d", "-596523h -849s", "-2147483649s", "10x",
          "5 minutes", "h", "1d2d", "1h 1d", "10 ", "1.5h", "+5", "1:", ":1", "d", "99999999999"})
        expectKerberosError([&] { parseDuration(bad); }, "duration");

    auto config = Config::parse("[libdefaults]\n a = 1d 2h\n b = soon\n");
    EXPECT_EQ(config->getDuration({"libdefaults", "a"}, 5), day + 2 * hour);
    EXPECT_EQ(config->getDuration({"libdefaults", "missing"}, 5), 5);
    expectKerberosError([&] { config->getDuration({"libdefaults", "b"}, 5); }, "'soon'");
}

TEST(KerberosConfig, GenericLookups)
{
    auto config = Config::parse("[libdefaults]\n a = 1\n");
    EXPECT_TRUE(config->getValues({"nosection", "a"}).empty());
    EXPECT_TRUE(config->getValues({"libdefaults", "nosubsection", "a"}).empty());
    EXPECT_EQ(config->getValues({"libdefaults", "a"}), strings({"1"}));
    /// A path as a span.
    const std::string_view path[] = {"libdefaults", "a"};
    EXPECT_EQ(config->getString(path), "1");
}

TEST(KerberosConfig, DefaultRealm)
{
    EXPECT_EQ(Config::parse("[libdefaults]\n default_realm = A.COM\n")->getDefaultRealm(), "A.COM");
    expectKerberosError([] { Config::parse("[libdefaults]\n x = 1\n")->getDefaultRealm(); }, "default_realm");
    expectKerberosError([] { Config::parse("")->getDefaultRealm(); }, "KRB5_CONFIG");
    expectKerberosError([] { Config::parse("[libdefaults]\n default_realm = \"\"\n")->getDefaultRealm(); }, "default_realm");
}

TEST(KerberosConfig, KDCs)
{
    auto config = Config::parse(
        "[realms]\n"
        " A.COM = {\n"
        "  kdc = k1.a.com\n"
        "  kdc = k2.a.com:8888\n"
        "  kdc = 10.1.2.3\n"
        "  kdc = 10.1.2.4:99\n"
        "  kdc = [fe80::1]\n"
        "  kdc = [2001:db8::2]:750\n"
        "  kdc = tcp/k3.a.com\n"
        "  kdc = tcp/k4.a.com:89\n"
        "  kdc = udp/k5.a.com\n"
        "  kdc = https://proxy.a.com/KdcProxy\n"
        "  kdc = /var/run/kdc.sock\n"
        "  kdc = k6.a.com # primary\n"
        "  admin_server = k1.a.com\n"
        " }\n"
        " B.COM = {\n"
        "  admin_server = x\n"
        " }\n");
    VectorWithMemoryTracking<HostAndPort> expected{
        {"k1.a.com", 88},
        {"k2.a.com", 8888},
        {"10.1.2.3", 88},
        {"10.1.2.4", 99},
        {"fe80::1", 88},
        {"2001:db8::2", 750},
        {"k3.a.com", 88},
        {"k4.a.com", 89},
        /// The text after a blank is ignored, as by MIT.
        {"k6.a.com", 88},
    };
    EXPECT_EQ(config->getKDCs("A.COM"), expected);
    EXPECT_TRUE(config->getKDCs("B.COM").empty());
    EXPECT_TRUE(config->getKDCs("C.COM").empty());
    /// The realm is case sensitive.
    EXPECT_TRUE(config->getKDCs("a.com").empty());

    for (const char * bad : {"", "88", ":88", "host:", "host:0", "host:65536", "host:abc", "host:1:2", "fe80::1", "[::1", "[]", "[::1]x", "[::1]:", "host:88 # comment"})
    {
        String text = String("[realms]\n A.COM = {\n  kdc = \"") + bad + "\"\n }\n";
        expectKerberosError([&] { Config::parse(text)->getKDCs("A.COM"); }, "KDC address");
    }
}

TEST(KerberosConfig, DNSLookupOfKDC)
{
    EXPECT_TRUE(Config::parse("")->shouldLookupKDCInDNS());
    EXPECT_TRUE(Config::parse("[libdefaults]\n dns_lookup_kdc = true\n")->shouldLookupKDCInDNS());
    EXPECT_FALSE(Config::parse("[libdefaults]\n dns_lookup_kdc = false\n")->shouldLookupKDCInDNS());
    /// `dns_fallback` is the default of the specific relation.
    EXPECT_FALSE(Config::parse("[libdefaults]\n dns_fallback = no\n")->shouldLookupKDCInDNS());
    EXPECT_TRUE(Config::parse("[libdefaults]\n dns_fallback = yes\n")->shouldLookupKDCInDNS());
    EXPECT_TRUE(Config::parse("[libdefaults]\n dns_fallback = no\n dns_lookup_kdc = yes\n")->shouldLookupKDCInDNS());
    EXPECT_FALSE(Config::parse("[libdefaults]\n dns_fallback = yes\n dns_lookup_kdc = no\n")->shouldLookupKDCInDNS());
    expectKerberosError([] { Config::parse("[libdefaults]\n dns_lookup_kdc = perhaps\n")->shouldLookupKDCInDNS(); }, "boolean");
}

TEST(KerberosConfig, RealmForHost)
{
    auto config = Config::parse(
        "[domain_realm]\n"
        " host.a.b.c = EXACT.COM\n"
        " .a.b.c = DOT.COM\n"
        " b.c = SUFFIX.COM\n"
        " .x = XDOT.COM\n"
        " y = Y.COM\n"
        " upper.EXAMPLE.COM = NEVER.COM\n"
        " 10.0.0.1 = IP.COM\n"
        " ::1 = V6.COM\n");
    EXPECT_EQ(config->getRealmForHost("host.a.b.c"), "EXACT.COM");
    /// Case is folded and a trailing dot is removed.
    EXPECT_EQ(config->getRealmForHost("HOST.A.B.C"), "EXACT.COM");
    EXPECT_EQ(config->getRealmForHost("host.a.b.c."), "EXACT.COM");
    EXPECT_EQ(config->getRealmForHost("other.a.b.c"), "DOT.COM");
    /// `.a.b.c` is tried before `b.c`.
    EXPECT_EQ(config->getRealmForHost("x.y.a.b.c"), "DOT.COM");
    EXPECT_EQ(config->getRealmForHost("a.b.c"), "SUFFIX.COM");
    EXPECT_EQ(config->getRealmForHost("z.b.c"), "SUFFIX.COM");
    EXPECT_EQ(config->getRealmForHost("q.x"), "XDOT.COM");
    /// A bare suffix without the dot matches the last label, `y`, for `y` and `anything.y`.
    EXPECT_EQ(config->getRealmForHost("y"), "Y.COM");
    EXPECT_EQ(config->getRealmForHost("anything.y"), "Y.COM");
    EXPECT_EQ(config->getRealmForHost("x"), "");
    EXPECT_EQ(config->getRealmForHost("unknown.org"), "");
    EXPECT_EQ(config->getRealmForHost("a.b.d"), "");
    EXPECT_EQ(config->getRealmForHost(""), "");
    EXPECT_EQ(config->getRealmForHost("."), "");
    EXPECT_EQ(config->getRealmForHost(".."), "");
    /// Keys with uppercase letters never match.
    EXPECT_EQ(config->getRealmForHost("upper.example.com"), "");
    /// IP addresses are not looked up.
    EXPECT_EQ(config->getRealmForHost("10.0.0.1"), "");
    EXPECT_EQ(config->getRealmForHost("::1"), "");
    EXPECT_EQ(config->getRealmForHost("fe80::1"), "");
    /// Four digit groups with fewer than three dots are names.
    EXPECT_EQ(Config::parse("[domain_realm]\n 10.1 = N.COM\n")->getRealmForHost("10.1"), "N.COM");
    /// The realm keeps its spelling.
    EXPECT_EQ(Config::parse("[domain_realm]\n a.com = MixedCase.Com\n")->getRealmForHost("a.com"), "MixedCase.Com");
}

TEST(KerberosConfig, FallbackRealmForHost)
{
    auto config = Config::parse("[libdefaults]\n default_realm = DEF.COM\n");
    EXPECT_EQ(config->getFallbackRealmForHost("host.sub.example.com"), "SUB.EXAMPLE.COM");
    EXPECT_EQ(config->getFallbackRealmForHost("Host.Example.com."), "EXAMPLE.COM");
    EXPECT_EQ(config->getFallbackRealmForHost("shorthost"), "DEF.COM");
    EXPECT_EQ(config->getFallbackRealmForHost("10.0.0.1"), "DEF.COM");
    expectKerberosError([] { Config::parse("")->getFallbackRealmForHost("shorthost"); }, "default_realm");
}

TEST(KerberosConfig, ClockSkewAndLifetimes)
{
    auto empty = Config::parse("");
    EXPECT_EQ(empty->getClockSkew(), 300);
    EXPECT_EQ(empty->getTicketLifetime(), 24 * 3600);
    EXPECT_EQ(empty->getRenewLifetime(), 0);

    auto config = Config::parse(
        "[libdefaults]\n"
        " clockskew = 120\n"
        " ticket_lifetime = 10h\n"
        " renew_lifetime = 7d\n"
        " A.COM = {\n"
        "  ticket_lifetime = 1h\n"
        "  renew_lifetime = 2d 1h\n"
        " }\n");
    EXPECT_EQ(config->getClockSkew(), 120);
    EXPECT_EQ(config->getTicketLifetime(), 10 * 3600);
    EXPECT_EQ(config->getRenewLifetime(), 7 * 24 * 3600);
    /// The subsection of the realm has priority, other realms use the general value.
    EXPECT_EQ(config->getTicketLifetime("A.COM"), 3600);
    EXPECT_EQ(config->getRenewLifetime("A.COM"), 2 * 24 * 3600 + 3600);
    EXPECT_EQ(config->getTicketLifetime("B.COM"), 10 * 3600);

    EXPECT_EQ(Config::parse("[libdefaults]\n clockskew = 5m\n")->getClockSkew(), 300);
    for (const char * text : {"clockskew = -1", "clockskew = lots", "ticket_lifetime = 0", "ticket_lifetime = -5", "renew_lifetime = -1h",
                              "ticket_lifetime = x"})
    {
        String file = String("[libdefaults]\n ") + text + "\n";
        expectKerberosError([&] { Config::parse(file)->getClockSkew(); Config::parse(file)->getTicketLifetime(); Config::parse(file)->getRenewLifetime(); });
    }
}

TEST(KerberosConfig, EncryptionTypes)
{
    using Types = VectorWithMemoryTracking<Int32>;
    auto parse = [](const String & value) { return Config::parse("[libdefaults]\n permitted_enctypes = " + value + "\n")->getPermittedEncryptionTypes(); };

    EXPECT_EQ(Config::parse("")->getPermittedEncryptionTypes(), (Types{18, 17, 20, 19}));
    EXPECT_EQ(Config::parse("")->getDefaultTicketEncryptionTypes(), (Types{18, 17, 20, 19}));
    EXPECT_EQ(Config::parse("")->getDefaultTGSEncryptionTypes(), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("DEFAULT"), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("default"), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("aes"), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("AES"), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("aes128-cts-hmac-sha1-96"), (Types{17}));
    EXPECT_EQ(parse("aes128-cts aes256-cts"), (Types{17, 18}));
    EXPECT_EQ(parse("aes256-sha2,aes128-sha2"), (Types{20, 19}));
    EXPECT_EQ(parse("  aes128-sha1 \t aes256-sha1\n"), (Types{17, 18}));
    EXPECT_EQ(parse("aes256-cts aes256-cts aes128-cts"), (Types{18, 17}));
    /// Removal, and addition after removal.
    EXPECT_EQ(parse("DEFAULT -aes128-cts-hmac-sha1-96"), (Types{18, 20, 19}));
    EXPECT_EQ(parse("-aes128-cts DEFAULT"), (Types{18, 17, 20, 19}));
}

TEST(KerberosConfig, EncryptionTypesEdgeCases)
{
    using Types = VectorWithMemoryTracking<Int32>;
    auto parse = [](const String & value) { return Config::parse("[libdefaults]\n permitted_enctypes = " + value + "\n")->getPermittedEncryptionTypes(); };

    /// Removing everything leaves nothing, which is an error like in MIT.
    expectKerberosError([&] { parse("DEFAULT -aes"); }, "leaves no supported");
    expectKerberosError([&] { parse("DEFAULT -aes256-cts -aes128-cts -aes256-sha2 -aes128-sha2"); }, "leaves no supported");
    EXPECT_EQ(parse("+aes256-cts -aes256-cts +aes128-cts"), (Types{17}));
    EXPECT_EQ(parse("+aes128-cts"), (Types{17}));
    /// Families and names that we refuse, and names that nobody knows, are ignored when others remain.
    EXPECT_EQ(parse("rc4 des3 camellia aes256-cts"), (Types{18}));
    EXPECT_EQ(parse("rc4-hmac arcfour-hmac-md5 des-cbc-crc camellia256-cts-cmac nonsense aes128-cts"), (Types{17}));
    EXPECT_EQ(parse("DEFAULT +rc4 +des3 +camellia"), (Types{18, 17, 20, 19}));
    EXPECT_EQ(parse("-rc4 aes128-cts"), (Types{17}));
    /// Nothing supported at all.
    expectKerberosError([&] { parse("rc4-hmac"); }, "permitted_enctypes = rc4-hmac");
    expectKerberosError([&] { parse("des-cbc-md5 des-cbc-crc des3-cbc-sha1"); }, "leaves no supported");
    expectKerberosError([&] { parse("nonsense"); }, "leaves no supported");
    expectKerberosError([&] { parse("\"\""); }, "leaves no supported");
    expectKerberosError([&] { parse("+ -"); }, "leaves no supported");

    /// The two defaults prefer their own relation, then the permitted list.
    auto config = Config::parse(
        "[libdefaults]\n"
        " permitted_enctypes = aes128-cts aes256-cts\n"
        " default_tkt_enctypes = aes256-sha2\n");
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (Types{17, 18}));
    EXPECT_EQ(config->getDefaultTicketEncryptionTypes(), (Types{20}));
    EXPECT_EQ(config->getDefaultTGSEncryptionTypes(), (Types{17, 18}));

    /// An unsupported default list is an error even if the permitted list is fine: no silent fallback.
    config = Config::parse("[libdefaults]\n default_tgs_enctypes = rc4-hmac\n permitted_enctypes = aes256-cts\n");
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (Types{18}));
    expectKerberosError([&] { config->getDefaultTGSEncryptionTypes(); }, "default_tgs_enctypes = rc4-hmac");
}

TEST(KerberosConfig, DefaultNames)
{
    EXPECT_EQ(Config::parse("")->getDefaultCredentialCacheName(), "");
    EXPECT_EQ(Config::parse("")->getDefaultKeytabName(), "");
    EXPECT_EQ(Config::parse("[libdefaults]\n default_ccache_name = FILE:/tmp/cc\n")->getDefaultCredentialCacheName(), "FILE:/tmp/cc");
    EXPECT_EQ(Config::parse("[libdefaults]\n default_keytab_name = /etc/my.keytab\n")->getDefaultKeytabName(), "/etc/my.keytab");

    String uid = std::to_string(::getuid());
    String euid = std::to_string(::geteuid());
    auto config = Config::parse("[libdefaults]\n default_ccache_name = FILE:/tmp/krb5cc_%{uid}_%{euid}_%{USERID}%{null}x\n");
    EXPECT_EQ(config->getDefaultCredentialCacheName(), "FILE:/tmp/krb5cc_" + uid + "_" + euid + "_" + uid + "x");
    expectKerberosError([] { Config::parse("[libdefaults]\n default_ccache_name = %{nothing}\n")->getDefaultCredentialCacheName(); }, "nothing");
    expectKerberosError([] { Config::parse("[libdefaults]\n default_keytab_name = %{uid\n")->getDefaultKeytabName(); }, "Missing closing brace");
}

TEST(KerberosConfig, IgnoreAcceptorHostname)
{
    EXPECT_FALSE(Config::parse("")->getIgnoreAcceptorHostname());
    EXPECT_TRUE(Config::parse("[libdefaults]\n ignore_acceptor_hostname = true\n")->getIgnoreAcceptorHostname());
    EXPECT_FALSE(Config::parse("[libdefaults]\n ignore_acceptor_hostname = false\n")->getIgnoreAcceptorHostname());
    expectKerberosError([] { Config::parse("[libdefaults]\n ignore_acceptor_hostname = x\n")->getIgnoreAcceptorHostname(); }, "boolean");
}

TEST(KerberosConfig, IgnoredRelationsAreAccepted)
{
    auto config = Config::parse(
        "[libdefaults]\n"
        " default_realm = A.COM\n"
        " udp_preference_limit = 1\n rdns = false\n dns_canonicalize_hostname = fallback\n dns_lookup_realm = true\n"
        " forwardable = true\n proxiable = true\n allow_weak_crypto = true\n allow_rc4 = true\n allow_des3 = true\n"
        " unknown_future_option = {\n  nested = 1\n }\n"
        "[capaths]\n A.COM = {\n  B.COM = .\n }\n"
        "[plugins]\n x = {\n  y = z\n }\n"
        "[appdefaults]\n pam = {\n  debug = true\n }\n");
    EXPECT_EQ(config->getDefaultRealm(), "A.COM");
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17, 20, 19}));
}

/// Loading files and the environment.

TEST(KerberosConfig, LoadFromFilesSkipsMissingFiles)
{
    TemporaryDirectory directory;
    String first = directory.write("first.conf", "[libdefaults]\n default_realm = FIRST.COM\n x = 1\n");
    String third = directory.write("third.conf", "[libdefaults]\n default_realm = THIRD.COM\n x = 3\n");

    auto config = Config::loadFromFiles({directory.file("missing1.conf"), first, directory.file("missing2.conf"), third, ""});
    /// The first value wins, the others are still listed.
    EXPECT_EQ(config->getDefaultRealm(), "FIRST.COM");
    EXPECT_EQ(config->getValues({"libdefaults", "x"}), strings({"1", "3"}));

    config = Config::loadFromFiles({directory.file("missing1.conf"), directory.file("missing2.conf")});
    EXPECT_FALSE(config->getString({"libdefaults", "default_realm"}));
    expectKerberosError([&] { config->getDefaultRealm(); }, "none");

    config = Config::loadFromFiles({});
    EXPECT_FALSE(config->getString({"libdefaults", "default_realm"}));
}

TEST(KerberosConfig, LoadFromFilesFailsOnBrokenFile)
{
    TemporaryDirectory directory;
    String good = directory.write("good.conf", "[libdefaults]\n a = 1\n");
    String broken = directory.write("broken.conf", "[libdefaults]\n a = {\n");
    expectKerberosError([&] { Config::loadFromFiles({good, broken}); }, "broken.conf");
    /// A directory in the list reads its files, so the broken one fails it too.
    expectKerberosError([&] { Config::loadFromFiles({directory.directory()}); }, "broken.conf");
}

TEST(KerberosConfig, LoadFromFilesFailsOnUnreadableFile)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root can read everything";
    TemporaryDirectory directory;
    String locked = directory.write("locked.conf", "[libdefaults]\n a = 1\n");
    String good = directory.write("good.conf", "[libdefaults]\n a = 2\n");
    fs::permissions(locked, fs::perms::none);
    /// Unreadable files are skipped while another file works, and an error if nothing else was read.
    EXPECT_EQ(Config::loadFromFiles({locked, good})->getString({"libdefaults", "a"}), "2");
    expectKerberosError([&] { Config::loadFromFiles({locked}); }, "permission denied");
    /// Missing files do not hide the permission error.
    expectKerberosError([&] { Config::loadFromFiles({locked, directory.file("missing.conf")}); }, "permission denied");
}

TEST(KerberosConfig, LoadUsesTheEnvironment)
{
    TemporaryDirectory directory;
    String first = directory.write("first.conf", "[libdefaults]\n default_realm = FIRST.COM\n");
    String second = directory.write("second.conf", "[realms]\n FIRST.COM = {\n  kdc = kdc.first.com\n }\n");

    std::optional<String> saved;
    if (const char * old = clickhouseGetEnv("KRB5_CONFIG"))
        saved = old;
    /// Restores the variable also when an assertion returns early; an absent variable stays absent.
    SCOPE_EXIT(
    {
        if (saved)
            ::setenv("KRB5_CONFIG", saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable("KRB5_CONFIG");
    });

    ASSERT_EQ(::setenv("KRB5_CONFIG", (directory.file("nothing.conf") + ":" + first + "::" + second).c_str(), 1), 0);
    auto config = Config::load();
    EXPECT_EQ(config->getDefaultRealm(), "FIRST.COM");
    EXPECT_EQ(config->getKDCs("FIRST.COM"), (VectorWithMemoryTracking<HostAndPort>{{"kdc.first.com", 88}}));

    /// An environment variable replaces the default list. A list of missing files gives an empty configuration.
    ASSERT_EQ(::setenv("KRB5_CONFIG", directory.file("nothing.conf").c_str(), 1), 0);
    EXPECT_FALSE(Config::load()->getString({"libdefaults", "default_realm"}));
    ASSERT_EQ(::setenv("KRB5_CONFIG", "", 1), 0);
    EXPECT_FALSE(Config::load()->getString({"libdefaults", "default_realm"}));

}

TEST(KerberosConfig, ManyRelationsInOneSection)
{
    /// Each relation is a hash lookup, not a scan of the earlier ones: a file of this size used to take seconds.
    String text = "[libdefaults]\n";
    constexpr size_t count = 50000;
    for (size_t i = 0; i < count; ++i)
        text += "r" + std::to_string(i) + " = " + std::to_string(i) + "\n";
    text += "r7* = final\nr7 = dropped\nr9 = again\n";
    auto config = Config::parse(text);
    EXPECT_EQ(config->getValues({"libdefaults", "r7"}), strings({"7", "final"}));
    EXPECT_EQ(config->getValues({"libdefaults", "r9"}), strings({"9", "again"}));
    EXPECT_EQ(config->getString({"libdefaults", "r" + std::to_string(count - 1)}), std::to_string(count - 1));

    /// A final subsection also drops later relations of its name; sections of the same name still merge.
    config = Config::parse("[realms]\n A = {\n  k = 1\n }*\n A = 2\n B = {\n  k = 1\n }\n B = {\n  k = 2\n }\n B = 3\n");
    EXPECT_TRUE(config->getValues({"realms", "A"}).empty());
    EXPECT_EQ(config->getValues({"realms", "B", "k"}), strings({"1", "2"}));
    EXPECT_EQ(config->getValues({"realms", "B"}), strings({"3"}));
}

TEST(KerberosConfig, IncludeDirectoryErrorsPropagate)
{
    /// As in MIT, a fragment that is malformed or cannot be read makes the whole configuration fail.
    {
        TemporaryDirectory directory;
        directory.write("conf.d/10-good.conf", "[libdefaults]\n good = 1\n");
        directory.write("conf.d/20-bad.conf", "[libdefaults]\n a = {\n");
        expectKerberosError([&] { Config::parse("includedir " + directory.file("conf.d") + "\n"); }, "20-bad.conf");
    }
    {
        TemporaryDirectory directory;
        directory.write("conf.d/10-good.conf", "[libdefaults]\n good = 1\n");
        fs::create_symlink(directory.file("missing"), directory.file("conf.d/20-dangling.conf"));
        expectKerberosError([&] { Config::parse("includedir " + directory.file("conf.d") + "\n"); }, "20-dangling.conf");
    }
    if (::geteuid() != 0)
    {
        TemporaryDirectory directory;
        String unreadable = directory.write("conf.d/20-unreadable.conf", "[libdefaults]\n a = 1\n");
        fs::permissions(unreadable, fs::perms::none);
        expectKerberosError([&] { Config::parse("includedir " + directory.file("conf.d") + "\n"); }, "20-unreadable.conf");
    }
}

TEST(KerberosConfig, IncludeDirectoryEntriesAreLimited)
{
    /// Entries with names that are skipped count as well.
    TemporaryDirectory directory;
    directory.write("conf.d/a.conf", "[libdefaults]\n a = 1\n");
    for (size_t i = 0; i < Config::max_directory_entries; ++i)
        directory.write("conf.d/.skipped" + std::to_string(i), "");
    expectKerberosError([&] { Config::parse("includedir " + directory.file("conf.d") + "\n"); }, "entries");

    TemporaryDirectory small;
    small.write("conf.d/a.conf", "[libdefaults]\n a = 1\n");
    for (size_t i = 0; i + 1 < Config::max_directory_entries; ++i)
        small.write("conf.d/.skipped" + std::to_string(i), "");
    EXPECT_EQ(Config::parse("includedir " + small.file("conf.d") + "\n")->getString({"libdefaults", "a"}), "1");
}

TEST(KerberosConfig, DirectoryInTheListOfFiles)
{
    /// As MIT, a directory in `KRB5_CONFIG` reads its files as `includedir` does: sorted, other names and dotfiles skipped.
    TemporaryDirectory directory;
    directory.write("conf.d/b.conf", "[libdefaults]\n default_realm = SECOND.COM\n");
    directory.write("conf.d/a.conf", "[libdefaults]\n default_realm = FIRST.COM\n");
    directory.write("conf.d/.hidden", "[libdefaults]\n default_realm = HIDDEN.COM\n");
    directory.write("conf.d/skipped.txt", "[libdefaults]\n default_realm = SKIPPED.COM\n");
    String later = directory.write("later.conf", "[realms]\n FIRST.COM = {\n  kdc = kdc.first.com\n }\n");

    auto config = Config::loadFromFiles({directory.file("conf.d"), later});
    EXPECT_EQ(config->getValues({"libdefaults", "default_realm"}), (VectorWithMemoryTracking<String>{"FIRST.COM", "SECOND.COM"}));
    EXPECT_EQ(config->getKDCs("FIRST.COM"), (VectorWithMemoryTracking<HostAndPort>{{"kdc.first.com", 88}}));

    /// The limits of `includedir` apply, and a fragment that cannot be parsed is an error.
    directory.write("conf.d/c.conf", "[libdefaults\n");
    expectKerberosError([&] { Config::loadFromFiles({directory.file("conf.d")}); }, "`]` expected");
    /// `include` of a directory is still not a file.
    expectKerberosError([&] { Config::parse("include " + directory.file("conf.d") + "\n"); }, "not a regular file");
}

TEST(KerberosConfig, EncryptedTimestampDisabledBy)
{
    EXPECT_EQ(Config::parse("")->getEncryptedTimestampDisabledBy("R"), "");
    EXPECT_EQ(Config::parse("[realms]\n R = {\n  disable_encrypted_timestamp = false\n }\n")->getEncryptedTimestampDisabledBy("R"), "");

    auto realms = Config::parse("[realms]\n R = {\n  disable_encrypted_timestamp = yes\n }\n");
    EXPECT_NE(realms->getEncryptedTimestampDisabledBy("R").find("in `[realms] R`"), String::npos);
    /// Only for that realm.
    EXPECT_EQ(realms->getEncryptedTimestampDisabledBy("OTHER"), "");

    auto libdefaults_realm = Config::parse("[libdefaults]\n R = {\n  disable_encrypted_timestamp = true\n }\n");
    EXPECT_NE(libdefaults_realm->getEncryptedTimestampDisabledBy("R").find("in `[libdefaults] R`"), String::npos);
    EXPECT_EQ(libdefaults_realm->getEncryptedTimestampDisabledBy("OTHER"), "");

    /// Any true value wins, a false one elsewhere does not enable it again.
    auto libdefaults = Config::parse(
        "[libdefaults]\n disable_encrypted_timestamp = true\n[realms]\n R = {\n  disable_encrypted_timestamp = false\n }\n");
    EXPECT_NE(libdefaults->getEncryptedTimestampDisabledBy("R").find("in `[libdefaults]`"), String::npos);
    EXPECT_NE(libdefaults->getEncryptedTimestampDisabledBy("OTHER").find("in `[libdefaults]`"), String::npos);

    auto disabled = Config::parse("[plugins]\n clpreauth = {\n  disable = pkinit\n  disable = encrypted_timestamp\n }\n");
    EXPECT_NE(disabled->getEncryptedTimestampDisabledBy("R").find("`disable = encrypted_timestamp`"), String::npos);
    auto enabled_only_other = Config::parse("[plugins]\n clpreauth = {\n  enable_only = pkinit\n }\n");
    EXPECT_NE(enabled_only_other->getEncryptedTimestampDisabledBy("R").find("`enable_only`"), String::npos);
    auto enabled_only = Config::parse("[plugins]\n clpreauth = {\n  enable_only = pkinit\n  enable_only = encrypted_timestamp\n }\n");
    EXPECT_EQ(enabled_only->getEncryptedTimestampDisabledBy("R"), "");
    /// A library of the site that replaces the built-in module has a policy that is not known.
    auto replaced = Config::parse("[plugins]\n clpreauth = {\n  module = encrypted_timestamp:/usr/lib/site_preauth.so\n }\n");
    EXPECT_NE(replaced->getEncryptedTimestampDisabledBy("R").find("`module = encrypted_timestamp:"), String::npos);
    EXPECT_EQ(Config::parse("[plugins]\n clpreauth = {\n  module = otp:/usr/lib/otp.so\n }\n")->getEncryptedTimestampDisabledBy("R"), "");
    /// Other interfaces do not matter.
    EXPECT_EQ(Config::parse("[plugins]\n kdcpreauth = {\n  disable = encrypted_timestamp\n }\n")->getEncryptedTimestampDisabledBy("R"), "");

    expectKerberosError(
        [] { Config::parse("[realms]\n R = {\n  disable_encrypted_timestamp = sometimes\n }\n")->getEncryptedTimestampDisabledBy("R"); },
        "boolean");
}

TEST(KerberosConfig, InitialCredentialPolicy)
{
    Config::parse("")->checkInitialCredentialPolicy("R");
    Config::parse("[libdefaults]\n noaddresses = true\n extra_addresses = 10.0.0.1\n")->checkInitialCredentialPolicy("R");

    expectKerberosError([] { Config::parse("[libdefaults]\n noaddresses = false\n")->checkInitialCredentialPolicy("R"); },
        "`noaddresses = false` in `[libdefaults]` asks for initial tickets bound to the network addresses");
    expectKerberosError([] { Config::parse("[libdefaults]\n noaddresses = off\n")->checkInitialCredentialPolicy(""); },
        "remove the relation or set it to true");

    /// `[libdefaults] REALM` first, as MIT.
    auto per_realm = Config::parse("[libdefaults]\n noaddresses = false\n R = {\n  noaddresses = true\n }\n S = {\n  noaddresses = 0\n }\n");
    per_realm->checkInitialCredentialPolicy("R");
    expectKerberosError([&] { per_realm->checkInitialCredentialPolicy("S"); }, "`noaddresses = 0` in `[libdefaults] S`");
    expectKerberosError([&] { per_realm->checkInitialCredentialPolicy("OTHER"); }, "`noaddresses = false` in `[libdefaults]`");

    /// Elsewhere the relation is not read by MIT either.
    Config::parse("[realms]\n R = {\n  noaddresses = false\n }\n")->checkInitialCredentialPolicy("R");

    expectKerberosError([] { Config::parse("[libdefaults]\n noaddresses = perhaps\n")->checkInitialCredentialPolicy("R"); }, "boolean");
}

TEST(KerberosConfig, RequestTimeout)
{
    /// As MIT `init_ctx.c`: a duration of `[libdefaults]`, zero when absent, not read from a realm subsection.
    EXPECT_EQ(Config::parse("")->getRequestTimeout(), 0);
    EXPECT_EQ(Config::parse("[libdefaults]\n request_timeout = 1s\n")->getRequestTimeout(), 1);
    EXPECT_EQ(Config::parse("[libdefaults]\n request_timeout = 7\n")->getRequestTimeout(), 7);
    EXPECT_EQ(Config::parse("[libdefaults]\n request_timeout = 1m 30s\n")->getRequestTimeout(), 90);
    EXPECT_EQ(Config::parse("[libdefaults]\n request_timeout = 0\n")->getRequestTimeout(), 0);
    EXPECT_EQ(Config::parse("[libdefaults]\n A.COM = {\n  request_timeout = 5s\n }\n")->getRequestTimeout(), 0);

    expectKerberosError([] { Config::parse("[libdefaults]\n request_timeout = soon\n")->getRequestTimeout(); }, "");
    expectKerberosError([] { Config::parse("[libdefaults]\n request_timeout = -1\n")->getRequestTimeout(); }, "request_timeout");
}
