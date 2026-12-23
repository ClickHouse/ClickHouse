#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/Types.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Poco/Util/MapConfiguration.h>
#include <Poco/Util/XMLConfiguration.h>

#include <gtest/gtest.h>

#include <functional>

/// The section `kerberos_settings` of the server configuration: validation and lookups.

using namespace DB;
using namespace DB::Kerberos;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace
{

/// Checks that `function` throws `KERBEROS_ERROR` with `text` in the message.
void expectError(const std::function<void()> & function, std::string_view text)
{
    try
    {
        function();
        ADD_FAILURE() << "No exception, expected one with: " << text;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
        EXPECT_NE(e.message().find(text), String::npos) << e.message();
    }
}

String realmWithKDC(std::string_view kdc)
{
    return fmt::format("<realms><realm><name>R</name><kdc>{}</kdc></realm></realms>", kdc);
}

/// A `Config` from a whole document, for checks of the section itself.
std::shared_ptr<const Config> configFromDocument(std::string_view xml)
{
    Poco::XML::DOMParser parser;
    Poco::AutoPtr<Poco::XML::Document> document = parser.parseString(String(xml));
    Poco::AutoPtr<Poco::Util::XMLConfiguration> configuration = new Poco::Util::XMLConfiguration(document);
    return Config::fromConfiguration(*configuration);
}

}

TEST(KerberosConfig, WithoutTheSection)
{
    for (const auto & config : {makeKerberosConfig(""), Config::getCurrent()})
    {
        expectError([&] { config->getDefaultRealm(); }, "set `kerberos_settings.default_realm`");
        EXPECT_TRUE(config->getKDCs("R").empty());
        EXPECT_EQ(config->getClockSkew(), 300);
        EXPECT_EQ(config->getRequestTimeout(), 0);
        EXPECT_EQ(config->getTicketLifetime("R"), 24 * 3600);
        EXPECT_EQ(config->getRenewLifetime("R"), 0);
        EXPECT_EQ(config->getPermittedEncryptionTypes(), supportedEncryptionTypes());
        EXPECT_EQ(config->getDefaultTicketEncryptionTypes(), supportedEncryptionTypes());
        EXPECT_EQ(config->getDefaultTGSEncryptionTypes(), supportedEncryptionTypes());
        EXPECT_EQ(config->getEncryptedTimestampDisabledBy("R"), "");
        EXPECT_EQ(config->getRealmForHost("host.example.com"), "");
    }
}

TEST(KerberosConfig, AllSettings)
{
    auto config = makeKerberosConfig(
        "<default_realm>EXAMPLE.COM</default_realm>"
        "<clock_skew_seconds>60</clock_skew_seconds>"
        "<request_timeout_seconds>5</request_timeout_seconds>"
        "<ticket_lifetime_seconds>3600</ticket_lifetime_seconds>"
        "<renew_lifetime_seconds>7200</renew_lifetime_seconds>"
        "<permitted_encryption_types>aes256-cts-hmac-sha1-96, aes128-cts-hmac-sha1-96 aes256-cts</permitted_encryption_types>"
        "<default_ticket_encryption_types>aes128-cts</default_ticket_encryption_types>"
        "<realms>"
        "<realm><name>EXAMPLE.COM</name><kdc>kdc1.example.com</kdc><kdc>kdc2.example.com:750</kdc><kdc>[::1]:89</kdc><kdc>[fe80::1]</kdc>"
        "<ticket_lifetime_seconds>600</ticket_lifetime_seconds><disable_encrypted_timestamp>true</disable_encrypted_timestamp></realm>"
        "<realm><name>OTHER.COM</name><kdc>10.0.0.1</kdc><renew_lifetime_seconds>0</renew_lifetime_seconds></realm>"
        "</realms>");
    EXPECT_EQ(config->getDefaultRealm(), "EXAMPLE.COM");
    EXPECT_EQ(config->getClockSkew(), 60);
    EXPECT_EQ(config->getRequestTimeout(), 5);
    EXPECT_EQ(config->getKDCs("EXAMPLE.COM"),
        (VectorWithMemoryTracking<HostAndPort>{{"kdc1.example.com", 88}, {"kdc2.example.com", 750}, {"::1", 89}, {"fe80::1", 88}}));
    EXPECT_EQ(config->getKDCs("OTHER.COM"), (VectorWithMemoryTracking<HostAndPort>{{"10.0.0.1", 88}}));
    EXPECT_TRUE(config->getKDCs("example.com").empty());

    /// The setting of the realm has priority.
    EXPECT_EQ(config->getTicketLifetime("EXAMPLE.COM"), 600);
    EXPECT_EQ(config->getTicketLifetime("OTHER.COM"), 3600);
    EXPECT_EQ(config->getTicketLifetime(), 3600);
    EXPECT_EQ(config->getRenewLifetime("EXAMPLE.COM"), 7200);
    EXPECT_EQ(config->getRenewLifetime("OTHER.COM"), 0);

    /// Duplicates are dropped, aliases accepted, the defaults of the other lists are the permitted ones.
    EXPECT_EQ(config->getPermittedEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17}));
    EXPECT_EQ(config->getDefaultTicketEncryptionTypes(), (VectorWithMemoryTracking<Int32>{17}));
    EXPECT_EQ(config->getDefaultTGSEncryptionTypes(), (VectorWithMemoryTracking<Int32>{18, 17}));

    EXPECT_NE(config->getEncryptedTimestampDisabledBy("EXAMPLE.COM").find("of the realm EXAMPLE.COM"), String::npos);
    EXPECT_EQ(config->getEncryptedTimestampDisabledBy("OTHER.COM"), "");
}

TEST(KerberosConfig, EncryptionTypes)
{
    auto types = [](std::string_view list)
    {
        return makeKerberosConfig(fmt::format("<permitted_encryption_types>{}</permitted_encryption_types>", list))
            ->getPermittedEncryptionTypes();
    };
    EXPECT_EQ(types("aes"), supportedEncryptionTypes());
    EXPECT_EQ(types("AES128-CTS-HMAC-SHA256-128,aes256-cts-hmac-sha384-192"), (VectorWithMemoryTracking<Int32>{19, 20}));
    expectError([&] { types("aes256-cts-hmac-sha1-96 rc4-hmac"); }, "'rc4-hmac' in `kerberos_settings.permitted_encryption_types` is not supported");
    expectError([&] { types("des3-cbc-sha1"); }, "is not supported");
    expectError([&] { types("aes512"); }, "Unknown encryption type 'aes512'");
    expectError([&] { types("DEFAULT"); }, "Unknown encryption type 'DEFAULT'");
    expectError([&] { types("+aes"); }, "Unknown encryption type '+aes'");
    expectError([&] { types(""); }, "is empty");
    expectError([&] { types(" , "); }, "is empty");
    expectError(
        [] { makeKerberosConfig("<default_tgs_encryption_types>nothing</default_tgs_encryption_types>"); },
        "`kerberos_settings.default_tgs_encryption_types`");
}

TEST(KerberosConfig, KDCAddresses)
{
    for (std::string_view invalid :
         {"", "host:", "host:0", "host:65536", "host:x", "host:88:89", "::1", "[::1", "[]", "[::1]x", "[::1]:", "[host]",
          "tcp/host", "udp/host", "https://host/path", "/var/run/kdc", "host name", "host#comment", "123",
          "[127.0.0.1]:88", "[127.0.0.1]", "[1:2:3]", "[::1::2]", "[.]", "[:::]"})
    {
        SCOPED_TRACE(invalid);
        expectError([&] { makeKerberosConfig(realmWithKDC(invalid)); }, "Invalid KDC address");
    }
    EXPECT_EQ(makeKerberosConfig(realmWithKDC("my_kdc-1.example.com:65535"))->getKDCs("R"),
        (VectorWithMemoryTracking<HostAndPort>{{"my_kdc-1.example.com", 65535}}));
    EXPECT_EQ(makeKerberosConfig(realmWithKDC("[::ffff:127.0.0.1]:88"))->getKDCs("R"),
        (VectorWithMemoryTracking<HostAndPort>{{"::ffff:127.0.0.1", 88}}));
}

TEST(KerberosConfig, ScalarWithElementsInside)
{
    /// Poco reads the text of the descendants of an element, so `<clock_skew_seconds><typo>42</typo>` would be 42.
    for (std::string_view xml :
         {"<default_realm><typo>R</typo></default_realm>",
          "<clock_skew_seconds><typo>42</typo></clock_skew_seconds>",
          "<request_timeout_seconds><typo>5</typo></request_timeout_seconds>",
          "<ticket_lifetime_seconds><typo>5</typo></ticket_lifetime_seconds>",
          "<renew_lifetime_seconds><typo>5</typo></renew_lifetime_seconds>",
          "<permitted_encryption_types><typo>aes</typo></permitted_encryption_types>",
          "<default_ticket_encryption_types><typo>aes</typo></default_ticket_encryption_types>",
          "<default_tgs_encryption_types><typo>aes</typo></default_tgs_encryption_types>",
          "<disable_encrypted_timestamp><typo>true</typo></disable_encrypted_timestamp>",
          "<realms><realm><name><typo>R</typo></name><kdc>x</kdc></realm></realms>",
          "<realms><realm><name>R</name><kdc><typo>x</typo></kdc></realm></realms>",
          "<realms><realm><name>R</name><kdc>x</kdc><kdc>y<typo>z</typo></kdc></realm></realms>",
          "<realms><realm><name>R</name><kdc>x</kdc><ticket_lifetime_seconds><a>5</a></ticket_lifetime_seconds></realm></realms>",
          "<realms><realm><name>R</name><kdc>x</kdc><renew_lifetime_seconds><a>5</a></renew_lifetime_seconds></realm></realms>",
          "<realms><realm><name>R</name><kdc>x</kdc><disable_encrypted_timestamp><a>1</a></disable_encrypted_timestamp></realm></realms>",
          "<domain_realm><mapping><domain><a>d</a></domain><realm>R</realm></mapping></domain_realm>",
          "<domain_realm><mapping><domain>d</domain><realm><a>R</a></realm></mapping></domain_realm>"})
    {
        SCOPED_TRACE(xml);
        expectError([&] { makeKerberosConfig(xml); }, "must be a value, but it has the element");
    }
}

TEST(KerberosConfig, ContainersGivenMoreThanOnce)
{
    expectError(
        [] { configFromDocument("<clickhouse><kerberos_settings><clock_skew_seconds>300</clock_skew_seconds></kerberos_settings>"
                                "<kerberos_settings><clock_skew_seconds>0</clock_skew_seconds></kerberos_settings></clickhouse>"); },
        "The section `kerberos_settings` is given more than once");
    expectError(
        [] { configFromDocument("<clickhouse><kerberos_settings/><kerberos_settings/></clickhouse>"); },
        "is given more than once");
    expectError(
        [] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc></realm></realms>"
                                "<realms><realm><name>S</name><kdc>y</kdc></realm></realms>"); },
        "`kerberos_settings.realms` is given more than once");
    expectError(
        [] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain><realm>R</realm></mapping></domain_realm>"
                                "<domain_realm><mapping><domain>b</domain><realm>R</realm></mapping></domain_realm>"); },
        "`kerberos_settings.domain_realm` is given more than once");
    expectError(
        [] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain><domain>b</domain><realm>R</realm></mapping></domain_realm>"); },
        "more than once");
    expectError(
        [] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain><realm>R</realm><realm>S</realm></mapping></domain_realm>"); },
        "more than once");
    expectError(
        [] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc><ticket_lifetime_seconds>1</ticket_lifetime_seconds>"
                                "<ticket_lifetime_seconds>2</ticket_lifetime_seconds></realm></realms>"); },
        "more than once");
    expectError([] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc><mapping/></realm></realms>"); }, "Unknown setting");
    expectError([] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain><realm>R</realm><kdc>x</kdc></mapping></domain_realm>"); },
        "Unknown setting");

    /// A nested `kerberos_settings` elsewhere is not the section, and a single section is accepted.
    EXPECT_EQ(configFromDocument("<clickhouse><kerberos_settings><clock_skew_seconds>7</clock_skew_seconds></kerberos_settings>"
                                 "<other><kerberos_settings/></other></clickhouse>")->getClockSkew(), 7);
}

TEST(KerberosConfig, TextInsteadOfContainers)
{
    /// A container given as a value would otherwise be read as empty, so a reload would drop every realm.
    expectError([] { configFromDocument("<clickhouse><kerberos_settings>R</kerberos_settings></clickhouse>"); },
        "must contain settings, not the text");
    expectError([] { makeKerberosConfig("<realms>kdc.example.com</realms>"); }, "must contain settings, not the text");
    expectError([] { makeKerberosConfig("<domain_realm>.example.com</domain_realm>"); }, "must contain settings, not the text");
    /// Empty containers and blanks around elements are fine.
    EXPECT_TRUE(makeKerberosConfig("<realms/><domain_realm> </domain_realm>")->getKDCs("R").empty());
}

TEST(KerberosConfig, KDCOrderUnderAnOverride)
{
    /// The layer of the command line is enumerated before the file, but the KDCs keep the order of their indexes.
    Poco::XML::DOMParser parser;
    Poco::AutoPtr<Poco::XML::Document> document = parser.parseString(
        "<clickhouse><kerberos_settings><realms><realm><name>R</name><kdc>primary</kdc><kdc>old-backup</kdc>"
        "<kdc>third</kdc></realm></realms></kerberos_settings></clickhouse>");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> file = new Poco::Util::XMLConfiguration(document);
    Poco::AutoPtr<Poco::Util::MapConfiguration> command_line = new Poco::Util::MapConfiguration;
    command_line->setString("kerberos_settings.realms.realm.kdc[1]", "backup");
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> layered = new Poco::Util::LayeredConfiguration;
    layered->add(command_line, -100);
    layered->add(file, 0);
    EXPECT_EQ(Config::fromConfiguration(*layered)->getKDCs("R"),
        (VectorWithMemoryTracking<HostAndPort>{{"primary", 88}, {"backup", 88}, {"third", 88}}));
}

TEST(KerberosConfig, InvalidSections)
{
    expectError([] { makeKerberosConfig("<default_realms>R</default_realms>"); }, "Unknown setting `kerberos_settings.default_realms`");
    expectError([] { makeKerberosConfig("<default_realm>R</default_realm><default_realm>S</default_realm>"); }, "given more than once");
    expectError([] { makeKerberosConfig("<default_realm></default_realm>"); }, "is empty");
    expectError([] { makeKerberosConfig("<realms><kdc>x</kdc></realms>"); }, "Unknown setting `kerberos_settings.realms.kdc`");
    expectError([] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc><admin_server>y</admin_server></realm></realms>"); },
        "Unknown setting `kerberos_settings.realms.realm.admin_server`");
    expectError([] { makeKerberosConfig("<realms><realm><kdc>x</kdc></realm></realms>"); }, "needs a non-empty `name`");
    expectError([] { makeKerberosConfig("<realms><realm><name>R</name></realm></realms>"); }, "needs at least one `kdc`");
    expectError([] { makeKerberosConfig("<realms><realm><name>R S</name><kdc>x</kdc></realm></realms>"); }, "has blanks");
    expectError(
        [] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc></realm><realm><name>R</name><kdc>y</kdc></realm></realms>"); },
        "configured more than once");
    expectError([] { makeKerberosConfig("<realms><realm><name>R</name><name>S</name><kdc>x</kdc></realm></realms>"); }, "more than once");
    expectError([] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain></mapping></domain_realm>"); },
        "needs a non-empty `domain` and `realm`");
    expectError([] { makeKerberosConfig("<domain_realm><domain>a</domain></domain_realm>"); }, "Unknown setting");
    expectError(
        [] { makeKerberosConfig("<domain_realm><mapping><domain>a</domain><realm>R</realm></mapping>"
                                "<mapping><domain>a</domain><realm>S</realm></mapping></domain_realm>"); },
        "mapped more than once");
    expectError([] { makeKerberosConfig("<disable_encrypted_timestamp>sometimes</disable_encrypted_timestamp>"); }, "must be a boolean");
}

TEST(KerberosConfig, Durations)
{
    EXPECT_EQ(makeKerberosConfig("<clock_skew_seconds>0</clock_skew_seconds>")->getClockSkew(), 0);
    EXPECT_EQ(makeKerberosConfig("<clock_skew_seconds>2147483647</clock_skew_seconds>")->getClockSkew(), 2147483647);
    for (std::string_view invalid : {"-1", "2147483648", "99999999999", "1h", "1.5", "", "0x10"})
    {
        SCOPED_TRACE(invalid);
        expectError([&] { makeKerberosConfig(fmt::format("<clock_skew_seconds>{}</clock_skew_seconds>", invalid)); },
            "`kerberos_settings.clock_skew_seconds`");
    }
    expectError([] { makeKerberosConfig("<ticket_lifetime_seconds>0</ticket_lifetime_seconds>"); }, "must be positive");
    expectError([] { makeKerberosConfig("<realms><realm><name>R</name><kdc>x</kdc><ticket_lifetime_seconds>0</ticket_lifetime_seconds></realm></realms>"); },
        "must be positive");
    EXPECT_EQ(makeKerberosConfig("<renew_lifetime_seconds>0</renew_lifetime_seconds>")->getRenewLifetime(), 0);
}

TEST(KerberosConfig, RealmForHost)
{
    auto config = makeKerberosConfig(
        "<default_realm>DEFAULT.REALM</default_realm><domain_realm>"
        "<mapping><domain>.example.com</domain><realm>DOT.EXAMPLE</realm></mapping>"
        "<mapping><domain>example.com</domain><realm>EXAMPLE</realm></mapping>"
        "<mapping><domain>host.example.com</domain><realm>HOST</realm></mapping>"
        "<mapping><domain>.com</domain><realm>COM</realm></mapping>"
        "</domain_realm>");
    /// The host first, then each suffix with and without the dot, in the order of MIT.
    EXPECT_EQ(config->getRealmForHost("HOST.Example.com."), "HOST");
    EXPECT_EQ(config->getRealmForHost("other.example.com"), "DOT.EXAMPLE");
    EXPECT_EQ(config->getRealmForHost("example.com"), "EXAMPLE");
    EXPECT_EQ(config->getRealmForHost("other.com"), "COM");
    EXPECT_EQ(config->getRealmForHost("other.org"), "");
    EXPECT_EQ(config->getRealmForHost("10.0.0.1"), "");
    EXPECT_EQ(config->getRealmForHost("::1"), "");

    EXPECT_EQ(config->getFallbackRealmForHost("host.sub.example.org"), "SUB.EXAMPLE.ORG");
    EXPECT_EQ(config->getFallbackRealmForHost("localhost"), "DEFAULT.REALM");
    EXPECT_EQ(config->getFallbackRealmForHost("10.0.0.1"), "DEFAULT.REALM");
}

TEST(KerberosConfig, Current)
{
    const auto before = Config::getCurrent();
    {
        const ScopedCurrentKerberosConfig current("<default_realm>CURRENT.REALM</default_realm>");
        EXPECT_EQ(Config::getCurrent()->getDefaultRealm(), "CURRENT.REALM");
    }
    EXPECT_EQ(Config::getCurrent(), before);
}
