#include <gtest/gtest.h>

#include "config.h"

#if USE_MONGODB

#include <Core/MongoDB/Authentication.h>
#include <Core/MongoDB/BSON.h>
#include <Core/MongoDB/SASLPrep.h>
#include <Core/MongoDB/URI.h>

#include <Common/Exception.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int MONGODB_ERROR;
}

namespace
{

template <typename F>
int thrownCode(F && function)
{
    try
    {
        function();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

}

TEST(MongoDBBSON, BuildAndRead)
{
    const auto oid = BSON::ObjectId::parse("67bf6cc44ebc466d33d42fb2");
    const BSON::Document document = BSON::DocumentBuilder()
        .addDouble("double", 1.5)
        .addString("string", "hello")
        .addDocument("document", BSON::DocumentBuilder().addInt32("x", 1).build())
        .addArray("array", BSON::ArrayBuilder().addInt32(1).addString("a").addNull().build())
        .addBinary("binary", std::string_view("\x01\x02", 2), 4)
        .addObjectId("oid", oid)
        .addBool("bool", true)
        .addDateTime("date", 1577836800000)
        .addNull("null")
        .addInt32("int32", -7)
        .addInt64("int64", 4000000000)
        .addDecimal128("decimal", BSON::Decimal128::parse("1.50"))
        .addMinKey("min")
        .addMaxKey("max")
        .build();

    EXPECT_EQ(
        document.toJSON(),
        R"({ "double" : 1.5, "string" : "hello", "document" : { "x" : 1 }, "array" : [ 1, "a", null ], )"
        R"("binary" : { "$binary" : "AQI=", "$type" : "04" }, "oid" : { "$oid" : "67bf6cc44ebc466d33d42fb2" }, )"
        R"("bool" : true, "date" : { "$date" : 1577836800000 }, "null" : null, "int32" : -7, "int64" : 4000000000, )"
        R"("decimal" : { "$numberDecimal" : "1.50" }, "min" : { "$minKey" : 1 }, "max" : { "$maxKey" : 1 } })");

    EXPECT_EQ(BSON::Document().toJSON(), "{ }");
    EXPECT_EQ(BSON::ArrayBuilder().build().toJSON(/* is_array= */ true), "[ ]");
    EXPECT_EQ(BSON::DocumentBuilder().addDouble("x", 9).build().toJSON(), R"({ "x" : 9.0 })");

    EXPECT_EQ(document.at("double").getDouble(), 1.5);
    EXPECT_EQ(document.at("string").getString(), "hello");
    EXPECT_EQ(document.at("document").getDocument().at("x").getInt32(), 1);
    EXPECT_EQ(document.at("binary").getBinary().subtype, 4);
    EXPECT_EQ(document.at("binary").getBinary().data, std::string_view("\x01\x02", 2));
    EXPECT_EQ(document.at("oid").getObjectId(), oid);
    EXPECT_TRUE(document.at("bool").getBool());
    EXPECT_EQ(document.at("date").getDateTime(), 1577836800000);
    EXPECT_EQ(document.at("int32").getNumberAsInt64(), -7);
    EXPECT_EQ(document.at("int64").getInt64(), 4000000000);
    EXPECT_EQ(document.at("decimal").getDecimal128().toString(), "1.50");
    EXPECT_FALSE(document.find("missing"));

    size_t elements = 0;
    for (const auto & element : document.at("array").getArray())
    {
        EXPECT_EQ(element.name(), std::to_string(elements));
        ++elements;
    }
    EXPECT_EQ(elements, 3);

    /// A getter for another type is an error and not a misread value.
    EXPECT_EQ(thrownCode([&] { (void)document.at("string").getInt32(); }), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(thrownCode([&] { (void)document.at("missing"); }), ErrorCodes::INCORRECT_DATA);
    /// A name is zero-terminated on the wire.
    EXPECT_EQ(thrownCode([] { BSON::DocumentBuilder().addNull(std::string_view("a\0b", 3)); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(MongoDBBSON, Flags)
{
    const auto document = BSON::DocumentBuilder()
        .addBool("bool", true)
        .addBool("false", false)
        .addInt32("int32", 1)
        .addInt64("int64", -1)
        .addDouble("double", 1.0)
        .addDouble("zero", 0.0)
        .addString("string", "true")
        .addNull("null")
        .addDocument("document", BSON::DocumentBuilder().addBool("ok", true).build())
        .build();

    for (const auto & element : document)
    {
        const bool expected = element.name() == "bool" || element.name() == "int32" || element.name() == "int64" || element.name() == "double";
        EXPECT_EQ(element.isTrue(), expected) << element.name();
    }
}

TEST(MongoDBBSON, NumbersOfProtocol)
{
    const auto document = BSON::DocumentBuilder()
        .addInt32("int32", -7)
        .addInt64("int64", 5000000000)
        .addBool("bool", true)
        .addDouble("whole", 13.0)
        .addDouble("fraction", 1.5)
        .addDouble("huge", 1e300)
        .addDouble("nan", std::numeric_limits<Float64>::quiet_NaN())
        .addString("string", "1")
        .build();

    EXPECT_EQ(document.at("int32").getNumberAsInt64(), -7);
    EXPECT_EQ(document.at("int64").getNumberAsInt64(), 5000000000);
    EXPECT_EQ(document.at("bool").getNumberAsInt64(), 1);
    EXPECT_EQ(document.at("whole").getNumberAsInt64(), 13);
    for (const char * name : {"fraction", "huge", "nan", "string"})
        EXPECT_EQ(thrownCode([&] { (void)document.at(name).getNumberAsInt64(); }), ErrorCodes::INCORRECT_DATA) << name;
}

TEST(MongoDBBSON, MalformedDocuments)
{
    auto iterate = [](std::string_view bytes)
    {
        return thrownCode([&]
        {
            for (const auto & element : BSON::DocumentView(bytes))
                (void)element;
        });
    };
    using namespace std::string_view_literals;

    EXPECT_EQ(iterate("\x05\x00\x00\x00\x00"sv), 0);

    /// The document itself: too short, wrong size, no terminator.
    EXPECT_EQ(iterate("\x04\x00\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x06\x00\x00\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x05\x00\x00\x00\x01"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\xff\xff\xff\xff\x00"sv), ErrorCodes::INCORRECT_DATA);

    /// An unknown type, a name without a terminator, a truncated value.
    EXPECT_EQ(iterate("\x08\x00\x00\x00\x20\x61\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x07\x00\x00\x00\x0a\x61\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0a\x00\x00\x00\x10\x61\x00\x01\x00\x00"sv), ErrorCodes::INCORRECT_DATA);

    /// A string: a length that is negative, zero, past the end; no terminator.
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x02\x61\x00\xff\xff\xff\xff\x62\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x02\x61\x00\x00\x00\x00\x00\x62\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x02\x61\x00\x09\x00\x00\x00\x62\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0e\x00\x00\x00\x02\x61\x00\x02\x00\x00\x00\x62\x63\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0e\x00\x00\x00\x02\x61\x00\x02\x00\x00\x00\x62\x00\x00"sv), 0);

    /// An embedded document: too short, without a terminator, past the end.
    EXPECT_EQ(iterate("\x0c\x00\x00\x00\x03\x61\x00\x04\x00\x00\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x03\x61\x00\x05\x00\x00\x00\x01\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x03\x61\x00\x09\x00\x00\x00\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x03\x61\x00\x05\x00\x00\x00\x00\x00"sv), 0);

    /// A binary with a negative size.
    EXPECT_EQ(iterate("\x0d\x00\x00\x00\x05\x61\x00\xff\xff\xff\xff\x00\x00"sv), ErrorCodes::INCORRECT_DATA);
}

TEST(MongoDBBSON, ObjectId)
{
    BSON::ObjectId oid;
    EXPECT_TRUE(BSON::ObjectId::tryParse("67BF6CC44ebc466d33d42fb2", oid));
    EXPECT_EQ(oid.toString(), "67bf6cc44ebc466d33d42fb2");
    EXPECT_EQ(oid.getTimestamp(), 0x67bf6cc4u);

    EXPECT_FALSE(BSON::ObjectId::tryParse("not-oid", oid));
    EXPECT_FALSE(BSON::ObjectId::tryParse("67bf6cc44ebc466d33d42fb", oid));
    EXPECT_FALSE(BSON::ObjectId::tryParse("67bf6cc44ebc466d33d42fbg", oid));
    EXPECT_EQ(thrownCode([] { BSON::ObjectId::parse(""); }), ErrorCodes::BAD_ARGUMENTS);

    EXPECT_NE(BSON::ObjectId::generate(), BSON::ObjectId::generate());

    /// The order of the bytes. A missing identifier is less than any identifier.
    const auto earlier = BSON::ObjectId::parse("7fffffff0000000000000001");
    const auto later = BSON::ObjectId::parse("7fffffff0000000000000002");
    EXPECT_LT(earlier, later);
    EXPECT_LT(later, BSON::ObjectId::parse("800000000000000000000000"));
    EXPECT_LT(std::optional<BSON::ObjectId>(), std::optional(earlier));
}

TEST(MongoDBBSON, Decimal128)
{
    /// The encodings are from the BSON corpus of the MongoDB specifications.
    EXPECT_EQ(BSON::Decimal128::parse("1"), (BSON::Decimal128{.low = 1, .high = 0x3040000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("-1"), (BSON::Decimal128{.low = 1, .high = 0xb040000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("0"), (BSON::Decimal128{.low = 0, .high = 0x3040000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("0.1"), (BSON::Decimal128{.low = 1, .high = 0x303e000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("Infinity"), (BSON::Decimal128{.low = 0, .high = 0x7800000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("-inf"), (BSON::Decimal128{.low = 0, .high = 0xf800000000000000ULL}));
    EXPECT_EQ(BSON::Decimal128::parse("NaN"), (BSON::Decimal128{.low = 0, .high = 0x7c00000000000000ULL}));
    EXPECT_EQ(
        BSON::Decimal128::parse("9.999999999999999999999999999999999E+6144"),
        (BSON::Decimal128{.low = 0x378d8e63ffffffffULL, .high = 0x5fffed09bead87c0ULL}));

    /// The text keeps the digits as they were given.
    for (const char * text :
         {"0", "1", "-1", "1.50", "0.001234", "0.000001234", "1.234E-7", "1E+3", "1.2E+10", "0.00", "0E+3", "-0", "12345678901234567890.12345678901234",
          "9.999999999999999999999999999999999E+6144", "1E-6176", "Infinity", "-Infinity", "NaN"})
        EXPECT_EQ(BSON::Decimal128::parse(text).toString(), text);

    EXPECT_EQ(BSON::Decimal128::parse("+.5e1").toString(), "5");
    EXPECT_EQ(BSON::Decimal128::parse("1000E-2").toString(), "10.00");
    /// Zeros move between the digits and the exponent to make the number fit.
    EXPECT_EQ(BSON::Decimal128::parse("1E6112").toString(), "1.0E+6112");
    EXPECT_EQ(BSON::Decimal128::parse("10E-6177").toString(), "1E-6176");
    EXPECT_EQ(BSON::Decimal128::parse("10000000000000000000000000000000000000").toString(), "1.000000000000000000000000000000000E+37");
    EXPECT_EQ(BSON::Decimal128::parse("0E7000").toString(), "0E+6111");

    /// A significand of more than 34 digits is not canonical and stands for zero.
    EXPECT_EQ((BSON::Decimal128{.low = 0x378d8e63ffffffffULL, .high = 0x3041ed09bead87c0ULL}).toString(), "9999999999999999999999999999999999");
    EXPECT_EQ((BSON::Decimal128{.low = 0x378d8e6400000000ULL, .high = 0x3041ed09bead87c0ULL}).toString(), "0");
    EXPECT_EQ((BSON::Decimal128{.low = 1, .high = 0x6c10000000000000ULL}).toString(), "0");

    /// Not a number, or not representable exactly.
    for (const char * text : {"", "+", ".", "1.2.3", "1e", "1e+-2", "abc", "1x", "12345678901234567890123456789012345", "1E6145", "1E-6177", "infinit"})
        EXPECT_EQ(thrownCode([&] { BSON::Decimal128::parse(text); }), ErrorCodes::BAD_ARGUMENTS) << text;
}

TEST(MongoDBURI, Parse)
{
    {
        const MongoDB::URI uri("mongodb://localhost");
        ASSERT_EQ(uri.hosts.size(), 1);
        EXPECT_EQ(uri.hosts[0].toString(), "localhost:27017");
        EXPECT_TRUE(uri.database.empty());
        EXPECT_FALSE(uri.hasCredentials());
        EXPECT_FALSE(uri.tls);
        EXPECT_EQ(uri.read_mode, MongoDB::ReadMode::Primary);
        EXPECT_EQ(uri.connect_timeout_ms, 10000);
        EXPECT_EQ(uri.socket_timeout_ms, 300000);
    }
    {
        const MongoDB::URI uri(
            "mongodb://us%40er:p%3Ass@Host1:1,[::1]:2,host3/db?replicaSet=rs&tls=true&tlsAllowInvalidHostnames=true"
            "&readPreference=secondaryPreferred&readPreferenceTags=dc:east,rack:1&readPreferenceTags=&maxStalenessSeconds=120"
            "&connectTimeoutMS=100&socketTimeoutMS=0&appName=app&compressors=snappy,zstd&authSource=admin&unknownOption=1");
        ASSERT_EQ(uri.hosts.size(), 3);
        EXPECT_EQ(uri.hosts[0].toString(), "host1:1");
        EXPECT_EQ(uri.hosts[1].toString(), "[::1]:2");
        EXPECT_EQ(uri.hosts[2].toString(), "host3:27017");
        EXPECT_EQ(uri.database, "db");
        EXPECT_EQ(uri.username, "us@er");
        EXPECT_EQ(uri.password, "p:ss");
        EXPECT_EQ(uri.getAuthSource(), "admin");
        EXPECT_EQ(uri.replica_set, "rs");
        EXPECT_TRUE(uri.tls);
        EXPECT_FALSE(uri.tls_allow_invalid_certificates);
        EXPECT_TRUE(uri.tls_allow_invalid_hostnames);
        EXPECT_EQ(uri.read_mode, MongoDB::ReadMode::SecondaryPreferred);
        ASSERT_EQ(uri.read_tag_sets.size(), 2);
        EXPECT_EQ(uri.read_tag_sets[0], (MongoDB::TagSet{{"dc", "east"}, {"rack", "1"}}));
        EXPECT_TRUE(uri.read_tag_sets[1].empty());
        EXPECT_EQ(uri.max_staleness_seconds, 120);
        EXPECT_EQ(uri.heartbeat_frequency_ms, 60000);
        EXPECT_EQ(MongoDB::URI("mongodb://h/db?heartbeatFrequencyMS=10000").heartbeat_frequency_ms, 10000);
        EXPECT_EQ(uri.connect_timeout_ms, 100);
        /// Zero stands for the default.
        EXPECT_EQ(uri.socket_timeout_ms, 300000);
        EXPECT_EQ(uri.app_name, "app");
        EXPECT_EQ(uri.compressors, Strings{"zstd"});
    }
    {
        /// The deprecated names, the old spellings of booleans, an empty option list.
        const MongoDB::URI uri("mongodb://h/?ssl=1&sslAllowInvalidCertificates=yes&sslClientCertificateKeyFile=%2Fkey.pem&directConnection=f");
        EXPECT_TRUE(uri.tls);
        EXPECT_TRUE(uri.tls_allow_invalid_certificates);
        EXPECT_EQ(uri.tls_certificate_key_file, "/key.pem");
        EXPECT_EQ(uri.direct_connection, false);
        EXPECT_TRUE(MongoDB::URI("mongodb://h/db?").database == "db");
        /// The options can follow the hosts directly.
        EXPECT_TRUE(MongoDB::URI("mongodb://h?tls=true").tls);
    }
    {
        /// An option that configures TLS implies it, unless TLS is switched off explicitly.
        EXPECT_TRUE(MongoDB::URI("mongodb://h/db?tlsCAFile=%2Fca.pem").tls);
        EXPECT_TRUE(MongoDB::URI("mongodb://h/db?sslClientCertificateKeyFile=%2Fkey.pem").tls);
        EXPECT_TRUE(MongoDB::URI("mongodb://h/db?tlsAllowInvalidCertificates=true").tls);
        EXPECT_TRUE(MongoDB::URI("mongodb://h/db?tlsInsecure=false").tls);
        EXPECT_FALSE(MongoDB::URI("mongodb://h/db?tls=false&tlsCAFile=%2Fca.pem").tls);
        EXPECT_FALSE(MongoDB::URI("mongodb://h/db?tlsInsecure=").tls);
        EXPECT_FALSE(MongoDB::URI("mongodb://h/db?appName=tls").tls);

        const MongoDB::URI without_revocation_check("mongodb://h/db?tlsDisableCertificateRevocationCheck=true");
        EXPECT_TRUE(without_revocation_check.tls);
        EXPECT_TRUE(without_revocation_check.tls_disable_certificate_revocation_check);
        EXPECT_FALSE(MongoDB::URI("mongodb://h/db?tls=true").tls_disable_certificate_revocation_check);
    }
    {
        /// The default database of the user depends on the mechanism.
        EXPECT_EQ(MongoDB::URI("mongodb://u:p@h").getAuthSource(), "admin");
        EXPECT_EQ(MongoDB::URI("mongodb://u:p@h/db").getAuthSource(), "db");
        EXPECT_EQ(MongoDB::URI("mongodb://u:p@h/db?authMechanism=plain").getAuthSource(), "db");
        EXPECT_EQ(MongoDB::URI("mongodb://u:p@h/?authMechanism=PLAIN").getAuthSource(), "$external");
        EXPECT_EQ(MongoDB::URI("mongodb://h/db?authMechanism=MONGODB-X509").getAuthSource(), "$external");
        EXPECT_EQ(MongoDB::URI("mongodb://u:p@h/db?authMechanism=scram-sha-1").auth_mechanism, "SCRAM-SHA-1");
    }
    {
        /// What this client cannot connect with is still a valid connection string.
        EXPECT_TRUE(MongoDB::URI("mongodb+srv://cluster.example.com/db").is_srv);
        EXPECT_TRUE(MongoDB::URI("mongodb+srv://cluster.example.com/db").tls);
        EXPECT_TRUE(MongoDB::URI("mongodb://%2Ftmp%2Fmongodb-27017.sock").hosts[0].isUnixSocket());
        EXPECT_EQ(MongoDB::URI("mongodb://h/db?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:test").auth_mechanism, "MONGODB-OIDC");
        /// Reserved characters other than '@' and ':' are tolerated in the password.
        EXPECT_EQ(MongoDB::URI("mongodb://usr:a?b=c&d@127.0.0.1:27017/db").password, "a?b=c&d");
    }

    for (const char * text : {
             "",
             "localhost",
             "http://localhost",
             "mongodb://",
             "mongodb://h:0",
             "mongodb://h:65536",
             "mongodb://h:port",
             "mongodb://h,,h2",
             "mongodb://[::1",
             "mongodb://u:p:q@h",
             "mongodb://u@@h",
             "mongodb://@h",
             "mongodb://h/a.b",
             "mongodb://h/db?tls",
             "mongodb://h/db?tls=maybe",
             "mongodb://h/db?connectTimeoutMS=abc",
             "mongodb://h/db?heartbeatFrequencyMS=100",
             "mongodb://h/db?replicaSet=",
             "mongodb://h/db?ssl=true&tls=false",
             "mongodb://h/db?tlsInsecure=true&tlsAllowInvalidCertificates=true",
             "mongodb://h/db?authMechanism=NONE",
             "mongodb://h/db?authMechanism=SCRAM-SHA-256",
             "mongodb://u@h/db?authMechanism=SCRAM-SHA-256",
             "mongodb://u:p@h/db?authMechanism=MONGODB-X509",
             "mongodb://u:p@h/db?authSource=",
             "mongodb://h/db?readPreference=fastest",
             "mongodb://h/db?readPreferenceTags=dc:east",
             "mongodb://h/db?maxStalenessSeconds=120",
             "mongodb://h1,h2/db?directConnection=true",
             "mongodb://h1,h2/db?loadBalanced=true",
             "mongodb://h/db?appName=%ff",
             "mongodb://h/db?appName=%4",
             "mongodb://h/db%00",
         })
        EXPECT_EQ(thrownCode([&] { MongoDB::URI uri{String(text)}; }), ErrorCodes::BAD_ARGUMENTS) << text;
}

TEST(MongoDBAuthentication, SASLPrep)
{
    /// Printable ASCII is not changed.
    EXPECT_EQ(MongoDB::saslPrep("user"), "user");
    EXPECT_EQ(MongoDB::saslPrep("USER"), "USER");
    EXPECT_EQ(MongoDB::saslPrep("pass word!"), "pass word!");

    /// The examples of RFC 4013: a soft hyphen is removed, a control character is prohibited,
    /// a right-to-left character cannot be followed by a digit.
    EXPECT_EQ(MongoDB::saslPrep("I\u00ADX"), "IX");
    EXPECT_EQ(thrownCode([] { MongoDB::saslPrep("\u0007"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(thrownCode([] { MongoDB::saslPrep("\u0627" "1"); }), ErrorCodes::BAD_ARGUMENTS);

    /// A non-ASCII space becomes a space, an unassigned code point and broken UTF-8 are rejected.
    EXPECT_EQ(MongoDB::saslPrep("a\u00A0" "b"), "a b");
    EXPECT_EQ(thrownCode([] { MongoDB::saslPrep("\u0221"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(thrownCode([] { MongoDB::saslPrep("\xff"); }), ErrorCodes::BAD_ARGUMENTS);

#if USE_ICU
    /// The examples of RFC 4013 that need the normalization.
    EXPECT_EQ(MongoDB::saslPrep("\u00AA"), "a");
    EXPECT_EQ(MongoDB::saslPrep("\u2168"), "IX");
    EXPECT_EQ(MongoDB::saslPrep("пароль"), "пароль");
#endif
}

#if USE_SSL
TEST(MongoDBAuthentication, Scram)
{
    {
        /// The example of RFC 5802.
        MongoDB::ScramClient client(MongoDB::ScramHash::SHA1, "user", "pencil", "fyko+d2lbbFgONRv9qkxdawL");
        EXPECT_EQ(client.getClientFirstMessage(), "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL");
        EXPECT_EQ(
            client.getClientFinalMessage("r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096"),
            "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts=");
        client.checkServerFinalMessage("v=rmF9pqV8S7suAoZWja4dJRkFsKQ=");
        EXPECT_EQ(thrownCode([&] { client.checkServerFinalMessage("v=rmF9pqV8S7suAoZWja4dJRkFsKq="); }), ErrorCodes::MONGODB_ERROR);
        EXPECT_EQ(thrownCode([&] { client.checkServerFinalMessage("e=other-error"); }), ErrorCodes::MONGODB_ERROR);
        /// Garbage after a right signature is not ignored.
        EXPECT_EQ(thrownCode([&] { client.checkServerFinalMessage("v=rmF9pqV8S7suAoZWja4dJRkFsKQ=!!!!"); }), ErrorCodes::MONGODB_ERROR);
    }
    {
        /// The example of RFC 7677.
        MongoDB::ScramClient client(MongoDB::ScramHash::SHA256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        EXPECT_EQ(
            client.getClientFinalMessage("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
        client.checkServerFinalMessage("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    }
    {
        /// The example of the MongoDB authentication specification: the password of SCRAM-SHA-1 is a digest.
        const String password = MongoDB::prepareScramPassword(MongoDB::ScramHash::SHA1, "user", "pencil");
        EXPECT_EQ(password, "1c33006ec1ffd90f9cadcbcc0e118200");

        MongoDB::ScramClient client(MongoDB::ScramHash::SHA1, "user", password, "fyko+d2lbbFgONRv9qkxdawL");
        EXPECT_EQ(
            client.getClientFinalMessage("r=fyko+d2lbbFgONRv9qkxdawLHo+Vgk7qvUOKUwuWLIWg4l/9SraGMHEE,s=rQ9ZY3MntBeuP3E1TDVC4w==,i=10000"),
            "c=biws,r=fyko+d2lbbFgONRv9qkxdawLHo+Vgk7qvUOKUwuWLIWg4l/9SraGMHEE,p=MC2T8BvbmWRckDw8oWl5IVghwCY=");
        client.checkServerFinalMessage("v=UMWeI25JD1yNYZRMpZ4VHvhZ9e0=");
    }
    {
        /// The separators are escaped in the name. The nonce is random.
        MongoDB::ScramClient client(MongoDB::ScramHash::SHA256, "a=b,c", "p");
        EXPECT_TRUE(client.getClientFirstMessage().starts_with("n,,n=a=3Db=2Cc,r="));
        EXPECT_NE(client.getClientFirstMessage(), MongoDB::ScramClient(MongoDB::ScramHash::SHA256, "a=b,c", "p").getClientFirstMessage());
    }

    /// A server that does not continue the nonce of the client, weakens the key derivation, or makes it endless.
    auto final_message_code = [](std::string_view server_first_message)
    {
        return thrownCode([&]
        {
            MongoDB::ScramClient client(MongoDB::ScramHash::SHA256, "user", "pencil", "nonce");
            client.getClientFinalMessage(server_first_message);
        });
    };
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2FsdA==,i=4096"), 0);
    EXPECT_EQ(final_message_code("r=other,s=c2FsdA==,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonce,s=c2FsdA==,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2FsdA==,i=1"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2FsdA==,i=4000000000"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2FsdA==!!,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2Fs=A==,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,s=c2FsdA=,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("r=nonceSERVER,i=4096"), ErrorCodes::MONGODB_ERROR);
    EXPECT_EQ(final_message_code("e=unknown-user"), ErrorCodes::MONGODB_ERROR);
}
#endif

#endif
