#include <gtest/gtest.h>

#include <Core/ProtocolDefines.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/StorageID.h>
#include <QueryPipeline/UnavailableShardTracker.h>
#include <Common/Exception.h>
#include <Common/SensitiveDataMasker.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int UNKNOWN_TABLE;
}

namespace
{

Exception missing(const String & database, const String & table, bool in_current_database = false)
{
    Exception e(ErrorCodes::UNKNOWN_TABLE, "Unknown table");
    e.setMissingTable(database, table, in_current_database);
    return e;
}

String serialize(const Exception & e, UInt64 client_revision)
{
    WriteBufferFromOwnString out;
    writeException(e, out, /*with_stack_trace=*/ false, client_revision, "current");
    return out.str();
}

Exception send(const Exception & e)
{
    ReadBufferFromOwnString in(serialize(e, DBMS_TCP_PROTOCOL_VERSION));
    auto received = readException(in, "", /*remote_exception=*/ true);
    EXPECT_TRUE(in.eof());
    return received;
}

}

TEST(IsTableMissingOnShard, Names)
{
    EXPECT_TRUE(isTableMissingOnShard(send(missing("db", "t")), {"db", "t"}));
    EXPECT_TRUE(isTableMissingOnShard(send(missing("db", "")), {"db", "t"}));
    EXPECT_FALSE(isTableMissingOnShard(send(missing("db", "t2")), {"db", "t"}));
    EXPECT_FALSE(isTableMissingOnShard(send(missing("db2", "t")), {"db", "t"}));

    EXPECT_TRUE(isTableMissingOnShard(send(missing("current", "t")), {"", "t"}));
    EXPECT_TRUE(isTableMissingOnShard(send(missing("current", "")), {"", "t"}));
    EXPECT_FALSE(isTableMissingOnShard(send(missing("db", "t")), {"", "t"}));
}

TEST(IsTableMissingOnShard, NotSent)
{
    const auto plain = serialize(Exception(ErrorCodes::UNKNOWN_TABLE, "Unknown table"), DBMS_TCP_PROTOCOL_VERSION);

    EXPECT_EQ(serialize(missing("db", "t"), DBMS_MIN_REVISION_WITH_MISSING_TABLE_IN_EXCEPTION - 1), plain);
    EXPECT_EQ(serialize(missing("db", "t", /*in_current_database=*/ true), DBMS_TCP_PROTOCOL_VERSION), plain);

    /// It is missing on a third server, or on this one.
    EXPECT_FALSE(isTableMissingOnShard(send(send(missing("db", "t"))), {"db", "t"}));
    EXPECT_FALSE(isTableMissingOnShard(missing("db", "t"), {"db", "t"}));
}

TEST(IsTableMissingOnShard, Masked)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration();
    auto masker = std::make_unique<SensitiveDataMasker>(*config, "");
    masker->addMaskingRule("name", "secret", "[hidden]", /*throw_on_match=*/ false);
    masker->addMaskingRule("full name", R"(db\.t\b)", "[hidden]", /*throw_on_match=*/ false);
    SensitiveDataMasker::setInstance(std::move(masker));

    EXPECT_FALSE(missing("secret", "").getMissingTable());
    EXPECT_FALSE(missing("db", "secret").getMissingTable());
    EXPECT_FALSE(missing("db", "t").getMissingTable());
    EXPECT_TRUE(missing("db", "t2").getMissingTable());

    EXPECT_FALSE(missing("url_db", "https://user:password@host/file").getMissingTable());
    EXPECT_TRUE(missing("url_db", "https://host/file").getMissingTable());

    SensitiveDataMasker::setInstance(std::make_unique<SensitiveDataMasker>(*config, ""));
}
