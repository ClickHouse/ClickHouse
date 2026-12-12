#include <gtest/gtest.h>

#include <Core/MySQL/MySQLGTIDSet.h>
#include <Common/Exception.h>

using namespace DB;
using namespace DB::MySQLReplication;

namespace
{

const char * uuid1 = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
const char * uuid2 = "5d0a2e1c-cd8b-11f0-9f0c-0242ac110004";

GTID makeGTID(const char * uuid, UInt64 number, const String & tag = {})
{
    GTID gtid;
    gtid.source.uuid = parseServerUUID(uuid);
    gtid.source.tag = tag;
    gtid.number = number;
    return gtid;
}

}

TEST(MySQLGTIDSet, ParseAndFormat)
{
    EXPECT_TRUE(GTIDSet::parse("").empty());
    EXPECT_EQ(GTIDSet::parse(String(uuid1) + ":1-5").toString(), String(uuid1) + ":1-5");
    EXPECT_EQ(GTIDSet::parse(String(uuid1) + ":7").toString(), String(uuid1) + ":7");

    /// MySQL puts a line feed after a comma; the intervals are merged and sorted.
    EXPECT_EQ(
        GTIDSet::parse(String(uuid2) + ":10-20:1-5:6-9,\n" + uuid1 + ":3:1:2:10").toString(),
        String(uuid1) + ":1-3:10," + uuid2 + ":1-20");

    /// The case of the UUID does not matter.
    EXPECT_EQ(GTIDSet::parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:1"), GTIDSet::parse(String(uuid1) + ":1"));

    /// The tags of MySQL 8.3: a tag applies to the intervals which follow it.
    const GTIDSet tagged = GTIDSet::parse(String(uuid1) + ":1-5:Domain_1:1-3:7,\n" + uuid2 + ":tag:4");
    EXPECT_EQ(tagged.toString(), String(uuid1) + ":1-5:domain_1:1-3:7," + uuid2 + ":tag:4");
    EXPECT_TRUE(tagged.contains(makeGTID(uuid1, 7, "domain_1")));
    EXPECT_FALSE(tagged.contains(makeGTID(uuid1, 7)));

    EXPECT_THROW(GTIDSet::parse("not a set"), Exception);
    EXPECT_THROW(GTIDSet::parse(uuid1), Exception);
    EXPECT_THROW(GTIDSet::parse(String(uuid1) + ":0"), Exception);
    EXPECT_THROW(GTIDSet::parse(String(uuid1) + ":1-x"), Exception);
}

TEST(MySQLGTIDSet, AddInAnyOrder)
{
    /// The transactions are committed out of order when `binlog_order_commits` is off,
    /// and a replica with several applier threads leaves gaps which are filled later.
    GTIDSet set;
    for (UInt64 number : {5, 3, 4, 10, 1, 8, 9, 2, 7})
        set.add(makeGTID(uuid1, number));
    EXPECT_EQ(set.toString(), String(uuid1) + ":1-5:7-10");
    EXPECT_EQ(set.size(), 9);

    set.add(makeGTID(uuid1, 6));
    EXPECT_EQ(set.toString(), String(uuid1) + ":1-10");

    /// The same transaction twice.
    set.add(makeGTID(uuid1, 6));
    EXPECT_EQ(set.toString(), String(uuid1) + ":1-10");

    /// Many transactions in the reverse order make one interval, not many.
    GTIDSet reversed;
    for (UInt64 number = 100000; number >= 1; --number)
        reversed.add(makeGTID(uuid2, number));
    EXPECT_EQ(reversed.toString(), String(uuid2) + ":1-100000");
    EXPECT_EQ(reversed.getIntervals().begin()->second.size(), 1);

    EXPECT_THROW(set.add(makeGTID(uuid1, 0)), Exception);
}

TEST(MySQLGTIDSet, ContainsAndSubtract)
{
    const GTIDSet set = GTIDSet::parse(String(uuid1) + ":1-5:7-10," + uuid2 + ":100-200");

    EXPECT_TRUE(set.contains(makeGTID(uuid1, 1)));
    EXPECT_TRUE(set.contains(makeGTID(uuid1, 5)));
    EXPECT_FALSE(set.contains(makeGTID(uuid1, 6)));
    EXPECT_TRUE(set.contains(makeGTID(uuid1, 10)));
    EXPECT_FALSE(set.contains(makeGTID(uuid1, 11)));
    EXPECT_FALSE(set.contains(makeGTID(uuid2, 99)));

    EXPECT_TRUE(set.contains(GTIDSet()));
    EXPECT_TRUE(set.contains(set));
    EXPECT_TRUE(set.contains(GTIDSet::parse(String(uuid1) + ":2-4:8," + uuid2 + ":150")));
    EXPECT_FALSE(set.contains(GTIDSet::parse(String(uuid1) + ":5-7")));
    EXPECT_FALSE(set.contains(GTIDSet::parse(String(uuid2) + ":100-201")));
    EXPECT_FALSE(set.contains(GTIDSet::parse("00000000-0000-0000-0000-000000000001:1")));

    GTIDSet difference = set;
    difference.subtract(GTIDSet::parse(String(uuid1) + ":3-8," + uuid2 + ":100-200"));
    EXPECT_EQ(difference.toString(), String(uuid1) + ":1-2:9-10");

    GTIDSet sum = difference;
    sum.add(GTIDSet::parse(String(uuid1) + ":3-8"));
    EXPECT_EQ(sum.toString(), String(uuid1) + ":1-10");

    sum.remove(makeGTID(uuid1, 4));
    EXPECT_EQ(sum.toString(), String(uuid1) + ":1-3:5-10");
}

TEST(MySQLGTIDSet, BinaryForm)
{
    for (const String & text : {
        String(),
        String(uuid1) + ":1-5",
        String(uuid1) + ":1-5:7-10," + uuid2 + ":100-200",
        String(uuid1) + ":1-5:tag_a:1-3:9," + uuid2 + ":other_tag:4"})
    {
        const GTIDSet set = GTIDSet::parse(text);
        EXPECT_EQ(GTIDSet::decode(set.encode()), set) << text;
    }

    /// A tag is in lower case, also when it is read from the binary form.
    {
        const GTIDSet set = GTIDSet::parse(String(uuid1) + ":domain_1:1-3");
        String encoded = set.encode();
        const size_t tag_position = encoded.find("domain_1");
        ASSERT_NE(tag_position, String::npos);
        encoded[tag_position] = 'D';
        const GTIDSet decoded = GTIDSet::decode(encoded);
        EXPECT_EQ(decoded, set);
        EXPECT_TRUE(decoded.contains(makeGTID(uuid1, 2, "domain_1")));
    }

    /// A set without tags is written in the format which all the versions understand:
    /// the number of the sources, then for a source its UUID, the number of the intervals and the intervals.
    const String encoded = GTIDSet::parse(String(uuid1) + ":1-5").encode();
    EXPECT_EQ(encoded.size(), 8 + 16 + 8 + 16);
    EXPECT_EQ(encoded[0], 1);
    EXPECT_EQ(static_cast<UInt8>(encoded[8]), 0x3e);
    EXPECT_EQ(encoded[32], 1);
    /// The end of an interval is not in it.
    EXPECT_EQ(encoded[40], 6);

    EXPECT_THROW(GTIDSet::decode(encoded.substr(0, 20)), Exception);
}
