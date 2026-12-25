#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(MergeTreeDataPartTTLInfos, NoTTLBoundsAndNoTimes)
{
    MergeTreeDataPartTTLInfos infos;
    EXPECT_FALSE(infos.hasAnyTTLBounds());
    EXPECT_FALSE(infos.needWriteTTLFile());
}

TEST(MergeTreeDataPartTTLInfos, TTLBoundsNeedFile)
{
    MergeTreeDataPartTTLInfos infos;
    infos.part_min_ttl = 100;
    EXPECT_TRUE(infos.hasAnyTTLBounds());
    EXPECT_TRUE(infos.needWriteTTLFile());

    MergeTreeDataPartTTLInfos moves_only;
    moves_only.moves_ttl["d"].update(100);
    EXPECT_TRUE(moves_only.hasAnyTTLBounds());
    EXPECT_TRUE(moves_only.needWriteTTLFile());
}

TEST(MergeTreeDataPartTTLInfos, OnlyAppliedTimesNeedFile)
{
    /// A part left empty by a TTL rewrite has no TTL bounds, but must keep the times when the TTL was applied.
    for (const bool recompression : {false, true})
    {
        MergeTreeDataPartTTLInfos infos;
        (recompression ? infos.recompression_ttl_applied_at : infos.delete_ttl_applied_at) = 1'800'000'000;
        EXPECT_FALSE(infos.hasAnyTTLBounds());
        EXPECT_TRUE(infos.needWriteTTLFile());
    }
}

TEST(MergeTreeDataPartTTLInfos, OnlyAppliedTimesRoundTrip)
{
    MergeTreeDataPartTTLInfos infos;
    infos.delete_ttl_applied_at = 1'800'000'000;
    infos.recompression_ttl_applied_at = 1'800'000'100;

    WriteBufferFromOwnString out;
    infos.write(out);
    out.finalize();
    EXPECT_EQ(out.str(), "ttl format version: 1\n{\"delete_ttl_applied_at\":1800000000,\"recompression_ttl_applied_at\":1800000100}");

    ReadBufferFromString in(out.str());
    assertString("ttl format version: 1\n", in);
    MergeTreeDataPartTTLInfos read_infos;
    read_infos.read(in);
    EXPECT_FALSE(read_infos.hasAnyTTLBounds());
    EXPECT_EQ(read_infos.delete_ttl_applied_at, infos.delete_ttl_applied_at);
    EXPECT_EQ(read_infos.recompression_ttl_applied_at, infos.recompression_ttl_applied_at);
}
