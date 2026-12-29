#include "config.h"

#if USE_PARQUET

#include <Databases/DataLake/UnityCatalogUtils.h>
#include <Common/Exception.h>
#include <Poco/JSON/Parser.h>
#include <gtest/gtest.h>

namespace DataLake::Test
{

static Poco::JSON::Object::Ptr parseJSON(const std::string & json)
{
    Poco::JSON::Parser parser;
    return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
}

TEST(UnityCatalogManagedCommits, SortsCommitsAscending)
{
    /// The Unity Delta-Tables API returns unpublished commits newest first.
    const auto result = parseDeltaCatalogCommits(parseJSON(R"({
        "metadata": {},
        "latest-table-version": 7,
        "commits": [
            {"version": 7, "timestamp": 3, "file-name": "00000000000000000007.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 30, "file-modification-timestamp": 1700000000003},
            {"version": 6, "timestamp": 2, "file-name": "00000000000000000006.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 20, "file-modification-timestamp": 1700000000002},
            {"version": 5, "timestamp": 1, "file-name": "00000000000000000005.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 10, "file-modification-timestamp": 1700000000001}
        ]
    })"), "c.s.t");

    EXPECT_EQ(result.max_catalog_version, 7u);
    ASSERT_EQ(result.commits.size(), 3u);
    EXPECT_EQ(result.commits[0].version, 5u);
    EXPECT_EQ(result.commits[0].file_name, "00000000000000000005.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json");
    EXPECT_EQ(result.commits[0].file_size, 10u);
    EXPECT_EQ(result.commits[0].file_modification_timestamp, 1700000000001);
    EXPECT_EQ(result.commits[2].version, 7u);
}

TEST(UnityCatalogManagedCommits, AllCommitsPublished)
{
    /// Every commit is already published to `_delta_log`: no log tail, only the version bound.
    const auto result = parseDeltaCatalogCommits(parseJSON(R"({"latest-table-version": 12, "commits": []})"), "c.s.t");
    EXPECT_EQ(result.max_catalog_version, 12u);
    EXPECT_TRUE(result.commits.empty());

    const auto without_commits = parseDeltaCatalogCommits(parseJSON(R"({"latest-table-version": 0})"), "c.s.t");
    EXPECT_EQ(without_commits.max_catalog_version, 0u);
    EXPECT_TRUE(without_commits.commits.empty());
}

TEST(UnityCatalogManagedCommits, RejectsNonContiguousCommits)
{
    EXPECT_THROW(parseDeltaCatalogCommits(parseJSON(R"({
        "latest-table-version": 7,
        "commits": [
            {"version": 7, "timestamp": 0, "file-name": "00000000000000000007.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 1, "file-modification-timestamp": 0},
            {"version": 5, "timestamp": 0, "file-name": "00000000000000000005.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 1, "file-modification-timestamp": 0}
        ]
    })"), "c.s.t"), DB::Exception);
}

TEST(UnityCatalogManagedCommits, RejectsCommitNewerThanCatalogVersion)
{
    EXPECT_THROW(parseDeltaCatalogCommits(parseJSON(R"({
        "latest-table-version": 4,
        "commits": [{"version": 5, "timestamp": 0, "file-name": "00000000000000000005.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json", "file-size": 1, "file-modification-timestamp": 0}]
    })"), "c.s.t"), DB::Exception);
}

TEST(UnityCatalogManagedCommits, RejectsInvalidFileNames)
{
    /// A file name becomes a path under `_delta_log/_staged_commits`, so it must not leave that directory.
    for (const std::string file_name : {
             "../../../../private/_delta_log/00000000000000000001.json",
             "00000000000000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json/../../x",
             "00000000000000000001.3a0d65cd/4056/49b8/937b/95f9e3ee90e5.json",
             "00000000000000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e..json",
             "00000000000000000002.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
             "1.json",
             ""})
    {
        const std::string json = R"({"latest-table-version": 1, "commits": [{"version": 1, "timestamp": 0, "file-name": ")"
            + file_name + R"(", "file-size": 1, "file-modification-timestamp": 0}]})";
        EXPECT_THROW(parseDeltaCatalogCommits(parseJSON(json), "c.s.t"), DB::Exception) << file_name;
    }
}

TEST(UnityCatalogManagedCommits, RequiresLatestTableVersion)
{
    EXPECT_THROW(parseDeltaCatalogCommits(parseJSON(R"({"commits": []})"), "c.s.t"), DB::Exception);
    EXPECT_THROW(parseDeltaCatalogCommits(parseJSON(R"({"latest-table-version": -1})"), "c.s.t"), DB::Exception);
}

}

#endif
