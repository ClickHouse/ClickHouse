#include <gtest/gtest.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Common/Exception.h>

namespace DB::ErrorCodes
{
extern const int ACCESS_DENIED;
}

using namespace DB;
using Iceberg::IcebergPathResolver;

namespace
{

struct DeriveTableRootCase
{
    std::string_view name;
    String table_location;
    String queried_path;
    String metadata_file_key;
    String expected_table_root;
    IcebergPathResolver::RootRelation expected_relation;
};

void check(const DeriveTableRootCase & test_case)
{
    auto derivation = IcebergPathResolver::deriveTableRoot(
        test_case.table_location, test_case.queried_path, test_case.metadata_file_key);
    EXPECT_EQ(derivation.table_root, test_case.expected_table_root) << test_case.name;
    EXPECT_EQ(static_cast<int>(derivation.relation), static_cast<int>(test_case.expected_relation)) << test_case.name;
}

}

/// A storage path is absolute on some backends (HDFS always makes it so) while the `location` the
/// document declares carries a URI authority. The character preceding the shared tail is then part
/// of the authority rather than a path separator, so the two spellings still denote one directory.
TEST(IcebergDeriveTableRoot, AbsoluteStoragePath)
{
    check({"authority location", "hdfs://hdfs1:9000/warehouse/tbl", "/warehouse",
        "/warehouse/tbl/metadata/v2.metadata.json",
        "/warehouse/tbl", IcebergPathResolver::RootRelation::AdoptedDescendant});

    /// The tail matches only mid-component, so the two paths name different directories.
    check({"tail is not component-aligned", "hdfs://h:9000/xwarehouse/tbl", "/warehouse",
        "/warehouse/tbl/metadata/v2.metadata.json",
        "/warehouse", IcebergPathResolver::RootRelation::Unknown});
}

/// Every spelling in which a backend names one directory: what `location` carries in front of the
/// storage path is a scheme and an authority, which name a host rather than a directory.
TEST(IcebergDeriveTableRoot, LocationDiffersOnlyByAuthority)
{
    check({"hdfs", "hdfs://host:9000/tbl/UUIDDIR", "/tbl", "/tbl/UUIDDIR/metadata/v2.metadata.json",
        "/tbl/UUIDDIR", IcebergPathResolver::RootRelation::AdoptedDescendant});

    check({"abfss", "abfss://container@account.dfs.core.windows.net/tbl/UUIDDIR", "tbl",
        "tbl/UUIDDIR/metadata/v2.metadata.json",
        "tbl/UUIDDIR", IcebergPathResolver::RootRelation::AdoptedDescendant});

    check({"virtual-hosted s3", "https://mybucket.s3.amazonaws.com/tbl/UUIDDIR", "tbl",
        "tbl/UUIDDIR/metadata/v2.metadata.json",
        "tbl/UUIDDIR", IcebergPathResolver::RootRelation::AdoptedDescendant});

    check({"no scheme", "/tbl/UUIDDIR", "tbl", "tbl/UUIDDIR/metadata/v2.metadata.json",
        "tbl/UUIDDIR", IcebergPathResolver::RootRelation::AdoptedDescendant});

    check({"s3", "s3://warehouse/tbl/UUIDDIR", "tbl", "tbl/UUIDDIR/metadata/v2.metadata.json",
        "tbl/UUIDDIR", IcebergPathResolver::RootRelation::AdoptedDescendant});

    /// A Spark warehouse of many tables, queried at the warehouse instead of at one table.
    check({"spark warehouse", "s3a://spark-bucket/warehouse/db/spark_table", "warehouse",
        "warehouse/db/spark_table/metadata/v2.metadata.json",
        "warehouse/db/spark_table", IcebergPathResolver::RootRelation::AdoptedDescendant});
}

/// `location` ending with the document's own directory is a coincidence once a directory of its own
/// precedes it: the table then lives under a different prefix, and the queried path, which does
/// hold the document, stays the root that every file already resolves against.
TEST(IcebergDeriveTableRoot, LocationHasUnmatchedPathComponent)
{
    check({"stale copied location", "s3://old/backup/warehouse/db/t", "warehouse",
        "warehouse/db/t/metadata/v2.metadata.json",
        "warehouse", IcebergPathResolver::RootRelation::Unknown});

    check({"no scheme", "/backup/warehouse/db/t", "warehouse",
        "warehouse/db/t/metadata/v2.metadata.json",
        "warehouse", IcebergPathResolver::RootRelation::Unknown});

    check({"absolute storage path", "hdfs://h:9000/other/warehouse/tbl", "/warehouse",
        "/warehouse/tbl/metadata/v2.metadata.json",
        "/warehouse", IcebergPathResolver::RootRelation::Unknown});
}

TEST(IcebergDeriveTableRoot, RelativeStoragePath)
{
    check({"uri location", "s3://test/dir/t1/sub", "dir/t1", "dir/t1/sub/metadata/v2.metadata.json",
        "dir/t1/sub", IcebergPathResolver::RootRelation::AdoptedDescendant});

    check({"absolute location", "/dir/t1/sub", "dir/t1", "dir/t1/sub/metadata/v2.metadata.json",
        "dir/t1/sub", IcebergPathResolver::RootRelation::AdoptedDescendant});

    /// `location` names the queried path itself, so it contradicts the document's position and
    /// neither source can be trusted over the other.
    check({"location shallower than the document", "/dir/t4", "dir/t4",
        "dir/t4/archive/metadata/v2.metadata.json",
        "dir/t4", IcebergPathResolver::RootRelation::Unknown});

    check({"document at the queried path", "/dir/t3/sub", "dir/t3", "dir/t3/metadata/v2.metadata.json",
        "dir/t3", IcebergPathResolver::RootRelation::Same});

    check({"no location", "", "dir/t1", "dir/t1/sub/metadata/v2.metadata.json",
        "dir/t1", IcebergPathResolver::RootRelation::Unknown});
}

/// The storage root is not a table root: comparing the two empty tails would otherwise agree.
TEST(IcebergDeriveTableRoot, EmptyTailIsNotARoot)
{
    check({"storage root", "", "", "//metadata/v2.metadata.json",
        "", IcebergPathResolver::RootRelation::Unknown});
}

TEST(IcebergPathResolver, StorageIdentity)
{
    auto identity = [](const IcebergPathResolver & resolver, const String & path)
    { return resolver.storageIdentity(Iceberg::IcebergPathFromMetadata::deserialize(path)); };

    IcebergPathResolver s3("s3://bucket/tbl", "tbl", {.type_name = "s3", .namespace_name = "bucket", .allow_foreign_namespaces = true});
    EXPECT_EQ(identity(s3, "s3://bucket/tbl/data/x.parquet"), "bucket/tbl/data/x.parquet");
    EXPECT_EQ(identity(s3, "s3a://bucket/tbl/data/x.parquet"), "bucket/tbl/data/x.parquet");
    EXPECT_EQ(identity(s3, "s3://other/tbl/x.parquet"), "other/tbl/x.parquet");
    EXPECT_EQ(identity(s3, "s3a://other/tbl/x.parquet"), "other/tbl/x.parquet");

    IcebergPathResolver azure("abfss://c@a.dfs.core.windows.net", "", {.type_name = "azure", .namespace_name = "c", .allow_foreign_namespaces = false});
    EXPECT_EQ(identity(azure, "abfss://c@a.dfs.core.windows.net/foo://bar/x"), "c/foo://bar/x");

    IcebergPathResolver local("/w/t", "/w/t", {.type_name = "local", .namespace_name = "", .allow_foreign_namespaces = false});
    for (const auto * path : {"/w/t/metadata/s.avro", "file:///w/t/metadata/s.avro", "/w/t/metadata//s.avro", "/w/t/./metadata/s.avro"})
        EXPECT_EQ(identity(local, path), "/w/t/metadata/s.avro") << path;

    IcebergPathResolver hdfs("hdfs://h:9000/w/t", "/w/t", {.type_name = "hdfs", .namespace_name = "h:9000", .allow_foreign_namespaces = false});
    for (const auto * path : {"hdfs://h:9000/w/t/data/x.parquet", "hdfs://h:9000/w/t/data//x.parquet", "hdfs://h:9000/w/t/./data/x.parquet"})
        EXPECT_EQ(identity(hdfs, path), "/w/t/data/x.parquet") << path;
}

/// A call allowed by a source grant with a filter checks the grant for each resolved path.
TEST(IcebergPathResolver, ChecksAccessToResolvedPaths)
{
    std::vector<std::pair<String, bool>> checked;
    auto with_check = [&](Iceberg::BlobStorageDescription storage)
    {
        storage.check_access = [&](const String & path, bool is_uri)
        {
            checked.emplace_back(path, is_uri);
            if (path.contains("secret"))
                throw Exception(ErrorCodes::ACCESS_DENIED, "denied");
        };
        return storage;
    };
    auto resolve = [](const IcebergPathResolver & resolver, const String & path)
    { return resolver.resolve(Iceberg::IcebergPathFromMetadata::deserialize(path)); };
    auto expect_access_denied = [&](const IcebergPathResolver & resolver, const String & path)
    {
        try
        {
            std::ignore = resolve(resolver, path);
            ADD_FAILURE() << path << " is resolved";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::ACCESS_DENIED) << path;
        }
    };

    IcebergPathResolver s3("s3://bucket/dir/t", "dir/t", with_check({.type_name = "s3", .namespace_name = "bucket", .allow_foreign_namespaces = true}));
    EXPECT_EQ(resolve(s3, "s3://bucket/dir/t/data/a.parquet"), "dir/t/data/a.parquet");
    EXPECT_EQ(resolve(s3, "s3://bucket/other/a.parquet"), "other/a.parquet");
    EXPECT_EQ(resolve(s3, "s3://other/dir/t/data/a.parquet"), "s3://other/dir/t/data/a.parquet");
    expect_access_denied(s3, "s3://bucket/secret/a.parquet");
    expect_access_denied(s3, "s3://secret/a.parquet");
    s3.checkAccess("dir/t/metadata/v1.metadata.json");

    IcebergPathResolver local("/ufp/t", "/ufp/t", with_check({.type_name = "local", .namespace_name = "", .allow_foreign_namespaces = false}));
    EXPECT_EQ(resolve(local, "/ufp/t/data/a"), "/ufp/t/data/a");
    expect_access_denied(local, "/ufp/secret/a");

    const std::vector<std::pair<String, bool>> expected = {
        {"dir/t/data/a.parquet", false},
        {"other/a.parquet", false},
        {"s3://other/dir/t/data/a.parquet", true},
        {"secret/a.parquet", false},
        {"s3://secret/a.parquet", true},
        {"dir/t/metadata/v1.metadata.json", false},
        {"/ufp/t/data/a", false},
        {"/ufp/secret/a", false},
    };
    EXPECT_EQ(checked, expected);

    IcebergPathResolver unchecked("s3://bucket/dir/t", "dir/t", {.type_name = "s3", .namespace_name = "bucket", .allow_foreign_namespaces = true});
    EXPECT_EQ(resolve(unchecked, "s3://secret/a.parquet"), "s3://secret/a.parquet");
}
