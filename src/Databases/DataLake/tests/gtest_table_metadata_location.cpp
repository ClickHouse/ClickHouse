#include <Databases/DataLake/ICatalog.h>
#include <gtest/gtest.h>

namespace DataLake::Test
{

/// A REST catalog can return `s3.endpoint` in the LoadTableResponse config (e.g. for S3-compatible storage).
/// The metadata location must still be made relative to the table location; otherwise the table path
/// is prepended to an absolute path and the key is doubled ("path/bucket/path/metadata/...").

TEST(TableMetadataLocation, S3WithoutEndpoint)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/wh/analytics/events");

    EXPECT_EQ(
        metadata.getMetadataLocation("s3://lake/wh/analytics/events/metadata/00001-abc.metadata.json"),
        "metadata/00001-abc.metadata.json");
}

TEST(TableMetadataLocation, S3WithEndpointFromCatalog)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/wh/analytics/events");
    metadata.setEndpoint("http://localstack:4566");

    EXPECT_EQ(metadata.getLocation(), "http://localstack:4566/lake/wh/analytics/events/");
    EXPECT_EQ(
        metadata.getMetadataLocation("s3://lake/wh/analytics/events/metadata/00001-abc.metadata.json"),
        "metadata/00001-abc.metadata.json");
}

TEST(TableMetadataLocation, S3WithEndpointWithTrailingSlash)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/wh/analytics/events");
    metadata.setEndpoint("http://localstack:4566/");

    EXPECT_EQ(
        metadata.getMetadataLocation("s3://lake/wh/analytics/events/metadata/00001-abc.metadata.json"),
        "metadata/00001-abc.metadata.json");
}

TEST(TableMetadataLocation, S3WithEndpointMetadataOutsideTable)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/wh/analytics/events");
    metadata.setEndpoint("http://localstack:4566");

    /// A metadata file outside the table location is left as is (without the scheme).
    EXPECT_EQ(
        metadata.getMetadataLocation("s3://lake/elsewhere/metadata/00001-abc.metadata.json"),
        "lake/elsewhere/metadata/00001-abc.metadata.json");
}

/// The endpoint can already name the bucket. `getLocation` then does not add the bucket again, so the metadata
/// location must not be compared with the location built from the endpoint.
TEST(TableMetadataLocation, S3WithEndpointIncludingBucket)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/warehouse/t");
    metadata.setEndpoint("http://minio:9000/lake");

    EXPECT_EQ(metadata.getLocation(), "http://minio:9000/lake/warehouse/t/");
    EXPECT_EQ(metadata.getMetadataLocation("s3://lake/warehouse/t/metadata/v1.metadata.json"), "metadata/v1.metadata.json");
}

TEST(TableMetadataLocation, S3WithEndpointIncludingBucketWithTrailingSlash)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/warehouse/t");
    metadata.setEndpoint("http://minio:9000/lake/");

    EXPECT_EQ(metadata.getMetadataLocation("s3://lake/warehouse/t/metadata/v1.metadata.json"), "metadata/v1.metadata.json");
}

TEST(TableMetadataLocation, S3WithVirtualHostedEndpoint)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("s3://lake/warehouse/t");
    metadata.setEndpoint("http://lake.minio:9000");

    EXPECT_EQ(metadata.getMetadataLocation("s3://lake/warehouse/t/metadata/v1.metadata.json"), "metadata/v1.metadata.json");
}

TEST(TableMetadataLocation, HDFSWithWarehouseEndpoint)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("hdfs://namenode:9000/warehouse/ns/t");
    metadata.setEndpoint("hdfs://namenode:9000/warehouse");

    EXPECT_EQ(metadata.getLocation(), "hdfs://namenode:9000/warehouse/ns/t/");
    EXPECT_EQ(metadata.getLocationWithEndpoint("hdfs://other:8020/warehouse/"), "hdfs://other:8020/warehouse/ns/t/");
    EXPECT_EQ(metadata.getLocationWithEndpoint("hdfs://other:8020"), "hdfs://other:8020/warehouse/ns/t/");
    EXPECT_EQ(metadata.getLocationWithEndpoint("hdfs://other:8020/warehouse/ns/t"), "hdfs://other:8020/warehouse/ns/t/");
}

TEST(TableMetadataLocation, HDFSOnlyMatchesWholePathSegments)
{
    TableMetadata metadata;
    metadata.withLocation();
    metadata.setLocation("hdfs://namenode:9000/warehouse2/ns/t");

    EXPECT_EQ(metadata.getLocationWithEndpoint("hdfs://other:8020/warehouse"), "hdfs://other:8020/warehouse/warehouse2/ns/t/");
}

}
