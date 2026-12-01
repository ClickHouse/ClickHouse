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

}
