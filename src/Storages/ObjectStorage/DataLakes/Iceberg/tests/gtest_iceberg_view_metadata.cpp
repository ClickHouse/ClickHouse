#include "config.h"

#if USE_AVRO

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergViewMetadata.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace
{

using DB::Iceberg::ViewMetadata;
using DB::Iceberg::ViewSQLRepresentation;
using DB::Iceberg::ViewUnknownRepresentation;

/// View metadata as Spark writes it to a REST catalog, with one more version that has a `clickhouse` representation.
constexpr auto metadata_json = R"json({
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/ns/v",
  "current-version-id": 2,
  "properties": {"comment": "daily totals"},
  "schemas": [
    {"type": "struct", "schema-id": 0, "fields": [
      {"id": 1, "name": "day", "required": false, "type": "date"},
      {"id": 2, "name": "total", "required": false, "type": "long"}]},
    {"type": "struct", "schema-id": 1, "fields": [
      {"id": 1, "name": "day", "required": false, "type": "date"},
      {"id": 2, "name": "total", "required": true, "type": "decimal(18, 2)"},
      {"id": 3, "name": "tags", "required": false,
       "type": {"type": "list", "element-id": 4, "element-required": true, "element": "string"}}]}
  ],
  "versions": [
    {"version-id": 1, "schema-id": 0, "timestamp-ms": 1765000000000,
     "summary": {"engine-name": "spark", "engine-version": "3.5.3"},
     "representations": [{"type": "sql", "sql": "SELECT day, sum(x) AS total FROM t GROUP BY day", "dialect": "spark"}],
     "default-catalog": "rest", "default-namespace": ["ns"]},
    {"version-id": 2, "schema-id": 1, "timestamp-ms": 1765000100000,
     "summary": {"engine-name": "spark"},
     "representations": [
       {"type": "sql", "sql": "SELECT day, sum(x) AS total, tags FROM t GROUP BY day, tags", "dialect": "Spark"},
       {"type": "SQL", "sql": "SELECT day, sum(x) AS total, tags FROM t GROUP BY ALL", "dialect": "clickhouse"},
       {"type": "Substrait", "plan": "AAAA"}],
     "default-namespace": ["ns", "sub"]}
  ],
  "version-log": [
    {"timestamp-ms": 1765000000000, "version-id": 1},
    {"timestamp-ms": 1765000100000, "version-id": 2}
  ]
})json";

Poco::JSON::Object::Ptr parseJSON(const std::string & json)
{
    Poco::JSON::Parser parser;
    return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
}

Poco::JSON::Object::Ptr baseMetadata()
{
    return parseJSON(metadata_json);
}

Poco::JSON::Object::Ptr version(const Poco::JSON::Object::Ptr & metadata, unsigned i)
{
    return metadata->getArray("versions")->getObject(i);
}

Poco::JSON::Object::Ptr schema(const Poco::JSON::Object::Ptr & metadata, unsigned i)
{
    return metadata->getArray("schemas")->getObject(i);
}

/// Expects `parse` to throw `ICEBERG_SPECIFICATION_VIOLATION` with a message that contains `message`.
void expectViolation(const Poco::JSON::Object::Ptr & metadata, const std::string & message)
{
    try
    {
        (void)ViewMetadata::parse(metadata);
        FAIL() << "Expected an exception with '" << message << "'";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION) << e.message();
        EXPECT_NE(e.message().find(message), std::string::npos) << e.message();
    }
}

}

TEST(IcebergViewMetadata, Parse)
{
    const auto metadata = ViewMetadata::parse(std::string_view(metadata_json));

    EXPECT_EQ(metadata.format_version, 1);
    EXPECT_EQ(metadata.view_uuid, "fa6506c3-7681-40c8-86dc-e36561f83385");
    EXPECT_EQ(metadata.location, "s3://bucket/warehouse/ns/v");
    EXPECT_EQ(metadata.properties, (std::map<std::string, std::string>{{"comment", "daily totals"}}));
    ASSERT_EQ(metadata.schemas.size(), 2);
    ASSERT_EQ(metadata.versions.size(), 2);
    ASSERT_EQ(metadata.version_log.size(), 2);
    EXPECT_EQ(metadata.version_log[1].version_id, 2);
    EXPECT_EQ(metadata.version_log[1].timestamp_ms, 1765000100000);

    const auto & first = metadata.getVersion(1);
    EXPECT_EQ(first.schema_id, 0);
    EXPECT_EQ(first.timestamp_ms, 1765000000000);
    EXPECT_EQ(first.summary.at("engine-version"), "3.5.3");
    EXPECT_EQ(first.default_catalog, "rest");
    EXPECT_EQ(first.default_namespace, std::vector<std::string>{"ns"});

    const auto & current = metadata.getCurrentVersion();
    EXPECT_EQ(current.version_id, 2);
    EXPECT_EQ(current.schema_id, 1);
    EXPECT_FALSE(current.default_catalog.has_value());
    EXPECT_EQ(current.default_namespace, (std::vector<std::string>{"ns", "sub"}));
    ASSERT_EQ(current.representations.size(), 3);
    EXPECT_EQ(std::get<ViewUnknownRepresentation>(current.representations[2]).type, "substrait");
    EXPECT_EQ(current.getSQLDialects(), (std::vector<std::string>{"Spark", "clickhouse"}));
}

TEST(IcebergViewMetadata, FindSQLRepresentation)
{
    const auto metadata = ViewMetadata::parse(baseMetadata());
    const auto & current = metadata.getCurrentVersion();

    EXPECT_EQ(current.findSQLRepresentation({"trino"}), nullptr);
    EXPECT_EQ(current.findSQLRepresentation({}), nullptr);

    const auto * clickhouse = current.findSQLRepresentation({"ClickHouse"});
    ASSERT_NE(clickhouse, nullptr);
    EXPECT_EQ(clickhouse->dialect, "clickhouse");
    EXPECT_EQ(clickhouse->sql, "SELECT day, sum(x) AS total, tags FROM t GROUP BY ALL");

    /// The order of the requested dialects decides, not the order of the metadata.
    EXPECT_EQ(current.findSQLRepresentation({"trino", "spark", "clickhouse"})->dialect, "Spark");
    EXPECT_EQ(current.findSQLRepresentation({"clickhouse", "spark"})->dialect, "clickhouse");
}

TEST(IcebergViewMetadata, ClickHouseSchema)
{
    const auto metadata = ViewMetadata::parse(baseMetadata());
    EXPECT_EQ(
        metadata.getClickHouseSchema(1, /*allow_geo_types=*/ false, "UTC").toNamesAndTypesDescription(),
        "`day` Nullable(Date32), `total` Decimal(18, 2), `tags` Array(String)");
    EXPECT_EQ(
        metadata.getClickHouseSchema(0, false, "UTC").toNamesAndTypesDescription(),
        "`day` Nullable(Date32), `total` Nullable(Int64)");
}

TEST(IcebergViewMetadata, OptionalFields)
{
    auto json = baseMetadata();
    json->remove("properties");
    version(json, 0)->set("default-catalog", Poco::Dynamic::Var());
    version(json, 0)->set("default-namespace", Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    /// The history may name versions that were removed.
    auto entry = Poco::JSON::Object::Ptr(new Poco::JSON::Object);
    entry->set("timestamp-ms", 1);
    entry->set("version-id", 100);
    json->getArray("version-log")->add(entry);

    const auto metadata = ViewMetadata::parse(json);
    EXPECT_TRUE(metadata.properties.empty());
    EXPECT_FALSE(metadata.getVersion(1).default_catalog.has_value());
    EXPECT_TRUE(metadata.getVersion(1).default_namespace.empty());
    EXPECT_EQ(metadata.version_log.size(), 3);
}

TEST(IcebergViewMetadata, Lookups)
{
    const auto metadata = ViewMetadata::parse(baseMetadata());
    EXPECT_THROW((void)metadata.getVersion(3), DB::Exception);
    EXPECT_THROW((void)metadata.getSchema(7), DB::Exception);
}

TEST(IcebergViewMetadata, InvalidTopLevel)
{
    {
        auto json = baseMetadata();
        json->set("format-version", 2);
        expectViolation(json, "unsupported view format version 2");
    }
    for (const char * key : {"view-uuid", "location", "current-version-id", "schemas", "versions", "version-log", "format-version"})
    {
        auto json = baseMetadata();
        json->remove(key);
        expectViolation(json, fmt::format("'{}' is missing", key));
    }
    {
        auto json = baseMetadata();
        json->set("current-version-id", "2");
        expectViolation(json, "must be an integer");
    }
    {
        auto json = baseMetadata();
        json->set("current-version-id", Int64(1) << 40);
        expectViolation(json, "out of range");
    }
    {
        auto json = baseMetadata();
        json->set("versions", "none");
        expectViolation(json, "must be an array");
    }
    {
        auto json = baseMetadata();
        json->set("current-version-id", 3);
        expectViolation(json, "current version 3 is not among the versions");
    }
    {
        auto json = baseMetadata();
        auto properties = Poco::JSON::Object::Ptr(new Poco::JSON::Object);
        properties->set("n", 1);
        json->set("properties", properties);
        expectViolation(json, "'properties.n' in the view metadata must be a string");
    }
    EXPECT_THROW((void)ViewMetadata::parse(std::string_view("[1, 2]")), DB::Exception);
}

TEST(IcebergViewMetadata, InvalidVersion)
{
    {
        auto json = baseMetadata();
        version(json, 1)->set("version-id", 1);
        expectViolation(json, "duplicate version id 1");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->set("schema-id", 5);
        expectViolation(json, "schema 5 of view version 2 is not among the schemas");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->remove("summary");
        expectViolation(json, "'summary' is missing in view version 2");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->remove("default-namespace");
        expectViolation(json, "'default-namespace' is missing in view version 2");
    }
    {
        auto json = baseMetadata();
        auto ns = Poco::JSON::Array::Ptr(new Poco::JSON::Array);
        ns->add(1);
        version(json, 1)->set("default-namespace", ns);
        expectViolation(json, "must be an array of strings");
    }
    {
        auto json = baseMetadata();
        auto ns = Poco::JSON::Array::Ptr(new Poco::JSON::Array);
        ns->add(std::string("a\0b", 3));
        version(json, 1)->set("default-namespace", ns);
        expectViolation(json, "NUL character");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->set("default-catalog", 1);
        expectViolation(json, "'default-catalog' in view version 2 must be a string");
    }
    {
        /// `Spark` and `spark` are the same dialect.
        auto json = baseMetadata();
        auto representation = Poco::JSON::Object::Ptr(new Poco::JSON::Object);
        representation->set("type", "sql");
        representation->set("sql", "SELECT 1");
        representation->set("dialect", "spark");
        version(json, 1)->getArray("representations")->add(representation);
        expectViolation(json, "more than one SQL representation in dialect 'spark'");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->getArray("representations")->getObject(1)->remove("dialect");
        expectViolation(json, "'dialect' is missing in view version 2");
    }
    {
        auto json = baseMetadata();
        version(json, 1)->getArray("representations")->set(0, 5);
        expectViolation(json, "element 0 of 'representations' in view version 2 must be an object");
    }
}

TEST(IcebergViewMetadata, InvalidSchema)
{
    {
        auto json = baseMetadata();
        schema(json, 1)->set("schema-id", 0);
        expectViolation(json, "duplicate schema id 0");
    }
    {
        auto json = baseMetadata();
        schema(json, 1)->remove("fields");
        expectViolation(json, "schema 1 is invalid");
    }
    {
        auto json = baseMetadata();
        schema(json, 1)->getArray("fields")->getObject(2)->set("name", "day");
        expectViolation(json, "more than one field named 'day'");
    }
    {
        auto json = baseMetadata();
        schema(json, 1)->getArray("fields")->getObject(2)->getObject("type")->set("element-id", 1);
        expectViolation(json, "more than one field with id 1");
    }
    {
        auto json = baseMetadata();
        auto field = schema(json, 1)->getArray("fields")->getObject(0);
        field->set("type", "unknown");
        field->set("required", true);
        expectViolation(json, "has the type 'unknown', so it must be optional");
        field->set("required", false);
        EXPECT_NO_THROW((void)ViewMetadata::parse(json));
    }
}

#endif
