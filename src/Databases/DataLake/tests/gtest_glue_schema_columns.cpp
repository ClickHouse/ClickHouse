#include "config.h"

#if USE_AWS_S3 && USE_AVRO

#include <gtest/gtest.h>

#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/GlueCatalog.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <base/clickhouseGetEnv.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_unset_environment_variable.h>
#include <Poco/JSON/Parser.h>

#include <cstdlib>
#include <optional>
#include <string>

using namespace DataLake;

namespace DB::ErrorCodes
{
    extern const int TOO_DEEP_RECURSION;
}

namespace
{

Poco::JSON::Object::Ptr parseObject(const std::string & json)
{
    Poco::JSON::Parser parser;
    return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
}

Poco::Dynamic::Var parseType(const std::string & json)
{
    /// Parse primitive and complex types through the same JSON wrapper.
    return parseObject("{\"type\": " + json + "}")->get("type");
}

}

TEST(GlueSchemaColumns, PrimitiveTypes)
{
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"boolean\"")), "boolean");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"int\"")), "int");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"long\"")), "bigint");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"float\"")), "float");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"double\"")), "double");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"date\"")), "date");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"time\"")), "string");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"timestamp\"")), "timestamp");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"timestamptz\"")), "timestamp");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"timestamp_ns\"")), "timestamp");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"timestamptz_ns\"")), "timestamp");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"string\"")), "string");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"uuid\"")), "string");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"binary\"")), "binary");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"fixed[16]\"")), "binary");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"decimal(9, 2)\"")), "decimal(9,2)");
    EXPECT_EQ(icebergTypeToGlueType(parseType("\"decimal(38,0)\"")), "decimal(38,0)");
}

TEST(GlueSchemaColumns, ComplexTypes)
{
    EXPECT_EQ(
        icebergTypeToGlueType(parseType(R"json({"type":"list","element-id":3,"element":"string","element-required":false})json")),
        "array<string>");
    EXPECT_EQ(
        icebergTypeToGlueType(parseType(R"json({"type":"map","key-id":4,"key":"string","value-id":5,"value":"decimal(9, 2)","value-required":false})json")),
        "map<string,decimal(9,2)>");
    EXPECT_EQ(
        icebergTypeToGlueType(parseType(
            R"json({"type":"struct","fields":[
                {"id":6,"name":"created_by","required":false,"type":"string"},
                {"id":7,"name":"tags","required":true,"type":{"type":"list","element-id":8,"element":"long","element-required":true}}
            ]})json")),
        "struct<created_by:string,tags:array<bigint>>");
}

TEST(GlueSchemaColumns, ColumnsFromSchema)
{
    auto schema = parseObject(R"json({
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "message", "required": false, "type": "string", "doc": "Message text"},
            {"id": 3, "name": "details", "required": false, "type": {"type": "struct", "fields": [
                {"id": 4, "name": "created_by", "required": false, "type": "string"}]}}
        ]})json");

    auto columns = GlueCatalog::glueColumnsFromIcebergSchema(schema);
    ASSERT_EQ(columns.size(), 3u);

    EXPECT_EQ(columns[0].name, "id");
    EXPECT_EQ(columns[0].type, "bigint");
    EXPECT_EQ(columns[0].parameters.at("iceberg.field.id"), "1");
    EXPECT_EQ(columns[0].parameters.at("iceberg.field.optional"), "false");
    EXPECT_EQ(columns[0].parameters.at("iceberg.field.current"), "true");
    EXPECT_FALSE(columns[0].comment.has_value());

    EXPECT_EQ(columns[1].name, "message");
    EXPECT_EQ(columns[1].type, "string");
    EXPECT_EQ(columns[1].parameters.at("iceberg.field.id"), "2");
    EXPECT_EQ(columns[1].parameters.at("iceberg.field.optional"), "true");
    ASSERT_TRUE(columns[1].comment.has_value());
    EXPECT_EQ(*columns[1].comment, "Message text");

    EXPECT_EQ(columns[2].name, "details");
    EXPECT_EQ(columns[2].type, "struct<created_by:string>");
    EXPECT_EQ(columns[2].parameters.at("iceberg.field.id"), "3");
}

TEST(GlueSchemaColumns, ColumnCommentWithinGlueConstraints)
{
    /// Glue allows at most 255 characters and no newlines in `Column.Comment`.
    const String long_doc(300, 'a');
    /// 254 ASCII characters followed by a character outside the BMP, which takes two UTF-16 code units.
    const String doc_with_supplementary = String(254, 'b') + "\xF0\x9F\x98\x80";

    auto schema = Poco::JSON::Object::Ptr(new Poco::JSON::Object);
    auto fields = Poco::JSON::Array::Ptr(new Poco::JSON::Array);
    auto add_field = [&](Int64 id, const String & name, const String & doc)
    {
        auto field = Poco::JSON::Object::Ptr(new Poco::JSON::Object);
        field->set("id", id);
        field->set("name", name);
        field->set("required", false);
        field->set("type", "string");
        field->set("doc", doc);
        fields->add(field);
    };
    add_field(1, "multiline", "first line\r\nsecond\tline\n");
    add_field(2, "long", long_doc);
    add_field(3, "supplementary", doc_with_supplementary);
    add_field(4, "unicode", "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82");
    schema->set("fields", fields);

    auto columns = GlueCatalog::glueColumnsFromIcebergSchema(schema);
    ASSERT_EQ(columns.size(), 4u);

    for (const auto & column : columns)
        ASSERT_TRUE(column.comment.has_value());

    EXPECT_EQ(*columns[0].comment, "first line  second\tline ");
    EXPECT_EQ(*columns[1].comment, String(255, 'a'));
    EXPECT_EQ(*columns[2].comment, String(254, 'b'));
    EXPECT_EQ(*columns[3].comment, "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82");
}

TEST(GlueSchemaColumns, CurrentSchemaSelection)
{
    auto metadata = parseObject(R"json({
        "format-version": 2,
        "current-schema-id": 1,
        "schemas": [
            {"schema-id": 0, "fields": [{"id": 1, "name": "a", "required": false, "type": "int"}]},
            {"schema-id": 1, "fields": [{"id": 1, "name": "a", "required": false, "type": "int"},
                                        {"id": 2, "name": "b", "required": false, "type": "string"}]}
        ]})json");

    auto columns = GlueCatalog::glueColumnsFromIcebergSchema(GlueCatalog::getCurrentSchema(metadata));
    ASSERT_EQ(columns.size(), 2u);
    EXPECT_EQ(columns[1].name, "b");

    /// In v1, `schemas` takes precedence over the deprecated top-level `schema`, which may be stale.
    auto v1_metadata = parseObject(R"json({"format-version": 1, "schema": {"schema-id": 0, "fields": [{"id": 1, "name": "stale", "required": false, "type": "int"}]},
        "current-schema-id": 1, "schemas": [{"schema-id": 1, "fields": [{"id": 2, "name": "x", "required": false, "type": "double"}]}]})json");
    auto v1_columns = GlueCatalog::glueColumnsFromIcebergSchema(GlueCatalog::getCurrentSchema(v1_metadata));
    ASSERT_EQ(v1_columns.size(), 1u);
    EXPECT_EQ(v1_columns[0].name, "x");
    EXPECT_EQ(v1_columns[0].type, "double");

    /// An ID-less v1 `schema` defers to the `schemas` entry, as `IcebergMetadata::parseTableSchema` does.
    auto v1_no_id_metadata = parseObject(R"json({"format-version": 1, "schema": {"fields": [{"id": 1, "name": "stale", "required": false, "type": "int"}]},
        "current-schema-id": 3, "schemas": [{"schema-id": 3, "fields": [{"id": 1, "name": "x", "required": false, "type": "long"}]}]})json");
    auto v1_no_id_schema = GlueCatalog::getCurrentSchema(v1_no_id_metadata);
    DB::Iceberg::IcebergSchemaProcessor processor(/*allow_geo_parser=*/false);
    processor.addIcebergTableSchema(v1_no_id_schema);
    auto v1_no_id_columns = processor.getClickHouseTableSchemaById(3);
    ASSERT_EQ(v1_no_id_columns->size(), 1u);
    EXPECT_EQ(v1_no_id_columns->front().name, "x");
    EXPECT_EQ(v1_no_id_columns->front().type->getName(), "Nullable(Int64)");

    /// Without `schemas`, v1 metadata has only the top-level `schema`.
    auto v1_schema_only_metadata = parseObject(R"json({"format-version": 1,
        "schema": {"schema-id": 0, "fields": [{"id": 1, "name": "x", "required": false, "type": "double"}]}})json");
    auto v1_schema_only_columns = GlueCatalog::glueColumnsFromIcebergSchema(GlueCatalog::getCurrentSchema(v1_schema_only_metadata));
    ASSERT_EQ(v1_schema_only_columns.size(), 1u);
    EXPECT_EQ(v1_schema_only_columns[0].name, "x");

    EXPECT_TRUE(GlueCatalog::glueColumnsFromIcebergSchema(nullptr).empty());
    EXPECT_TRUE(GlueCatalog::getCurrentSchema(nullptr).isNull());
}

TEST(GlueSchemaColumns, CurrentSchemaLegacyV1WithoutSchemaId)
{
    /// Format version 1 metadata with only the legacy `schema`, which has no `schema-id`.
    auto metadata = parseObject(R"json({"format-version": 1,
        "schema": {"type": "struct", "fields": [{"id": 1, "name": "ts", "required": false, "type": "timestamptz"}]}})json");

    auto schema = GlueCatalog::getCurrentSchema(metadata);
    DB::Iceberg::IcebergSchemaProcessor processor(/*allow_geo_parser=*/false);
    processor.addIcebergTableSchema(schema);
    auto columns = processor.getClickHouseTableSchemaById(schema->getValue<Int32>("schema-id"));
    ASSERT_EQ(columns->size(), 1u);
    EXPECT_EQ(columns->front().name, "ts");
    EXPECT_FALSE(metadata->getObject("schema")->has("schema-id"));
}

/// Without a metadata location, the Glue reader can still parse ordinary nested types.
TEST(GlueSchemaColumns, NestedTypesParseableByGlueFallback)
{
    const auto glue_type = icebergTypeToGlueType(parseType(
        R"json({"type":"struct","fields":[
            {"id":1,"name":"a","required":false,"type":{"type":"map","key-id":2,"key":"string","value-id":3,"value":"decimal(9, 2)","value-required":false}},
            {"id":4,"name":"b","required":false,"type":{"type":"list","element-id":5,"element":"long","element-required":false}}
        ]})json"));
    EXPECT_EQ(glue_type, "struct<a:map<string,decimal(9,2)>,b:array<bigint>>");

    auto parsed = getType(glue_type, /*nullable=*/true);
    EXPECT_EQ(parsed->getName(), "Tuple(a Map(String, Nullable(Decimal(9, 2))), b Array(Nullable(Int64)))");
}

/// Glue returns type string as is, so its nesting depth is not bounded by ClickHouse.
TEST(GlueSchemaColumns, DeeplyNestedTypeThrows)
{
    const size_t depth = 500000;

    std::string glue_type;
    for (size_t i = 0; i < depth; ++i)
        glue_type += "list<";
    glue_type += "int";
    glue_type.append(depth, '>');

    try
    {
        getType(glue_type, /*nullable=*/true);
        FAIL() << "expected TOO_DEEP_RECURSION";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), DB::ErrorCodes::TOO_DEEP_RECURSION);
    }
}

namespace
{

/// Sets or unsets an environment variable, and puts back what was there. The tests run in one thread.
class ScopedEnvironmentVariable
{
public:
    ScopedEnvironmentVariable(const char * name_, std::optional<std::string> value) : name(name_)
    {
        if (const char * current = clickhouseGetEnv(name))
            previous = current;
        set(value);
    }

    ~ScopedEnvironmentVariable() { set(previous); }

private:
    void set(const std::optional<std::string> & value) const
    {
        if (value)
            ::setenv(name, value->c_str(), /* overwrite */ 1); /// NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * const name;
    std::optional<std::string> previous;
};

}

/// A client that is given no endpoint goes where the environment tells the clients of AWS to find Glue,
/// and to the endpoint of the region only if nothing is set there.
TEST(GlueClient, DefaultEndpoint)
{
    ScopedEnvironmentVariable no_ignore("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", std::nullopt);
    ScopedEnvironmentVariable no_global("AWS_ENDPOINT_URL", std::nullopt);
    ScopedEnvironmentVariable no_glue("AWS_ENDPOINT_URL_GLUE", std::nullopt);
    ScopedEnvironmentVariable no_fips("AWS_USE_FIPS_ENDPOINT", "false");
    ScopedEnvironmentVariable no_dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "false");

    EXPECT_EQ(Glue::Client::getEndpointForRegion("us-east-1"), "https://glue.us-east-1.amazonaws.com");

    /// The profile of the user who runs the test could set an endpoint, so only the environment is checked here.
    {
        ScopedEnvironmentVariable ignore("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true");
        EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "https://glue.us-east-1.amazonaws.com");
    }

    ScopedEnvironmentVariable global("AWS_ENDPOINT_URL", "http://127.0.0.1:4566");
    EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "http://127.0.0.1:4566");

    ScopedEnvironmentVariable glue("AWS_ENDPOINT_URL_GLUE", "http://127.0.0.1:4567");
    EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "http://127.0.0.1:4567");

    /// An endpoint without a scheme is an `https` one.
    ScopedEnvironmentVariable without_scheme("AWS_ENDPOINT_URL_GLUE", "glue.internal.test:8443");
    EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "https://glue.internal.test:8443");

    /// A custom endpoint is not the FIPS endpoint of the region: asking for it with a FIPS region is an error.
    EXPECT_THROW(Glue::Client::getDefaultEndpoint("us-east-1-fips"), DB::Exception);
    {
        /// These variables were never read for Glue, and a custom endpoint is still used with them.
        ScopedEnvironmentVariable fips("AWS_USE_FIPS_ENDPOINT", "true");
        ScopedEnvironmentVariable dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "true");
        EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "https://glue.internal.test:8443");
    }

    ScopedEnvironmentVariable ignore("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "1");
    EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1"), "https://glue.us-east-1.amazonaws.com");
    EXPECT_EQ(Glue::Client::getDefaultEndpoint("us-east-1-fips"), "https://glue-fips.us-east-1.amazonaws.com");
}

/// The endpoint that is given to a client is used as it is, unless the region is a FIPS variant.
TEST(GlueClient, EndpointOverride)
{
    ScopedEnvironmentVariable no_fips("AWS_USE_FIPS_ENDPOINT", "false");
    ScopedEnvironmentVariable no_dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "false");

    EXPECT_EQ(Glue::Client::getEndpoint("us-east-1", "http://127.0.0.1:4567"), "http://127.0.0.1:4567");
    EXPECT_THROW(Glue::Client::getEndpoint("us-east-1-fips", "http://127.0.0.1:4567"), DB::Exception);
    EXPECT_THROW(Glue::Client::getEndpoint("fips-us-east-1", "http://127.0.0.1:4567"), DB::Exception);
    {
        ScopedEnvironmentVariable fips("AWS_USE_FIPS_ENDPOINT", "true");
        ScopedEnvironmentVariable dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "true");
        EXPECT_EQ(Glue::Client::getEndpoint("us-east-1", "http://127.0.0.1:4567"), "http://127.0.0.1:4567");
    }
}

TEST(GlueClient, EndpointOfRegion)
{
    ScopedEnvironmentVariable no_fips("AWS_USE_FIPS_ENDPOINT", "false");
    ScopedEnvironmentVariable no_dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "false");

    EXPECT_EQ(Glue::Client::getEndpointForRegion("us-gov-west-1"), "https://glue.us-gov-west-1.amazonaws.com");
    EXPECT_EQ(Glue::Client::getEndpointForRegion("cn-north-1"), "https://glue.cn-north-1.amazonaws.com.cn");

    /// A region that is named as its FIPS variant is the region with the FIPS endpoint.
    EXPECT_EQ(Glue::Client::getEndpointForRegion("fips-us-gov-west-1"), "https://glue-fips.us-gov-west-1.amazonaws.com");
    EXPECT_EQ(Glue::Client::getEndpointForRegion("us-gov-west-1-fips"), "https://glue-fips.us-gov-west-1.amazonaws.com");

    EXPECT_EQ(Glue::Client::getEndpointForRegion("eusc-de-east-1"), "https://glue.eusc-de-east-1.amazonaws.eu");
    EXPECT_EQ(Glue::Client::getEndpointForRegion("us-isob-east-1"), "https://glue.us-isob-east-1.sc2s.sgov.gov");

    {
        /// Only the name of the region asks for the FIPS endpoint, as with the AWS SDK before.
        ScopedEnvironmentVariable fips("AWS_USE_FIPS_ENDPOINT", "true");
        ScopedEnvironmentVariable dual_stack("AWS_USE_DUALSTACK_ENDPOINT", "true");
        EXPECT_EQ(Glue::Client::getEndpointForRegion("us-east-1"), "https://glue.us-east-1.amazonaws.com");
        EXPECT_EQ(Glue::Client::getEndpointForRegion("us-east-1-fips"), "https://glue-fips.us-east-1.amazonaws.com");
    }

    /// The region is a part of the name of the host: what cannot be one is refused.
    for (const auto * region : {"", "us-east-1.example.org", "us-east-1@example.org", "us-east-1/", "us-east-1#", "fips-"})
        EXPECT_THROW(Glue::Client::getEndpointForRegion(region), DB::Exception) << region;
}

#endif
