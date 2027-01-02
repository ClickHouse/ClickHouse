#include <gtest/gtest.h>

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace DB::ErrorCodes
{
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

using namespace DB::Iceberg;

namespace
{
Poco::JSON::Object::Ptr parseSchema(const std::string & json)
{
    Poco::JSON::Parser parser;
    return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
}
}

TEST(IcebergSchemaProcessor, GetSimpleTypeBoolean)
{
    auto type = IcebergSchemaProcessor::getSimpleType("boolean");
    EXPECT_EQ(type->getName(), "Bool");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeInt)
{
    auto type = IcebergSchemaProcessor::getSimpleType("int");
    EXPECT_EQ(type->getName(), "Int32");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeLong)
{
    auto type = IcebergSchemaProcessor::getSimpleType("long");
    EXPECT_EQ(type->getName(), "Int64");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeBigint)
{
    auto type = IcebergSchemaProcessor::getSimpleType("bigint");
    EXPECT_EQ(type->getName(), "Int64");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeFloat)
{
    auto type = IcebergSchemaProcessor::getSimpleType("float");
    EXPECT_EQ(type->getName(), "Float32");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeDouble)
{
    auto type = IcebergSchemaProcessor::getSimpleType("double");
    EXPECT_EQ(type->getName(), "Float64");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeDate)
{
    auto type = IcebergSchemaProcessor::getSimpleType("date");
    EXPECT_EQ(type->getName(), "Date32");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeTime)
{
    auto type = IcebergSchemaProcessor::getSimpleType("time");
    EXPECT_EQ(type->getName(), "Int64");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeTimestamp)
{
    auto type = IcebergSchemaProcessor::getSimpleType("timestamp");
    EXPECT_EQ(type->getName(), "DateTime64(6)");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeTimestamptz)
{
    auto type = IcebergSchemaProcessor::getSimpleType("timestamptz");
    EXPECT_EQ(type->getName(), "DateTime64(6, 'UTC')");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeTimestampNs)
{
    auto type = IcebergSchemaProcessor::getSimpleType("timestamp_ns");
    EXPECT_EQ(type->getName(), "DateTime64(9)");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeTimestamptzNs)
{
    auto type = IcebergSchemaProcessor::getSimpleType("timestamptz_ns");
    EXPECT_EQ(type->getName(), "DateTime64(9, 'UTC')");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeString)
{
    auto type = IcebergSchemaProcessor::getSimpleType("string");
    EXPECT_EQ(type->getName(), "String");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeBinary)
{
    auto type = IcebergSchemaProcessor::getSimpleType("binary");
    EXPECT_EQ(type->getName(), "String");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeUuid)
{
    auto type = IcebergSchemaProcessor::getSimpleType("uuid");
    EXPECT_EQ(type->getName(), "UUID");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeFixed)
{
    auto type = IcebergSchemaProcessor::getSimpleType("fixed[16]");
    EXPECT_EQ(type->getName(), "FixedString(16)");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeDecimal)
{
    auto type = IcebergSchemaProcessor::getSimpleType("decimal(10, 2)");
    EXPECT_EQ(type->getName(), "Decimal(10, 2)");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeUnknownThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("unknown_type"), DB::Exception);
}

/// The Iceberg primitive type grammar is a closed set: scalars, decimal(P, S) and fixed[N] whose
/// only parameters are integers, geography/geometry whose parameters are bare identifiers, and the
/// list/map/struct wrappers. None of them carries a quoted string literal. A spelling that embeds
/// one (e.g. "MyType('Hello ( world )')") matches no branch of getSimpleType and is rejected before
/// any comparison runs, so canonicalizeTypeSpacing never sees whitespace inside a quoted literal.
TEST(IcebergSchemaProcessor, GetSimpleTypeWithStringLiteralArgumentThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("MyType('Hello ( world )')"), DB::Exception);
}

/// The same string-literal-bearing spelling must be rejected as an initial schema type, i.e. the
/// parser guards the entry point so a quoted literal never reaches the whitespace canonicalization.
TEST(IcebergSchemaProcessor, InitialSchemaTypeWithStringLiteralArgumentThrows)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"MyType('Hello ( world )')"}]})json");
    IcebergSchemaProcessor processor;
    EXPECT_THROW(processor.addIcebergTableSchema(schema), DB::Exception);
}

/// The primitive parser must accept the same inner-whitespace spellings that the
/// whitespace-insensitive comparison treats as equivalent. Without canonicalizing the type string
/// before parsing, readIntText does not skip the leading space, so "decimal( 20, 0 )" and
/// "fixed[ 16 ]" fail to parse even though they denote decimal(20, 0) / fixed[16].
TEST(IcebergSchemaProcessor, GetSimpleTypeDecimalInnerWhitespace)
{
    auto type = IcebergSchemaProcessor::getSimpleType("decimal( 20, 0 )");
    EXPECT_EQ(type->getName(), "Decimal(20, 0)");
}

TEST(IcebergSchemaProcessor, GetSimpleTypeFixedInnerWhitespace)
{
    auto type = IcebergSchemaProcessor::getSimpleType("fixed[ 16 ]");
    EXPECT_EQ(type->getName(), "FixedString(16)");
}

/// Regression test for https://github.com/ClickHouse/ClickHouse/issues/109642
/// The same schema-id can be serialized by different Iceberg writers with different
/// whitespace in parameterized primitive type strings, e.g. the table metadata JSON
/// emits "decimal(20,0)" while the manifest Avro metadata emits "decimal(20, 0)".
/// Both denote the identical type per the Iceberg spec, so re-adding the schema-id
/// must NOT be rejected as a rebinding to a different schema.
TEST(IcebergSchemaProcessor, DecimalTypeWhitespaceIsInsensitive)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20,0)"}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20, 0)"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(second));
}

/// A genuinely different type bound to the same schema-id must still be rejected.
TEST(IcebergSchemaProcessor, RebindingSchemaIdToDifferentTypeStillRejected)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20,0)"}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20,2)"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_THROW(processor.addIcebergTableSchema(second), DB::Exception);
}

/// The manifest header 'schema' key is only a copy of the table schema at write time; metadata.json
/// is authoritative. Broken writers (observed with AWS S3 Tables maintenance jobs) store degraded
/// copies in manifest headers under an already-used schema-id, e.g. `timestamp` instead of
/// `timestamptz`. With toleration enabled (the default of `iceberg_tolerate_conflicting_manifest_schemas`),
/// the divergent manifest copy must be ignored and the metadata.json schema kept.
TEST(IcebergSchemaProcessor, ConflictingManifestSchemaToleratedWhenEnabled)
{
    auto from_metadata = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto from_manifest = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(from_metadata);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(
        from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true));

    /// The metadata.json copy must win: the field keeps the timestamptz type.
    auto schema = processor.getClickHouseTableSchemaById(0);
    ASSERT_EQ(schema->size(), 1u);
    EXPECT_EQ(schema->front().type->getName(), "Nullable(DateTime64(6, 'UTC'))");
}

/// With toleration disabled (`compatibility` below 26.9), the same conflict must still fail.
TEST(IcebergSchemaProcessor, ConflictingManifestSchemaRejectedWhenDisabled)
{
    auto from_metadata = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto from_manifest = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(from_metadata);
    EXPECT_THROW(
        processor.addIcebergTableSchema(
            from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/false),
        DB::Exception);
}

/// Toleration only applies to manifest header copies: two conflicting metadata.json definitions of
/// the same schema-id are genuine catalog corruption and must always be rejected.
TEST(IcebergSchemaProcessor, ConflictingMetadataSchemaAlwaysRejected)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_THROW(
        processor.addIcebergTableSchema(
            second, IcebergSchemaProcessor::SchemaSource::Metadata, /*tolerate_conflicting_manifest_schemas=*/true),
        DB::Exception);
}

/// A manifest header carrying a schema-id NOT registered from metadata.json (e.g. an expired schema
/// still referenced by an old manifest) must register normally regardless of the toleration flag.
TEST(IcebergSchemaProcessor, ManifestSchemaWithNewIdRegistersNormally)
{
    auto from_manifest = parseSchema(R"json({"schema-id":5,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    EXPECT_NO_THROW(processor.addIcebergTableSchema(
        from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true));
    EXPECT_TRUE(processor.hasClickHouseTableSchemaById(5));
}

/// The maintenance entrypoints (`remove_orphan_files`, `expire_snapshots`, manifest compaction) can
/// register a schema that came from a manifest before metadata.json is read. Such a schema is never
/// authoritative: the metadata.json copy of the same schema-id must replace it, together with the
/// per-field lookups and the cached transformation DAGs derived from it.
TEST(IcebergSchemaProcessor, ManifestHeaderRegisteredFirstIsReplacedByMetadata)
{
    auto from_manifest = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"int"}]})json");
    auto other = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"long"},{"id":2,"name":"v","required":false,"type":"int"}]})json");
    auto from_metadata = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"long"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
    processor.addIcebergTableSchema(other);

    /// Populate everything derived from the schema that came from the manifest.
    EXPECT_EQ(processor.getFieldCharacteristics(0, 1).type->getName(), "Nullable(Int32)");
    auto stale_dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_NE(stale_dag, nullptr);

    EXPECT_NO_THROW(processor.addIcebergTableSchema(from_metadata));

    auto schema = processor.getClickHouseTableSchemaById(0);
    ASSERT_EQ(schema->size(), 1u);
    EXPECT_EQ(schema->front().type->getName(), "Nullable(Int64)");
    EXPECT_EQ(processor.getFieldCharacteristics(0, 1).type->getName(), "Nullable(Int64)");
    EXPECT_NE(processor.getSchemaTransformationDagByIds(0, 1).get(), stale_dag.get());

    /// Once metadata.json has settled the schema-id, a later divergent schema from a manifest is handled like
    /// any header conflicting with a known metadata.json copy: ignored when tolerated, rejected otherwise.
    EXPECT_NO_THROW(processor.addIcebergTableSchema(
        from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true));
    EXPECT_THROW(
        processor.addIcebergTableSchema(
            from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/false),
        DB::Exception);
    EXPECT_EQ(processor.getClickHouseTableSchemaById(0)->front().type->getName(), "Nullable(Int64)");
}

/// An identical metadata.json copy confirms a schema that came from a manifest and was registered before it; the schema-id then
/// behaves as if it had been registered from metadata.json in the first place.
TEST(IcebergSchemaProcessor, ManifestHeaderRegisteredFirstIsConfirmedByIdenticalMetadata)
{
    auto from_manifest = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto from_metadata = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto degraded = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(from_metadata));

    EXPECT_NO_THROW(processor.addIcebergTableSchema(
        degraded, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true));
    EXPECT_THROW(
        processor.addIcebergTableSchema(
            degraded, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/false),
        DB::Exception);
    EXPECT_EQ(processor.getClickHouseTableSchemaById(0)->front().type->getName(), "Nullable(DateTime64(6, 'UTC'))");
}

/// Two manifest headers that disagree on a schema-id metadata.json has not defined leave no
/// authoritative copy to decide between them, so this is a specification violation even when
/// conflicts with metadata.json are tolerated. Other schema-ids are unaffected.
TEST(IcebergSchemaProcessor, ConflictingManifestHeadersWithoutMetadataSchemaRejected)
{
    auto first = parseSchema(R"json({"schema-id":5,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamp"}]})json");
    auto second = parseSchema(R"json({"schema-id":5,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    auto other = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"ts","required":false,"type":"timestamptz"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(other);
    processor.addIcebergTableSchema(first, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
    try
    {
        processor.addIcebergTableSchema(second, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION);
    }
    EXPECT_TRUE(processor.hasClickHouseTableSchemaById(0));
    EXPECT_EQ(processor.getClickHouseTableSchemaById(0)->front().type->getName(), "Nullable(DateTime64(6, 'UTC'))");
}

/// Databricks UniForm writes a placeholder schema without fields into manifest headers, under the schema-id of the
/// real schema in metadata.json. The placeholder is ignored whether it is read before or after the real schema.
TEST(IcebergSchemaProcessor, EmptyManifestSchemaIsIgnored)
{
    auto placeholder = parseSchema(R"json({"schema-id":0,"fields":[]})json");
    auto real = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"int"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(
        placeholder, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/false);
    EXPECT_FALSE(processor.hasClickHouseTableSchemaById(0));

    processor.addIcebergTableSchema(real);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(
        placeholder, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/false));
    EXPECT_EQ(processor.getClickHouseTableSchemaById(0)->front().name, "a");
}

/// A renamed field bound to the same schema-id must still be rejected (issue #107316).
TEST(IcebergSchemaProcessor, RebindingSchemaIdToRenamedFieldStillRejected)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"long"}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c9","required":false,"type":"long"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_THROW(processor.addIcebergTableSchema(second), DB::Exception);
}

/// The whitespace-insensitive comparison must reach into list/map wrappers: the nested
/// element/key/value primitive types (here list<decimal>) can also be serialized with
/// different spacing across metadata files.
TEST(IcebergSchemaProcessor, ListElementDecimalWhitespaceIsInsensitive)
{
    auto first = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"decimal(20,0)"}}]})json");
    auto second = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"decimal(20, 0)"}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(second));
}

/// Same for map key/value primitive types (here map<decimal, decimal>).
TEST(IcebergSchemaProcessor, MapKeyValueDecimalWhitespaceIsInsensitive)
{
    auto first = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"map","key-id":2,"key":"decimal(20,0)","value-id":3,"value-required":false,"value":"decimal(10,2)"}}]})json");
    auto second = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"map","key-id":2,"key":"decimal(20, 0)","value-id":3,"value-required":false,"value":"decimal(10, 2)"}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(second));
}

/// The Iceberg geography/geometry primitives carry parameters too, e.g.
/// "geography(crs, algorithm)", so their serialization can also differ by whitespace
/// across metadata files. With the geo parser enabled, re-adding the same schema-id with
/// different spacing must not be rejected.
TEST(IcebergSchemaProcessor, GeographyTypeWhitespaceIsInsensitive)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"geography(OGC:CRS84,spherical)"}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"geography(OGC:CRS84, spherical)"}]})json");
    IcebergSchemaProcessor processor(/*allow_geo_parser_=*/true);
    processor.addIcebergTableSchema(first);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(second));
}

/// A geo type string carrying leading/trailing whitespace must map to its alias just like the
/// space-free spelling. The alias prefix match (geography -> binary) runs on the canonicalized
/// spelling, so " geography(C,A)" and "geography(C, A)" under the same schema-id compare equal
/// instead of one skipping aliasing (staying "geography") and the other becoming "binary".
TEST(IcebergSchemaProcessor, GeographyTypeEdgeWhitespaceIsInsensitive)
{
    auto first = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":" geography(OGC:CRS84,spherical) "}]})json");
    auto second = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"geography(OGC:CRS84, spherical)"}]})json");
    IcebergSchemaProcessor processor(/*allow_geo_parser_=*/true);
    processor.addIcebergTableSchema(first);
    EXPECT_NO_THROW(processor.addIcebergTableSchema(second));
}

/// Schema-evolution path: renaming a geo field across two schema-ids while only changing the
/// whitespace of its parameterized type string must resolve to a rename, so the transform DAG
/// exposes the NEW column name. Without whitespace-insensitive comparison the old node is kept
/// unchanged and the DAG would still expose the old name.
TEST(IcebergSchemaProcessor, RenameGeoFieldAcrossSchemaIdsWithWhitespaceIsRename)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"geography(OGC:CRS84,spherical)"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"b","required":false,"type":"geography(OGC:CRS84, spherical)"}]})json");
    IcebergSchemaProcessor processor(/*allow_geo_parser_=*/true);
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);
    const auto & outputs = dag->getOutputs();
    ASSERT_EQ(outputs.size(), 1u);
    EXPECT_EQ(outputs[0]->result_name, "b");
}

/// A whitespace-heavy type string must be accepted in the INITIAL/current schema (not just the
/// repeated-same-schema-id path): the parser runs before any comparison, so it has to tolerate the
/// same spellings on its own.
TEST(IcebergSchemaProcessor, InitialSchemaDecimalInnerWhitespaceAccepted)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal( 20, 0 )"}]})json");
    IcebergSchemaProcessor processor;
    EXPECT_NO_THROW(processor.addIcebergTableSchema(schema));
}

/// Schema-evolution across two schema-ids where a decimal widens (allowed conversion) while its
/// type string also carries inner whitespace. allowPrimitiveTypeConversion must canonicalize the
/// spacing so the widening is still recognized and the DAG casts to the new type under the new name.
TEST(IcebergSchemaProcessor, WidenDecimalAcrossSchemaIdsWithInnerWhitespace)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(10,2)"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal( 20, 2 )"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);
    const auto & outputs = dag->getOutputs();
    ASSERT_EQ(outputs.size(), 1u);
    EXPECT_EQ(outputs[0]->result_type->getName(), "Nullable(Decimal(20, 2))");
}

/// Iceberg v3 allows promoting a date to a timestamp, so the change is not rejected. The column keeps its old type.
TEST(IcebergSchemaProcessor, PromoteDateToTimestampAcrossSchemaIds)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"date"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"timestamp"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);
    const auto & outputs = dag->getOutputs();
    ASSERT_EQ(outputs.size(), 1u);
    EXPECT_EQ(outputs[0]->result_type->getName(), "Nullable(Date32)");
}

/// `bigint` is another name of `long`: changing `long` to `bigint` is not a type change, and `int` to `bigint` is the promotion to `long`.
TEST(IcebergSchemaProcessor, LongAndIntToBigintAcrossSchemaIds)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"long"},{"id":2,"name":"c1","required":false,"type":"int"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"bigint"},{"id":2,"name":"c1","required":false,"type":"bigint"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);
    const auto & outputs = dag->getOutputs();
    ASSERT_EQ(outputs.size(), 2u);
    EXPECT_EQ(outputs[0]->result_type->getName(), "Nullable(Int64)");
    EXPECT_EQ(outputs[1]->result_type->getName(), "Nullable(Int64)");
}

/// The geography algorithm defaults to `spherical` with any CRS and is case-insensitive,
/// so spelling it out or changing its case is not a type change: the columns pass through without a cast.
TEST(IcebergSchemaProcessor, GeographyAlgorithmCaseAndDefaultAcrossSchemaIds)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"geography(EPSG:4326)"},{"id":2,"name":"c1","required":false,"type":"geography(OGC:CRS84,Karney)"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"geography(EPSG:4326,spherical)"},{"id":2,"name":"c1","required":false,"type":"geography(OGC:CRS84,karney)"}]})json");
    IcebergSchemaProcessor processor(/*allow_geo_parser_=*/true);
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);
    const auto & outputs = dag->getOutputs();
    ASSERT_EQ(outputs.size(), 2u);
    EXPECT_EQ(outputs[0]->type, DB::ActionsDAG::ActionType::INPUT);
    EXPECT_EQ(outputs[1]->type, DB::ActionsDAG::ActionType::INPUT);
}

/// A primitive type change that is not a valid Iceberg promotion, such as narrowing `long` to `int`,
/// is rejected instead of reading the old values under the new type.
TEST(IcebergSchemaProcessor, NarrowLongToIntAcrossSchemaIdsRejected)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"long"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"int"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);
    try
    {
        processor.getSchemaTransformationDagByIds(0, 1);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION);
    }
}

/// The same narrowing of a list element is rejected as well.
TEST(IcebergSchemaProcessor, NarrowListElementLongToIntAcrossSchemaIdsRejected)
{
    auto old_schema = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"l","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"long"}}]})json");
    auto new_schema = parseSchema(
        R"json({"schema-id":1,"fields":[{"id":1,"name":"l","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"int"}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);
    try
    {
        processor.getSchemaTransformationDagByIds(0, 1);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION);
    }
}

/// Iceberg writers refuse map key updates, but a promoted map key from other metadata is converted like a map value.
TEST(IcebergSchemaProcessor, WidenMapKeyDecimalAcrossSchemaIds)
{
    auto old_schema = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"m","required":false,"type":{"type":"map","key-id":2,"key":"decimal(9, 2)","value-id":3,"value-required":false,"value":"int"}}]})json");
    auto new_schema = parseSchema(
        R"json({"schema-id":1,"fields":[{"id":1,"name":"m","required":false,"type":{"type":"map","key-id":2,"key":"decimal(18, 2)","value-id":3,"value-required":false,"value":"int"}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_TRUE(dag);

    auto old_type = DB::DataTypeFactory::instance().get("Map(Decimal(9, 2), Nullable(Int32))");
    auto column = old_type->createColumn();
    column->insert(DB::Map{DB::Tuple{DB::DecimalField<DB::Decimal32>(125, 2), DB::Field(Int64(7))}});
    DB::Block block{{std::move(column), old_type, "m"}};
    size_t num_rows = 1;
    DB::ExpressionActions(dag->clone()).execute(block, num_rows);

    const auto & result = block.getByName("m");
    EXPECT_EQ(result.type->getName(), "Map(Decimal(18, 2), Nullable(Int32))");
    DB::Field expected = DB::Map{DB::Tuple{DB::DecimalField<DB::Decimal64>(125, 2), DB::Field(Int64(7))}};
    EXPECT_EQ(DB::applyVisitor(DB::FieldVisitorToString(), (*result.column)[0]), DB::applyVisitor(DB::FieldVisitorToString(), expected));
}

/// A genuinely different nested type inside a list wrapper must still be rejected.
TEST(IcebergSchemaProcessor, RebindingListElementToDifferentTypeStillRejected)
{
    auto first = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"decimal(20,0)"}}]})json");
    auto second = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":{"type":"list","element-id":2,"element-required":false,"element":"decimal(20,2)"}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(first);
    EXPECT_THROW(processor.addIcebergTableSchema(second), DB::Exception);
}

/// Spacing normalization only removes whitespace adjacent to the delimiters '(', ')', '[', ']', ','.
/// Whitespace embedded inside a numeric token is not formatting, so malformed spellings such as
/// "decimal(2 0,0)" or "fixed[1 6]" must NOT canonicalize to a valid type and must still be rejected.
TEST(IcebergSchemaProcessor, GetSimpleTypeDecimalMalformedInnerTokenWhitespaceThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("decimal(2 0,0)"), DB::Exception);
}

TEST(IcebergSchemaProcessor, GetSimpleTypeFixedMalformedInnerTokenWhitespaceThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("fixed[1 6]"), DB::Exception);
}

/// The same malformed spelling must be rejected when it appears as an initial schema type, i.e. the
/// broadened normalization must not let invalid metadata pass through addIcebergTableSchema.
TEST(IcebergSchemaProcessor, InitialSchemaDecimalMalformedInnerTokenWhitespaceThrows)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(2 0,0)"}]})json");
    IcebergSchemaProcessor processor;
    EXPECT_THROW(processor.addIcebergTableSchema(schema), DB::Exception);
}

/// Trailing garbage after the scale token must be rejected. Canonicalizing spacing does not remove
/// whitespace between two digits, so "decimal(20,0 0)" keeps the embedded space; the parser must not
/// stop after reading the scale and silently ignore the rest. This mirrors the fixed[N] handling.
TEST(IcebergSchemaProcessor, GetSimpleTypeDecimalTrailingGarbageInScaleThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("decimal(20,0 0)"), DB::Exception);
}

/// The same malformed scale spelling must be rejected as an initial schema type.
TEST(IcebergSchemaProcessor, InitialSchemaDecimalTrailingGarbageInScaleThrows)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20,0 0)"}]})json");
    IcebergSchemaProcessor processor;
    EXPECT_THROW(processor.addIcebergTableSchema(schema), DB::Exception);
}

/// A new schema-id introduced during evolution is parsed at add time (getSimpleType runs on every
/// field), so a malformed scale in the new schema is rejected when the new schema is added and never
/// reaches the evolution DAG. The old, valid schema-id remains added.
TEST(IcebergSchemaProcessor, SchemaEvolutionDecimalTrailingGarbageInScaleThrows)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(10,2)"}]})json");
    auto new_schema = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"c0","required":false,"type":"decimal(20,2 2)"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    EXPECT_THROW(processor.addIcebergTableSchema(new_schema), DB::Exception);
}

/// A missing scale ("decimal(20,)") or a sign-only scale ("decimal(20,+)") is malformed metadata and
/// must be rejected, not silently read as scale 0. The scale is parsed with readIntText, which throws
/// at end of buffer or on a non-digit, matching how the precision is parsed.
TEST(IcebergSchemaProcessor, GetSimpleTypeDecimalEmptyScaleThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("decimal(20,)"), DB::Exception);
}

TEST(IcebergSchemaProcessor, GetSimpleTypeDecimalSignOnlyScaleThrows)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("decimal(20,+)"), DB::Exception);
}

/// A ClickHouse identifier resolves a flattened name to one column or subcolumn, so a name that two
/// of them share denotes neither. Here a top-level field literally named `s.c` and the `c` element of
/// the struct `s` both flatten to `s.c`, while the sibling element `s.d` stays unambiguous.
TEST(IcebergSchemaProcessor, FlatNameSharedByTopLevelFieldAndStructElement)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[
        {"id":1,"name":"id","required":false,"type":"long"},
        {"id":2,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":3,"name":"c","required":false,"type":"string"},
            {"id":4,"name":"d","required":false,"type":"long"}]}},
        {"id":5,"name":"s.c","required":false,"type":"string"}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(schema);

    EXPECT_FALSE(processor.flatNameIdentifiesOneColumn(0, "s.c"));
    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s.d"));
    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s"));
    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "id"));

    /// The element path tells the two fields apart.
    EXPECT_EQ(processor.tryGetFieldIdByPath(0, {"s", "c"}), 3);
    EXPECT_EQ(processor.tryGetFieldIdByPath(0, {"s.c"}), 5);
    EXPECT_FALSE(processor.tryGetFieldIdByPath(0, {"s", "c", "d"}).has_value());
    EXPECT_FALSE(processor.tryGetFieldIdByPath(1, {"s", "c"}).has_value());
}

/// Subcolumn flattening reaches through an array of structs, so the `b` element of the `s.a` element
/// struct occupies the flattened name `s.a.b` beside the sibling element literally named `a.b`. Their
/// Iceberg full names differ (`s.a.element.b` and `s.a.b`), so field bookkeeping does not see the clash.
TEST(IcebergSchemaProcessor, FlatNameSharedByArrayDescendantAndStructElement)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[
        {"id":1,"name":"id","required":false,"type":"long"},
        {"id":2,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":3,"name":"a","required":false,"type":{"type":"list","element-id":4,"element-required":false,
                "element":{"type":"struct","fields":[{"id":5,"name":"b","required":false,"type":"long"}]}}},
            {"id":6,"name":"a.b","required":false,"type":"long"}]}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(schema);

    EXPECT_FALSE(processor.flatNameIdentifiesOneColumn(0, "s.a.b"));
    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s.a"));
}

/// A name no column or subcolumn of the schema flattens to is not identified either, so an absent
/// name is declined rather than read as unambiguous.
TEST(IcebergSchemaProcessor, FlatNameAbsentFromSchemaIsNotIdentified)
{
    auto schema = parseSchema(R"json({"schema-id":0,"fields":[
        {"id":1,"name":"id","required":false,"type":"long"},
        {"id":2,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":3,"name":"c","required":false,"type":"string"}]}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(schema);

    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s.c"));
    EXPECT_FALSE(processor.flatNameIdentifiesOneColumn(0, "no.such.name"));
}

/// The census counts names rather than marking them, and the paths outlive nothing, so both have to
/// go when a metadata.json copy replaces a schema that came from a manifest header: a retained count
/// reads as a second column sharing the name, and a retained path describes a field that is gone.
TEST(IcebergSchemaProcessor, ReplacingManifestSchemaDropsFlatNamesAndPaths)
{
    auto from_manifest = parseSchema(R"json({"schema-id":0,"fields":[
        {"id":1,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":2,"name":"c","required":false,"type":"string"},
            {"id":3,"name":"dropped","required":false,"type":"long"}]}}]})json");
    auto from_metadata = parseSchema(R"json({"schema-id":0,"fields":[
        {"id":1,"name":"s","required":false,"type":{"type":"struct","fields":[
            {"id":2,"name":"c","required":false,"type":"string"}]}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(
        from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
    ASSERT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s.c"));
    ASSERT_EQ(processor.getFieldPath(0, 3), (DB::Names{"s", "dropped"}));

    processor.addIcebergTableSchema(from_metadata);

    EXPECT_TRUE(processor.flatNameIdentifiesOneColumn(0, "s.c"));
    EXPECT_EQ(processor.getFieldPath(0, 2), (DB::Names{"s", "c"}));
    EXPECT_FALSE(processor.tryGetFieldCharacteristics(0, 3).has_value());
    EXPECT_THROW(processor.getFieldPath(0, 3), DB::Exception);
}

/// A manifest schema without `schema-id` gets 0 only when metadata.json binds 0 to the same fields; every other schema gets a
/// negative id derived from its fields, the same in every processor, so a cluster function worker can register it by itself.
TEST(IcebergSchemaProcessor, ManifestSchemasWithoutIdGetDistinctIds)
{
    const std::string current = R"json({"fields":[{"id":1,"name":"new_name","required":false,"type":"int"}]})json";
    const std::string old = R"json({"fields":[{"id":1,"name":"old_name","required":false,"type":"int"}]})json";
    const std::string older = R"json({"fields":[{"id":1,"name":"oldest_name","required":false,"type":"int"}]})json";

    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"new_name","required":false,"type":"int"}]})json"));
    EXPECT_EQ(processor.addIcebergTableSchemaWithoutId(parseSchema(current)), 0);
    const Int32 old_id = processor.addIcebergTableSchemaWithoutId(parseSchema(old));
    const Int32 older_id = processor.addIcebergTableSchemaWithoutId(parseSchema(older));
    EXPECT_LT(old_id, 0);
    EXPECT_LT(older_id, 0);
    EXPECT_NE(old_id, older_id);
    EXPECT_EQ(processor.addIcebergTableSchemaWithoutId(parseSchema(old)), old_id);
    EXPECT_EQ(processor.getClickHouseTableSchemaById(0)->front().name, "new_name");
    EXPECT_EQ(processor.getClickHouseTableSchemaById(old_id)->front().name, "old_name");
    EXPECT_EQ(processor.getClickHouseTableSchemaById(older_id)->front().name, "oldest_name");

    /// Another processor, which meets the schemas in another order.
    IcebergSchemaProcessor worker;
    worker.addIcebergTableSchema(parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"new_name","required":false,"type":"int"}]})json"));
    EXPECT_EQ(worker.addIcebergTableSchemaWithoutId(parseSchema(older)), older_id);
    EXPECT_EQ(worker.addIcebergTableSchemaWithoutId(parseSchema(old)), old_id);

    /// A placeholder without fields is not registered.
    EXPECT_EQ(processor.addIcebergTableSchemaWithoutId(parseSchema(R"json({"fields":[]})json")), 0);
}

/// A copy of a schema in a manifest header carries no `initial-default`: the identical metadata.json copy replaces it,
/// so a field added with a default reads as that default even if the manifest header copy was registered first.
TEST(IcebergSchemaProcessor, MetadataSchemaWithInitialDefaultReplacesIdenticalManifestHeader)
{
    auto old_schema = parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"i","required":false,"type":"int"}]})json");
    auto from_manifest = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"i","required":false,"type":"int"},
        {"id":2,"name":"j","required":false,"type":"int"}]})json");
    auto from_metadata = parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"i","required":false,"type":"int"},
        {"id":2,"name":"j","required":false,"type":"int","initial-default":-1}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(
        from_manifest, IcebergSchemaProcessor::SchemaSource::ManifestFile, /*tolerate_conflicting_manifest_schemas=*/true);
    auto stale_dag = processor.getSchemaTransformationDagByIds(0, 1);
    processor.addIcebergTableSchema(from_metadata);

    auto dag = processor.getSchemaTransformationDagByIds(0, 1);
    ASSERT_NE(dag, nullptr);
    EXPECT_NE(dag.get(), stale_dag.get());

    auto type = DB::make_intrusive<DB::DataTypeNullable>(DB::make_intrusive<DB::DataTypeInt32>());
    auto column = type->createColumn();
    column->insert(DB::Field(1));
    DB::Block block{{std::move(column), type, "i"}};
    DB::ExpressionActions(dag->clone()).execute(block);
    EXPECT_EQ((*block.getByName("j").column)[0].dump(), DB::Field(-1).dump());
}

TEST(IcebergSchemaProcessor, GetSimpleTypeRejectsInvalidGeoParameters)
{
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("geography(OGC:CRS84, bogus)"), DB::Exception);
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("geography(, spherical)"), DB::Exception);
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("geometry()"), DB::Exception);
    EXPECT_THROW(IcebergSchemaProcessor::getSimpleType("geometryfoo"), DB::Exception);
    EXPECT_NO_THROW(IcebergSchemaProcessor::getSimpleType("geography(OGC:CRS84, Karney)"));
}

/// A manifest header copy is checked only for what reading data needs: AWS S3 Tables writes copies with only some
/// of the columns, whose `identifier-field-ids` can then name a field that is not there. A metadata.json schema is not.
TEST(IcebergSchemaProcessor, ManifestHeaderSchemaSkipsTableRules)
{
    Poco::JSON::Parser parser;
    const std::string json = R"json({"schema-id":0,"identifier-field-ids":[2],"fields":[{"id":1,"name":"ts","required":true,"type":"timestamptz"}]})json";
    IcebergSchemaProcessor from_manifest;
    EXPECT_NO_THROW(from_manifest.addIcebergTableSchema(
        parser.parse(json).extract<Poco::JSON::Object::Ptr>(), IcebergSchemaProcessor::SchemaSource::ManifestFile, true));
    EXPECT_TRUE(from_manifest.hasClickHouseTableSchemaById(0));

    auto metadata = parser
        .parse(R"json({"format-version":2,"schemas":[{"type":"struct","schema-id":0,"identifier-field-ids":[2],"fields":[{"id":1,"name":"ts","required":true,"type":"timestamptz"}]}]})json")
        .extract<Poco::JSON::Object::Ptr>();
    try
    {
        IcebergSchemaProcessor::checkTableSchemas(*metadata);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION) << e.message();
        EXPECT_NE(e.message().find("identifier field id 2 does not exist"), std::string::npos) << e.message();
    }
}

/// A manifest header copy still gets the structural rules: a list without `element-id` is rejected.
TEST(IcebergSchemaProcessor, ManifestHeaderSchemaStructuralRulesAreChecked)
{
    Poco::JSON::Parser parser;
    const std::string json = R"json({"schema-id":1,"fields":[{"id":1,"name":"l","required":false,"type":{"type":"list","element-required":false,"element":"long"}}]})json";
    IcebergSchemaProcessor from_manifest;
    try
    {
        from_manifest.addIcebergTableSchema(
            parser.parse(json).extract<Poco::JSON::Object::Ptr>(), IcebergSchemaProcessor::SchemaSource::ManifestFile, true);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION) << e.message();
        EXPECT_NE(e.message().find("has no 'element-id'"), std::string::npos) << e.message();
    }
    EXPECT_FALSE(from_manifest.hasClickHouseTableSchemaById(1));
}

/// A change between a nested and a primitive type, or between two kinds of nested types, is not a valid
/// promotion, also inside a nested type.
TEST(IcebergSchemaProcessor, NestedTypeKindChangeRejected)
{
    const std::vector<std::pair<std::string, std::string>> changes = {
        {R"json({"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":{"type":"struct","fields":[{"id":3,"name":"y","required":false,"type":"int"}]}}]})json",
         R"json({"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":"int"}]})json"},
        {R"json({"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":"int"}]})json",
         R"json({"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":{"type":"struct","fields":[{"id":3,"name":"y","required":false,"type":"int"}]}}]})json"},
        {R"json({"type":"list","element-id":2,"element-required":false,"element":"int"})json",
         R"json({"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":"int"}]})json"},
    };
    for (const auto & [old_type, new_type] : changes)
    {
        IcebergSchemaProcessor processor;
        processor.addIcebergTableSchema(parseSchema(R"json({"schema-id":0,"fields":[{"id":1,"name":"v","required":false,"type":)json" + old_type + "}]}"));
        processor.addIcebergTableSchema(parseSchema(R"json({"schema-id":1,"fields":[{"id":1,"name":"v","required":false,"type":)json" + new_type + "}]}"));
        try
        {
            processor.getSchemaTransformationDagByIds(0, 1);
            FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION for " << old_type << " -> " << new_type;
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION) << e.message();
        }
    }
}

/// Iceberg v3 allows promoting `unknown` to any type, including a nested one.
TEST(IcebergSchemaProcessor, NestedUnknownPromotedToStruct)
{
    auto old_schema = parseSchema(
        R"json({"schema-id":0,"fields":[{"id":1,"name":"v","required":false,"type":{"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":"unknown"}]}}]})json");
    auto new_schema = parseSchema(
        R"json({"schema-id":1,"fields":[{"id":1,"name":"v","required":false,"type":{"type":"struct","fields":[{"id":2,"name":"x","required":false,"type":{"type":"struct","fields":[{"id":3,"name":"y","required":false,"type":"int"}]}}]}}]})json");
    IcebergSchemaProcessor processor;
    processor.addIcebergTableSchema(old_schema);
    processor.addIcebergTableSchema(new_schema);
    EXPECT_NO_THROW(processor.getSchemaTransformationDagByIds(0, 1));
}
