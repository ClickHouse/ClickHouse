#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanSerializationCapabilities.h>
#include <Core/SerializationVersions.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/tests/gtest_register_query_plan_steps.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>
#include <Core/QueryPlanProtocolDefines.h>

using namespace DB;

namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}
}

namespace
{

constexpr UInt64 binary_formats = 1ULL << static_cast<UInt8>(QueryPlanSerializationFormat::Binary);

QueryPlanSerializationCapabilities peer(UInt64 min_version, UInt64 max_version, UInt64 formats = binary_formats)
{
    return {.min_version = min_version, .max_version = max_version, .formats = formats};
}

void expectNoCommonSerialization(const QueryPlanSerializationCapabilities & capabilities)
{
    try
    {
        chooseQueryPlanSerialization(capabilities);
        FAIL() << "Expected NOT_IMPLEMENTED for a peer that supports " << capabilities.toString();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NOT_IMPLEMENTED) << e.message();
    }
}

QueryPlan makeSourcePlan()
{
    tryRegisterReadNothingStep();

    auto type = make_intrusive<DataTypeUInt64>();
    auto header = std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "k")}));
    QueryPlan plan;
    plan.addStep(ReadNothingStep::create(header));
    return plan;
}

}

TEST(QueryPlanSerializationCapabilities, DefaultIsThisBinary)
{
    const QueryPlanSerializationCapabilities own;
    EXPECT_EQ(own.min_version, DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION);
    EXPECT_EQ(own.max_version, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    EXPECT_EQ(own.formats, DBMS_QUERY_PLAN_SERIALIZATION_FORMATS);
    EXPECT_TRUE(own.supportsFormat(QueryPlanSerializationFormat::Binary));

    const QueryPlanSerializationChoice choice;
    EXPECT_EQ(UInt64{choice.version}, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    EXPECT_TRUE(own.supports(choice));
}

TEST(QueryPlanSerializationCapabilities, ChoosesTheHighestCommonVersion)
{
    const UInt64 min = QueryPlanSerializationVersion::min;
    const UInt64 max = QueryPlanSerializationVersion::max;

    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(peer(min, max)).version}, max);
    /// An older peer.
    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(peer(min, min)).version}, min);
    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(peer(0, min)).version}, min);
    /// A newer peer that still reads the version of this binary.
    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(peer(max, max + 10)).version}, max);
    EXPECT_EQ(chooseQueryPlanSerialization(peer(min, max)).format, QueryPlanSerializationFormat::Binary);
}

TEST(QueryPlanSerializationCapabilities, RejectsDisjointVersions)
{
    const UInt64 min = QueryPlanSerializationVersion::min;
    const UInt64 max = QueryPlanSerializationVersion::max;

    /// A newer peer that does not read the versions of this binary anymore.
    expectNoCommonSerialization(peer(max + 1, max + 1));
    /// An older peer below the minimum of this binary.
    expectNoCommonSerialization(peer(0, min - 1));
    /// An empty range.
    expectNoCommonSerialization(peer(max, min));
}

TEST(QueryPlanSerializationCapabilities, RejectsDisjointFormats)
{
    const UInt64 min = QueryPlanSerializationVersion::min;
    const UInt64 max = QueryPlanSerializationVersion::max;

    expectNoCommonSerialization(peer(min, max, 0));
    expectNoCommonSerialization(peer(min, max, binary_formats << 1));
    /// A common format among unknown ones.
    EXPECT_EQ(chooseQueryPlanSerialization(peer(min, max, binary_formats | (binary_formats << 5))).format,
        QueryPlanSerializationFormat::Binary);
}

TEST(QueryPlanSerializationCapabilities, LegacyPeer)
{
    const UInt64 min = QueryPlanSerializationVersion::min;
    const UInt64 max = QueryPlanSerializationVersion::max;

    /// A peer below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION`, or a connection before `Hello`.
    expectNoCommonSerialization(QueryPlanSerializationCapabilities::legacyPeer(0));
    expectNoCommonSerialization(QueryPlanSerializationCapabilities::legacyPeer(min - 1));
    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(QueryPlanSerializationCapabilities::legacyPeer(min)).version}, min);
    EXPECT_EQ(UInt64{chooseQueryPlanSerialization(QueryPlanSerializationCapabilities::legacyPeer(max + 1)).version}, max);
    EXPECT_EQ(QueryPlanSerializationCapabilities::legacyPeer(max).formats, binary_formats);
}

TEST(QueryPlanSerializationCapabilities, CachedChoice)
{
    const UInt64 min = QueryPlanSerializationVersion::min;
    const UInt64 max = QueryPlanSerializationVersion::max;
    const QueryPlanSerializationChoice cached{.version = QueryPlanSerializationVersion(max), .format = QueryPlanSerializationFormat::Binary};

    EXPECT_TRUE(peer(min, max).supports(cached));
    EXPECT_FALSE(peer(min, max - 1).supports(cached));
    EXPECT_FALSE(peer(min, max, binary_formats << 1).supports(cached));
}

TEST(QueryPlanSerializationCapabilities, ComponentVersions)
{
    EXPECT_FALSE(QueryPlanSerializationVersion(21).actionsDAGVersion().isVersioned());
    EXPECT_FALSE(QueryPlanSerializationVersion(22).actionsDAGVersion().isVersioned());
    EXPECT_EQ(QueryPlanSerializationVersion(23).actionsDAGVersion().get(), 1u);
    EXPECT_EQ(QueryPlanSerializationVersion().actionsDAGVersion().get(), ActionsDAGSerializationVersion::max);

    EXPECT_EQ(QueryPlanSerializationVersion(21).dataTypeEncodingVersion().get(), 0u);
    EXPECT_EQ(QueryPlanSerializationVersion(23).dataTypeEncodingVersion().get(), 0u);
    EXPECT_EQ(QueryPlanSerializationVersion().dataTypeEncodingVersion().get(), DataTypeBinaryEncodingVersion::max);

    for (const UInt64 version : {UInt64{21}, UInt64{23}, QueryPlanSerializationVersion::max})
        EXPECT_EQ(
            QueryPlanSerializationVersion(version).actionsDAGVersion().dataTypeEncodingVersion().get(),
            QueryPlanSerializationVersion(version).dataTypeEncodingVersion().get()) << version;
}

TEST(QueryPlanSerializationCapabilities, UnsupportedChoiceWritesNothing)
{
    const auto plan = makeSourcePlan();
    for (const UInt64 version : {UInt64{0}, QueryPlanSerializationVersion::min - 1, QueryPlanSerializationVersion::max + 1})
    {
        WriteBufferFromOwnString out;
        EXPECT_THROW(plan.serialize(out, QueryPlanSerializationChoice{.version = QueryPlanSerializationVersion(version), .format = QueryPlanSerializationFormat::Binary}), Exception) << version;
        out.finalize();
        EXPECT_TRUE(out.str().empty()) << version;
    }

    WriteBufferFromOwnString out;
    /// A format that this binary does not know, as a peer could send it.
    const auto unknown_format = static_cast<QueryPlanSerializationFormat>(1); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    EXPECT_THROW(plan.serialize(out, QueryPlanSerializationChoice{.version = QueryPlanSerializationVersion(), .format = unknown_format}), Exception);
    out.finalize();
    EXPECT_TRUE(out.str().empty());
}

TEST(QueryPlanSerializationCapabilities, PlanHeaderOfEachSupportedVersion)
{
    const auto plan = makeSourcePlan();
    for (UInt64 version = QueryPlanSerializationVersion::min; version <= QueryPlanSerializationVersion::max; ++version)
    {
        WriteBufferFromOwnString out;
        plan.serialize(out, QueryPlanSerializationChoice{.version = QueryPlanSerializationVersion(version), .format = QueryPlanSerializationFormat::Binary});
        out.finalize();
        const auto data = out.str();

        /// The version, then from version 23 the format `Binary`, then `max_threads` (0).
        ASSERT_GE(data.size(), 3u);
        EXPECT_EQ(static_cast<UInt8>(data[0]), version);
        EXPECT_EQ(data[1], 0);
        if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT)
            EXPECT_EQ(data[2], 0);

        ReadBufferFromString in(data);
        auto plan_and_sets = QueryPlan::deserialize(in, getContext().context, /*max_type_complexity=*/ 0);
        EXPECT_TRUE(in.eof()) << version;
    }
}
