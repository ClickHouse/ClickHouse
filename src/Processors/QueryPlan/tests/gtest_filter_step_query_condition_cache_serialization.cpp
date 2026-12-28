#include <gtest/gtest.h>

#include <optional>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>

namespace DB
{
void registerFilterStep(QueryPlanStepRegistry & registry);
}

using namespace DB;

/// Pins the wire format of the query condition cache key carried by `Filter` step version 1: the key
/// survives `serialize -> deserialize -> serialize`, and neither a stream for a peer that only reads
/// version 0 nor a cache-key serialization contains it.

namespace
{

constexpr auto step_name = "Filter";
constexpr UInt64 plan_version_with_condition = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FILTER_QUERY_CONDITION_CACHE;
constexpr UInt8 condition_flag = 8;

/// A registry holding just the step under test, registered the way `registerPlanSteps` registers it.
QueryPlanStepRegistry & stepRegistry()
{
    static QueryPlanStepRegistry registry;
    static const bool registered = []
    {
        registerFilterStep(registry);
        return true;
    }();
    (void)registered;
    return registry;
}

SharedHeader makeHeader()
{
    auto type = make_intrusive<DataTypeUInt8>();
    return std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "f")}));
}

FilterStep makeStep(const SharedHeader & header)
{
    return FilterStep(header, ActionsDAG(header->getNamesAndTypesList()), "f", /*remove_filter_column_=*/ false);
}

String serializeStep(
    const IQueryPlanStep & step, UInt64 version, const SharedHeader & header, bool for_cache_key = false,
    std::optional<UInt64> step_version = std::nullopt)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    registry.for_cache_key = for_cache_key;
    IQueryPlanStep::Serialization ctx{
        out, registry, QueryPlanSerializationVersion(version), step_version.value_or(stepRegistry().versionToWrite(step_name, version)),
        for_cache_key, header.get()};
    step.serialize(ctx);
    return out.str();
}

std::unique_ptr<FilterStep> deserializeStep(const String & bytes, UInt64 version, const SharedHeader & header)
{
    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    SharedHeaders input_headers{header};
    QueryPlanSerializationSettings settings;

    const UInt64 step_version = stepRegistry().versionToWrite(step_name, version);
    stepRegistry().checkVersionReadable(step_name, step_version);
    IQueryPlanStep::Deserialization ctx{
        in, registry, getContext().context, input_headers, header, settings, QueryPlanSerializationVersion(version), step_version};

    auto step = FilterStep::deserialize(ctx);
    EXPECT_TRUE(in.eof()) << "the step left unread bytes in the stream";
    return std::unique_ptr<FilterStep>(assert_cast<FilterStep *>(step.release()));
}

UInt8 flagsByte(const String & bytes)
{
    return static_cast<UInt8>(bytes.at(0));
}

}

TEST(FilterStepQueryConditionCacheSerialization, StepVersions)
{
    EXPECT_EQ(stepRegistry().versionToWrite(step_name, plan_version_with_condition - 1), 0u);
    /// Version 2, which carries the late row-level filter mark, is introduced by the same plan version.
    EXPECT_EQ(stepRegistry().versionToWrite(step_name, plan_version_with_condition), 2u);
}

TEST(FilterStepQueryConditionCacheSerialization, ConditionSurvivesRoundTrip)
{
    auto header = makeHeader();
    auto step = makeStep(header);
    step.setConditionForQueryConditionCache(0x1234567890abcdefULL, "greater(a, 10_UInt8)");

    String first = serializeStep(step, plan_version_with_condition, header);
    EXPECT_EQ(flagsByte(first) & condition_flag, condition_flag);

    auto restored = deserializeStep(first, plan_version_with_condition, header);
    ASSERT_TRUE(restored->hasConditionForQueryConditionCache());
    EXPECT_EQ(serializeStep(*restored, plan_version_with_condition, header), first);
}

TEST(FilterStepQueryConditionCacheSerialization, OlderPeerGetsNoCondition)
{
    auto header = makeHeader();
    auto step = makeStep(header);
    step.setConditionForQueryConditionCache(42, "greater(a, 10_UInt8)");

    String bytes = serializeStep(step, plan_version_with_condition - 1, header);
    EXPECT_EQ(flagsByte(bytes) & condition_flag, 0);

    auto restored = deserializeStep(bytes, plan_version_with_condition - 1, header);
    EXPECT_FALSE(restored->hasConditionForQueryConditionCache());
}

TEST(FilterStepQueryConditionCacheSerialization, RowLevelFilterMarkSurvivesRoundTrip)
{
    auto header = makeHeader();
    auto step = makeStep(header);
    step.markAsRowLevelFilterAfterRead();
    step.setConditionForQueryConditionCache(42, "greater(a, 10_UInt8)");

    auto restored = deserializeStep(serializeStep(step, plan_version_with_condition, header), plan_version_with_condition, header);
    EXPECT_TRUE(restored->isRowLevelFilterAfterRead());
    EXPECT_TRUE(restored->hasConditionForQueryConditionCache());

    /// A peer that does not know the mark would evaluate the filters of the query on the rows this one rejects.
    EXPECT_THROW(serializeStep(step, plan_version_with_condition - 1, header), Exception);
    EXPECT_THROW(serializeStep(step, plan_version_with_condition, header, /*for_cache_key=*/ false, /*step_version=*/ 1), Exception);

    auto unmarked = makeStep(header);
    EXPECT_FALSE(deserializeStep(serializeStep(unmarked, plan_version_with_condition, header), plan_version_with_condition, header)
                     ->isRowLevelFilterAfterRead());
}

/// The key is set on only one of the two plans whose hashes automatic parallel replicas compare.
TEST(FilterStepQueryConditionCacheSerialization, CacheKeyOmitsCondition)
{
    auto header = makeHeader();
    auto with_condition = makeStep(header);
    with_condition.setConditionForQueryConditionCache(42, "greater(a, 10_UInt8)");
    auto without_condition = makeStep(header);

    EXPECT_EQ(
        serializeStep(with_condition, plan_version_with_condition, header, /*for_cache_key=*/ true),
        serializeStep(without_condition, plan_version_with_condition, header, /*for_cache_key=*/ true));
}

TEST(FilterStepQueryConditionCacheSerialization, NoConditionWritesNoExtraBytes)
{
    auto header = makeHeader();
    auto step = makeStep(header);

    /// The same plan version: the actions DAG has its own version, which can differ between plan versions.
    EXPECT_EQ(
        serializeStep(step, plan_version_with_condition, header),
        serializeStep(step, plan_version_with_condition, header, /*for_cache_key=*/ false, /*step_version=*/ 0));

    auto restored = deserializeStep(serializeStep(step, plan_version_with_condition, header), plan_version_with_condition, header);
    EXPECT_FALSE(restored->hasConditionForQueryConditionCache());
}
