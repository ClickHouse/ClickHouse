#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Common/tests/gtest_global_context.h>

using namespace DB;

namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;

SharedHeader makeHeader()
{
    auto type = DB::make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "number")}));
}

std::unique_ptr<LimitByStep> makeStep(const SharedHeader & header, bool always_read_till_end)
{
    return std::make_unique<LimitByStep>(header, LimitByStep::Settings{}, 2, 1, Names{"number"}, always_read_till_end);
}

String serializeStep(const IQueryPlanStep & step, UInt64 version)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    IQueryPlanStep::Serialization ctx(out, registry, QueryPlanSerializationVersion(version));
    step.serialize(ctx);
    return out.str();
}

std::unique_ptr<LimitByStep> deserializeStep(const String & bytes, const SharedHeader & header, UInt64 version)
{
    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    QueryPlanSerializationSettings settings;
    ContextPtr context = getContext().context;

    SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization ctx(
        in, registry, context, input_headers, header, settings, QueryPlanSerializationVersion(version));

    auto step = LimitByStep::deserialize(ctx);
    EXPECT_TRUE(in.eof());

    return std::unique_ptr<LimitByStep>(static_cast<LimitByStep *>(step.release()));
}

}

TEST(LimitByStepSerialization, FlagRoundTripsAtCurrentVersion)
{
    auto header = makeHeader();

    for (bool always_read_till_end : {false, true})
    {
        auto step = makeStep(header, always_read_till_end);
        const String bytes = serializeStep(*step, current_version);
        auto restored = deserializeStep(bytes, header, current_version);

        EXPECT_EQ(restored->alwaysReadTillEnd(), always_read_till_end);
        EXPECT_EQ(bytes, serializeStep(*restored, current_version));
    }
}
