#include <gtest/gtest.h>

#include <Core/BaseSettings.h>
#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

namespace DB
{
void registerDistinctStep(QueryPlanStepRegistry & registry);
void registerSortingStep(QueryPlanStepRegistry & registry);
void registerJoinStep(QueryPlanStepRegistry & registry);
void registerLimitByStep(QueryPlanStepRegistry & registry);

namespace Setting
{
    extern const SettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
}
}

using namespace DB;

namespace
{

SharedHeader makeHeader(const String & name)
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, name)});
}

class ExternalMergeFanIn : public testing::TestWithParam<String>
{
protected:
    QueryPlanStepRegistry registry;

    void SetUp() override
    {
        registerDistinctStep(registry);
        registerSortingStep(registry);
        registerJoinStep(registry);
        registerLimitByStep(registry);
    }

    [[nodiscard]] QueryPlanStepPtr makeStep(size_t fan_in, bool preserve_input_order = false) const
    {
        auto header = makeHeader("k");
        if (GetParam() == "Distinct" || GetParam() == "PreDistinct")
        {
            DistinctStep::Settings settings;
            settings.max_external_merge_fan_in = fan_in;
            auto step = std::make_unique<DistinctStep>(
                header, settings, /*limit_hint_=*/ 0, Names{"k"}, GetParam() == "PreDistinct");
            if (preserve_input_order)
                step->preserveInputOrder();
            return step;
        }

        if (GetParam() == "LimitBy")
        {
            LimitByStep::Settings settings;
            settings.max_external_merge_fan_in = fan_in;
            auto step = std::make_unique<LimitByStep>(
                header, settings, /*group_length_=*/ 1, /*group_offset_=*/ 0, Names{"k"});
            if (preserve_input_order)
            {
                SortDescription input_order;
                input_order.emplace_back("k", 1, 1);
                step->preserveInputOrder(std::move(input_order));
            }
            return step;
        }

        QueryPlanSerializationSettings plan_settings;
        SortingStep::Settings settings(plan_settings);
        settings.max_external_merge_fan_in = fan_in;
        if (GetParam() == "Sorting")
        {
            SortDescription description;
            description.emplace_back("k", 1, 1);
            return std::make_unique<SortingStep>(header, description, /*limit_=*/ 0, settings);
        }

        auto right_header = makeHeader("r");
        JoinExpressionActions actions(*header, *right_header);
        auto dag = actions.getActionsDAG();
        for (const auto * input : dag->getInputs())
            dag->getOutputs().push_back(input);
        auto actions_after_join = dag->getOutputs();
        return std::make_unique<JoinStepLogical>(
            header, right_header, JoinOperator{}, std::move(actions), std::move(actions_after_join),
            JoinSettings(plan_settings, DBMS_QUERY_PLAN_SERIALIZATION_VERSION), settings);
    }

    [[nodiscard]] String serializeStep(const IQueryPlanStep & step, UInt64 plan_version, UInt64 step_version) const
    {
        QueryPlanSerializationSettings settings;
        step.serializeSettings(settings, plan_version);
        WriteBufferFromOwnString out;
        settings.write(out);
        SerializedSetsRegistry sets;
        IQueryPlanStep::Serialization ctx(out, sets, QueryPlanSerializationVersion(plan_version), step_version);
        step.serialize(ctx);
        return out.str();
    }

    [[nodiscard]] QueryPlanStepPtr deserializeStep(
        const String & bytes, const IQueryPlanStep & original, UInt64 plan_version, UInt64 step_version) const
    {
        registry.checkVersionReadable(GetParam(), step_version);
        ReadBufferFromString in(bytes);
        QueryPlanSerializationSettings settings;
        settings.read(in);
        DeserializedSetsRegistry sets;
        IQueryPlanStep::Deserialization ctx(
            in, sets, getContext().context, original.getInputHeaders(), original.getOutputHeader(), settings,
            QueryPlanSerializationVersion(plan_version), step_version);
        auto step = registry.createStep(GetParam(), ctx);
        EXPECT_TRUE(in.eof());
        return step;
    }

    [[nodiscard]] UInt64 restoredFanIn(const IQueryPlanStep & step) const
    {
        QueryPlanSerializationSettings settings;
        const auto version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
        step.serializeSettings(settings, version);
        return settings[QueryPlanSerializationSetting::max_external_merge_fan_in];
    }
};

}

TEST_P(ExternalMergeFanIn, CurrentPlanVersionPreservesTheSetting)
{
    const auto version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
    const auto step_version = registry.versionToWrite(GetParam(), version);
    for (const size_t fan_in : {2, 64, 128})
    {
        SCOPED_TRACE(fan_in);
        const auto step = makeStep(fan_in);
        const auto bytes = serializeStep(*step, version, step_version);
        EXPECT_NE(bytes.find("max_external_merge_fan_in"), String::npos);
        const auto restored = deserializeStep(bytes, *step, version, step_version);
        EXPECT_EQ(restoredFanIn(*restored), fan_in);
    }
}

TEST_P(ExternalMergeFanIn, UnlimitedFanInIsNotWritten)
{
    const auto version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
    const auto step_version = registry.versionToWrite(GetParam(), version);
    const bool distinct = GetParam() == "Distinct" || GetParam() == "PreDistinct";
    for (const bool use_compatibility : {false, true})
    {
        SCOPED_TRACE(use_compatibility);
        Settings query_settings;
        if (use_compatibility)
            query_settings.set("compatibility", "26.11");
        else
            query_settings[Setting::max_external_merge_fan_in] = 0;
        ASSERT_EQ(query_settings[Setting::max_external_merge_fan_in], 0);

        const auto step = makeStep(query_settings[Setting::max_external_merge_fan_in], /*preserve_input_order=*/ true);
        const auto bytes = serializeStep(*step, version, step_version);
        EXPECT_EQ(bytes.find("max_external_merge_fan_in"), String::npos);
        const auto restored = deserializeStep(bytes, *step, version, step_version);
        EXPECT_EQ(restoredFanIn(*restored), 0);

        /// Disabling bounded merging must still carry the order requirement for external `DISTINCT`.
        if (distinct)
            EXPECT_TRUE(static_cast<const DistinctStep &>(*restored).preservesInputOrder());
    }
}

TEST_P(ExternalMergeFanIn, OlderPlanVersionOmitsTheSetting)
{
    const auto step = makeStep(2);
    const UInt64 version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN - 1;
    const auto step_version = registry.versionToWrite(GetParam(), version);
    const auto bytes = serializeStep(*step, version, step_version);
    EXPECT_EQ(bytes.find("max_external_merge_fan_in"), String::npos);
    const auto restored = deserializeStep(bytes, *step, version, step_version);
    EXPECT_EQ(restoredFanIn(*restored), 0);
}

INSTANTIATE_TEST_SUITE_P(
    Steps, ExternalMergeFanIn, testing::Values("Sorting", "Distinct", "PreDistinct", "LimitBy", "Join"),
    [](const testing::TestParamInfo<String> & test_parameter) { return test_parameter.param; });

TEST(ExternalMergeFanInSettings, InvalidSerializedValueIsRejected)
{
    /// No peer can set 1 either, so the test writes the serialized setting by hand, as
    /// `BaseSettings::write` does.
    WriteBufferFromOwnString out;
    BaseSettingsHelpers::writeString("max_external_merge_fan_in", out);
    BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags{}, out);
    BaseSettingsHelpers::writeString("1", out);
    BaseSettingsHelpers::writeString(std::string_view{}, out);

    QueryPlanSerializationSettings settings;
    ReadBufferFromString in(out.str());
    EXPECT_THROW(settings.read(in), Exception);
}
