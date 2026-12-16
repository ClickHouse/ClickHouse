#include <gtest/gtest.h>

#include <algorithm>

#include <Core/Block.h>
#include <Core/ProtocolDefines.h>
#include <Core/SettingsQuirks.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/SetSerialization.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#include <Poco/TemporaryFile.h>

namespace DB
{
void registerDistinctStep(QueryPlanStepRegistry & registry);

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_external_distinct;
    extern const QueryPlanSerializationSettingsDouble max_bytes_ratio_before_external_distinct;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 temporary_files_buffer_size;
}
}

using namespace DB;

/// External `DISTINCT` thresholds are serialized only to peers whose plan version supports them.
/// The reader of the step settings in an older peer rejects unknown setting names, so older peers receive
/// neither threshold and use in-memory execution with its memory requirements.
///
/// Step version 1 carries the input-order flag and is introduced at the same global version. Older
/// peers preserve input order through their in-memory execution; newer peers receive the requirement
/// for order restoration after spilling.
///
/// Step version 2 carries the limit hint. Older peers run the step without it, which only reads more.
/// Step version 3 carried two flags of a `DISTINCT` after a set operation run as a join. They are written as false now.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_setting_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_DISTINCT - 1;
constexpr UInt64 pre_limit_hint_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_LIMIT_HINT - 1;

SharedHeader makeHeader()
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "k")}));
}

QueryPlanSerializationSettings serializeDistinctStep(const DistinctStep::Settings & distinct_settings, UInt64 version)
{
    DistinctStep step(makeHeader(), distinct_settings, /*limit_hint_=*/0, Names{"k"}, /*pre_distinct_=*/false);

    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    return settings;
}

/// Serializes the step without its settings at the given version.
String serializeStep(const DistinctStep & step, UInt64 version, UInt64 step_version, bool for_cache_key)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialized_sets;
    serialized_sets.for_cache_key = for_cache_key;
    IQueryPlanStep::Serialization serialization{out, serialized_sets, for_cache_key, version, step_version};
    step.serialize(serialization);
    return out.str();
}

DistinctStep makeStep(const SharedHeader & header, bool preserve_input_order, bool pre_distinct = false)
{
    DistinctStep step(header, DistinctStep::Settings{}, /*limit_hint_=*/0, Names{"k"}, pre_distinct);
    if (preserve_input_order)
        step.preserveInputOrder();
    return step;
}

/// Round-trips a step through its own `serialize` and `deserialize` at the given version, the way a peer
/// at that version reads it, with the plan settings that the step takes its own settings from.
std::unique_ptr<DistinctStep> roundTrip(
    const DistinctStep & step, const SharedHeader & header, UInt64 version, UInt64 step_version,
    const QueryPlanSerializationSettings & settings = {})
{
    const String bytes = serializeStep(step, version, step_version, /*for_cache_key=*/ false);
    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry deserialized_sets;
    const SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization deserialization{
        in, deserialized_sets, {}, getContext().context, input_headers, header, settings,
        /*max_type_complexity=*/ 0, version, step_version, /*skipping=*/ false};
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    registry.checkVersionReadable(step.getSerializationName(), step_version);
    auto restored = registry.createStep(step.getSerializationName(), deserialization);
    EXPECT_TRUE(in.eof());
    return std::unique_ptr<DistinctStep>(static_cast<DistinctStep *>(restored.release()));
}

/// Checks whether the settings stream contains the given setting name.
bool wireCarries(const QueryPlanSerializationSettings & settings, std::string_view name)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains(name);
}

}

TEST(ExternalDistinctPlanSetting, CarriedTowardsAPeerThatKnowsTheNames)
{
    DistinctStep::Settings distinct_settings;
    distinct_settings.max_bytes_before_external_distinct = 123;
    distinct_settings.max_bytes_ratio_before_external_distinct = 0.3;

    const auto settings = serializeDistinctStep(distinct_settings, current_version);
    EXPECT_TRUE(wireCarries(settings, "max_bytes_before_external_distinct"));
    EXPECT_TRUE(wireCarries(settings, "max_bytes_ratio_before_external_distinct"));
}

TEST(ExternalDistinctPlanSetting, NotCarriedTowardsAPeerThatPredatesTheNames)
{
    /// Neither name may appear towards an older peer - it would reject the whole plan.
    DistinctStep::Settings distinct_settings;
    distinct_settings.max_bytes_before_external_distinct = 123;
    distinct_settings.max_bytes_ratio_before_external_distinct = 0.3;

    const auto settings = serializeDistinctStep(distinct_settings, pre_setting_version);
    EXPECT_FALSE(wireCarries(settings, "max_bytes_before_external_distinct"));
    EXPECT_FALSE(wireCarries(settings, "max_bytes_ratio_before_external_distinct"));
}

TEST(ExternalDistinctPlanSetting, DisabledStepCarriesExplicitZerosToAPeerThatKnowsTheNames)
{
    /// An assignment marks a plan setting as changed whatever the value, so a step with external `DISTINCT`
    /// disabled (e.g. the internal `DISTINCT` steps built with the default-constructed settings) ships
    /// explicit zeros to a peer at the current version: the initiator's decision reaches the receiver
    /// instead of being left to its defaults.
    const auto settings = serializeDistinctStep(DistinctStep::Settings{}, current_version);
    EXPECT_TRUE(wireCarries(settings, "max_bytes_before_external_distinct"));
    EXPECT_TRUE(wireCarries(settings, "max_bytes_ratio_before_external_distinct"));
}

TEST(ExternalDistinctPlanSetting, DefaultsToPreFeatureBehaviorWhenAbsent)
{
    /// A new worker reading a plan of an initiator that predates external `DISTINCT` does not receive the
    /// thresholds at all. Its defaults must preserve the behavior of that initiator (no spilling) instead
    /// of arming a mode the initiator could not have selected.
    QueryPlanSerializationSettings settings;
    EXPECT_EQ(settings[QueryPlanSerializationSetting::max_bytes_before_external_distinct], 0);
    EXPECT_EQ(settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_distinct], 0.);
}

TEST(ExternalDistinctPlanSetting, TemporaryFilesBufferSizeIsClampedOnDeserialization)
{
    /// The plan settings bypass the sanity clamp of the query settings, so the step clamps the buffer size
    /// itself, like the other consumers of temporary files: a serialized plan cannot make the receiver
    /// allocate an out-of-range temporary-file buffer.
    QueryPlanSerializationSettings plan_settings;
    plan_settings[QueryPlanSerializationSetting::temporary_files_buffer_size] = MAX_TEMPORARY_FILES_BUFFER_SIZE + 1;
    EXPECT_EQ(DistinctStep::Settings(plan_settings).temporary_files_buffer_size, MAX_TEMPORARY_FILES_BUFFER_SIZE);
}

TEST(ExternalDistinctPlanSetting, MaxBlockSizeRoundTripsOnDeserialization)
{
    /// The plan-level `max_block_size` is a non-zero setting like its query-level counterpart, so restoring
    /// the step only has to preserve the serialized value.
    for (const UInt64 max_block_size : {UInt64{1}, UInt64{DEFAULT_BLOCK_SIZE}})
    {
        SCOPED_TRACE(max_block_size);
        QueryPlanSerializationSettings plan_settings;
        plan_settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;

        WriteBufferFromOwnString out;
        plan_settings.write(out);
        ReadBufferFromString in(out.str());
        QueryPlanSerializationSettings restored_settings;
        restored_settings.read(in);

        EXPECT_EQ(DistinctStep::Settings(restored_settings).max_block_size, max_block_size);
    }
}

TEST(ExternalDistinctPlanSetting, InputOrderFlagRoundTripsAtTheCurrentVersion)
{
    const auto header = makeHeader();
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    for (const bool preliminary : {false, true})
    {
        const auto step = makeStep(header, /*preserve_input_order=*/ true, preliminary);
        const auto step_version = registry.versionToWrite(step.getSerializationName(), current_version);
        EXPECT_EQ(step_version, 3);
        EXPECT_TRUE(roundTrip(step, header, current_version, step_version)->preservesInputOrder());
    }
}

TEST(ExternalDistinctPlanSetting, InputOrderFlagIsNotCarriedTowardsAnOlderPeer)
{
    /// The older peer reads the step in its own format, without the flag; it runs the in-memory `DISTINCT`,
    /// which keeps the input order by construction.
    const auto header = makeHeader();
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    for (const bool preliminary : {false, true})
    {
        const auto step = makeStep(header, /*preserve_input_order=*/ true, preliminary);
        const auto step_version = registry.versionToWrite(step.getSerializationName(), pre_setting_version);
        EXPECT_EQ(step_version, 0);
        EXPECT_FALSE(roundTrip(step, header, pre_setting_version, step_version)->preservesInputOrder());
    }
}

TEST(ExternalDistinctPlanSetting, VersionZeroIsReadableAtTheCurrentPlanVersion)
{
    /// Peers can share a global plan version while supporting different step versions. Version 0
    /// carries no input-order flag, even when the global version supports external `DISTINCT`.
    const auto header = makeHeader();
    for (const bool preliminary : {false, true})
        EXPECT_FALSE(roundTrip(
            makeStep(header, /*preserve_input_order=*/ true, preliminary), header, current_version, /*step_version=*/ 0)
            ->preservesInputOrder());
}

TEST(ExternalDistinctPlanSetting, StepWithoutInputOrderFlagKeepsInMemoryExecution)
{
    /// A release that predates the input-order flag writes the step at step version 0 and keeps its
    /// input order by in-memory execution. The reader cannot tell whether the order matters, so it
    /// executes the step in memory as well. Such a plan carries no spill thresholds, and only a memory
    /// scheduler could make the step spill; the scheduler needs a running query, so a spill threshold
    /// stands in for it here. The same step at step version 1 spills.
    const auto header = makeHeader();
    Poco::TemporaryFile directory;
    directory.createDirectories();
    auto disk = std::make_shared<DiskLocal>("external_distinct_plan_setting_tmp", directory.path() + "/");
    BuildQueryPipelineSettings build_settings(getContext().context);
    build_settings.temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(
        TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("external_distinct_plan_setting_tmp", disk, 0));

    DistinctStep::Settings spill_settings;
    spill_settings.max_bytes_before_external_distinct = 1;
    const auto plan_settings = serializeDistinctStep(spill_settings, current_version);

    for (const UInt64 step_version : {0, 1})
    {
        SCOPED_TRACE(step_version);
        const UInt64 version = step_version == 0 ? pre_setting_version : current_version;
        const auto step = roundTrip(makeStep(header, /*preserve_input_order=*/ false), header, version, step_version, plan_settings);

        QueryPipelineBuilder pipeline;
        pipeline.init(Pipe(std::make_shared<NullSource>(header)));
        step->transformPipeline(pipeline, build_settings);
        const bool spills = std::ranges::any_of(
            pipeline.getProcessors(), [](const ProcessorPtr & processor) { return processor->getName() == "ExternalDistinctTransform"; });
        EXPECT_EQ(spills, step_version == 1);
    }
}

TEST(ExternalDistinctPlanSetting, UnknownStepVersionIsRejected)
{
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    for (const String name : {"Distinct", "PreDistinct"})
        EXPECT_THROW(registry.checkVersionReadable(name, 4), Exception);
}

TEST(ExternalDistinctPlanSetting, InputOrderFlagIsNotPartOfTheHashTableCacheKey)
{
    /// The order of the rows does not change the hash tables built above the step, and the
    /// optimizer-derived part of the flag may differ between the single-node and the parallel-replicas
    /// plan builds, whose cache keys must match.
    const auto header = makeHeader();
    const auto with_flag = makeStep(header, /*preserve_input_order=*/ true);
    const auto without_flag = makeStep(header, /*preserve_input_order=*/ false);

    EXPECT_EQ(
        serializeStep(with_flag, current_version, /*step_version=*/ 1, /*for_cache_key=*/ true),
        serializeStep(without_flag, current_version, /*step_version=*/ 1, /*for_cache_key=*/ true));
    EXPECT_NE(
        serializeStep(with_flag, current_version, /*step_version=*/ 1, /*for_cache_key=*/ false),
        serializeStep(without_flag, current_version, /*step_version=*/ 1, /*for_cache_key=*/ false));
}

TEST(ExternalDistinctPlanSetting, SpillBlockByteTargetRoundTrips)
{
    for (const UInt64 bytes : {UInt64{0}, UInt64{1048576}})
    {
        DistinctStep::Settings original;
        original.prefer_external_sort_block_bytes = bytes;
        const auto settings = serializeDistinctStep(original, current_version);
        WriteBufferFromOwnString out;
        settings.write(out);
        ReadBufferFromString in(out.str());
        QueryPlanSerializationSettings restored;
        restored.read(in);
        EXPECT_EQ(DistinctStep::Settings(restored).prefer_external_sort_block_bytes, bytes);
    }
}

TEST(ExternalDistinctPlanSetting, LimitHintRoundTripsAtTheCurrentVersion)
{
    const auto header = makeHeader();
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    for (const bool preliminary : {false, true})
    {
        const DistinctStep step(header, DistinctStep::Settings{}, /*limit_hint_=*/ 5, Names{"k"}, preliminary);
        const auto step_version = registry.versionToWrite(step.getSerializationName(), current_version);
        EXPECT_EQ(roundTrip(step, header, current_version, step_version)->getLimitHint(), 5);
    }
}

TEST(ExternalDistinctPlanSetting, LimitHintIsNotCarriedTowardsAnOlderPeer)
{
    const auto header = makeHeader();
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    for (const bool preliminary : {false, true})
    {
        const DistinctStep step(header, DistinctStep::Settings{}, /*limit_hint_=*/ 5, Names{"k"}, preliminary);
        const auto step_version = registry.versionToWrite(step.getSerializationName(), pre_limit_hint_version);
        EXPECT_EQ(step_version, 1);
        EXPECT_EQ(roundTrip(step, header, pre_limit_hint_version, step_version)->getLimitHint(), 0);
    }
}

TEST(ExternalDistinctPlanSetting, LimitHintIsNotPartOfTheHashTableCacheKey)
{
    /// The hint comes from a LIMIT above the step, which is a part of the cache key itself.
    const auto header = makeHeader();
    const DistinctStep with_hint(header, DistinctStep::Settings{}, /*limit_hint_=*/ 5, Names{"k"}, /*pre_distinct_=*/ false);
    const DistinctStep without_hint(header, DistinctStep::Settings{}, /*limit_hint_=*/ 0, Names{"k"}, /*pre_distinct_=*/ false);
    EXPECT_EQ(
        serializeStep(with_hint, current_version, /*step_version=*/ 2, /*for_cache_key=*/ true),
        serializeStep(without_hint, current_version, /*step_version=*/ 2, /*for_cache_key=*/ true));
}
