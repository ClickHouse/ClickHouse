#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>

using namespace DB;

/// `legacy_join_size_limits_trigger_spilling` selects the spill contract of a join: with it, `max_rows_in_join` /
/// `max_bytes_in_join` trigger spilling, without it they are hard caps and spilling is driven by
/// `max_bytes_before_external_join` alone.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;

JoinSettings makeJoinSettings(const std::vector<std::pair<String, Field>> & changes)
{
    Settings query_settings;
    for (const auto & [name, value] : changes)
        query_settings.set(name, value);
    return JoinSettings(query_settings);
}

/// The name as it appears in the settings stream written by `QueryPlanSerializationSettings::write`.
bool wireCarriesSetting(const QueryPlanSerializationSettings & settings)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains("legacy_join_size_limits_trigger_spilling");
}

QueryPlanSerializationSettings serializeAt(const JoinSettings & join_settings, UInt64 version)
{
    QueryPlanSerializationSettings settings;
    join_settings.updatePlanSettings(settings, version);
    return settings;
}

}

TEST(JoinSpillTriggerPlanSetting, AlwaysOnTheWireTowardsCurrentPeers)
{
    /// A peer at the current version knows the name, so the value is always written and the contract is explicit,
    /// whatever the size limits and thresholds are.
    EXPECT_TRUE(wireCarriesSetting(serializeAt(makeJoinSettings({}), current_version)));
    EXPECT_TRUE(wireCarriesSetting(serializeAt(makeJoinSettings({{"max_rows_in_join", 100u}}), current_version)));
    EXPECT_TRUE(wireCarriesSetting(
        serializeAt(makeJoinSettings({{"legacy_join_size_limits_trigger_spilling", true}}), current_version)));

    /// And it is read back as it was sent.
    EXPECT_FALSE(JoinSettings(serializeAt(makeJoinSettings({}), current_version), current_version)
                     .legacy_join_size_limits_trigger_spilling);
    EXPECT_TRUE(JoinSettings(
                    serializeAt(makeJoinSettings({{"legacy_join_size_limits_trigger_spilling", true}}), current_version),
                    current_version)
                    .legacy_join_size_limits_trigger_spilling);
}

/// `allow_block_nested_loop_join` is written and read back as it was sent.
TEST(JoinBlockNestedLoopPlanSetting, RoundTrip)
{
    const auto disabled = makeJoinSettings({{"allow_block_nested_loop_join", false}});

    auto carries_setting = [](const QueryPlanSerializationSettings & settings)
    {
        WriteBufferFromOwnString out;
        settings.write(out);
        return out.str().contains("allow_block_nested_loop_join");
    };

    EXPECT_TRUE(carries_setting(serializeAt(disabled, current_version)));
    EXPECT_FALSE(JoinSettings(serializeAt(disabled, current_version), current_version).allow_block_nested_loop_join);
    EXPECT_TRUE(JoinSettings(serializeAt(makeJoinSettings({}), current_version), current_version).allow_block_nested_loop_join);
}

/// `use_spatial_index_in_join` is written towards a peer that knows it, and read back as it was sent.
TEST(JoinSpatialIndexPlanSetting, RoundTrip)
{
    const auto disabled = makeJoinSettings({{"use_spatial_index_in_join", false}});

    auto carries_setting = [](const QueryPlanSerializationSettings & settings)
    {
        WriteBufferFromOwnString out;
        settings.write(out);
        return out.str().contains("use_spatial_index_in_join");
    };

    EXPECT_TRUE(carries_setting(serializeAt(disabled, current_version)));
    EXPECT_FALSE(carries_setting(serializeAt(disabled, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SPATIAL_INDEX_IN_JOIN - 1)));
    EXPECT_FALSE(JoinSettings(serializeAt(disabled, current_version), current_version).use_spatial_index_in_join);
    EXPECT_TRUE(JoinSettings(serializeAt(makeJoinSettings({}), current_version), current_version).use_spatial_index_in_join);
}

/// `min_string_column_bytes_for_hash_join_row_store` is written even with default join settings, and read back as it
/// was sent.
TEST(JoinRowStoreStringPlanSetting, RoundTrip)
{
    const auto defaults = makeJoinSettings({});
    const auto changed = makeJoinSettings({{"min_string_column_bytes_for_hash_join_row_store", 1000u}});

    auto carries_setting = [](const QueryPlanSerializationSettings & settings)
    {
        WriteBufferFromOwnString out;
        settings.write(out);
        return out.str().contains("min_string_column_bytes_for_hash_join_row_store");
    };

    EXPECT_TRUE(carries_setting(serializeAt(defaults, current_version)));
    EXPECT_EQ(JoinSettings(serializeAt(changed, current_version), current_version).min_string_column_bytes_for_hash_join_row_store, 1000u);
}

/// `enable_packed_string_keys_in_hash_join` and `min_rows_for_packed_string_keys_in_hash_join` are written at every
/// version and read back as sent. Plan settings without the names read back as `false` and `0`: exact keys.
TEST(JoinPackedStringKeysPlanSetting, RoundTrip)
{
    auto round_trip = [](const JoinSettings & join_settings)
    {
        WriteBufferFromOwnString out;
        serializeAt(join_settings, current_version).write(out);
        const String data = out.str();
        ReadBufferFromString in(data);
        QueryPlanSerializationSettings settings;
        settings.read(in);
        return JoinSettings(settings, current_version);
    };

    for (const auto & [enable, min_rows] : std::vector<std::pair<bool, UInt64>>{{true, 12345}, {false, 7}, {true, 0}})
    {
        const auto read_back = round_trip(makeJoinSettings(
            {{"enable_packed_string_keys_in_hash_join", enable}, {"min_rows_for_packed_string_keys_in_hash_join", min_rows}}));
        EXPECT_EQ(read_back.enable_packed_string_keys_in_hash_join, enable);
        EXPECT_EQ(read_back.min_rows_for_packed_string_keys_in_hash_join, min_rows);
    }

    const JoinSettings without_names(QueryPlanSerializationSettings{}, current_version);
    EXPECT_FALSE(without_names.enable_packed_string_keys_in_hash_join);
    EXPECT_EQ(without_names.min_rows_for_packed_string_keys_in_hash_join, 0u);
}
