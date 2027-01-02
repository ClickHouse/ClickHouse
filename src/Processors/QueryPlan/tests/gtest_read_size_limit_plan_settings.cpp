#include <gtest/gtest.h>

#include <map>

#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Core/BaseSettings.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Common/SettingConstraintWritability.h>
#include <Common/tests/gtest_global_context.h>

using namespace DB;

namespace DB::Setting
{
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
}

/// A read step writes its size limits that are not the defaults for a peer that knows their names, and the peer rebuilds
/// the read with exactly the shipped limits and the defaults for the rest, whatever its own context has.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_setting_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_SIZE_LIMITS - 1;

ContextMutablePtr makeQueryContext(const SettingsChanges & changes)
{
    auto query_context = Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    for (const auto & change : changes)
        query_context->setSetting(change.name, change.value);
    return query_context;
}

/// A context with `max_rows_to_read_leaf = 2, read_overflow_mode_leaf = 'break'`.
ContextMutablePtr makeLeafBreakContext()
{
    return makeQueryContext({{"max_rows_to_read_leaf", Field(UInt64(2))}, {"read_overflow_mode_leaf", Field(String("break"))}});
}

/// The names in the stream that `QueryPlanSerializationSettings::write` writes, with their flags.
std::map<String, UInt64> writtenNames(const QueryPlanSerializationSettings & settings)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    ReadBufferFromString in(out.str());
    std::map<String, UInt64> names;
    while (true)
    {
        String name = BaseSettingsHelpers::readString(in);
        if (name.empty())
            break;
        names[name] = BaseSettingsHelpers::readFlags(in);
        std::ignore = BaseSettingsHelpers::readString(in);
    }
    return names;
}

/// What a peer receives from a read step planned with `context`.
QueryPlanSerializationSettings shipFrom(const ContextPtr & context)
{
    QueryPlanSerializationSettings written;
    writeReadSizeLimitPlanSettings(context, written, current_version);
    WriteBufferFromOwnString out;
    written.write(out);
    ReadBufferFromString in(out.str());
    QueryPlanSerializationSettings received;
    received.read(in);
    return received;
}

}

TEST(ReadSizeLimitPlanSettings, WritesTheLimitsThatAreNotTheDefaultsForAPeerThatKnowsTheNames)
{
    const auto context = makeQueryContext({{"max_bytes_to_read", Field(UInt64(1000))}, {"read_overflow_mode_leaf", Field(String("break"))}});

    QueryPlanSerializationSettings settings;
    writeReadSizeLimitPlanSettings(context, settings, current_version);
    const auto names = writtenNames(settings);
    ASSERT_EQ(names.size(), 2u);
    for (const auto * name : {"read_overflow_mode_leaf", "max_bytes_to_read"})
    {
        ASSERT_TRUE(names.contains(name)) << name;
        /// A peer that does not know the name must refuse the plan rather than read with the limits of its query.
        EXPECT_TRUE(names.at(name) & BaseSettingsHelpers::Flags::IMPORTANT) << name;
    }

    QueryPlanSerializationSettings older_peer;
    writeReadSizeLimitPlanSettings(context, older_peer, pre_setting_version);
    EXPECT_TRUE(writtenNames(older_peer).empty());
}

TEST(ReadSizeLimitPlanSettings, ReadWithDefaultLimitsWritesNothing)
{
    for (const ContextPtr & context : {ContextPtr(makeQueryContext({})), ContextPtr(getContext().context)})
    {
        QueryPlanSerializationSettings settings;
        writeReadSizeLimitPlanSettings(context, settings, current_version);
        EXPECT_TRUE(writtenNames(settings).empty());
    }
}

TEST(ReadSizeLimitPlanSettings, PeerRebuildsTheReadWithExactlyTheShippedLimits)
{
    const auto peer_context = makeLeafBreakContext();

    /// Nothing shipped: the read has the defaults, not the limits of the peer's context.
    const auto read_context = applyReadSizeLimitPlanSettings(peer_context, shipFrom(makeQueryContext({})), current_version);
    ASSERT_NE(read_context.get(), peer_context.get());
    EXPECT_EQ(read_context->getSettingsRef()[Setting::max_rows_to_read_leaf].value, 0u);
    EXPECT_EQ(read_context->getSettingsRef()[Setting::read_overflow_mode_leaf].value, OverflowMode::THROW);
    EXPECT_EQ(read_context->getQueryContext().get(), peer_context.get());
    EXPECT_EQ(peer_context->getSettingsRef()[Setting::read_overflow_mode_leaf].value, OverflowMode::BREAK);

    const auto shipped = shipFrom(makeQueryContext({{"max_bytes_to_read", Field(UInt64(1000))}}));
    const auto bytes_read_context = applyReadSizeLimitPlanSettings(peer_context, shipped, current_version);
    const auto & settings = bytes_read_context->getSettingsRef();
    EXPECT_EQ(settings[Setting::max_bytes_to_read].value, 1000u);
    EXPECT_EQ(settings[Setting::max_rows_to_read_leaf].value, 0u);
    EXPECT_EQ(settings[Setting::read_overflow_mode_leaf].value, OverflowMode::THROW);
}

TEST(ReadSizeLimitPlanSettings, PeerKeepsItsContextForAnOlderPlan)
{
    const auto peer_context = makeLeafBreakContext();
    const QueryPlanSerializationSettings received;
    EXPECT_EQ(applyReadSizeLimitPlanSettings(peer_context, received, pre_setting_version).get(), peer_context.get());
}

TEST(ReadSizeLimitPlanSettings, PeerKeepsItsContextWhenItHasTheShippedLimits)
{
    const auto peer_context = makeLeafBreakContext();
    EXPECT_EQ(applyReadSizeLimitPlanSettings(peer_context, shipFrom(makeLeafBreakContext()), current_version).get(), peer_context.get());

    const auto default_peer_context = makeQueryContext({});
    const QueryPlanSerializationSettings received;
    EXPECT_EQ(applyReadSizeLimitPlanSettings(default_peer_context, received, current_version).get(), default_peer_context.get());
}

TEST(ReadSizeLimitPlanSettings, ShippedLimitsAreClampedToThePeerConstraints)
{
    /// The peer's `max_rows_to_read_leaf = 2` is `CONST`, so neither the default nor a shipped value replaces it.
    const auto peer_context = makeLeafBreakContext();
    auto constraints = std::make_shared<SettingsConstraintsAndProfileIDs>(peer_context->getAccessControl());
    constraints->constraints.set("max_rows_to_read_leaf", Field{}, Field{}, {}, SettingConstraintWritability::CONST);
    peer_context->setSettingsConstraintsAndCurrentProfiles(constraints);

    const auto read_context = applyReadSizeLimitPlanSettings(peer_context, shipFrom(makeQueryContext({})), current_version);
    EXPECT_EQ(read_context->getSettingsRef()[Setting::max_rows_to_read_leaf].value, 2u);
    EXPECT_EQ(read_context->getSettingsRef()[Setting::read_overflow_mode_leaf].value, OverflowMode::THROW);

    const auto shipped = shipFrom(makeQueryContext({{"max_rows_to_read_leaf", Field(UInt64(1000))}}));
    const auto shipped_read_context = applyReadSizeLimitPlanSettings(peer_context, shipped, current_version);
    EXPECT_EQ(shipped_read_context->getSettingsRef()[Setting::max_rows_to_read_leaf].value, 2u);
}
