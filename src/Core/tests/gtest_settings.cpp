#include <gtest/gtest.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Core/BaseSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsFields.h>
#include <Core/SettingsEnums.h>
#include <Core/Field.h>
#include <IO/ReadBufferFromString.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <base/scope_guard.h>
#include <Poco/AutoPtr.h>
#include <Poco/StreamChannel.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <sstream>
#include <tuple>
#include <vector>

namespace DB::ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_PARSE_BOOL;
    extern const int UNKNOWN_LOAD_BALANCING;
}

namespace
{
using namespace DB;
using SettingMySQLDataTypesSupport = SettingFieldMultiEnum<MySQLDataTypesSupport, SettingFieldMySQLDataTypesSupportTraits>;
}

namespace DB
{

template <typename Enum, typename Traits>
bool operator== (const SettingFieldMultiEnum<Enum, Traits> & setting, const Field & f)
{
    return Field(setting) == f;
}

template <typename Enum, typename Traits>
bool operator== (const Field & f, const SettingFieldMultiEnum<Enum, Traits> & setting)
{
    return f == Field(setting);
}

}

GTEST_TEST(SettingMySQLDataTypesSupport, WithDefault)
{
    // Setting can be default-initialized and that means all values are unset.
    const SettingMySQLDataTypesSupport setting;
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{}, setting.value);
    ASSERT_EQ("", setting.toString());
    ASSERT_EQ(setting, Field(""));

    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
}

GTEST_TEST(SettingMySQLDataTypesSupport, WithDECIMAL)
{
    // Setting can be initialized with MySQLDataTypesSupport::DECIMAL
    // and this value can be obtained in varios forms with getters.
    const SettingMySQLDataTypesSupport setting(MySQLDataTypesSupport::DECIMAL);
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{MySQLDataTypesSupport::DECIMAL}, setting.value);

    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));

    ASSERT_EQ("decimal", setting.toString());
    ASSERT_EQ(Field("decimal"), setting);
}

GTEST_TEST(SettingMySQLDataTypesSupport, WithDATE)
{
    SettingMySQLDataTypesSupport setting;
    setting = String("date2Date32");
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{MySQLDataTypesSupport::DATE2DATE32}, setting.value);

    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATE2DATE32));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));

    ASSERT_EQ("date2Date32", setting.toString());
    ASSERT_EQ(Field("date2Date32"), setting);

    setting = String("date2String");
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{MySQLDataTypesSupport::DATE2STRING}, setting.value);

    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATE2STRING));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATE2DATE32));

    ASSERT_EQ("date2String", setting.toString());
    ASSERT_EQ(Field("date2String"), setting);
}

GTEST_TEST(SettingMySQLDataTypesSupport, SetString)
{
    SettingMySQLDataTypesSupport setting;
    setting = String("decimal");
    ASSERT_TRUE(setting.changed);

    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("decimal", setting.toString());
    ASSERT_EQ(Field("decimal"), setting);

    setting = "datetime64,decimal";
    ASSERT_TRUE(setting.changed);
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("datetime64,decimal", setting.toString());
    ASSERT_EQ(Field("datetime64,decimal"), setting);

    // comma with spaces
    setting = " datetime64 ,    decimal "; /// bad punctuation is ok here
    ASSERT_TRUE(setting.changed);
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("datetime64,decimal", setting.toString());
    ASSERT_EQ(Field("datetime64,decimal"), setting);

    setting = String(",,,,,,,, ,decimal");
    ASSERT_TRUE(setting.changed);
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("decimal", setting.toString());
    ASSERT_EQ(Field("decimal"), setting);

    setting = String(",decimal,decimal,decimal,decimal,decimal,decimal,decimal,decimal,decimal,");
    ASSERT_TRUE(setting.changed); //since previous value was DECIMAL
    ASSERT_TRUE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("decimal", setting.toString());
    ASSERT_EQ(Field("decimal"), setting);

    setting = String("");
    ASSERT_TRUE(setting.changed);
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DECIMAL));
    ASSERT_FALSE(MultiEnum<MySQLDataTypesSupport>(setting).isSet(MySQLDataTypesSupport::DATETIME64));
    ASSERT_EQ("", setting.toString());
    ASSERT_EQ(Field(""), setting);
}

GTEST_TEST(SettingMySQLDataTypesSupport, SetInvalidString)
{
    // Setting can be initialized with int value corresponding to (DECIMAL | DATETIME64)
    SettingMySQLDataTypesSupport setting;
    EXPECT_THROW(setting = String("FOOBAR"), Exception);
    ASSERT_FALSE(setting.changed);
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{}, setting.value);

    EXPECT_THROW(setting = String("decimal,datetime64,123"), Exception);
    ASSERT_FALSE(setting.changed);
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{}, setting.value);

    EXPECT_NO_THROW(setting = String(", "));
    ASSERT_TRUE(setting.changed);
    ASSERT_EQ(std::vector<MySQLDataTypesSupport>{}, setting.value);
}

GTEST_TEST(QueryParameters, RoundTrip)
{
    NameToNameMap parameters{{"max_threads", "0"}, {"name", "John's \\ Doe"}, {"empty", ""}};

    WriteBufferFromOwnString out;
    writeQueryParameters(parameters, out);

    ReadBufferFromString in(out.str());
    ASSERT_EQ(readQueryParameters(in), parameters);
}

GTEST_TEST(QueryParameters, DuplicateNameOnTheWireLastOccurrenceWins)
{
    /// A driver that appends an override without deduplicating first relies on the last
    /// occurrence of a repeated Parameter[] key winning, matching the pre-existing behavior
    /// of routing parameters through a Settings object (BaseSettings::read overwrites the
    /// same custom setting entry on each occurrence of its name).
    WriteBufferFromOwnString out;
    BaseSettingsHelpers::writeString("x", out);
    BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags::CUSTOM, out);
    BaseSettingsHelpers::writeString(SettingFieldCustom(Field(String("1"))).toString(), out);
    BaseSettingsHelpers::writeString("x", out);
    BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags::CUSTOM, out);
    BaseSettingsHelpers::writeString(SettingFieldCustom(Field(String("2"))).toString(), out);
    BaseSettingsHelpers::writeString(std::string_view{}, out);

    ReadBufferFromString in(out.str());
    NameToNameMap parameters = readQueryParameters(in);
    ASSERT_EQ(parameters.at("x"), "2");
}

GTEST_TEST(Settings, KnownSettingFlaggedCustomOnTheWireIsReadIntoItsTypedField)
{
    /// A client older than a setting has no typed field for it, so it holds the setting as a custom
    /// field and sends it with the CUSTOM flag. The receiver knows the setting, so it must end up in
    /// the typed field and be seen as changed.
    Settings sent;
    sent.setCustom("log_comment", Field(String("hello")));
    sent.setCustom("max_block_size", Field(UInt64(1234)));
    sent.setCustom("custom_unknown_here", Field(String("kept")));

    WriteBufferFromOwnString out;
    sent.write(out);

    Settings settings;
    ReadBufferFromString in(out.str());
    settings.read(in);

    ASSERT_TRUE(settings.isChanged("log_comment"));
    ASSERT_EQ(settings.get("log_comment"), Field(String("hello")));
    ASSERT_TRUE(settings.isChanged("max_block_size"));
    ASSERT_EQ(settings.get("max_block_size"), Field(UInt64(1234)));

    /// A name that is not a setting here stays a custom setting.
    ASSERT_TRUE(settings.isChanged("custom_unknown_here"));
    ASSERT_EQ(settings.get("custom_unknown_here"), Field(String("kept")));
}

GTEST_TEST(SettingFieldNumber, NonConvertibleFieldIsRejected)
{
    /// Rejecting a Field with no text representation must not format its value into the message
    /// (because it could throw `LOGICAL_ERROR` instead of the clean `CANNOT_CONVERT_TYPE`).
    SettingFieldUInt64 setting;
    try
    {
        setting = Field(AggregateFunctionStateData{.name = "uniq", .data = ""});
        FAIL();
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::CANNOT_CONVERT_TYPE);
    }
}

GTEST_TEST(SettingFieldTimespan, ValueAlwaysFitsInt64Microseconds)
{
    constexpr Int64 max_ms = std::numeric_limits<Int64>::max() / 1000;
    constexpr Int64 max_s = std::numeric_limits<Int64>::max() / 1000000;

    /// Values whose microseconds fit Int64 are stored exactly.
    ASSERT_EQ(SettingFieldMilliseconds(UInt64(0)).totalMicroseconds(), 0);
    ASSERT_EQ(SettingFieldMilliseconds(UInt64(5000)).totalMicroseconds(), 5000000);
    ASSERT_EQ(SettingFieldSeconds(UInt64(300)).totalMicroseconds(), 300000000);
    ASSERT_EQ(SettingFieldMilliseconds(UInt64(max_ms)).totalMilliseconds(), max_ms);
    ASSERT_EQ(SettingFieldSeconds(UInt64(max_s)).totalSeconds(), max_s);

    /// Larger values are rejected instead of wrapping mod 2^64. Before the check, UInt64 max
    /// wrapped to -1 ms, 2^61 to exactly 0 ms and 2^61 + 1 to exactly 1 ms.
    ASSERT_THROW(SettingFieldMilliseconds(UInt64(max_ms) + 1), DB::Exception);
    ASSERT_THROW(SettingFieldMilliseconds{std::numeric_limits<UInt64>::max()}, DB::Exception);
    ASSERT_THROW(SettingFieldMilliseconds(UInt64(1) << 61), DB::Exception);
    ASSERT_THROW(SettingFieldMilliseconds((UInt64(1) << 61) + 1), DB::Exception);
    ASSERT_THROW(SettingFieldSeconds{std::numeric_limits<UInt64>::max()}, DB::Exception);

    /// Every integer producer funnels into the same check: Field (SET and profiles) and the
    /// native-protocol binary form.
    SettingFieldMilliseconds assigned;
    ASSERT_THROW(assigned = std::numeric_limits<UInt64>::max(), DB::Exception);
    ASSERT_THROW(SettingFieldMilliseconds(Field(UInt64(1) << 61)), DB::Exception);

    /// The largest accepted value survives a string round-trip exactly.
    SettingFieldMilliseconds largest{UInt64(max_ms)};
    SettingFieldMilliseconds reparsed;
    reparsed.parseFromString(largest.toString());
    ASSERT_EQ(reparsed.totalMicroseconds(), largest.totalMicroseconds());
}

GTEST_TEST(SettingFieldTimespan, SecondsParseFromStringChecksTheRange)
{
    SettingFieldSeconds seconds;
    seconds.parseFromString("300");
    ASSERT_EQ(seconds.totalSeconds(), 300);

    /// A value that does not fit Int64 microseconds is rejected, the same as through Field.
    ASSERT_THROW(seconds.parseFromString("1e30"), DB::Exception);
    ASSERT_THROW(seconds.parseFromString("-1"), DB::Exception);
    ASSERT_THROW(seconds.parseFromString("9223372036854.775"), DB::Exception);
    ASSERT_EQ(seconds.totalSeconds(), 300);

    seconds.parseFromString("9223372036854");
    ASSERT_GT(seconds.totalSeconds(), 0);
}

GTEST_TEST(Settings, SecondsOnTheWireRejectNegativeAndOverflowingValues)
{
    auto wire = [](const String & value)
    {
        WriteBufferFromOwnString out;
        BaseSettingsHelpers::writeString("max_execution_time", out);
        BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags{}, out);
        BaseSettingsHelpers::writeString(value, out);
        BaseSettingsHelpers::writeString("", out); /// end of settings
        return out.str();
    };

    for (const String & value : {String("-1"), String("9223372036854.775")})
    {
        const String bytes = wire(value);
        ReadBufferFromString in(bytes);
        Settings settings;
        try
        {
            settings.read(in);
            FAIL() << value << " was accepted";
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
        }
    }

    const String bytes = wire("60");
    ReadBufferFromString in(bytes);
    Settings settings;
    settings.read(in);
    ASSERT_TRUE(settings.isChanged("max_execution_time"));
    ASSERT_EQ(settings.get("max_execution_time"), Field(Float64(60)));
}

GTEST_TEST(Settings, SkipInvalidValuesKeepsTheDefaultsAndReadsTheRest)
{
    /// The settings a server of an older version sends in `Hello` may hold values this version rejects.
    using Entry = std::tuple<std::string_view, BaseSettingsHelpers::Flags, std::string_view>;
    auto wire = [](std::initializer_list<Entry> entries)
    {
        WriteBufferFromOwnString out;
        for (const auto & [name, flags, value] : entries)
        {
            BaseSettingsHelpers::writeString(name, out);
            BaseSettingsHelpers::writeFlags(flags, out);
            BaseSettingsHelpers::writeString(value, out);
        }
        BaseSettingsHelpers::writeString("", out); /// end of settings
        return out.str();
    };

    auto read_error_code = [](const String & bytes, bool skip_invalid_values)
    {
        ReadBufferFromString in(bytes);
        Settings settings;
        try
        {
            settings.read(in, skip_invalid_values);
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    };

    const String bytes = wire({
        {"max_execution_time", {}, "-1"},
        {"max_block_size", {}, "0"}, /// `NonZeroUInt64` assigns the value before it rejects it.
        {"log_queries", {}, "maybe"},
        {"max_threads", {}, "4"},
    });
    ReadBufferFromString in(bytes);
    Settings settings;
    settings.read(in, /* skip_invalid_values= */ true);
    const SettingsChanges changes = settings.changes();
    ASSERT_EQ(changes.size(), 1u);
    ASSERT_EQ(changes[0].name, "max_threads");
    ASSERT_EQ(changes[0].value, Field(UInt64(4)));
    ASSERT_FALSE(settings.isChanged("max_execution_time"));
    ASSERT_FALSE(settings.isChanged("max_block_size"));
    ASSERT_EQ(settings.get("max_block_size"), Settings().get("max_block_size"));
    ASSERT_FALSE(settings.isChanged("log_queries"));

    /// The default read stays strict; an important setting and other error codes are not skipped.
    ASSERT_EQ(read_error_code(bytes, false), ErrorCodes::BAD_ARGUMENTS);
    ASSERT_EQ(read_error_code(wire({{"log_queries", {}, "maybe"}}), false), ErrorCodes::CANNOT_PARSE_BOOL);
    ASSERT_EQ(read_error_code(wire({{"max_execution_time", BaseSettingsHelpers::Flags::IMPORTANT, "-1"}}), true), ErrorCodes::BAD_ARGUMENTS);
    ASSERT_EQ(read_error_code(wire({{"load_balancing", {}, "nonsense"}}), true), ErrorCodes::UNKNOWN_LOAD_BALANCING);
}

GTEST_TEST(Settings, UnknownSettingsAreLoggedInOneSummaryPerRead)
{
    std::ostringstream log_output; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    auto stream_channel = Poco::AutoPtr<Poco::StreamChannel>(new Poco::StreamChannel(log_output));
    auto log = getLogger("Settings");
    Poco::AutoPtr<Poco::Channel> previous_channel(log->getChannel(), /* shared */ true);
    const int previous_level = log->getLevel();
    log->setChannel(stream_channel.get());
    log->setLevel("warning");
    SCOPE_EXIT({
        log->setChannel(previous_channel.get());
        log->setLevel(previous_level);
    });

    auto read_settings = [](std::initializer_list<std::string_view> names, bool fail_at_end = false)
    {
        WriteBufferFromOwnString out;
        for (const auto & name : names)
        {
            BaseSettingsHelpers::writeString(name, out);
            BaseSettingsHelpers::writeFlags({}, out);
            BaseSettingsHelpers::writeString("1", out);
        }
        if (fail_at_end)
        {
            /// An unknown important setting makes `read` throw before it logs the summary.
            BaseSettingsHelpers::writeString("unknown_important_setting", out);
            BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags::IMPORTANT, out);
            BaseSettingsHelpers::writeString("1", out);
        }
        BaseSettingsHelpers::writeString("", out); /// end of settings
        ReadBufferFromString in(out.str());
        Settings settings;
        if (fail_at_end)
            ASSERT_THROW(settings.read(in), Exception);
        else
            settings.read(in);
    };

    /// The names of a failed read must not show up in the summary of the next read on the same thread.
    read_settings({"failed_1", "failed_2", "failed_3", "failed_4"}, /* fail_at_end */ true);
    read_settings({"unknown_setting_1", "max_threads", "unknown_setting_2", "unknown_setting_3", "unknown_setting_4"});
    read_settings({"unknown_setting_5"});
    read_settings({"failed_5"}, /* fail_at_end */ true);
    read_settings({"max_threads"});

    ASSERT_EQ(
        log_output.str(),
        "Unknown settings: `unknown_setting_1`, `unknown_setting_2`, `unknown_setting_3` and 1 more, skipping\n"
        "Unknown settings: `unknown_setting_5`, skipping\n");
}

GTEST_TEST(SettingsCompatibility, MarkChangedByCompatibilityAsUnchangedKeepsTheValues)
{
    /// The client passes such a Settings object to `Connection::sendQuery`: the values that
    /// `compatibility` derived must keep acting locally (the client-side network codec is picked
    /// from them by value), but they must not be serialized to the server, which sends only
    /// changed settings and re-derives these from `compatibility` itself.
    DB::Settings settings;
    settings.set("compatibility", "26.6");
    ASSERT_TRUE(settings.hasSettingsChangedByCompatibility());
    ASSERT_TRUE(settings.isChanged("network_compression_method"));
    const auto derived_method = settings.get("network_compression_method");
    const auto derived_level = settings.get("network_zstd_compression_level");

    settings.markSettingsChangedByCompatibilityAsUnchanged();

    ASSERT_FALSE(settings.hasSettingsChangedByCompatibility());
    ASSERT_FALSE(settings.isChanged("network_compression_method"));
    ASSERT_FALSE(settings.isChanged("network_zstd_compression_level"));
    ASSERT_EQ(settings.get("network_compression_method"), derived_method);
    ASSERT_EQ(settings.get("network_zstd_compression_level"), derived_level);

    /// The explicitly set `compatibility` itself stays changed and is still serialized.
    ASSERT_TRUE(settings.isChanged("compatibility"));

    /// The demoted settings no longer count as compatibility-derived: a later
    /// `resetSettingsChangedByCompatibility` must not touch them.
    settings.resetSettingsChangedByCompatibility();
    ASSERT_EQ(settings.get("network_compression_method"), derived_method);
}

GTEST_TEST(SettingFieldNonZeroUInt32, RejectsZeroAndOutOfRange)
{
    /// In-range values, including both boundaries, are kept exactly.
    ASSERT_EQ(SettingFieldNonZeroUInt32{}.value, 1u);
    ASSERT_EQ(SettingFieldNonZeroUInt32(Field(UInt64(1))).value, 1u);
    ASSERT_EQ(SettingFieldNonZeroUInt32(Field(UInt64(4294967295))).value, 4294967295u);

    /// Zero violates the non-zero half of the type.
    ASSERT_THROW(SettingFieldNonZeroUInt32(Field(UInt64(0))), DB::Exception);

    /// Out-of-range values are rejected instead of wrapping mod 2^32. Before the check, 2^32 + 4
    /// wrapped to 4 - for `logs_to_keep` of a Replicated database that made the cleanup thread
    /// delete almost the whole DDL log.
    ASSERT_THROW(SettingFieldNonZeroUInt32(Field(UInt64(4294967300ULL))), DB::Exception);
    ASSERT_THROW(SettingFieldNonZeroUInt32(Field(Float64(5e9))), DB::Exception);

    /// The same holds when the value arrives as a string, whether inside a Field or not. This is
    /// the path a plain `SettingFieldUInt32` wraps on, because its parse does not check overflow.
    ASSERT_THROW(SettingFieldNonZeroUInt32(Field(String("10000000000"))), DB::Exception);
    ASSERT_THROW(SettingFieldNonZeroUInt32(Field(String("0"))), DB::Exception);
    ASSERT_EQ(SettingFieldNonZeroUInt32(Field(String("4294967295"))).value, 4294967295u);

    SettingFieldNonZeroUInt32 setting;
    ASSERT_THROW(setting = Field(UInt64(4294967300ULL)), DB::Exception);
    ASSERT_THROW(setting = Field(String("10000000000")), DB::Exception);
    ASSERT_THROW(setting.parseFromString("4294967300"), DB::Exception);
    ASSERT_THROW(setting.parseFromString("0"), DB::Exception);

    /// Size suffixes still work on the checked path.
    setting.parseFromString("1K");
    ASSERT_EQ(setting.value, 1000u);

    /// Like every other setting field type, construction from a Field leaves the field unchanged;
    /// only assignment marks it changed.
    ASSERT_FALSE(SettingFieldNonZeroUInt32(Field(UInt64(5))).changed);
    SettingFieldNonZeroUInt32 assigned;
    assigned = Field(UInt64(5));
    ASSERT_TRUE(assigned.changed);
}

GTEST_TEST(SettingFieldNonZeroUInt32, ReadBinaryRejectsZeroAndOutOfRange)
{
    /// The binary form of an unsigned setting is a VarUInt of up to 64 bits regardless of the field's
    /// width, and the base `SettingFieldUInt32::readBinary` narrows it silently. The non-zero type
    /// has to range-check the wide value before narrowing, the same as it does for strings.
    auto read = [](UInt64 wire_value)
    {
        WriteBufferFromOwnString out;
        writeVarUInt(wire_value, out);
        const String bytes = out.str();
        ReadBufferFromString in(bytes);
        SettingFieldNonZeroUInt32 setting;
        setting.readBinary(in);
        return setting;
    };

    /// In-range values, including both boundaries, are decoded exactly and marked changed.
    ASSERT_EQ(read(1).value, 1u);
    ASSERT_EQ(read(1000).value, 1000u);
    ASSERT_EQ(read(4294967295ULL).value, 4294967295u);
    ASSERT_TRUE(read(1000).changed);

    /// Zero violates the non-zero half of the type. Pinned to the code of the non-zero check.
    try
    {
        read(0);
        FAIL() << "zero was accepted from the binary form";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
    }

    /// Values wider than UInt32 are rejected instead of wrapping mod 2^32. Pinned to the code of the
    /// range check, so that the wrapped value 4 or 0 failing some other way cannot pass here.
    for (UInt64 wide : {UInt64(4294967296ULL), UInt64(4294967300ULL), std::numeric_limits<UInt64>::max()})
    {
        try
        {
            read(wide);
            FAIL() << "value " << wide << " was accepted from the binary form";
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::CANNOT_CONVERT_TYPE);
        }
    }

    /// The bytes the field writes for itself are what its own readBinary consumes.
    SettingFieldNonZeroUInt32 written(4294967295u);
    WriteBufferFromOwnString out;
    written.writeBinary(out);
    const String bytes = out.str();
    ReadBufferFromString in(bytes);
    SettingFieldNonZeroUInt32 reread;
    reread.readBinary(in);
    ASSERT_EQ(reread.value, written.value);
    ASSERT_TRUE(in.eof());
}

GTEST_TEST(SettingFieldUInt64ZeroOrAtLeastTwo, RejectsOne)
{
    /// 0 and every value from 2 up are kept.
    ASSERT_EQ(SettingFieldUInt64ZeroOrAtLeastTwo{}.value, 0u);
    ASSERT_EQ(SettingFieldUInt64ZeroOrAtLeastTwo(UInt64(2)).value, 2u);

    /// Every way of setting the value rejects 1: construction, assignment, a string and the binary form.
    ASSERT_THROW(SettingFieldUInt64ZeroOrAtLeastTwo(UInt64(1)), DB::Exception);
    ASSERT_THROW(SettingFieldUInt64ZeroOrAtLeastTwo(Field(UInt64(1))), DB::Exception);

    SettingFieldUInt64ZeroOrAtLeastTwo setting;
    ASSERT_THROW(setting = UInt64(1), DB::Exception);
    ASSERT_THROW(setting = Field(UInt64(1)), DB::Exception);
    ASSERT_THROW(setting.parseFromString("1"), DB::Exception);

    WriteBufferFromOwnString out;
    writeVarUInt(1, out);
    ReadBufferFromString in(out.str());
    ASSERT_THROW(setting.readBinary(in), DB::Exception);
}

GTEST_TEST(SettingFieldNumber, ReadBinaryRejectsOutOfRange)
{
    /// The binary form of an integer setting is a 64-bit VarUInt or VarInt; a narrower field rejects a value it cannot hold.
    auto expect_incorrect_data = [](auto setting, auto write_value)
    {
        WriteBufferFromOwnString out;
        write_value(out);
        const String bytes = out.str();
        ReadBufferFromString in(bytes);
        try
        {
            setting.readBinary(in);
            FAIL() << "an out-of-range value was accepted from the binary form";
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
        }
    };

    expect_incorrect_data(SettingFieldUInt32{}, [](WriteBuffer & out) { writeVarUInt(4294967296ULL, out); });
    expect_incorrect_data(SettingFieldBool{}, [](WriteBuffer & out) { writeVarUInt(2, out); });
    expect_incorrect_data(SettingFieldInt32{}, [](WriteBuffer & out) { writeVarInt(Int64(2147483648LL), out); });
    expect_incorrect_data(SettingFieldInt32{}, [](WriteBuffer & out) { writeVarInt(Int64(-2147483649LL), out); });

    /// Values the field writes itself, including the boundaries, round-trip exactly.
    auto round_trip = [](auto written)
    {
        WriteBufferFromOwnString out;
        written.writeBinary(out);
        const String bytes = out.str();
        ReadBufferFromString in(bytes);
        decltype(written) reread;
        reread.readBinary(in);
        ASSERT_EQ(reread.value, written.value);
        ASSERT_TRUE(in.eof());
    };

    round_trip(SettingFieldUInt32{std::numeric_limits<UInt32>::max()});
    round_trip(SettingFieldBool{true});
    round_trip(SettingFieldInt32{std::numeric_limits<Int32>::min()});
    round_trip(SettingFieldInt32{std::numeric_limits<Int32>::max()});
}

GTEST_TEST(SettingsTier, GetTierDecodesEveryEncoding)
{
    using Flags = BaseSettingsHelpers::Flags;

    /// Every tier encoding survives the Flags::TIER mask. PRIVATE_PREVIEW needs the third bit:
    /// with a two-bit mask it reads as PRODUCTION, which leaves such a setting ungated at every
    /// allow_feature_tier level.
    EXPECT_EQ(BaseSettingsHelpers::getTier(SettingsTierType::PRODUCTION), SettingsTierType::PRODUCTION);
    EXPECT_EQ(BaseSettingsHelpers::getTier(SettingsTierType::OBSOLETE), SettingsTierType::OBSOLETE);
    EXPECT_EQ(BaseSettingsHelpers::getTier(SettingsTierType::EXPERIMENTAL), SettingsTierType::EXPERIMENTAL);
    EXPECT_EQ(BaseSettingsHelpers::getTier(SettingsTierType::BETA), SettingsTierType::BETA);
    EXPECT_EQ(BaseSettingsHelpers::getTier(SettingsTierType::PRIVATE_PREVIEW), SettingsTierType::PRIVATE_PREVIEW);

    /// 20, 24 and 28 are the only masked values the three tier bits can hold that name no tier.
    for (UInt64 unknown_tier : {20, 24, 28})
    {
        try
        {
            BaseSettingsHelpers::getTier(unknown_tier);
            FAIL() << "getTier accepted the unknown tier encoding " << unknown_tier;
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::INCORRECT_DATA);
        }
    }

    /// Flags::TIER is disjoint from every other flag bit, so neighbours do not disturb the read.
    constexpr UInt64 private_preview = static_cast<UInt64>(SettingsTierType::PRIVATE_PREVIEW);
    EXPECT_EQ(BaseSettingsHelpers::getTier(private_preview | Flags::IMPORTANT), SettingsTierType::PRIVATE_PREVIEW);
    EXPECT_EQ(BaseSettingsHelpers::getTier(private_preview | Flags::CUSTOM), SettingsTierType::PRIVATE_PREVIEW);
    EXPECT_EQ(BaseSettingsHelpers::getTier(private_preview | Flags::AFFECTS_CLIENT), SettingsTierType::PRIVATE_PREVIEW);
    EXPECT_EQ(BaseSettingsHelpers::getTier(private_preview | Flags::DATABASE_AND_TABLE_SETTING), SettingsTierType::PRIVATE_PREVIEW);
    EXPECT_EQ(BaseSettingsHelpers::getTier(private_preview | Flags::HOT_RELOAD), SettingsTierType::PRIVATE_PREVIEW);
}

TEST(SettingsTest, FeatureGates)
{
    const auto & gates = Settings::getFeatureGateNames();
    auto has = [&](std::string_view name) { return std::find(gates.begin(), gates.end(), name) != gates.end(); };

    /// Gates of every tier are included, by their canonical names.
    EXPECT_TRUE(has("allow_suspicious_low_cardinality_types"));
    EXPECT_TRUE(has("enable_funnel_functions"));
    EXPECT_FALSE(has("allow_experimental_funnel_functions"));

    /// Settings that change the behavior of queries are not gates.
    EXPECT_FALSE(has("implicit_transaction"));
    EXPECT_FALSE(has("make_distributed_plan"));
    EXPECT_FALSE(has("enable_materialized_cte"));

    /// The flag bit does not disturb the tier.
    EXPECT_EQ(Settings::tryGetTierOfBuiltin("enable_funnel_functions"), SettingsTierType::EXPERIMENTAL);
    EXPECT_EQ(Settings::tryGetTierOfBuiltin("allow_suspicious_low_cardinality_types"), SettingsTierType::PRODUCTION);
}

namespace
{

/// Restores the global hard limit and the operator-new throw threshold on scope exit.
struct MemoryLimitGuard
{
    Int64 prev_hard_limit;
    MemoryLimitGuard() : prev_hard_limit(total_memory_tracker.getHardLimit()) {}
    ~MemoryLimitGuard()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
        total_memory_tracker.setHardLimit(prev_hard_limit);
    }
};

/// Makes the next allocation of a megabyte or more overshoot the global limit, while smaller
/// allocations (the exception being built, the settings object's own bookkeeping) still succeed.
void armMemoryLimitOnAllocationsOfAtLeastAMegabyte()
{
    MainThreadStatus::getInstance();
    CurrentThread::flushUntrackedMemory();
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 20);
    total_memory_tracker.setHardLimit(total_memory_tracker.get() + 1024);
}

}

GTEST_TEST(Settings, ADeclaredLengthOnTheSettingsWireIsNotAnAllocation)
{
    /// Each entry declares a large string length on the settings wire and then sends no payload, so
    /// a read that grows with the bytes that actually arrive runs out of buffer immediately, while
    /// one that sizes its destination from the declared length allocates before it can fail.
    constexpr size_t declared_size = 64 * 1024 * 1024;

    struct Case
    {
        std::string_view covers;
        std::function<void(WriteBuffer &)> write_wire;
        /// A setting name is an identifier, so a name declared longer than `MAX_SETTING_NAME_SIZE` is
        /// refused before it is read at all, instead of running out of buffer.
        int expected_code = DB::ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF;
    };

    const std::vector<Case> cases = {
        {"the setting name",
         [&](WriteBuffer & out) { writeVarUInt(declared_size, out); },
         DB::ErrorCodes::TOO_LARGE_STRING_SIZE},
        {"the setting value",
         [&](WriteBuffer & out)
         {
             BaseSettingsHelpers::writeString("log_comment", out);
             BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags{}, out);
             writeVarUInt(declared_size, out);
         }},
    };

    for (const auto & test_case : cases)
    {
        SCOPED_TRACE(test_case.covers);

        /// Build the wire and the settings object before clamping, so only the read runs clamped.
        WriteBufferFromOwnString out;
        test_case.write_wire(out);
        const std::string wire = out.str();
        Settings settings;
        ReadBufferFromString in(wire);

        try
        {
            MemoryLimitGuard guard;
            armMemoryLimitOnAllocationsOfAtLeastAMegabyte();
            settings.read(in);
            ADD_FAILURE() << "reading a declared length of " << declared_size << " did not throw";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), test_case.expected_code) << e.displayText();
        }
    }
}

GTEST_TEST(Settings, WellFormedSettingsStillReadUnderAClampedMemoryLimit)
{
    /// The in-range control: the clamp itself does not make a read fail, and the empty string end
    /// marker still terminates the loop.
    Settings sent;
    sent.set("log_comment", "hello");
    sent.set("max_block_size", UInt64(4096));
    sent.set("totals_auto_threshold", 0.25);

    WriteBufferFromOwnString out;
    sent.write(out);
    const std::string wire = out.str();

    Settings settings;
    ReadBufferFromString in(wire);
    {
        MemoryLimitGuard guard;
        armMemoryLimitOnAllocationsOfAtLeastAMegabyte();
        ASSERT_NO_THROW(settings.read(in));
    }

    ASSERT_EQ(settings.get("log_comment"), Field(String("hello")));
    ASSERT_EQ(settings.get("max_block_size"), Field(UInt64(4096)));
    ASSERT_EQ(settings.get("totals_auto_threshold"), Field(0.25));
    ASSERT_TRUE(in.eof());
}


GTEST_TEST(Settings, CustomFlaggedDecimalWithOutOfRangeScaleRejected)
{
    /// A built-in setting marked `CUSTOM` is parsed via
    /// `SettingFieldCustom::parseFromString` -> `Field::restoreFromDump` -> `readQuoted`. An
    /// exponent-form decimal dump builds a `Decimal` scale that, before the fix, bypassed the binary
    /// reader's check and reached the decimal text writer (a fixed-size stack buffer) with an
    /// oversized scale. The scale must be rejected while reading the settings, not formatted later.
    WriteBufferFromOwnString out;
    BaseSettingsHelpers::writeString("max_block_size", out);
    BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags::CUSTOM, out);
    BaseSettingsHelpers::writeString("Decimal64_'1e-1000'", out);
    BaseSettingsHelpers::writeString("", out); /// end of settings

    const String wire = out.str();
    Settings settings;
    ReadBufferFromString in(wire);
    try
    {
        settings.read(in);
        FAIL() << "expected ARGUMENT_OUT_OF_BOUND";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    }
}
