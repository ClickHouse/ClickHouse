#include <gtest/gtest.h>

#include <Access/AccessEntityIO.h>
#include <Access/AuthenticationData.h>
#include <Access/User.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Access/getValidUntilFromAST.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Access/ASTAuthenticationData.h>

#include <fmt/format.h>

#include <vector>

using namespace DB;

namespace
{

/// A context suitable for resolving `VALID FOR` interval expressions. Resolving a function
/// expression consults `UserDefinedExecutableFunctionsFactory`, which lazily creates the external
/// UDF loader on the context. The shared test context has application type `SERVER` (the default),
/// so that loader would start a process-lifetime periodic-update job in the global thread pool -
/// and `ThreadPool.GlobalFull1`/`GlobalFull2` later hang forever waiting for the global pool to
/// drain (this suite registers before them). Create the loader up front and stop its periodic
/// updater (`enablePeriodicUpdates(false)` joins the thread) so no background job is left behind.
ContextPtr getResolutionContext()
{
    tryRegisterFunctions();
    const auto context = getContext().context;
    context->getExternalUserDefinedExecutableFunctionsLoader().enablePeriodicUpdates(false);
    return context;
}

/// The string literal that `AuthenticationData::toAST` puts into the stored (`ATTACH USER`) form.
String serializedValidUntil(time_t valid_until)
{
    AuthenticationData auth_data;
    auth_data.setValidUntil(valid_until);
    auto ast = auth_data.toAST(/* attach_mode= */ true);
    return ast->valid_until->as<ASTLiteral &>().value.safeGet<String>();
}

/// Parse the stored literal exactly the way a pre-change reader does. In every earlier release the
/// no-context branch of `getValidUntilFromAST` reads this form with `readDateTimeText`, whose
/// all-digit fallback accumulates every digit it reads (5 to 19 of them) into a Unix timestamp -
/// it is not `parseDateTimeBestEffort` (that one is only used on the context/query path, which
/// never sees the stored form) and has no 9/10-digit restriction.
time_t parsedByPreChangeReader(const String & stored)
{
    time_t time = 0;
    ReadBufferFromString in(stored);
    readDateTimeText(time, in);
    EXPECT_TRUE(in.eof()) << stored;
    return time;
}

time_t roundTrip(time_t valid_until)
{
    AuthenticationData auth_data;
    auth_data.setValidUntil(valid_until);
    auto ast = auth_data.toAST(/* attach_mode= */ true);
    /// No context is exactly the deserialization path used for stored access entities.
    return getValidUntilFromAST(ast->valid_until, /* context= */ nullptr, /* is_interval= */ false);
}

}

/// Stored access entities must round-trip `valid_until` across restarts (disk access storage) and
/// between servers (replicated access storage), regardless of the server time zone.

TEST(ValidUntilAttachEncoding, PostEpochDeadlinesRoundTripExactly)
{
    const std::vector<time_t> deadlines =
    {
        1, /// the smallest expired deadline (0 means "no expiration" and is not serialized)
        5,
        9999, /// the largest value that would be rejected as ambiguous without zero-padding
        10000,
        1234567890,
        4294967295, /// the `DateTime` upper bound (year 2106)
        10413792000, /// year 2300, beyond the former `DateTime64` upper bound
        253402250399, /// 9999-12-31 09:59:59 UTC = `MAX_VALID_UNTIL_TIME`, the largest accepted deadline
    };
    for (time_t deadline : deadlines)
        EXPECT_EQ(roundTrip(deadline), deadline);
}

TEST(ValidUntilAttachEncoding, Pre1970DeadlinesAreStoredFailClosedAsExpired)
{
    /// A pre-1970 (negative) deadline cannot be stored in a form that every supported reader interprets
    /// fail-closed: an older or downgraded server resolves a pre-1970 datetime to `0`, which is the
    /// "no expiration" sentinel, turning an already-expired credential into a non-expiring one. Every
    /// deadline in the past is equivalent (the credential is expired), so such a deadline is normalized
    /// to the smallest expired instant (`1`) before serialization - the same way the `VALID FOR` path
    /// clamps a pre-epoch deadline - and stored as a plain Unix timestamp that reads back as `1` (expired)
    /// on every reader.
    const std::vector<time_t> deadlines =
    {
        -1,
        -12345,
        -2208988800, /// 1900-01-01 00:00:00 UTC
        -62135596800, /// 0001-01-01 00:00:00 UTC
    };
    for (time_t deadline : deadlines)
        EXPECT_EQ(roundTrip(deadline), 1) << deadline;
}

TEST(ValidUntilAttachEncoding, StoredFormIsParsedByEverySupportedReader)
{
    /// Every deadline is stored as an all-digit Unix timestamp of at least 5 digits: shorter numeric
    /// strings are rejected as ambiguous by `readDateTimeText`, which older versions (and the current
    /// no-context reader) use for this form. A Unix timestamp denotes the same instant regardless of the
    /// time zone and is read the same way by every supported version, unlike a datetime string.
    for (time_t deadline : {static_cast<time_t>(1), static_cast<time_t>(9999), static_cast<time_t>(253402250399)})
    {
        const String stored = serializedValidUntil(deadline);
        EXPECT_GE(stored.size(), 5u) << stored;
        EXPECT_EQ(stored.find_first_not_of("0123456789"), String::npos) << stored;
    }
    EXPECT_EQ(serializedValidUntil(1), "0000000001");

    /// The pre-change reader accepts the stored literal across the whole accepted deadline range,
    /// including the 11- and 12-digit values past the 10-digit Unix-timestamp range (beyond
    /// 2286-11-20): `readDateTimeText` reads any all-digit string of 5 or more digits as a Unix
    /// timestamp, so a deadline up to the year-9999 ceiling loads exactly on an older or downgraded
    /// node. (Verified empirically against the official pre-change 26.7.1.1362 build as well: a
    /// stored `VALID UNTIL '253402250399'` loads and shows year 9999 in `SHOW CREATE USER`.)
    const std::vector<time_t> pre_change_reader_deadlines =
    {
        1, /// stored zero-padded to 10 digits, below the 5-digit ambiguity floor otherwise
        1234567890,
        9999999999, /// the largest 10-digit value (2286-11-20)
        10000000000, /// the smallest 11-digit value, first one past the `parseDateTimeBestEffort` range
        10413792000, /// year 2300, beyond the former `DateTime64` upper bound
        99999999999, /// the largest 11-digit value
        100000000000, /// the smallest 12-digit value
        253402250399, /// `MAX_VALID_UNTIL_TIME`, the largest deadline this build ever stores
    };
    for (time_t deadline : pre_change_reader_deadlines)
        EXPECT_EQ(parsedByPreChangeReader(serializedValidUntil(deadline)), deadline);

    /// A pre-1970 (negative) deadline is normalized to the smallest expired instant (`1`) before
    /// serialization, so it is stored as the same fail-closed all-digit timestamp - never as a datetime
    /// string that an older reader would resolve to the `0` "no expiration" sentinel.
    EXPECT_EQ(serializedValidUntil(-1), "0000000001");
    EXPECT_EQ(serializedValidUntil(-2208988800), "0000000001");
    EXPECT_EQ(serializedValidUntil(-62135596800), "0000000001");
}

TEST(ValidUntilAttachEncoding, WhitespaceAroundStoredTimestampIsIgnored)
{
    /// Hand-edited stored definitions may contain insignificant surrounding whitespace. In
    /// particular, an 11- or 12-digit timestamp must still use the numeric path: the datetime parser
    /// only recognizes 9/10-digit second timestamps, while these values are the encoding used for
    /// deadlines after 2286.
    for (const char * definition :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL ' 253402250399';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '253402250399 ';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL ' 253402250399 ';"})
    {
        const auto entity = deserializeAccessEntity(definition);
        const auto * user = typeid_cast<const User *>(entity.get());
        ASSERT_NE(user, nullptr) << definition;
        ASSERT_EQ(user->authentication_methods.size(), 1u) << definition;
        EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 253402250399) << definition;
    }
}

TEST(ValidUntilAttachEncoding, HandEditedOutOfRangeDeadlineFailsToLoad)
{
    /// `deserializeAccessEntity` is the entry point used to load stored access entities. A definition
    /// with an explicit year `0000` must fail to load instead of silently resolving to a different
    /// deadline: best-effort parsing substitutes the current year for an explicit year `0000`, and no
    /// older release ever persisted such a value (year `0000` was outside the representable `DateTime64`
    /// range), so it can only come from a hand-edited definition. The server still starts: the directory
    /// scan skips a broken definition with a logged error, and a lazy per-entity read reports the error
    /// to the operation that touches it.
    const char * definition = "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '0000-01-01 00:00:00 UTC';";
    try
    {
        deserializeAccessEntity(definition);
        FAIL() << "expected the deadline to be rejected: " << definition;
    }
    catch (const Exception & e)
    {
        EXPECT_TRUE(e.message().contains("too far in the past")) << e.message();
    }

    /// A pre-1900 deadline (earlier than `MIN_VALID_UNTIL_TIME`), on the other hand, must NOT be rejected
    /// while deserializing a stored entity: an older release accepted `VALID UNTIL '1899-...'` at query
    /// time and persisted it as a bare datetime string, so rejecting it on load would make an upgraded
    /// server skip that user on startup - a backward-incompatible change to stored access data. Being
    /// pre-epoch (negative), it is instead normalized fail-closed to the smallest expired instant (`1`),
    /// the same value stored for any negative deadline (see `Pre1970DeadlinesAreStoredFailClosedAsExpired`).
    /// The `MIN_VALID_UNTIL_TIME` floor still rejects such a value when it comes from a query - that path
    /// is covered by the stateless test `04602_valid_until_pre_1900_rejected`.
    for (const char * pre_1900 :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '1899-12-31 23:59:59 UTC';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '1900-01-01 00:00:00 UTC';"})
    {
        const auto entity = deserializeAccessEntity(pre_1900);
        const auto * user = typeid_cast<const User *>(entity.get());
        ASSERT_NE(user, nullptr) << pre_1900;
        ASSERT_EQ(user->authentication_methods.size(), 1u) << pre_1900;
        EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 1) << pre_1900;
    }
}

TEST(ValidUntilAttachEncoding, EpochZeroDeadlineIsNotConfusedWithNoExpiration)
{
    /// A datetime deadline at exactly the Unix epoch parses to `time_t` 0, which is the sentinel for
    /// "no expiration": `AuthenticationData::toAST` serializes the deadline only when it is non-zero,
    /// and the authentication check skips the expiration test when `valid_until` is 0. Only the literal
    /// `infinity` is meant to map to 0; a real deadline at the epoch is expired, so it is normalized to
    /// the smallest expired instant (1) - the same way the `VALID FOR` path clamps a pre-epoch deadline -
    /// instead of collapsing to a non-expiring credential.
    ASTPtr literal = make_intrusive<ASTLiteral>(Field(String("1970-01-01 00:00:00 UTC")));
    EXPECT_EQ(getValidUntilFromAST(literal, /* context= */ nullptr, /* is_interval= */ false), 1);

    const auto entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '1970-01-01 00:00:00 UTC';");
    const auto * user = typeid_cast<const User *>(entity.get());
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->authentication_methods.size(), 1u);
    EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 1);
}

TEST(ValidUntilAttachEncoding, HandEditedNumericEpochZeroIsNotConfusedWithNoExpiration)
{
    /// A stored deadline is serialized as an all-digit Unix timestamp (see `AuthenticationData::toAST`),
    /// which the no-context reader parses through the numeric branch. That branch must apply the same
    /// post-parse normalization as the datetime-text form: a hand-edited `'0'` (or its zero-padded
    /// `'0000000000'`) reads as `time_t` 0, which is the "no expiration" sentinel. The server never
    /// writes `0` in this form (it drops the clause for a non-expiring credential), so such a value can
    /// only be hand-edited, and it must fail closed - normalized to the smallest expired instant (1) -
    /// rather than silently turning the credential into a non-expiring one.
    for (const char * literal_value : {"0", "0000000000"})
    {
        ASTPtr literal = make_intrusive<ASTLiteral>(Field(String(literal_value)));
        EXPECT_EQ(getValidUntilFromAST(literal, /* context= */ nullptr, /* is_interval= */ false), 1) << literal_value;
    }

    for (const char * definition :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '0';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '0000000000';"})
    {
        const auto entity = deserializeAccessEntity(definition);
        const auto * user = typeid_cast<const User *>(entity.get());
        ASSERT_NE(user, nullptr) << definition;
        ASSERT_EQ(user->authentication_methods.size(), 1u) << definition;
        EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 1) << definition;
    }
}

TEST(ValidUntilAttachEncoding, HandEditedNumericOverflowFailsToLoad)
{
    /// An all-digit stored deadline that exceeds the 64-bit signed range must fail to load. An
    /// unchecked read would wrap it modulo 2^64 - e.g. `'18446744327111802015'` (2^64 plus
    /// `MAX_VALID_UNTIL_TIME`) would wrap to `MAX_VALID_UNTIL_TIME` and be accepted as a live
    /// year-9999 deadline - and a checked read alone would stop before the overflowing digit and
    /// accept the parsed prefix, which is another live deadline. The server never writes such a
    /// value (the stored form is at most `MAX_VALID_UNTIL_TIME`, 12 digits), so it can only come
    /// from a hand-edited or corrupted definition, and it must be rejected rather than silently
    /// converted into a different valid instant.
    for (const char * literal_value :
         {"18446744327111802015", /// 2^64 + MAX_VALID_UNTIL_TIME: wraps to a live year-9999 deadline if unchecked
          "9223372036854775808", /// 2^63: the smallest value that does not fit into Int64
          "99999999999999999999999999"}) /// far beyond any integer width in use
    {
        ASTPtr literal = make_intrusive<ASTLiteral>(Field(String(literal_value)));
        try
        {
            getValidUntilFromAST(literal, /* context= */ nullptr, /* is_interval= */ false);
            FAIL() << "expected the deadline to be rejected: " << literal_value;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("cannot be read as a 64-bit signed Unix timestamp")) << e.message();
        }

        const auto definition = fmt::format("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '{}';", literal_value);
        try
        {
            deserializeAccessEntity(definition);
            FAIL() << "expected the definition to be rejected: " << definition;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("cannot be read as a 64-bit signed Unix timestamp")) << e.message();
        }
    }

    /// The largest all-digit deadline that does fit into the 64-bit signed range still loads (clamped
    /// down to `MAX_VALID_UNTIL_TIME` by the upper-bound check, like any other stored deadline beyond it).
    const auto entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '9223372036854775807';");
    const auto * user = typeid_cast<const User *>(entity.get());
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->authentication_methods.size(), 1u);
    EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 253402250399); /// MAX_VALID_UNTIL_TIME
}

TEST(ValidUntilAttachEncoding, HandEditedTrailingCharactersFailToLoad)
{
    /// A whitespace-surrounded all-digit value is trimmed and handled by the overflow-checked numeric
    /// branch, so a 20-digit value that exceeds the 64-bit signed range is rejected there - it must not
    /// fall through to `parseDateTimeBestEffort`, which would read the first 19 digits as a
    /// nanosecond-scale Unix timestamp and leave the last digit unread; accepting the parsed prefix
    /// would turn an out-of-range hand-edited deadline into a live one (fail-open).
    /// (Trailing alphabetic garbage after a well-formed datetime, e.g. '2025-01-01 00:00:00 UTC junk',
    /// is rejected by `parseDateTimeBestEffort` itself - "unexpected word" - before the full-consumption
    /// check is reached.)
    for (const char * literal_value :
         {" 18446744327111802015", /// leading space: trimmed, then rejected by the numeric overflow check
          "18446744327111802015 "}) /// trailing space: same
    {
        ASTPtr literal = make_intrusive<ASTLiteral>(Field(String(literal_value)));
        try
        {
            getValidUntilFromAST(literal, /* context= */ nullptr, /* is_interval= */ false);
            FAIL() << "expected the deadline to be rejected: '" << literal_value << "'";
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("cannot be read as a 64-bit signed Unix timestamp")) << e.message();
        }

        const auto definition = fmt::format("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '{}';", literal_value);
        try
        {
            deserializeAccessEntity(definition);
            FAIL() << "expected the definition to be rejected: " << definition;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("cannot be read as a 64-bit signed Unix timestamp")) << e.message();
        }
    }

    /// Values the best-effort parser does consume in full - including surrounding spaces the parser
    /// itself skips (leading) or that follow the consumed value (trailing) - still load exactly.
    for (const auto & [literal_value, expected_deadline] : std::initializer_list<std::pair<const char *, time_t>>
         {{" 1234567890", 1234567890}, /// a spaced all-digit value within range: read as a Unix timestamp
          {"2025-01-01 00:00:00 UTC ", 1735689600}})
    {
        const auto definition = fmt::format("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '{}';", literal_value);
        const auto entity = deserializeAccessEntity(definition);
        const auto * user = typeid_cast<const User *>(entity.get());
        ASSERT_NE(user, nullptr);
        ASSERT_EQ(user->authentication_methods.size(), 1u);
        EXPECT_EQ(user->authentication_methods.front().getValidUntil(), expected_deadline) << literal_value;
    }
}

TEST(ValidUntilAttachEncoding, HandEditedSpacedYearZeroFailsToLoad)
{
    /// `parseDateTimeBestEffort` skips leading spaces before it decides whether the year field was
    /// specified, so a hand-edited definition with a leading space in front of an explicit year `0000`
    /// must be rejected the same way the space-free form is - otherwise best-effort parsing would
    /// substitute the current year and load a deadline the definition never asked for.
    for (const char * definition :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL ' 0000-01-01 00:00:00 UTC';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '   0000-01-01 00:00:00 UTC';"})
    {
        try
        {
            deserializeAccessEntity(definition);
            FAIL() << "expected the deadline to be rejected: " << definition;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("too far in the past")) << e.message();
        }
    }
}

TEST(ValidUntilAttachEncoding, HandEditedYearZeroFailsToLoadInEverySpelling)
{
    /// An explicit year of `0000` is not tied to the `YYYY-MM-DD` spelling: best-effort parsing accepts
    /// several date layouts, and every one of them ends up with an internal year field of `0`, which is
    /// indistinguishable from "the year was not specified" and is therefore replaced with the current
    /// year. The rejection is reported by the parser itself, so it covers all of them - in particular the
    /// day-first, slash-separated form, which does not start with the year at all.
    for (const char * definition :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '01/01/0000';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '01/01/0000 12:00:00';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '01.01.0000 12:00:00 UTC';"})
    {
        try
        {
            deserializeAccessEntity(definition);
            FAIL() << "expected the deadline to be rejected: " << definition;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("too far in the past")) << e.message();
        }
    }

    /// A day-first date with a non-zero year keeps working, so the rejection above is not over-broad.
    const auto entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '11/06/2040 08:03:20 Z';");
    const auto * user = typeid_cast<const User *>(entity.get());
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->authentication_methods.size(), 1u);
    EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 2223014600);

    /// An all-digit definition is not a date at all on this path: it is the Unix-timestamp form written
    /// by `AuthenticationData::toAST`, so a compact `'00000101'` is the (long expired) instant 101 rather
    /// than the 1st of January of year `0000`, and it stays fail-closed without any year handling.
    const auto numeric_entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '00000101';");
    const auto * numeric_user = typeid_cast<const User *>(numeric_entity.get());
    ASSERT_NE(numeric_user, nullptr);
    ASSERT_EQ(numeric_user->authentication_methods.size(), 1u);
    EXPECT_EQ(numeric_user->authentication_methods.front().getValidUntil(), 101);
}

TEST(ValidUntilAttachEncoding, DeadlineBeyondMaxIsClampedOnLoad)
{
    /// A stored deadline above `MAX_VALID_UNTIL_TIME` (`9999-12-31 09:59:59 UTC`, the latest instant
    /// that stays within year 9999 in every time zone) would be displayed clamped on a positive-offset
    /// node while the authentication check keeps enforcing the larger stored value. A query is rejected
    /// with `BAD_ARGUMENTS` (see the stateless test `04605_valid_until_range_bypass_rejected`), but an
    /// already-stored deadline beyond the bound must still load: an older release accepted any year-9999
    /// `VALID UNTIL` and persisted it as a bare datetime string, which parses on load to an instant that
    /// can exceed the bound, and rejecting it would make an upgraded server skip that user on startup.
    /// It is clamped down to the bound instead - fail-closed: the credential expires earlier, never
    /// later - and displays exactly from then on.
    for (const char * definition :
         {"ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '9999-12-31 23:59:59 -01:00';",
          "ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '9999-12-31 23:59:59 UTC';"})
    {
        const auto entity = deserializeAccessEntity(definition);
        const auto * user = typeid_cast<const User *>(entity.get());
        ASSERT_NE(user, nullptr) << definition;
        ASSERT_EQ(user->authentication_methods.size(), 1u) << definition;
        EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 253402250399) << definition;
    }

    /// The bound itself loads exactly.
    const auto entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_password VALID UNTIL '9999-12-31 09:59:59 UTC';");
    const auto * user = typeid_cast<const User *>(entity.get());
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->authentication_methods.size(), 1u);
    EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 253402250399);

    /// The serialized (`ATTACH`) form applies the same clamp for an `AuthenticationData` filled directly
    /// via `setValidUntil`, so a beyond-the-bound deadline round-trips to the bound, not to a value that
    /// would display clamped.
    EXPECT_EQ(roundTrip(253402300799), 253402250399);
    EXPECT_EQ(serializedValidUntil(253402300799), "253402250399");
}

TEST(ValidUntilAttachEncoding, NoAuthenticationTypeKeepsDeadline)
{
    /// `AuthenticationData::fromAST` builds the `no_authentication` method in a dedicated branch, which
    /// used to return without setting the already-resolved deadline, silently dropping `VALID UNTIL` /
    /// `VALID FOR` for this authentication type only. The deadline must survive the same way it does for
    /// every other authentication type.
    const auto entity = deserializeAccessEntity("ATTACH USER u IDENTIFIED WITH no_authentication VALID UNTIL '0000000123';");
    const auto * user = typeid_cast<const User *>(entity.get());
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->authentication_methods.size(), 1u);
    EXPECT_EQ(user->authentication_methods.front().getType(), AuthenticationType::NO_AUTHENTICATION);
    EXPECT_EQ(user->authentication_methods.front().getValidUntil(), 123);
}

TEST(ValidForInterval, PreEpochClockResolvesFailClosed)
{
    /// The `VALID FOR` path injects the sampled current time into the deadline expression as a literal.
    /// The literal must stay signed: a pre-epoch clock (`now < 0`) cast to `UInt64` becomes a huge value
    /// that `toDateTime64` clamps to its upper bound, so an already-expired deadline would come out
    /// saturated at `MAX_VALID_UNTIL_TIME` (year 9999) - fail-open - instead of the smallest expired
    /// instant.
    const auto context = getResolutionContext();

    const auto one_second = makeASTFunction("toIntervalSecond", make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))));
    /// -1 + 1 = 0 would collide with the "no expiration" sentinel; it must normalize to 1 (expired).
    EXPECT_EQ(getValidUntilFromAST(one_second, context, /* is_interval= */ true, /* now= */ -1), 1);
    /// A deadline that stays pre-epoch is clamped to the smallest expired instant.
    EXPECT_EQ(getValidUntilFromAST(one_second, context, /* is_interval= */ true, /* now= */ -100), 1);

    /// A pre-epoch clock with an interval that crosses the epoch resolves exactly, not clamped.
    const auto one_day = makeASTFunction("toIntervalDay", make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))));
    EXPECT_EQ(getValidUntilFromAST(one_day, context, /* is_interval= */ true, /* now= */ -1), 86399);
    /// Sanity check for the ordinary post-epoch clock.
    EXPECT_EQ(getValidUntilFromAST(one_day, context, /* is_interval= */ true, /* now= */ 1), 86401);
}

TEST(ValidForInterval, SubSecondIntervalsAreRejected)
{
    /// The deadline is sampled, stored and enforced with second precision, so an accepted sub-second
    /// interval could not take effect as requested: `VALID FOR INTERVAL 1 MILLISECOND` would keep the
    /// credential usable until the next whole second. Sub-second interval kinds must be rejected
    /// instead of silently truncated.
    const auto context = getResolutionContext();

    for (const char * to_interval : {"toIntervalNanosecond", "toIntervalMicrosecond", "toIntervalMillisecond"})
    {
        const auto interval = makeASTFunction(to_interval, make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))));
        try
        {
            getValidUntilFromAST(interval, context, /* is_interval= */ true, /* now= */ 1);
            FAIL() << "expected the sub-second interval to be rejected: " << to_interval;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("does not support sub-second intervals")) << e.message();
        }
    }

    /// A sub-second term inside a sum of intervals (which folds to a tuple of interval types) is
    /// rejected too, even when the sum also has whole-second terms.
    const auto mixed = makeASTFunction(
        "plus",
        makeASTFunction("toIntervalDay", make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1)))),
        makeASTFunction("toIntervalMillisecond", make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1)))));
    try
    {
        getValidUntilFromAST(mixed, context, /* is_interval= */ true, /* now= */ 1);
        FAIL() << "expected the mixed sub-second interval sum to be rejected";
    }
    catch (const Exception & e)
    {
        EXPECT_TRUE(e.message().contains("does not support sub-second intervals")) << e.message();
    }

    /// One second is the smallest accepted interval.
    const auto one_second = makeASTFunction("toIntervalSecond", make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))));
    EXPECT_EQ(getValidUntilFromAST(one_second, context, /* is_interval= */ true, /* now= */ 1), 2);
}

TEST(ValidForInterval, SumNearRangeLimitsIsRejected)
{
    /// A calendar term lands days away from its average length, and a year outside [0000, 9999] is clamped keeping
    /// the month and day. With this clock the average running sum of the first interval stays 6436 s above
    /// 0000-01-01 while the calendar reaches year -1, so its total of -1 s would otherwise store a deadline in 2027.
    const auto context = getResolutionContext();
    const time_t now = 1796907340; /// 2026-12-10 12:55:40 UTC

    const auto sum_of = [](std::initializer_list<std::pair<const char *, Int64>> terms)
    {
        ASTPtr sum;
        for (const auto & [function, count] : terms)
        {
            ASTPtr term = makeASTFunction(function, make_intrusive<ASTLiteral>(Field(count)));
            if (sum)
                sum = makeASTFunction("plus", sum, term);
            else
                sum = term;
        }
        return sum;
    };

    const auto expect_rejected = [&](const ASTPtr & interval, const char * what)
    {
        try
        {
            getValidUntilFromAST(interval, context, /* is_interval= */ true, now);
            FAIL() << "expected the interval to be rejected: " << what;
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("cancel each other out")) << what << ": " << e.message();
        }
    };

    expect_rejected(
        sum_of({{"toIntervalDay", 21}, {"toIntervalHour", 2}, {"toIntervalYear", -2027}, {"toIntervalMonth", 24324}, {"toIntervalSecond", -1821601}}),
        "near year 0000");
    /// The average prefix is 21 days below 9999-12-31 23:59:59 UTC, within the margin of two terms.
    expect_rejected(sum_of({{"toIntervalYear", 7973}, {"toIntervalMonth", -1}}), "near year 9999");
}
