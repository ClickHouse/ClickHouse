#include <Core/DecimalFunctions.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <memory>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-int-conversion"
#include <cctz/civil_time.h>
#include <cctz/time_zone.h>
#include <cctz/zone_info_source.h>
#pragma clang diagnostic pop


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}
}

/// Embedded timezones. The lookup is length-aware on purpose: a name is also the key of the
/// `DateLUT` cache, so a name with an embedded `\0` must not match the zone that its prefix names.
std::string_view getTimeZone(std::string_view name);  /// NOLINT(misc-use-internal-linkage)


namespace
{

UInt8 getDayOfWeek(const cctz::civil_day & date)
{
    cctz::weekday day_of_week = cctz::get_weekday(date);
    switch (day_of_week)
    {
        case cctz::weekday::monday:     return 1;
        case cctz::weekday::tuesday:    return 2;
        case cctz::weekday::wednesday:  return 3;
        case cctz::weekday::thursday:   return 4;
        case cctz::weekday::friday:     return 5;
        case cctz::weekday::saturday:   return 6;
        case cctz::weekday::sunday:     return 7;
    }
}

/// Number of days in the given calendar month.
int daysInCivilMonth(Int64 year, int month)
{
    const cctz::civil_day first{static_cast<int>(year), month, 1};
    return static_cast<int>(cctz::civil_day{cctz::civil_month{first} + 1} - first);
}

inline cctz::time_point<cctz::seconds> lookupTz(const cctz::time_zone & cctz_time_zone, const cctz::civil_day & date)
{
    cctz::time_zone::civil_lookup lookup = cctz_time_zone.lookup(date);

    /// Ambiguity is possible if time was changed backwards at the midnight
    /// or after midnight time has been changed back to midnight, for example one hour backwards at 01:00
    /// or after midnight time has been changed to the previous day, for example two hours backwards at 01:00
    /// Then midnight appears twice. Usually time change happens exactly at 00:00 or 01:00.

    /// If transition did not involve previous day, we should use the first midnight as the start of the day,
    /// otherwise it's better to use the second midnight.

    return lookup.trans < lookup.post
        ? lookup.post /* Second midnight appears after transition, so there was a piece of previous day after transition */
        : lookup.pre;
}

/// The name under which the zone with a fixed offset from UTC is loaded, see
/// `DateLUTImpl::isCanonicalTimeZoneName`. The offset is a whole number of quarters of an hour.
std::string fixedOffsetTimeZoneName(int offset_minutes)
{
    /// The zone without an offset has a name of its own in the time zone database, and `DateLUT`
    /// returns it without taking a lock.
    if (offset_minutes == 0)
        return "UTC";

    const int absolute_offset = std::abs(offset_minutes);
    return fmt::format("Fixed/UTC{}{:02}:{:02}:00", offset_minutes < 0 ? '-' : '+', absolute_offset / 60, absolute_offset % 60);
}

/// An offset from UTC in the ISO 8601 sense, in minutes: positive is east of Greenwich, so `+03:00` is
/// the time of Moscow and `-05:00` is the winter time of New York. The spellings:
///     ±H, ±HH, ±H:MM, ±HH:MM, ±HHMM, ±H:MM:SS, ±HH:MM:SS
/// which is what ISO 8601 has (`±HH`, `±HH:MM`, `±HHMM`), the hour without the leading zero that
/// people write in `UTC+3`, and the seconds that the canonical name `Fixed/UTC±HH:MM:SS` has.
///
/// The offset has to be one that a canonical name exists for: a whole number of quarters of an hour,
/// no further from UTC than 14 hours. Otherwise the result is empty, and so it is for any other text.
std::optional<int> tryParseOffsetFromUTC(std::string_view text)
{
    if (text.empty() || (text.front() != '+' && text.front() != '-'))
        return {};

    const bool negative = text.front() == '-';
    text.remove_prefix(1);

    size_t num_leading_digits = 0;
    while (num_leading_digits < text.size() && isNumericASCII(text[num_leading_digits]))
        ++num_leading_digits;

    auto two_digits = [&](size_t pos) { return (text[pos] - '0') * 10 + (text[pos + 1] - '0'); };

    int hours = 0;
    int minutes = 0;
    int seconds = 0;

    if (num_leading_digits == 4)
    {
        /// ±HHMM
        if (text.size() != 4)
            return {};
        hours = two_digits(0);
        minutes = two_digits(2);
    }
    else if (num_leading_digits == 1 || num_leading_digits == 2)
    {
        hours = num_leading_digits == 1 ? text[0] - '0' : two_digits(0);
        text.remove_prefix(num_leading_digits);

        /// Nothing, `:MM` or `:MM:SS`.
        if (!text.empty() && text.size() != 3 && text.size() != 6)
            return {};

        if (!text.empty())
        {
            if (text[0] != ':' || !isNumericASCII(text[1]) || !isNumericASCII(text[2]))
                return {};
            minutes = two_digits(1);
        }

        if (text.size() == 6)
        {
            if (text[3] != ':' || !isNumericASCII(text[4]) || !isNumericASCII(text[5]))
                return {};
            seconds = two_digits(4);
        }
    }
    else
        return {};

    /// Every component has to be in range on its own: `+00:75` is not a spelling of `+01:15`.
    if (hours > 14 || minutes > 59 || seconds != 0)
        return {};

    const int offset_minutes = hours * 60 + minutes;
    if (offset_minutes % 15 != 0 || offset_minutes > 14 * 60)
        return {};

    return negative ? -offset_minutes : offset_minutes;
}

struct TimeZoneAbbreviation
{
    std::string_view name;
    int offset_minutes;
};

/// The abbreviations that are accepted as time zone names, each with the offset from UTC it stands
/// for. An abbreviation is the name of an offset and not of a region: `PST` is eight hours behind UTC
/// in summer as well, when the Pacific coast is on `PDT`. The time of a region is what the names of
/// the time zone database (`America/Los_Angeles`) are for.
///
/// These are the alphabetic abbreviations that the time zone database (2026e) uses for the current
/// time of its zones, with these exceptions:
/// - `CET`, `EET`, `EST`, `GMT`, `HST`, `MST`, `UTC` and `WET` are names of the database themselves.
///   The database wins, so they are not listed here; note that `CET`, `EET` and `WET` are zones with
///   daylight saving time there.
/// - `CST`, `CDT` and `PST` stand for more than one offset in the database: `CST` is also the time of
///   China (+08:00) and of Cuba (-05:00), `CDT` is also the summer time of Cuba (-04:00), and `PST` is
///   also the time of the Philippines (+08:00). They have the meaning of North America here, the one
///   that RFC 2822 gives to them.
/// - `IST` stands for the time of India (+05:30), of Israel (+02:00) and of Ireland (+01:00), and none
///   of the three is the obvious one, so it is not accepted at all.
/// `Z` and `UT` are added to them: the designators of UTC in ISO 8601 and in RFC 2822.
///
/// Where PostgreSQL's default set of abbreviations has one of these, it gives it the same offset.
constexpr TimeZoneAbbreviation time_zone_abbreviations[] =
{
    /// UTC
    {"Z", 0},
    {"UT", 0},

    /// North America
    {"NST", -(3 * 60 + 30)}, /// Newfoundland Standard Time
    {"NDT", -(2 * 60 + 30)}, /// Newfoundland Daylight Time
    {"AST", -4 * 60},        /// Atlantic Standard Time
    {"ADT", -3 * 60},        /// Atlantic Daylight Time
    {"EDT", -4 * 60},        /// Eastern Daylight Time
    {"CST", -6 * 60},        /// Central Standard Time
    {"CDT", -5 * 60},        /// Central Daylight Time
    {"MDT", -6 * 60},        /// Mountain Daylight Time
    {"PST", -8 * 60},        /// Pacific Standard Time
    {"PDT", -7 * 60},        /// Pacific Daylight Time
    {"AKST", -9 * 60},       /// Alaska Standard Time
    {"AKDT", -8 * 60},       /// Alaska Daylight Time
    {"HDT", -9 * 60},        /// Hawaii-Aleutian Daylight Time

    /// Europe
    {"WEST", 1 * 60},        /// Western European Summer Time
    {"BST", 1 * 60},         /// British Summer Time
    {"CEST", 2 * 60},        /// Central European Summer Time
    {"EEST", 3 * 60},        /// Eastern European Summer Time
    {"MSK", 3 * 60},         /// Moscow Time

    /// Africa
    {"WAT", 1 * 60},         /// West Africa Time
    {"CAT", 2 * 60},         /// Central Africa Time
    {"SAST", 2 * 60},        /// South Africa Standard Time
    {"EAT", 3 * 60},         /// East Africa Time

    /// Asia
    {"IDT", 3 * 60},         /// Israel Daylight Time
    {"PKT", 5 * 60},         /// Pakistan Time
    {"WIB", 7 * 60},         /// Western Indonesia Time
    {"WITA", 8 * 60},        /// Central Indonesia Time
    {"WIT", 9 * 60},         /// Eastern Indonesia Time
    {"HKT", 8 * 60},         /// Hong Kong Time
    {"JST", 9 * 60},         /// Japan Standard Time
    {"KST", 9 * 60},         /// Korea Standard Time

    /// Australia and Oceania
    {"AWST", 8 * 60},        /// Australian Western Standard Time
    {"ACST", 9 * 60 + 30},   /// Australian Central Standard Time
    {"ACDT", 10 * 60 + 30},  /// Australian Central Daylight Time
    {"AEST", 10 * 60},       /// Australian Eastern Standard Time
    {"AEDT", 11 * 60},       /// Australian Eastern Daylight Time
    {"NZST", 12 * 60},       /// New Zealand Standard Time
    {"NZDT", 13 * 60},       /// New Zealand Daylight Time
    {"ChST", 10 * 60},       /// Chamorro Standard Time
    {"SST", -11 * 60},       /// Samoa Standard Time
};

}

__attribute__((__weak__)) extern bool inside_main;

bool DateLUTImpl::isCanonicalTimeZoneName(std::string_view time_zone_name)
{
    /// `cctz` resolves far more names than the time zone database has, and every name that gets loaded
    /// permanently costs ~4.6 MiB in the `DateLUT` cache, which never evicts anything because callers
    /// keep bare references into it. The names come from untrusted input - `toDateTime(x, '<name>')`,
    /// the `session_timezone` setting, binary type decoding, the time zone of an Arrow or ORC timestamp
    /// column - so accepting anything beyond the database lets one-line queries make the server
    /// allocate memory that it never gives back. On top of the database, `cctz` accepts:
    /// - `libc:<suffix>`, resolved through the C library. `libc:localtime` and `libc:UTC` are `cctz`'s
    ///   own internal, test-only interfaces, and any other suffix is accepted just as well and silently
    ///   behaves as UTC. The suffix is unrestricted, so this family has no bound at all.
    /// - `file:<path>`, which takes the rest of the name as a path: also unbounded, and it makes the
    ///   server open a file outside the time zone database directory, which is exactly what the
    ///   `CheckTimeZoneName` guard vendored into `contrib/cctz` exists to prevent.
    /// - every path spelling that the filesystem resolves to the same zone file: `Europe/./Amsterdam`,
    ///   `Europe//Amsterdam`, and any number of repetitions of `./` and `/` - a separate cache entry
    ///   each, for one and the same zone.
    /// - `Fixed/UTC±HH:MM:SS`, synthesized without consulting the database for any offset up to
    ///   24 hours, which is 172801 distinct names.
    ///
    /// A name also has to be matched by length, not as a C string. Names reach us from
    /// length-prefixed carriers - a SQL literal, `readStringBinary` in binary type decoding - so they
    /// can carry an embedded `\0`, while the `DateLUT` cache keys on the whole byte string. Matching
    /// `UTC\0<anything>` as `UTC` would load one zone under unboundedly many keys, which is why
    /// `::getTimeZone` takes a `std::string_view`.
    ///
    /// So load a zone only under the names of the time zone database that is linked into the binary -
    /// which is exactly what `system.time_zones` lists - plus the fixed offsets a time zone can really
    /// have. A name that only the host's database has is not accepted: ClickHouse ships its own
    /// tzdata so that results do not depend on the host, and such a name is absent from
    /// `system.time_zones` anyway. The other names that are accepted - abbreviations and offsets, see
    /// `normalizeTimeZoneName` - are aliases of these: they are resolved to one of these names before
    /// the cache is consulted, so they add nothing to what it can hold.

    /// The `Fixed/` family cannot be rejected outright, because reading an Arrow or ORC timestamp
    /// column with a fixed-offset time zone deliberately produces such a name. Accept only the offsets
    /// a time zone can actually have: a whole number of quarters of an hour, no further from UTC than
    /// 14 hours. That covers every offset in the time zone database - the last one that was not a
    /// multiple of 15 minutes ended in 1972 - and leaves 114 such names (113 offsets, of which zero is
    /// spelled both `+00:00:00` and `-00:00:00`), so together with the 598 names of the database the
    /// cache can hold at most 712 entries.
    /// `Values::OffsetChangeFactor` already assumes the same granularity for the offset changes within
    /// a zone.
    static constexpr std::string_view fixed_zone_prefix = "Fixed/";
    if (time_zone_name.starts_with(fixed_zone_prefix))
    {
        /// The remainder has to be exactly `UTC±HH:MM:SS`, the only spelling `cctz` understands.
        std::string_view offset_name = time_zone_name.substr(fixed_zone_prefix.size());
        if (offset_name.size() != 12 || !offset_name.starts_with("UTC")
            || (offset_name[3] != '+' && offset_name[3] != '-') || offset_name[6] != ':' || offset_name[9] != ':')
            return false;

        auto parse_two_digits = [&](size_t pos) -> int
        {
            if (!isNumericASCII(offset_name[pos]) || !isNumericASCII(offset_name[pos + 1]))
                return -1;
            return (offset_name[pos] - '0') * 10 + (offset_name[pos + 1] - '0');
        };

        const int hours = parse_two_digits(4);
        const int minutes = parse_two_digits(7);
        const int seconds = parse_two_digits(10);
        if (hours < 0 || minutes < 0 || seconds < 0)
            return false;

        /// Every component has to be in range on its own, and not only the total offset: `cctz`
        /// normalizes the components, so `Fixed/UTC+00:75:00` and `Fixed/UTC+01:14:60` load the very
        /// same `+01:15` zone as `Fixed/UTC+01:15:00` does. Accepting them would give one offset up to
        /// four names, and with it four entries of the `DateLUT` cache, which is exactly the aliasing
        /// this predicate exists to prevent. Only the canonical spelling of an offset is a name here.
        if (hours > 14 || minutes > 59 || seconds > 59)
            return false;

        const int offset = (hours * 60 + minutes) * 60 + seconds;
        return offset % (15 * 60) == 0 && offset <= 14 * 3600;
    }

    /// `::getTimeZone` is also what loads the zone, so a name accepted here is one that can be loaded
    /// without consulting the host at all, and one that cannot alias another name. It is qualified
    /// because `DateLUTImpl` has a member with the same name that returns the time zone of this
    /// instance.
    return !::getTimeZone(time_zone_name).empty();
}

std::string DateLUTImpl::normalizeTimeZoneName(std::string_view time_zone_name)
{
    /// The time zone database goes first: `EST`, `CET` or `GMT+0` are names of it, and they keep the
    /// meaning they have there.
    if (isCanonicalTimeZoneName(time_zone_name))
        return std::string(time_zone_name);

    /// What follows are the aliases. Each of them resolves to a canonical name, and it is the canonical
    /// name that `DateLUT` caches the zone under, that `DateLUTImpl::getTimeZone` returns and that the
    /// name of a data type shows: `DateTime('PST')` is `DateTime('Fixed/UTC-08:00:00')`. So however
    /// many spellings one offset has, it has one `DateLUTImpl`, and that one could be loaded under
    /// its canonical name anyway.
    ///
    /// A name is matched as a whole and by its length, like the names of the database are: `PST\0` is
    /// not `PST`. The match is case-sensitive, like theirs.

    for (const auto & abbreviation : time_zone_abbreviations)
        if (time_zone_name == abbreviation.name)
            return fixedOffsetTimeZoneName(abbreviation.offset_minutes);

    /// The sign of an offset is the one of ISO 8601, also after `UTC` or `GMT`: `UTC+3` is three hours
    /// ahead of UTC, as in everyday use, as in the canonical name `Fixed/UTC+03:00:00`, and as in a
    /// date and time with an offset that `parseDateTimeBestEffort` reads. This is the opposite of
    /// POSIX, where the `TZ` value `UTC+3` is three hours behind UTC, and of the `Etc/GMT+3` of the
    /// time zone database, which follows POSIX. The names of the database were tried above, so
    /// `Etc/GMT+3` keeps its meaning; so do `GMT+0` and `GMT-0`, which are in the database too.
    std::string_view offset_text = time_zone_name;
    if (offset_text.starts_with("UTC") || offset_text.starts_with("GMT"))
        offset_text.remove_prefix(3);

    if (const auto offset_minutes = tryParseOffsetFromUTC(offset_text))
        return fixedOffsetTimeZoneName(*offset_minutes);

    return {};
}

bool DateLUTImpl::isSupportedTimeZoneName(std::string_view time_zone_name)
{
    return !normalizeTimeZoneName(time_zone_name).empty();
}

DateLUTImpl::DateLUTImpl(std::string_view time_zone_) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - lut is fully assigned below
    : time_zone(time_zone_)
{
    /// DateLUT should not be initialized in global constructors for the following reasons:
    /// 1. It is too heavy.
    if (&inside_main)
        chassert(inside_main);

    /// Never an alias: `DateLUT` resolves a name before it constructs the zone.
    chassert(isCanonicalTimeZoneName(time_zone));

    /// The loaded time zone is kept as a member, so the out-of-range escape paths can use cctz directly.
    cctz_time_zone = std::make_unique<cctz::time_zone>();
    if (!cctz::load_time_zone(time_zone, cctz_time_zone.get()))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Cannot load time zone {}", time_zone_);

    const cctz::time_zone & tz = *cctz_time_zone;

    constexpr cctz::civil_day epoch{1970, 1, 1};
    constexpr cctz::civil_day lut_start{DATE_LUT_MIN_YEAR, 1, 1};
    time_t start_of_day = 0;

    /// Note: it's validated against all timezones in the system.
    static_assert((epoch - lut_start) == daynum_offset_epoch);

    offset_at_start_of_epoch = tz.lookup(tz.lookup(epoch).pre).offset;
    offset_at_start_of_lut = tz.lookup(tz.lookup(lut_start).pre).offset;
    offset_is_whole_number_of_hours_during_epoch = true;
    offset_is_whole_number_of_minutes_during_epoch = true;
    offset_is_whole_number_of_hours_in_lut_range = true;
    offset_is_whole_number_of_minutes_in_lut_range = true;
    offset_change_is_whole_number_of_hours_during_epoch = true;
    offset_is_fixed = true;
    offset_is_fixed_during_epoch = true;
    offset_minute_of_hour_is_constant_during_epoch = true;

    /// The UTC time of day at which a local day begins: 66600 for `Asia/Kolkata`, whose +05:30 puts local
    /// midnight at 18:30 the day before.
    const Time utc_time_of_day_at_local_midnight = ((-offset_at_start_of_epoch) % 86400 + 86400) % 86400;
    hour_of_day_offset_addend = 86400 - utc_time_of_day_at_local_midnight;
    minute_of_hour_offset_addend = 3600 - utc_time_of_day_at_local_midnight % 3600;

    /// The calendar is walked with plain counters; `cctz` is consulted only at offset transitions.
    int year = DATE_LUT_MIN_YEAR;
    int month = 1;
    int day_of_month = 1;
    int days_in_month = daysInCivilMonth(year, month);
    UInt8 day_of_week = getDayOfWeek(lut_start);

    Int64 next_transition_index = 0;

    /// Fill the lookup table:
    /// Adjustments only occur at the dates of transitions. We save next_transition_index and add 24h to the
    /// previous value until we reach it. Then we do the adjustment and get the new next_transition_index.
    UInt32 i = 0;
    do
    {
        Values & values = lut[i];

        values.time_at_offset_change_value = 0;
        values.amount_of_offset_change_value = 0;

        if (i >= next_transition_index)
        {
            const cctz::civil_day date = lut_start + i;
            const cctz::time_point<cctz::seconds> start_of_day_time_point = lookupTz(tz, date);
            start_of_day = std::chrono::system_clock::to_time_t(start_of_day_time_point);

            /// If UTC offset was changed this day.
            /// Change in time zone without transition is possible, e.g. Moscow 1991 Sun, 31 Mar, 02:00 MSK to EEST
            cctz::time_zone::civil_transition transition{};
            const bool has_next_transition = tz.next_transition(start_of_day_time_point - std::chrono::seconds(1), &transition);
            if (has_next_transition
                && (cctz::civil_day(transition.from) == date || cctz::civil_day(transition.to) == date)
                && transition.from != transition.to)
            {
                values.time_at_offset_change_value = static_cast<UInt8>((transition.from - cctz::civil_second(date)) / Values::OffsetChangeFactor);
                values.amount_of_offset_change_value = static_cast<Int8>((transition.to - transition.from) / Values::OffsetChangeFactor);

                /// We don't support too large changes.
                if (values.amount_of_offset_change_value > 24 * 4)
                    values.amount_of_offset_change_value = 24 * 4;
                else if (values.amount_of_offset_change_value < -24 * 4)
                    values.amount_of_offset_change_value = -24 * 4;

                /// We don't support cases when time change results in switching to previous day.
                /// Shift the point of time change later.
                if (values.time_at_offset_change_value + values.amount_of_offset_change_value < 0)
                    values.time_at_offset_change_value = -values.amount_of_offset_change_value;

                if (start_of_day + 86400 > 0 && values.amount_of_offset_change() % 3600 != 0)
                    offset_change_is_whole_number_of_hours_during_epoch = false;
            }

            /// After the last transition (all the time for UTC) the offset never changes, so stop looking up every day.
            next_transition_index = has_next_transition
                ? std::min(cctz::civil_day(transition.to), cctz::civil_day(transition.from)) - lut_start
                : std::numeric_limits<Int64>::max();
        }

        values.year = static_cast<UInt16>(year);
        values.month = static_cast<UInt8>(month);
        values.day_of_month = static_cast<UInt8>(day_of_month);
        values.day_of_week = day_of_week;
        values.days_in_month = static_cast<UInt8>(days_in_month);
        values.date = start_of_day;

        chassert(values.year >= DATE_LUT_MIN_YEAR && values.year <= DATE_LUT_MAX_YEAR + 1);
        chassert(values.month >= 1 && values.month <= 12);
        chassert(values.day_of_month >= 1 && values.day_of_month <= 31);
        chassert(values.day_of_week >= 1 && values.day_of_week <= 7);

        if (offset_is_whole_number_of_hours_during_epoch && start_of_day > 0 && start_of_day % 3600)
            offset_is_whole_number_of_hours_during_epoch = false;

        if (offset_is_whole_number_of_minutes_during_epoch && start_of_day > 0 && start_of_day % 60)
            offset_is_whole_number_of_minutes_during_epoch = false;

        /// The epoch-scoped flags are derived from the local days that can contain a non-negative time point;
        /// west of UTC that day starts before the epoch.
        if (start_of_day > -86400)
        {
            Time time_of_day = start_of_day % 86400;
            if (time_of_day < 0)
                time_of_day += 86400;

            if (values.amount_of_offset_change_value != 0 || (i != 0 && values.date - lut[i - 1].date != 86400))
                offset_is_fixed_during_epoch = false;

            if (time_of_day % 60 != 0 || time_of_day % 3600 != utc_time_of_day_at_local_midnight % 3600
                || values.amount_of_offset_change() % 3600 != 0)
                offset_minute_of_hour_is_constant_during_epoch = false;
        }

        /// The same over the whole LUT, including the days before the epoch: the in-tree tzdata keeps
        /// sub-minute offsets well into the 20th century (`Europe/Amsterdam` +00:19:32 until 1937,
        /// `Asia/Kolkata` +05:21:10 until 1906), so a property that holds during the epoch says nothing
        /// about a pre-1970 `DateTime64`.
        if (offset_is_whole_number_of_hours_in_lut_range && start_of_day % 3600)
            offset_is_whole_number_of_hours_in_lut_range = false;

        if (offset_is_whole_number_of_minutes_in_lut_range && start_of_day % 60)
            offset_is_whole_number_of_minutes_in_lut_range = false;

        /// An offset change at midnight makes consecutive days start more or less than 86400 seconds apart;
        /// a change at any other time is recorded in amount_of_offset_change_value of the affected day.
        if (values.amount_of_offset_change_value != 0 || (i != 0 && values.date - lut[i - 1].date != 86400))
            offset_is_fixed = false;

        /// Going to next day.
        start_of_day += 86400;
        day_of_week = day_of_week == 7 ? 1 : day_of_week + 1;
        if (day_of_month == days_in_month)
        {
            day_of_month = 1;
            if (month == 12)
            {
                month = 1;
                ++year;
            }
            else
                ++month;
            days_in_month = daysInCivilMonth(year, month);
        }
        else
            ++day_of_month;
        ++i;
    }
    while (i < DATE_LUT_SIZE && lut[i - 1].year <= DATE_LUT_MAX_YEAR);

    /// Fill excessive part of lookup table. This is needed only to simplify handling of overflow cases.
    while (i < DATE_LUT_SIZE)
    {
        lut[i] = lut[i - 1];
        ++i;
    }

    /// Fill lookup table for years and months.
    size_t year_months_lut_index = 0;
    unsigned first_day_of_last_month = 0;

    for (unsigned day = 0; day < DATE_LUT_SIZE; ++day)
    {
        const Values & values = lut[day];

        if (values.day_of_month == 1)
        {
            if (values.month == 1)
                years_lut[values.year - DATE_LUT_MIN_YEAR] = day;

            year_months_lut_index = (values.year - DATE_LUT_MIN_YEAR) * 12 + values.month - 1;
            years_months_lut[year_months_lut_index] = day;
            first_day_of_last_month = day;
        }
    }

    /// Fill the rest of lookup table with the same last month (2106-02-01).
    for (; year_months_lut_index < DATE_LUT_YEARS * 12; ++year_months_lut_index)
    {
        years_months_lut[year_months_lut_index] = first_day_of_last_month;
    }

    first_non_negative_date = std::partition_point(lut, lut + DATE_LUT_SIZE, [](const Values & values) { return values.date < 0; })->date;
}

DateLUTImpl::~DateLUTImpl() = default;

bool DateLUTImpl::hasFixedOffsetForDateTime() const
{
    /// `next_transition` searches strictly after its argument. A transition at zero already
    /// determines the initial offset, while one at the last `UInt32` second still matters.
    cctz::time_point<cctz::seconds> cursor{};
    const auto local_epoch = cctz_time_zone->lookup(cursor).cs;
    cctz::time_zone::civil_transition transition{};
    while (cctz_time_zone->next_transition(cursor, &transition))
    {
        /// Until the first offset change, local and UTC elapsed seconds coincide.
        const auto seconds = transition.from - local_epoch;
        if (seconds > std::numeric_limits<UInt32>::max())
            break;
        if (transition.from != transition.to)
            return false;

        /// Skip transitions that only change the abbreviation or DST designation.
        cursor = cctz::time_point<cctz::seconds>{cctz::seconds{seconds}};
    }
    return true;
}

namespace
{

/// Number of days between DATE_LUT_MIN_YEAR-01-01 and the given civil day. Mirrors the LUTIndex value space.
Int64 dayIndexOfCivilDay(cctz::civil_day day)
{
    return day - cctz::civil_day{DATE_LUT_MIN_YEAR, 1, 1};
}

}

Int64 DateLUTImpl::findDayIndexOutOfRange(Time t) const
{
    /// Bound the timestamp before constructing the time point to avoid chrono overflow on extreme inputs
    /// (e.g. fromUnixTimestamp64 with a huge argument); the local day is clamped to [0000, 9999] afterwards.
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const cctz::civil_second cs = cctz::convert(std::chrono::system_clock::from_time_t(t), *cctz_time_zone);
    return std::clamp(dayIndexOfCivilDay(cctz::civil_day{cs}), min_representable_day_index, max_representable_day_index);
}

DateLUTImpl::Values DateLUTImpl::valuesForOutOfRangeDayIndex(Int64 day_index) const
{
    /// The fast path returns a copy of the entry from the table; for out-of-range indices everything is computed with cctz.
    if (day_index >= 0 && day_index < DATE_LUT_SIZE) [[likely]]
        return lut[day_index];

    /// Clamp to the representable window so that the 4-digit year never overflows during formatting.
    day_index = std::clamp(day_index, min_representable_day_index, max_representable_day_index);
    const cctz::civil_day date = cctz::civil_day{DATE_LUT_MIN_YEAR, 1, 1} + day_index;

    Values values{};
    values.year = static_cast<UInt16>(date.year());
    values.month = static_cast<UInt8>(date.month());
    values.day_of_month = static_cast<UInt8>(date.day());
    values.day_of_week = getDayOfWeek(date);
    values.date = std::chrono::system_clock::to_time_t(lookupTz(*cctz_time_zone, date));

    const cctz::civil_month month(date);
    values.days_in_month = static_cast<UInt8>(cctz::civil_day(month + 1) - cctz::civil_day(month));

    /// The offset-change fields (used for intra-day time decomposition) are intentionally left zero here:
    /// methods that need them (toHour, toDateTimeComponents, ...) use cctz directly via toDateTimeComponentsOutOfRange.
    return values;
}

DateLUTImpl::DateTimeComponents DateLUTImpl::toDateTimeComponentsOutOfRange(Time t) const
{
    /// Only bound enough to avoid chrono overflow; the local civil result is clamped to a valid year below.
    /// Clamping the UTC timestamp to the representable window here would shift valid local boundary values
    /// (e.g. for a positive-offset zone, local 0000-01-01 00:00:00 maps to a UTC instant before the window).
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    cctz::civil_second cs = cctz::convert(std::chrono::system_clock::from_time_t(t), *cctz_time_zone);

    /// A non-zero UTC offset can push the local year just past the representable window; clamp it to a valid 4-digit year.
    if (cs.year() > DATE_LUT_MAX_REPRESENTABLE_YEAR)
        cs = cctz::civil_second{DATE_LUT_MAX_REPRESENTABLE_YEAR, 12, 31, 23, 59, 59};
    else if (cs.year() < DATE_LUT_MIN_REPRESENTABLE_YEAR)
        cs = cctz::civil_second{DATE_LUT_MIN_REPRESENTABLE_YEAR, 1, 1, 0, 0, 0};

    DateTimeComponents res;
    res.date.year = static_cast<uint16_t>(cs.year());
    res.date.month = static_cast<uint8_t>(cs.month());
    res.date.day = static_cast<uint8_t>(cs.day());
    res.time.hour = static_cast<uint64_t>(cs.hour());
    res.time.minute = static_cast<uint8_t>(cs.minute());
    res.time.second = static_cast<uint8_t>(cs.second());
    return res;
}

DateLUTImpl::Time DateLUTImpl::toTimeOutOfRange(Time t) const
{
    /// Local time of day in seconds (counted from local midnight), shifted to be relative to the start of the epoch,
    /// exactly as the in-range toTime does (which returns the time of day starting at 1970-01-01 00:00:00 local time).
    /// Bound only enough to avoid chrono overflow, so local boundary values keep their correct time of day.
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const cctz::time_zone & tz = *cctz_time_zone;
    const auto tp = std::chrono::system_clock::from_time_t(t);
    const cctz::civil_second cs = cctz::convert(tp, tz);
    const cctz::civil_day cd{cs};
    const Time start_of_day = std::chrono::system_clock::to_time_t(lookupTz(tz, cd));
    return (t - start_of_day) - offset_at_start_of_epoch;
}

DateLUTImpl::Time DateLUTImpl::timezoneOffsetOutOfRange(Time t) const
{
    /// The UTC offset of the time zone at the given time point.
    t = std::clamp(t, min_representable_time, max_representable_time);
    return cctz_time_zone->lookup(std::chrono::system_clock::from_time_t(t)).offset;
}

DateLUTImpl::Time DateLUTImpl::timezoneOffsetAtLocalTimeOutOfRange(Time t) const
{
    t = std::clamp(t, min_representable_time, max_representable_time);
    const auto local = cctz::civil_second{1970, 1, 1} + t;
    return t - std::chrono::system_clock::to_time_t(
        cctz_time_zone->lookup(local).post);
}

DateLUTImpl::Time DateLUTImpl::toStartOfHourOutOfRange(Time t) const
{
    /// The same rounding as `roundDownToWallClockHour` does inside the lookup table, with the offset change
    /// taken from the time zone rules: the last whole hour on the clock that `t` is read on, but not before
    /// an offset change by a fraction of an hour. The clock itself is used instead of a grid counted from the
    /// start of the day, because a day can start after such a change: on 1899-05-01 `Australia/Adelaide`
    /// skipped the half hour after midnight, so that day starts at 00:30 on the clock.
    ///
    /// Only the chrono-safe bounds are applied to `t`, as in `toDateTimeComponentsOutOfRange`: a time whose
    /// local calendar value is representable can be up to a day outside of the UTC calendar range
    /// (`9999-12-31 23:00:00` in `America/Caracas`), and it must keep its own hour.
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const Time offset = timezoneOffsetOutOfRange(t);
    const Time clock = t + offset;
    Time clock_hour = clock / 3600 * 3600;
    if (clock_hour > clock)
        clock_hour -= 3600;
    const Time start = clock_hour - offset;

    /// If the offset changed by a whole number of hours since `start`, it is a whole hour on both clocks.
    const Time amount = offset - timezoneOffsetOutOfRange(start);
    if (amount % 3600 == 0)
        return start;

    /// Find the instant of the offset change between `start` and `t`: the first second with the offset of `t`.
    Time before = start;
    Time after = t;
    while (after - before > 1)
    {
        const Time middle = before + (after - before) / 2;
        if (timezoneOffsetOutOfRange(middle) == offset)
            after = middle;
        else
            before = middle;
    }
    return after;
}

DateLUTImpl::Time DateLUTImpl::addDaysOutOfRange(Time t, Int64 delta) const
{
    /// Keep the same wall-clock time of day, but on the day that is `delta` days away.
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const cctz::time_zone & tz = *cctz_time_zone;
    const cctz::civil_second cs = cctz::convert(std::chrono::system_clock::from_time_t(t), tz);
    /// Saturate to the representable calendar: a huge delta would otherwise move the day far outside
    /// [0000, 9999] and overflow the conversion back to a time point.
    const Int64 capped_delta = std::clamp(delta, min_representable_day_index - max_representable_day_index, max_representable_day_index - min_representable_day_index);
    const Int64 day_index = std::clamp(dayIndexOfCivilDay(cctz::civil_day{cs} + capped_delta), min_representable_day_index, max_representable_day_index);
    const cctz::civil_day target_day = cctz::civil_day{DATE_LUT_MIN_YEAR, 1, 1} + day_index;
    const cctz::civil_second target{target_day.year(), target_day.month(), target_day.day(), cs.hour(), cs.minute(), cs.second()};
    return std::chrono::system_clock::to_time_t(tz.lookup(target).pre);
}

DateLUTImpl::Time DateLUTImpl::addMonthsOutOfRange(Time t, Int64 delta) const
{
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const cctz::time_zone & tz = *cctz_time_zone;
    const cctz::civil_second cs = cctz::convert(std::chrono::system_clock::from_time_t(t), tz);

    /// Cap the delta so the month index cannot overflow Int64 for a huge interval.
    const Int64 capped_delta = std::clamp<Int64>(delta, -12 * (DATE_LUT_MAX_REPRESENTABLE_YEAR + 1), 12 * (DATE_LUT_MAX_REPRESENTABLE_YEAR + 1));
    const Int64 month_index = static_cast<Int64>(cs.year()) * 12 + (cs.month() - 1) + capped_delta;
    const Int64 unclamped_year = month_index >= 0 ? month_index / 12 : -((-month_index + 11) / 12);

    /// If the result leaves the representable calendar, saturate the whole date to the boundary. Clamping only the
    /// year would keep a wrapped month (e.g. 9999-12-31 + 1 MONTH normalizes to year 10000, month 1, and clamping
    /// the year back to 9999 would jump to 9999-01-31, i.e. backwards in time).
    if (unclamped_year > DATE_LUT_MAX_REPRESENTABLE_YEAR)
        return std::chrono::system_clock::to_time_t(tz.lookup(cctz::civil_second{DATE_LUT_MAX_REPRESENTABLE_YEAR, 12, 31, 23, 59, 59}).pre);
    if (unclamped_year < DATE_LUT_MIN_REPRESENTABLE_YEAR)
        return std::chrono::system_clock::to_time_t(tz.lookup(cctz::civil_second{DATE_LUT_MIN_REPRESENTABLE_YEAR, 1, 1, 0, 0, 0}).pre);

    const int month = static_cast<int>(month_index - unclamped_year * 12) + 1;
    /// Saturate the day of month, e.g. 31 Jan + 1 month = 28/29 Feb.
    const int day_of_month = std::min<int>(cs.day(), daysInCivilMonth(unclamped_year, month));

    const cctz::civil_second target{static_cast<int>(unclamped_year), month, day_of_month, cs.hour(), cs.minute(), cs.second()};
    return std::chrono::system_clock::to_time_t(tz.lookup(target).pre);
}

DateLUTImpl::Time DateLUTImpl::addYearsOutOfRange(Time t, Int64 delta) const
{
    t = std::clamp(t, min_chrono_safe_time, max_chrono_safe_time);
    const cctz::time_zone & tz = *cctz_time_zone;
    const cctz::civil_second cs = cctz::convert(std::chrono::system_clock::from_time_t(t), tz);

    /// Saturate to the representable calendar so a huge delta cannot overflow the year computation or the
    /// conversion of the result back to a time point.
    const Int64 capped_delta = std::clamp<Int64>(delta, -(DATE_LUT_MAX_REPRESENTABLE_YEAR + 1), DATE_LUT_MAX_REPRESENTABLE_YEAR + 1);
    const Int64 year = std::clamp<Int64>(static_cast<Int64>(cs.year()) + capped_delta, DATE_LUT_MIN_REPRESENTABLE_YEAR, DATE_LUT_MAX_REPRESENTABLE_YEAR);
    int day_of_month = cs.day();
    /// Saturation to 28 Feb can happen for 29 Feb of a leap year mapped onto a non-leap year.
    if (cs.month() == 2 && day_of_month == 29)
        day_of_month = std::min(day_of_month, daysInCivilMonth(year, 2));

    const cctz::civil_second target{static_cast<int>(year), cs.month(), day_of_month, cs.hour(), cs.minute(), cs.second()};
    return std::chrono::system_clock::to_time_t(tz.lookup(target).pre);
}

ExtendedDayNum DateLUTImpl::addMonthsOutOfRange(ExtendedDayNum d, Int64 delta) const
{
    const cctz::civil_day cd = cctz::civil_day{DATE_LUT_MIN_YEAR, 1, 1} + outOfRangeDayIndex(d);

    /// Cap the delta so the month index cannot overflow Int64 for a huge interval; the day index is clamped
    /// to the representable calendar below.
    const Int64 capped_delta = std::clamp<Int64>(delta, -12 * (DATE_LUT_MAX_REPRESENTABLE_YEAR + 1), 12 * (DATE_LUT_MAX_REPRESENTABLE_YEAR + 1));
    const Int64 month_index = static_cast<Int64>(cd.year()) * 12 + (cd.month() - 1) + capped_delta;
    const Int64 unclamped_year = month_index >= 0 ? month_index / 12 : -((-month_index + 11) / 12);

    /// Saturate the whole date to the boundary rather than clamping only the year (which would keep a wrapped month).
    if (unclamped_year > DATE_LUT_MAX_REPRESENTABLE_YEAR)
        return dayNumOfDayIndex(dayIndexOfCivilDay(cctz::civil_day{DATE_LUT_MAX_REPRESENTABLE_YEAR, 12, 31}));
    if (unclamped_year < DATE_LUT_MIN_REPRESENTABLE_YEAR)
        return dayNumOfDayIndex(dayIndexOfCivilDay(cctz::civil_day{DATE_LUT_MIN_REPRESENTABLE_YEAR, 1, 1}));

    const int month = static_cast<int>(month_index - unclamped_year * 12) + 1;
    const int day_of_month = std::min<int>(cd.day(), daysInCivilMonth(unclamped_year, month));

    return dayNumOfDayIndex(dayIndexOfCivilDay(cctz::civil_day{static_cast<int>(unclamped_year), month, day_of_month}));
}

ExtendedDayNum DateLUTImpl::addYearsOutOfRange(ExtendedDayNum d, Int64 delta) const
{
    const cctz::civil_day cd = cctz::civil_day{DATE_LUT_MIN_YEAR, 1, 1} + outOfRangeDayIndex(d);

    /// Saturate to the representable calendar so a huge delta cannot overflow the year computation.
    const Int64 capped_delta = std::clamp<Int64>(delta, -(DATE_LUT_MAX_REPRESENTABLE_YEAR + 1), DATE_LUT_MAX_REPRESENTABLE_YEAR + 1);
    const Int64 year = std::clamp<Int64>(static_cast<Int64>(cd.year()) + capped_delta, DATE_LUT_MIN_REPRESENTABLE_YEAR, DATE_LUT_MAX_REPRESENTABLE_YEAR);
    int day_of_month = cd.day();
    if (cd.month() == 2 && day_of_month == 29)
        day_of_month = std::min(day_of_month, daysInCivilMonth(year, 2));

    return dayNumOfDayIndex(dayIndexOfCivilDay(cctz::civil_day{static_cast<int>(year), cd.month(), day_of_month}));
}

DateLUTImpl::Time DateLUTImpl::makeDateOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month) const
{
    /// Saturate the year to the representable calendar so converting the result to a time point cannot overflow.
    year = std::clamp<Int64>(year, DATE_LUT_MIN_REPRESENTABLE_YEAR, DATE_LUT_MAX_REPRESENTABLE_YEAR);
    const cctz::civil_day date{static_cast<int>(year), month, day_of_month};
    return std::chrono::system_clock::to_time_t(lookupTz(*cctz_time_zone, date));
}

DateLUTImpl::Time DateLUTImpl::makeDateTimeOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second) const
{
    /// Saturate the year to the representable calendar so converting the result to a time point cannot overflow.
    year = std::clamp<Int64>(year, DATE_LUT_MIN_REPRESENTABLE_YEAR, DATE_LUT_MAX_REPRESENTABLE_YEAR);
    /// In case of ambiguity (clock moved backwards) we choose the greater timestamp, matching the in-range makeDateTime.
    const cctz::civil_second cs{static_cast<int>(year), month, day_of_month, hour, minute, second};
    return std::chrono::system_clock::to_time_t(cctz_time_zone->lookup(cs).post);
}

ExtendedDayNum DateLUTImpl::makeDayNumOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month) const
{
    year = std::clamp<Int64>(year, DATE_LUT_MIN_REPRESENTABLE_YEAR, DATE_LUT_MAX_REPRESENTABLE_YEAR);
    const cctz::civil_day date{static_cast<int>(year), month, day_of_month};
    return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(dayIndexOfCivilDay(date) - daynum_offset_epoch)};
}

namespace
{
[[noreturn]] void throwUnexpectedScaleMultiplier(Int64 scale_multiplier)
{
    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected scale multiplier {}", scale_multiplier);
}

template <Int64 target_multiplier, Int64 scale_multiplier>
ALWAYS_INLINE unsigned subsecondComponent(Int64 value)
{
    Int64 fractional = value % scale_multiplier;
    if (fractional < 0)
        fractional += scale_multiplier;
    if constexpr (scale_multiplier > target_multiplier)
        return static_cast<unsigned>(fractional / (scale_multiplier / target_multiplier));
    else
        return static_cast<unsigned>(fractional * (target_multiplier / scale_multiplier));
}

template <Int64 target_multiplier>
unsigned subsecondComponentDispatch(Int64 value, Int64 scale_multiplier)
{
    /// The scale of `DateTime64` and `Time64` is 0..9; a compile-time multiplier turns the per-row divisions into multiplications.
    switch (scale_multiplier)
    {
        case 1: return subsecondComponent<target_multiplier, 1>(value);
        case 10: return subsecondComponent<target_multiplier, 10>(value);
        case 100: return subsecondComponent<target_multiplier, 100>(value);
        case 1'000: return subsecondComponent<target_multiplier, 1'000>(value);
        case 10'000: return subsecondComponent<target_multiplier, 10'000>(value);
        case 100'000: return subsecondComponent<target_multiplier, 100'000>(value);
        case 1'000'000: return subsecondComponent<target_multiplier, 1'000'000>(value);
        case 10'000'000: return subsecondComponent<target_multiplier, 10'000'000>(value);
        case 100'000'000: return subsecondComponent<target_multiplier, 100'000'000>(value);
        case 1'000'000'000: return subsecondComponent<target_multiplier, 1'000'000'000>(value);
        default: throwUnexpectedScaleMultiplier(scale_multiplier);
    }
}
}

/// Called per row. `ALWAYS_INLINE`: ThinLTO would not inline the ten cases into the row loops otherwise. Without
/// `xray_never_instrument` the ten cases can exceed the XRay instruction threshold, and an entry sled costs up to 20% per row.
[[clang::xray_never_instrument]] ALWAYS_INLINE
unsigned int DateLUTImpl::toMillisecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const
{
    return subsecondComponentDispatch<1'000>(datetime.value, scale_multiplier);
}


[[clang::xray_never_instrument]] ALWAYS_INLINE
unsigned int DateLUTImpl::toMicrosecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const
{
    return subsecondComponentDispatch<1'000'000>(datetime.value, scale_multiplier);
}


[[clang::xray_never_instrument]] ALWAYS_INLINE
unsigned int DateLUTImpl::toNanosecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const
{
    return subsecondComponentDispatch<1'000'000'000>(datetime.value, scale_multiplier);
}


/// Load timezones only from blobs linked to the binary.
/// The blobs are provided by "tzdata" library.
/// This avoids a dependency on system tzdata.
namespace cctz_extension
{
    namespace
    {
        class Source : public cctz::ZoneInfoSource
        {
        public:
            Source(const char * data_, size_t size_) : data(data_), size(size_) {}

            size_t Read(void * buf, size_t bytes) override
            {
                bytes = std::min(bytes, size);
                memcpy(buf, data, bytes);
                data += bytes;
                size -= bytes;
                return bytes;
            }

            int Skip(size_t offset) override
            {
                if (offset <= size)
                {
                    data += offset;
                    size -= offset;
                    return 0;
                }

                errno = EINVAL;
                return -1;
            }
        private:
            const char * data;
            size_t size;
        };

        std::unique_ptr<cctz::ZoneInfoSource> custom_factory(
            const std::string & name,
            const std::function<std::unique_ptr<cctz::ZoneInfoSource>(const std::string & name)> &)
        {
            /// `name`, not `name.data()`: the name can carry an embedded `\0` and must not match the
            /// zone that its prefix names, see `isCanonicalTimeZoneName`.
            std::string_view tz_file = getTimeZone(name);

            /// `cctz`'s own fallback is deliberately not used. It resolves a name as a path under the
            /// time zone database directory - or, for a `file:` prefix, as an arbitrary path - so it
            /// accepts unboundedly many spellings of the same zone and opens files outside that directory,
            /// where a FIFO or a hung network mount would hang the query that loads the zone. The
            /// supported set is the database linked into the binary, see `isCanonicalTimeZoneName`.
            if (tz_file.empty())
                return nullptr;

            return std::make_unique<Source>(tz_file.data(), tz_file.size());
        }
    }

    ZoneInfoSourceFactory zone_info_source_factory = custom_factory;
}

#if defined(OS_WINDOWS)
namespace cctz
{
    /// `zone_info_source.cc` is not built on Windows - see `contrib/cctz-cmake/CMakeLists.txt` -
    /// so these two, which have nothing to do with the factory above, come from here instead.
    ZoneInfoSource::~ZoneInfoSource() = default;
    std::string ZoneInfoSource::Version() const { return std::string(); }
}
#endif
