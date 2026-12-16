#pragma once

#include <base/DayNum.h>
#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <ctime>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <base/arithmeticOverflow.h>

namespace cctz
{
class time_zone;
}

/// NOLINTBEGIN(modernize-macro-to-enum)
#define DATE_SECONDS_PER_DAY 86400 /// Number of seconds in a day, 60 * 60 * 24

#define DATE_LUT_MIN_YEAR 1900 /// 1900 since majority of financial organizations consider 1900 as an initial year.
#define DATE_LUT_MAX_YEAR 2299 /// Last year covered by the lookup table (complete)
#define DATE_LUT_YEARS (1 + DATE_LUT_MAX_YEAR - DATE_LUT_MIN_YEAR) /// Number of years in lookup table

/// Years outside the lookup table are handled with cctz. The overall representable range is bounded by the
/// 4-digit year used when formatting, i.e. [0000, 9999].
#define DATE_LUT_MIN_REPRESENTABLE_YEAR 0
#define DATE_LUT_MAX_REPRESENTABLE_YEAR 9999

#define DATE_LUT_SIZE 0x23AB1

#define DATE_LUT_MAX (0xFFFFFFFFU - 86400)
#define DATE_LUT_MAX_DAY_NUM 0xFFFF

#define DAYNUM_OFFSET_EPOCH 25567

/// Min and max value of Date32: day numbers (days relative to 1970-01-01) of
/// DATE_LUT_MIN_REPRESENTABLE_YEAR-01-01 and DATE_LUT_MAX_REPRESENTABLE_YEAR-12-31.
#define DATE_LUT_MIN_EXTEND_DAY_NUM (-719528)
#define DATE_LUT_MAX_EXTEND_DAY_NUM 2932896

/// A constant to add to time_t so every supported time point becomes non-negative and still has the same remainder of division by 3600.
/// If we treat "remainder of division" operation in the sense of modular arithmetic (not like in C++).
/// It must cover the whole representable range (down to year 0000), otherwise the relative hour/minute helpers below
/// would feed a negative dividend into C++ truncating division and round pre-1970 values towards zero instead of -inf.
/// `366LL`, not `366L`: the value is about 6.2e10 and so needs 64 bits, which `long` only has
/// on LP64 platforms - on an LLP64 one it is 32 bits and the constant silently wraps.
#define DATE_LUT_ADD ((1970 - DATE_LUT_MIN_REPRESENTABLE_YEAR) * 366LL * 86400)
/// NOLINTEND(modernize-macro-to-enum)


/// Flags for toYearWeek() function.
enum class WeekModeFlag : UInt8
{
    MONDAY_FIRST = 1,
    YEAR = 2,
    FIRST_WEEKDAY = 4,
    NEWYEAR_DAY = 8
};
using YearWeek = std::pair<UInt16, UInt8>;

/// Modes for toDayOfWeek() function.
enum class WeekDayMode : uint8_t
{
    WeekStartsMonday1 = 0,
    WeekStartsMonday0 = 1,
    WeekStartsSunday0 = 2,
    WeekStartsSunday1 = 3
};

namespace DB
{
class DateTime64;
}

/** Lookup table to conversion of time to date, and to month / year / day of week / day of month and so on.
  * First time was implemented for OLAPServer, that needed to do billions of such transformations.
  */
class DateLUTImpl
{
private:
    friend class DateLUT;
    explicit DateLUTImpl(std::string_view time_zone);

    DateLUTImpl(const DateLUTImpl &) = delete; /// NOLINT
    DateLUTImpl & operator=(const DateLUTImpl &) = delete; /// NOLINT
    DateLUTImpl(const DateLUTImpl &&) = delete; /// NOLINT
    DateLUTImpl & operator=(const DateLUTImpl &&) = delete; /// NOLINT

    // Normalized and bound-checked index of element in lut,
    // has to be a separate type to support overloading
    // TODO: make sure that any arithmetic on LUTIndex actually results in valid LUTIndex.
    STRONG_TYPEDEF(UInt32, LUTIndex)
    // Same as above but select different function overloads for zero saturation.
    STRONG_TYPEDEF(UInt32, LUTIndexWithSaturation)

    static LUTIndex normalizeLUTIndex(UInt32 index)
    {
        if (index >= DATE_LUT_SIZE)
            return LUTIndex(DATE_LUT_SIZE - 1);
        return LUTIndex{index};
    }

    /// Branchless: the additive operators of `LUTIndex` below go through it in hot functions such as `toISOWeek`.
    static LUTIndex normalizeLUTIndex(Int64 index)
    {
        return LUTIndex{static_cast<UInt32>(std::clamp<Int64>(index, 0, DATE_LUT_SIZE - 1))};
    }

    /// The additive operators compute in `Int64`, so that a result below zero saturates to the first index
    /// instead of wrapping around to a huge `UInt32` and saturating to the last one.
    /// Note: `LUTIndex` converts to `UInt32 &` implicitly, so `index += x` and `index -= x` would bypass
    /// the normalization - write `index = index + x` instead.
    template <typename T>
    friend LUTIndex operator+(const LUTIndex & index, const T v)
    {
        return normalizeLUTIndex(static_cast<Int64>(index.toUnderType()) + static_cast<Int64>(v));
    }

    template <typename T>
    friend LUTIndex operator+(const T v, const LUTIndex & index)
    {
        return normalizeLUTIndex(static_cast<Int64>(v) + static_cast<Int64>(index.toUnderType()));
    }

    friend LUTIndex operator+(const LUTIndex & index, const LUTIndex & v)
    {
        return normalizeLUTIndex(static_cast<Int64>(index.toUnderType()) + static_cast<Int64>(v.toUnderType()));
    }

    template <typename T>
    friend LUTIndex operator-(const LUTIndex & index, const T v)
    {
        return normalizeLUTIndex(static_cast<Int64>(index.toUnderType()) - static_cast<Int64>(v));
    }

    template <typename T>
    friend LUTIndex operator-(const T v, const LUTIndex & index)
    {
        return normalizeLUTIndex(static_cast<Int64>(v) - static_cast<Int64>(index.toUnderType()));
    }

    friend LUTIndex operator-(const LUTIndex & index, const LUTIndex & v)
    {
        return normalizeLUTIndex(static_cast<Int64>(index.toUnderType()) - static_cast<Int64>(v.toUnderType()));
    }

    template <typename T>
    friend LUTIndex operator*(const LUTIndex & index, const T v)
    {
        return normalizeLUTIndex(index.toUnderType() * UInt32(v));
    }

    template <typename T>
    friend LUTIndex operator*(const T v, const LUTIndex & index)
    {
        return normalizeLUTIndex(v * index.toUnderType());
    }

    template <typename T>
    friend LUTIndex operator/(const LUTIndex & index, const T v)
    {
        return normalizeLUTIndex(index.toUnderType() / UInt32(v));
    }

    template <typename T>
    friend LUTIndex operator/(const T v, const LUTIndex & index)
    {
        return normalizeLUTIndex(UInt32(v) / index.toUnderType());
    }

public:
    /// We use Int64 instead of time_t because time_t is mapped to the different types (long or long long)
    /// on Linux and Darwin (on both of them, long and long long are 64 bit and behaves identically,
    /// but they are different types in C++ and this affects function overload resolution).
    using Time = Int64;

    /// The time zone names ClickHouse supports: the names of the time zone database linked into the
    /// binary, which is what `system.time_zones` lists, and the fixed UTC offsets a time zone can
    /// really have. `cctz` on its own resolves unboundedly many more names, and constructing a
    /// `DateLUTImpl` for one of them costs ~4.6 MiB that is never released. Validators that want to
    /// reject a time zone name early call this in addition to `cctz::load_time_zone`, so that they
    /// cannot start accepting names that the lookup itself rejects. See the definition for details.
    static bool isSupportedTimeZoneName(std::string_view time_zone_name);

    /// The order of fields matters for alignment and sizeof.
    struct Values
    {
        /// Time at beginning of the day.
        Time date;

        /// Properties of the day.
        UInt16 year;
        UInt8 month;
        UInt8 day_of_month;

        /// Total number of days in current month. Actually we can use separate table that is independent of time zone.
        /// But due to alignment, this field is totally zero cost.
        UInt8 days_in_month;

        /// For days, when offset from UTC was changed due to daylight saving time or permanent change, following values could be non zero.
        /// All in OffsetChangeFactor (15 minute) intervals.
        Int8 amount_of_offset_change_value; /// Usually -4 or 4, but look at Lord Howe Island. Multiply by OffsetChangeFactor
        UInt8 time_at_offset_change_value; /// In seconds from beginning of the day. Multiply by OffsetChangeFactor

        Int32 amount_of_offset_change() const /// NOLINT
        {
            return static_cast<Int32>(amount_of_offset_change_value) * OffsetChangeFactor;
        }

        UInt32 time_at_offset_change() const /// NOLINT
        {
            return static_cast<UInt32>(time_at_offset_change_value) * OffsetChangeFactor;
        }

        /// Since most of the modern timezones have a DST change aligned to 15 minutes, to save as much space as possible inside Value,
        /// we are dividing any offset change related value by this factor before setting it to Value,
        /// hence it has to be explicitly multiplied back by this factor before being used.
        static constexpr UInt16 OffsetChangeFactor = 900;
    };

    static_assert(sizeof(Values) == 16);

private:
    /// Offset to epoch in days (ExtendedDayNum) of the first day in LUT.
    /// "epoch" is the Unix Epoch (starts at unix timestamp zero)
    static constexpr UInt32 daynum_offset_epoch = 25567;
    static_assert(daynum_offset_epoch == (1970 - DATE_LUT_MIN_YEAR) * 365 + (1970 - DATE_LUT_MIN_YEAR / 4 * 4) / 4);

    /// Lookup table is indexed by LUTIndex.
    /// Day nums are the same in all time zones. 1970-01-01 is 0 and so on.
    /// Table is relatively large, so better not to place the object on stack.
    /// In comparison to std::vector, plain array is cheaper by one indirection.
    Values lut[DATE_LUT_SIZE + 1]; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - fully assigned in constructor

    /// Start of the first day that begins at or after 1970-01-01 00:00:00 UTC. Results for unsigned `Date` and
    /// `DateTime` are clamped to it, because those types cannot represent earlier days.
    Time first_non_negative_date;

    [[nodiscard]] Time saturated(Time t) const { return std::max(t, first_non_negative_date); }

    /// Year number after DATE_LUT_MIN_YEAR -> LUTIndex in lut for start of year.
    LUTIndex years_lut[DATE_LUT_YEARS];

    /// Year number after DATE_LUT_MIN_YEAR * month number starting at zero -> day num for first day of month
    LUTIndex years_months_lut[DATE_LUT_YEARS * 12];

    /// UTC offset at beginning of the Unix epoch. The same as unix timestamp of 1970-01-01 00:00:00 local time.
    Time offset_at_start_of_epoch;
    /// UTC offset at the beginning of the first supported year.
    Time offset_at_start_of_lut;
    bool offset_is_whole_number_of_hours_during_epoch;
    bool offset_is_whole_number_of_minutes_during_epoch;
    /// The same over the whole LUT range rather than the epoch onward, for the callers that answer a
    /// question about every value the LUT serves - a pre-1970 `DateTime64` included.
    bool offset_is_whole_number_of_hours_in_lut_range;
    bool offset_is_whole_number_of_minutes_in_lut_range;
    /// No day that contains a non-negative time changes the offset by a fraction of an hour (unlike
    /// `Australia/Lord_Howe`), so `toStartOfHour` can round on the grid counted from the local midnight there.
    bool offset_change_is_whole_number_of_hours_during_epoch;
    bool offset_is_fixed;

    /// Epoch-scoped: `offset_is_fixed` above covers the whole lookup table and so excludes zones that merely
    /// stopped changing their offset before 1970. The minute variant is weaker - a whole number of minutes,
    /// changing only by whole hours - which is what makes the minute independent of the offset.
    bool offset_is_fixed_during_epoch;
    bool offset_minute_of_hour_is_constant_during_epoch;
    /// Added before the division in `toHour` / `toMinute`: one extra whole day (hour) shifts the quotient by
    /// exactly one cycle, so the result modulo 24 (60) is unchanged, and the dividend stays non-negative.
    Time hour_of_day_offset_addend;
    Time minute_of_hour_offset_addend;

    /// Time zone name.
    std::string time_zone;

    /// The loaded cctz time zone, kept for the out-of-range escape paths below.
    /// The lookup table only covers [DATE_LUT_MIN_YEAR, DATE_LUT_MAX_YEAR]; for time points and day numbers
    /// outside of this range we fall back to cctz directly instead of clamping to the boundary.
    std::unique_ptr<cctz::time_zone> cctz_time_zone;

    /// The lookup table covers the local days [DATE_LUT_MIN_YEAR-01-01, DATE_LUT_MAX_YEAR-12-31]. The exact
    /// Unix-time boundary of that range is time-zone dependent, but it cannot shift by more than the largest
    /// possible UTC offset (well under a day). So a window shrunk by two days on each side from the UTC bounds
    /// is guaranteed to be in range for *every* time zone, and uses only compile-time constants — no per-instance
    /// members and no loads on the hot path. The few near-boundary time points that fall outside this window take
    /// the (always-correct) cctz escape path. Day numbers are time-zone independent, so they need no margin.
    static constexpr Time lut_in_range_min = -2208988800 + 2 * 86400; /// after 1900-01-01 00:00:00 UTC, for any time zone
    static constexpr Time lut_in_range_max = 10413792000 - 2 * 86400; /// before 2300-01-01 00:00:00 UTC, for any time zone

    /// The widest range DateLUTImpl can represent and format: a 4-digit year, i.e. [0000-01-01, 9999-12-31].
    /// The cctz escape paths clamp to this window so that formatting can never overflow the 4-digit year
    /// (values further out of range are produced e.g. by fromUnixTimestamp64 with a huge argument).
    static constexpr Int64 min_representable_day_index = -693961;  /// 0000-01-01, days since DATE_LUT_MIN_YEAR-01-01
    static constexpr Int64 max_representable_day_index = 2958463;  /// 9999-12-31
    static constexpr Time min_representable_time = -62167219200;   /// 0000-01-01 00:00:00 UTC
    static constexpr Time max_representable_time = 253402300799;   /// 9999-12-31 23:59:59 UTC

    /// The Date32 range is the whole representable window.
    static_assert(DATE_LUT_MIN_EXTEND_DAY_NUM == min_representable_day_index - daynum_offset_epoch);
    static_assert(DATE_LUT_MAX_EXTEND_DAY_NUM == max_representable_day_index - daynum_offset_epoch);

    /// std::chrono::system_clock::from_time_t can overflow for extreme Int64 inputs, so the cctz escape paths
    /// bound the UTC timestamp to this window before constructing a time point. It is wider than the
    /// representable calendar by more than a whole-day timezone offset, so that a local civil value at the
    /// [0000, 9999] boundary (whose UTC instant can lie just outside the representable window) survives the
    /// conversion; the local result is clamped to the representable calendar after the timezone conversion.
    static constexpr Time min_chrono_safe_time = min_representable_time - 2 * 86400;
    static constexpr Time max_chrono_safe_time = max_representable_time + 2 * 86400;

    /// Whether a value cannot be represented by the lookup table and needs the cctz escape path.
    /// Only Time (timestamp) and ExtendedDayNum (signed day number) can fall outside of the LUT;
    /// DateTime (UInt32), Date (DayNum/UInt16) and LUTIndex always fit, so they never take the escape path.
    template <typename T>
    static constexpr bool may_be_out_of_lut_range = std::is_same_v<T, Time> || std::is_same_v<T, ExtendedDayNum>;

    static bool NO_SANITIZE_UNSIGNED_OVERFLOW isOutOfLUTRange(Time t)
    {
        /// Single unsigned comparison against compile-time constants, equivalent to
        /// (t < lut_in_range_min || t >= lut_in_range_max). Cast before subtracting to avoid signed overflow.
        return static_cast<UInt64>(t) - static_cast<UInt64>(lut_in_range_min) >= static_cast<UInt64>(lut_in_range_max - lut_in_range_min);
    }

    static bool isOutOfLUTRange(ExtendedDayNum d)
    {
        /// Single unsigned comparison, equivalent to (index < 0 || index >= DATE_LUT_SIZE).
        return static_cast<UInt32>(static_cast<Int64>(d.toUnderType()) + daynum_offset_epoch) >= DATE_LUT_SIZE;
    }

    /// The day index (number of days since DATE_LUT_MIN_YEAR-01-01, i.e. a non-normalized LUTIndex value)
    /// of an out-of-range value. For day numbers it is plain arithmetic; for time points it needs cctz.
    [[nodiscard]] Int64 outOfRangeDayIndex(Time t) const { return findDayIndexOutOfRange(t); }
    /// Saturate to the representable window so callers stay consistent with valuesForOutOfRangeDayIndex (which also
    /// clamps); an extreme Date32 day number would otherwise yield a nonsensical day-of-year / start-of-week / etc.
    static Int64 outOfRangeDayIndex(ExtendedDayNum d)
    {
        return std::clamp(static_cast<Int64>(d.toUnderType()) + daynum_offset_epoch, min_representable_day_index, max_representable_day_index);
    }

    /// The Values of the day an out-of-range value belongs to.
    [[nodiscard]] Values outOfRangeValues(Time t) const { return valuesForOutOfRangeDayIndex(findDayIndexOutOfRange(t)); }
    [[nodiscard]] Values outOfRangeValues(ExtendedDayNum d) const { return valuesForOutOfRangeDayIndex(outOfRangeDayIndex(d)); }

    /// Splitting a time of day into hours, minutes and seconds without three divisions in sequence.
    /// See https://www.benjoffe.com/fast-time-of-day
    static constexpr UInt64 seconds_per_minute_reciprocal = 4581298450; /// (1 << 38) / 60 + 1
    static constexpr UInt64 seconds_per_hour_reciprocal = 76354975;     /// (1 << 38) / 3600 + 1
    static constexpr UInt32 time_of_day_reciprocal_shift = 38;
    /// The largest argument both reciprocals are exact for; the hour one binds. Exactness over the whole range
    /// is checked out of band, since a compile-time loop over it is past the constexpr step limit.
    static constexpr UInt32 time_of_day_reciprocal_max = 89949598;
    static constexpr UInt32 time_of_day_first_inexact = time_of_day_reciprocal_max + 1;
    static_assert(seconds_per_minute_reciprocal == (1ULL << time_of_day_reciprocal_shift) / 60 + 1);
    static_assert(seconds_per_hour_reciprocal == (1ULL << time_of_day_reciprocal_shift) / 3600 + 1);
    static_assert(
        ((time_of_day_reciprocal_max * seconds_per_minute_reciprocal) >> time_of_day_reciprocal_shift) == time_of_day_reciprocal_max / 60);
    static_assert(
        ((time_of_day_reciprocal_max * seconds_per_hour_reciprocal) >> time_of_day_reciprocal_shift) == time_of_day_reciprocal_max / 3600);
    static_assert(
        ((time_of_day_first_inexact * seconds_per_minute_reciprocal) >> time_of_day_reciprocal_shift) == time_of_day_first_inexact / 60);
    static_assert(
        ((time_of_day_first_inexact * seconds_per_hour_reciprocal) >> time_of_day_reciprocal_shift) != time_of_day_first_inexact / 3600,
        "the bound must be maximal");

    struct HoursMinutesSeconds
    {
        UInt32 hour;
        UInt8 minute;
        UInt8 second;
    };

    /// `time_of_day` is a clock reading in seconds, so it never approaches the bound above: the callers cap it
    /// at a day plus a daylight saving shift, or at 999:59:59 for the `Time` data type, which is why the hour
    /// does not fit in a `UInt8`.
    static HoursMinutesSeconds toHoursMinutesSeconds(UInt32 time_of_day)
    {
        chassert(time_of_day <= time_of_day_reciprocal_max);
        const UInt32 total_minutes = static_cast<UInt32>((time_of_day * seconds_per_minute_reciprocal) >> time_of_day_reciprocal_shift);
        const UInt32 hour = static_cast<UInt32>((time_of_day * seconds_per_hour_reciprocal) >> time_of_day_reciprocal_shift);
        return {.hour = hour,
                .minute = static_cast<UInt8>(total_minutes - hour * 60),
                .second = static_cast<UInt8>(time_of_day - total_minutes * 60)};
    }

    /// ISO day of week (Monday = 1 ... Sunday = 7) of a day index (a day count from DATE_LUT_MIN_YEAR-01-01,
    /// whose day zero, 1900-01-01, is a Monday), computed without reading the lookup table.
    /// See https://www.benjoffe.com/fast-day-of-week
    /// The low 32 bits of the product are the fraction of `n / 7` scaled by 2^32, so their top three bits are
    /// `floor(8 * r / 7)`, which is `r` itself for every `r <= 6`; the addend carries the 1 of the 1-based result.
    /// The bias is a multiple of 7, so it leaves the residue alone, and it makes every representable day index
    /// non-negative, which the identity requires.
    static constexpr UInt32 day_of_week_reciprocal = 613566757; /// (1 << 32) / 7 + 1
    static constexpr UInt32 day_of_week_addend = 1u << 29;
    static constexpr Int64 day_of_week_bias = 693966; /// A multiple of 7, at least -min_representable_day_index.
    static constexpr UInt32 day_of_week_biased_max = 178956966; /// Above this the error term carries into the residue.
    static_assert(7 * static_cast<UInt64>(day_of_week_reciprocal) == (1ULL << 32) + 3);
    static_assert(day_of_week_bias % 7 == 0, "the bias must not disturb the residue");
    static_assert(min_representable_day_index + day_of_week_bias >= 0, "the bias must make every day non-negative");
    static_assert(max_representable_day_index + day_of_week_bias <= day_of_week_biased_max);

    /// The product is meant to wrap around modulo 2^32, so the function is excluded from the unsigned overflow check.
    NO_SANITIZE_UNSIGNED_OVERFLOW
    static UInt8 dayOfWeekFromDayIndex(Int64 day_index)
    {
        const UInt32 biased = static_cast<UInt32>(day_index + day_of_week_bias);
        chassert(biased <= day_of_week_biased_max);
        return static_cast<UInt8>((biased * day_of_week_reciprocal + day_of_week_addend) >> 29);
    }

    /// Same, for the escape paths: a day index beyond the representable calendar is reported as its boundary
    /// day, as in `valuesForOutOfRangeDayIndex`.
    static UInt8 dayOfWeekOfOutOfRangeDayIndex(Int64 day_index)
    {
        return dayOfWeekFromDayIndex(std::clamp(day_index, min_representable_day_index, max_representable_day_index));
    }

    /// Day number (ExtendedDayNum, counted from the Unix epoch) corresponding to a day index (counted from DATE_LUT_MIN_YEAR).
    static ExtendedDayNum dayNumOfDayIndex(Int64 day_index)
    {
        return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(day_index - daynum_offset_epoch)};
    }
    /// Start-of-day Time of a day index, with the cctz escape path for out-of-range indices.
    [[nodiscard]] Time dateOfDayIndex(Int64 day_index) const { return valuesForOutOfRangeDayIndex(day_index).date; }

    /// The Gregorian (and ISO-week) calendar repeats exactly every 400 years == DATE_LUT_SIZE days, and week
    /// numbering is timezone-independent. So for out-of-range day numbers we shift into the LUT range by whole
    /// 400-year cycles, reuse the in-range logic, and adjust the resulting year by 400 * (number of cycles).
    /// Returns the in-range day number; `cycles` receives the number of cycles added (negative if subtracted).
    static constexpr Int64 days_in_400_years = DATE_LUT_SIZE;
    NO_SANITIZE_UNSIGNED_OVERFLOW
    ExtendedDayNum shiftIntoLUTRange(ExtendedDayNum d, Int32 & cycles) const
    {
        Int64 index = static_cast<Int64>(d.toUnderType()) + daynum_offset_epoch;
        Int64 k = 0;
        if (index < 0)
            k = (days_in_400_years - 1 - index) / days_in_400_years;
        else if (index >= days_in_400_years)
            k = -(index / days_in_400_years);
        index += k * days_in_400_years;
        cycles = static_cast<Int32>(k);
        return dayNumOfDayIndex(index);
    }

    /// The escape paths implemented with cctz (findDayIndexOutOfRange, valuesForOutOfRangeDayIndex,
    /// toDateTimeComponentsOutOfRange, addDaysOutOfRange, makeDateOutOfRange, ...) are declared after the
    /// DateTimeComponents struct below, since some of them return it. They are defined in DateLUTImpl.cpp.

    [[nodiscard]] LUTIndex findIndex(Time t) const
    {
        /// First guess.
        Time guess = (t / 86400) + daynum_offset_epoch;

        /// For negative Time the integer division was rounded up, so the guess is offset by one.
        if (unlikely(t < 0))
            --guess;

        if (guess < 0)
            return LUTIndex(0);
        if (guess >= DATE_LUT_SIZE)
            return LUTIndex(DATE_LUT_SIZE - 1);

        /// UTC offset is from -12 to +14 in all known time zones. This requires checking only three indices.

        if (t >= lut[guess].date)
        {
            if (guess + 1 >= DATE_LUT_SIZE || t < lut[guess + 1].date)
                return LUTIndex(static_cast<unsigned>(guess));

            return LUTIndex(static_cast<unsigned>(guess) + 1);
        }

        return LUTIndex(guess ? static_cast<unsigned>(guess) - 1 : 0);
    }

    /// Same as findIndex, but for a Time that the caller has already established to be in range (i.e. that passed
    /// the `!isOutOfLUTRange(t)` gate). The gate's two-day margin guarantees the guess is in [1, DATE_LUT_SIZE - 2],
    /// so the bound clamps that findIndex repeats are unnecessary and lut[guess - 1 .. guess + 1] are all valid.
    [[nodiscard]] LUTIndex findIndexInRange(Time t) const
    {
        Time guess = (t / 86400) + daynum_offset_epoch;
        if (unlikely(t < 0))
            --guess;

        if (t >= lut[guess].date)
        {
            if (t < lut[guess + 1].date)
                return LUTIndex(static_cast<unsigned>(guess));
            return LUTIndex(static_cast<unsigned>(guess) + 1);
        }
        return LUTIndex(static_cast<unsigned>(guess) - 1);
    }

    static LUTIndex toLUTIndex(DayNum d)
    {
        return normalizeLUTIndex(d + daynum_offset_epoch);
    }

    static LUTIndex toLUTIndex(ExtendedDayNum d)
    {
        return normalizeLUTIndex(static_cast<Int64>(d) + daynum_offset_epoch);
    }

    [[nodiscard]] LUTIndex toLUTIndex(Time t) const
    {
        return findIndex(t);
    }

    static LUTIndex toLUTIndex(LUTIndex i)
    {
        return i;
    }

    template <typename DateOrTime>
    [[nodiscard]] const Values & find(DateOrTime v) const
    {
        return lut[toLUTIndex(v)];
    }

    /// Add `offset` to `base`, saturating at the boundaries of `Time` instead of overflowing (which is
    /// undefined behavior). Interval rounding reconstructs the result as `date + offset`; for arguments far
    /// outside any valid date range this sum can step just past the type boundary even though both operands
    /// are individually representable. The result for such out-of-range values is meaningless anyway, so we
    /// saturate to the nearest boundary.
    static Time addSaturating(Time base, Time offset)
    {
        Time res = 0;
        if (unlikely(__builtin_add_overflow(base, offset, &res)))
            return offset < 0 ? std::numeric_limits<Time>::min() : std::numeric_limits<Time>::max();
        return res;
    }

    /// `date` plus `x - date` rounded down to a multiple of `divisor`, in `Time`: an unsigned divisor would make the
    /// arithmetic unsigned, and wrap for a date before the epoch. A divisor that does not fit in `Time` is larger than
    /// any `x - date`, so the result is `date` then.
    template <typename Divisor>
    static Time roundDownFromDate(Time date, Time x, Divisor divisor)
    {
        if (static_cast<UInt64>(divisor) > static_cast<UInt64>(std::numeric_limits<Time>::max()))
            return date;
        const Time signed_divisor = static_cast<Time>(divisor);
        return date + (x - date) / signed_divisor * signed_divisor;
    }

    template <typename DateOrTime, typename Divisor>
    [[nodiscard]] DateOrTime roundDown(DateOrTime x, Divisor divisor) const
    {
        static_assert(std::is_integral_v<DateOrTime> && std::is_integral_v<Divisor>);
        chassert(divisor > 0);

        /// Checked before the fast path below: the "whole number of hours" property holds during the epoch,
        /// but historical (pre-1900) offsets can have a sub-hour component (e.g. Moscow's +2:30:17 LMT), so the
        /// fast path would round to a UTC boundary instead of the local one for out-of-range values.
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(x)))
            {
                const Time date = outOfRangeValues(x).date;
                return static_cast<DateOrTime>(roundDownFromDate(date, static_cast<Time>(x), divisor));
            }

        /// The property is computed over the epoch onward, so a value before it may sit in a period whose
        /// offset has a sub-hour component; rounding it by modular arithmetic would land on a UTC-aligned
        /// boundary instead of the local one. `toMinute` guards its own fast path the same way.
        if (static_cast<Time>(x) >= 0 && offset_is_whole_number_of_hours_during_epoch) [[likely]]
            return roundDownToMultiple(x, divisor);

        return roundDownFromDateAs(x, find(x).date, divisor);
    }

    /// Rounds `x` down to a multiple of `divisor` counted from `date`, the start of its local day, and
    /// converts the result to the type of `x`, clamping a negative result of an unsigned type to zero.
    template <typename DateOrTime, typename Divisor>
    static DateOrTime roundDownFromDateAs(DateOrTime x, Time date, Divisor divisor)
    {
        Time res = roundDownFromDate(date, static_cast<Time>(x), divisor);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
        {
            if (unlikely(res < 0))
                return 0;
            return static_cast<DateOrTime>(res);
        }
        else
            return res;
    }

    /// Rounds `t` down to the start of its hour on the local clock, on a day when the offset changes by a
    /// fraction of an hour. The clock after the change reads `time + amount`, so the hour starts at the last
    /// whole hour on it, but not before the change itself: the result never decreases and is at most an
    /// hour before `t`, also in the repeated or skipped part of the day. `t` must be inside the LUT range.
    template <typename DateOrTime>
    static DateOrTime roundDownToWallClockHour(DateOrTime t, const Values & values)
    {
        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
        {
            const Time amount = values.amount_of_offset_change();
            time = std::max<Time>(roundDownToMultiple(time + amount, 3600) - amount, values.time_at_offset_change());
        }
        else
        {
            time = time / 3600 * 3600;
        }

        Time res = addSaturating(values.date, time);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
        {
            if (unlikely(res < 0))
                return 0;
            return static_cast<DateOrTime>(res);
        }
        else
            return res;
    }

public:
    /// Defined in the .cpp because of the forward-declared cctz::time_zone held in a unique_ptr.
    ~DateLUTImpl();

    [[nodiscard]] const std::string & getTimeZone() const { return time_zone; }

    // Methods only for unit-testing, it makes very little sense to use it from user code.
    [[nodiscard]] auto getOffsetAtStartOfEpoch() const { return offset_at_start_of_epoch; }
    [[nodiscard]] auto getTimeOffsetAtStartOfLUT() const { return offset_at_start_of_lut; }

    /// Round `value` down to a multiple of `divisor` (towards negative infinity).
    /// Integer division truncates towards zero, so for negative values we shift the result one step down.
    /// The computation goes through the remainder to avoid signed overflow when `value` is close to the
    /// minimum of the type - the natural expression `value + 1 - divisor` overflows there. Such values are
    /// far outside any valid date range, so on the boundary we saturate to the nearest representable multiple.
    template <typename DateOrTime, typename Divisor>
    static DateOrTime roundDownToMultiple(DateOrTime value, Divisor divisor)
    {
        if (value >= 0) [[likely]]
            return static_cast<DateOrTime>(value / divisor * divisor);

        const Int64 v = static_cast<Int64>(value);
        const Int64 d = static_cast<Int64>(divisor);
        const Int64 rounded_towards_zero = v - v % d; /// A multiple of d in [v, 0], never overflows.
        return static_cast<DateOrTime>(roundDownNegativeToMultiple(v, rounded_towards_zero, d));
    }

    /// Round a negative `value` down to a multiple of `divisor` (towards negative infinity), given the
    /// already computed `rounded_towards_zero` == `value / divisor * divisor` (truncating division).
    /// Near the minimum of Int64 the next multiple down is not representable, so we saturate there.
    static Int64 roundDownNegativeToMultiple(Int64 value, Int64 rounded_towards_zero, Int64 divisor)
    {
        if (rounded_towards_zero == value)
            return value;
        if (unlikely(rounded_towards_zero < std::numeric_limits<Int64>::min() + divisor))
            return rounded_towards_zero;
        return rounded_towards_zero - divisor;
    }

    /// Round `value` up to a multiple of `divisor` (towards positive infinity). Near the maximum of Int64 the result saturates
    /// to the nearest representable multiple, the same as `roundDownToMultiple` does near the minimum.
    template <typename DateOrTime, typename Divisor>
    static DateOrTime roundUpToMultiple(DateOrTime value, Divisor divisor)
    {
        if (value <= 0)
            return static_cast<DateOrTime>(value / divisor * divisor);

        const Int64 v = static_cast<Int64>(value);
        const Int64 d = static_cast<Int64>(divisor);
        const Int64 rounded_towards_zero = v - v % d; /// A multiple of d in [0, v], never overflows.
        if (rounded_towards_zero == v)
            return value;
        if (unlikely(rounded_towards_zero > std::numeric_limits<Int64>::max() - d))
            return static_cast<DateOrTime>(rounded_towards_zero);
        return static_cast<DateOrTime>(rounded_towards_zero + d);
    }

    static bool isTimeInLUTRange(Time t) { return !isOutOfLUTRange(t); }

    /// Whether the UTC offset never changes within the range of the LUT (UTC and other fixed-offset
    /// time zones). When true, every calendar day is exactly 86400 seconds, so adding days or weeks
    /// reduces to arithmetic on the unix timestamp.
    [[nodiscard]] bool hasFixedOffset() const { return offset_is_fixed; }

    /// Whether both t and t shifted by `days` days stay inside the LUT, so that in a fixed-offset
    /// time zone addDays(t, days) equals t + days * 86400 (outside the LUT addDays takes the cctz
    /// escape path, which saturates to the representable calendar [0000, 9999] and truncates the
    /// sub-second division towards zero). t is given in units of 1/scale_multiplier of a second,
    /// like a raw DateTime64 value. May return a false negative within one second of the LUT
    /// boundaries, which merely sends such values to the exact calendar path.
    [[nodiscard]] bool dayShiftStaysWithinLUT(Int64 t, Int64 days, Int64 scale_multiplier = 1) const
    {
        const Int64 seconds_per_day_scaled = DATE_SECONDS_PER_DAY * scale_multiplier;
        const Int64 lut_min_scaled = lut[0].date * scale_multiplier;

        /// For the largest scales the end of the LUT does not fit in Int64. Every representable
        /// value is then below the end, and only the lower bound needs checking.
        Int64 lut_size_scaled = 0;
        Int64 lut_end_scaled = 0;
        const bool lut_end_representable =
            !__builtin_mul_overflow(static_cast<Int64>(DATE_LUT_SIZE), seconds_per_day_scaled, &lut_size_scaled)
            && !__builtin_add_overflow(lut_min_scaled, lut_size_scaled, &lut_end_scaled);

        /// One-second margin below the upper bound: the calendar path shifts std::div(t, scale_multiplier).quot,
        /// which truncates towards zero, so a negative t with a sub-second remainder lands one second higher
        /// than the raw value and can hit a clamped day index while the raw result still fits.
        const Int64 lut_end_guard = lut_end_scaled - (scale_multiplier - 1);

        if (t < lut_min_scaled || (lut_end_representable && t >= lut_end_scaled))
            return false;

        Int64 shift_scaled = 0;
        Int64 result = 0;
        if (__builtin_mul_overflow(days, seconds_per_day_scaled, &shift_scaled)
            || __builtin_add_overflow(t, shift_scaled, &result))
            return false;

        return result >= lut_min_scaled && (!lut_end_representable || result < lut_end_guard);
    }

    static constexpr auto getDayNumOffsetEpoch()  { return daynum_offset_epoch; }

    /// All functions below are thread-safe; arguments are not checked.

    NO_SANITIZE_UNSIGNED_OVERFLOW
    static UInt32 saturateMinus(UInt32 x, UInt32 y)
    {
        UInt32 res = x - y;
        res &= -Int32(res <= x);
        return res;
    }

    static ExtendedDayNum toDayNum(ExtendedDayNum d)
    {
        return d;
    }

    NO_SANITIZE_UNSIGNED_OVERFLOW
    static ExtendedDayNum toDayNum(LUTIndex d)
    {
        return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(d.toUnderType() - daynum_offset_epoch)};
    }

    static DayNum toDayNum(LUTIndexWithSaturation d)
    {
        return DayNum{static_cast<DayNum::UnderlyingType>(saturateMinus(d.toUnderType(), daynum_offset_epoch))};
    }

    template <typename DateOrTime>
    [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW
    auto toDayNum(DateOrTime v) const
    {
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return DayNum{static_cast<DayNum::UnderlyingType>(saturateMinus(toLUTIndex(v).toUnderType(), daynum_offset_epoch))};
        else
        {
            if constexpr (may_be_out_of_lut_range<DateOrTime>)
                if (unlikely(isOutOfLUTRange(v)))
                    return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(outOfRangeDayIndex(v) - daynum_offset_epoch)};
            return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(toLUTIndex(v).toUnderType() - daynum_offset_epoch)};
        }
    }

    /// Round down to start of monday.
    template <typename DateOrTime>
    [[nodiscard]] Time toFirstDayOfWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dateOfDayIndex(day_index - (dayOfWeekOfOutOfRangeDayIndex(day_index) - 1));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return saturated(lut[i - (dayOfWeekFromDayIndex(i.toUnderType()) - 1)].date);
        else
            return lut[i - (dayOfWeekFromDayIndex(i.toUnderType()) - 1)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dayNumOfDayIndex(day_index - (dayOfWeekOfOutOfRangeDayIndex(day_index) - 1));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(i - (dayOfWeekFromDayIndex(i.toUnderType()) - 1)));
        else
            return toDayNum(LUTIndex(i - (dayOfWeekFromDayIndex(i.toUnderType()) - 1)));
    }

    /// Round up to the last day of week.
    template <typename DateOrTime>
    [[nodiscard]] Time toLastDayOfWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dateOfDayIndex(day_index + (7 - dayOfWeekOfOutOfRangeDayIndex(day_index)));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return saturated(lut[i + (7 - dayOfWeekFromDayIndex(i.toUnderType()))].date);
        else
            return lut[i + (7 - dayOfWeekFromDayIndex(i.toUnderType()))].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toLastDayNumOfWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dayNumOfDayIndex(day_index + (7 - dayOfWeekOfOutOfRangeDayIndex(day_index)));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(i + (7 - dayOfWeekFromDayIndex(i.toUnderType()))));
        else
            return toDayNum(LUTIndex(i + (7 - dayOfWeekFromDayIndex(i.toUnderType()))));
    }

    /// Round down to start of month.
    template <typename DateOrTime>
    [[nodiscard]] Time toFirstDayOfMonth(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
                return dateOfDayIndex(outOfRangeDayIndex(v) - (outOfRangeValues(v).day_of_month - 1));

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return saturated(lut[i - (lut[i].day_of_month - 1)].date);
        else
            return lut[i - (lut[i].day_of_month - 1)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfMonth(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
                return dayNumOfDayIndex(outOfRangeDayIndex(v) - (outOfRangeValues(v).day_of_month - 1));

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(i - (lut[i].day_of_month - 1)));
        else
            return toDayNum(LUTIndex(i - (lut[i].day_of_month - 1)));
    }

    /// Round up to last day of month.
    template <typename DateOrTime>
    [[nodiscard]] Time toLastDayOfMonth(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Values values = outOfRangeValues(v);
                return dateOfDayIndex(outOfRangeDayIndex(v) + (values.days_in_month - values.day_of_month));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return saturated(lut[i + (lut[i].days_in_month - lut[i].day_of_month)].date);
        else
            return lut[i + (lut[i].days_in_month - lut[i].day_of_month)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toLastDayNumOfMonth(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Values values = outOfRangeValues(v);
                return dayNumOfDayIndex(outOfRangeDayIndex(v) + (values.days_in_month - values.day_of_month));
            }

        const LUTIndex i = toLUTIndex(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(i + (lut[i].days_in_month - lut[i].day_of_month)));
        else
            return toDayNum(LUTIndex(i + (lut[i].days_in_month - lut[i].day_of_month)));
    }

    /// Round down to start of quarter.
    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfQuarter(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Values values = outOfRangeValues(v);
                return makeDayNumOutOfRange(values.year, (values.month - 1) / 3 * 3 + 1, 1);
            }

        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(toFirstDayOfQuarterIndex(v)));
        else
            return toDayNum(LUTIndex(toFirstDayOfQuarterIndex(v)));
    }

    template <typename DateOrTime>
    [[nodiscard]] LUTIndex toFirstDayOfQuarterIndex(DateOrTime v) const
    {
        UInt32 index = toLUTIndex(v).toUnderType();
        size_t month_inside_quarter = (lut[index].month - 1) % 3;

        /// Step to the first day of each month, never to the day before it, because that day is not in the LUT
        /// for the first month of the LUT. The LUT begins on January 1, the first day of a quarter, so the walk stays
        /// inside the LUT, and plain arithmetic on the underlying index is enough: the saturating operators of
        /// `LUTIndex` make this hot loop measurably slower.
        index -= lut[index].day_of_month - 1;
        while (month_inside_quarter)
        {
            --index;
            index -= lut[index].day_of_month - 1;
            --month_inside_quarter;
        }

        return LUTIndex(index);
    }

    template <typename DateOrTime>
    [[nodiscard]] Time toFirstDayOfQuarter(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Values values = outOfRangeValues(v);
                return makeDateOutOfRange(values.year, (values.month - 1) / 3 * 3 + 1, 1);
            }

        return toDate(toFirstDayOfQuarterIndex(v));
    }

    /// Round down to start of year.
    [[nodiscard]] Time toFirstDayOfYear(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return makeDateOutOfRange(outOfRangeValues(t).year, 1, 1);

        return lut[years_lut[lut[findIndexInRange(t)].year - DATE_LUT_MIN_YEAR]].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] LUTIndex toFirstDayNumOfYearIndex(DateOrTime v) const
    {
        return years_lut[lut[toLUTIndex(v)].year - DATE_LUT_MIN_YEAR];
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfYear(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
                return makeDayNumOutOfRange(outOfRangeValues(v).year, 1, 1);

        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(toFirstDayNumOfYearIndex(v)));
        else
            return toDayNum(LUTIndex(toFirstDayNumOfYearIndex(v)));
    }

    [[nodiscard]] Time toFirstDayOfNextMonth(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
        {
            const Values values = outOfRangeValues(t);
            return makeDateOutOfRange(values.year, values.month + 1, 1);
        }

        LUTIndex index = findIndexInRange(t);
        index = index + (32 - lut[index].day_of_month);
        return lut[index - (lut[index].day_of_month - 1)].date;
    }

    [[nodiscard]] Time toFirstDayOfPrevMonth(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
        {
            const Values values = outOfRangeValues(t);
            return makeDateOutOfRange(values.year, values.month - 1, 1);
        }

        LUTIndex index = findIndexInRange(t);
        index = index - lut[index].day_of_month;
        return lut[index - (lut[index].day_of_month - 1)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt8 daysInMonth(DateOrTime value) const
    {
        return getValues(value).days_in_month;
    }

    [[nodiscard]] UInt8 daysInMonth(Int16 year, UInt8 month) const
    {
        UInt16 idx = year - DATE_LUT_MIN_YEAR;
        if (likely(idx < DATE_LUT_YEARS))
        {
            /// 32 makes arithmetic more simple.
            const auto any_day_of_month = years_lut[year - DATE_LUT_MIN_YEAR] + 32 * (month - 1);
            return lut[any_day_of_month].days_in_month;
        }

        /// Out-of-range year: compute with cctz via the first day of the month.
        const Int64 first_of_month = static_cast<Int64>(makeDayNumOutOfRange(year, month, 1)) + daynum_offset_epoch;
        return valuesForOutOfRangeDayIndex(first_of_month).days_in_month;
    }

    /** Round to start of day, then shift for specified amount of days.
      */
    [[nodiscard]] Time toDateAndShift(Time t, Int32 days) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return dateOfDayIndex(findDayIndexOutOfRange(t) + days);

        const LUTIndex index = findIndexInRange(t);
        const Int64 shifted = static_cast<Int64>(index.toUnderType()) + days;
        if (unlikely(shifted < 0 || shifted >= DATE_LUT_SIZE))
            return dateOfDayIndex(shifted);

        return lut[index + days].date;
    }

    [[nodiscard]] Time toTime(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return toTimeOutOfRange(t);

        const LUTIndex index = findIndexInRange(t);

        Time res = t - lut[index].date;

        if (res >= lut[index].time_at_offset_change())
            res += lut[index].amount_of_offset_change();

        return res - offset_at_start_of_epoch; /// Starting at 1970-01-01 00:00:00 local time.
    }

    [[nodiscard]] unsigned toHour(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return static_cast<unsigned>(toDateTimeComponentsOutOfRange(t).time.hour);

        if (t >= 0 && offset_is_fixed_during_epoch)
            return static_cast<unsigned>(((t + hour_of_day_offset_addend) / 3600) % 24);

        const LUTIndex index = findIndexInRange(t);

        Time time = t - lut[index].date;

        if (time >= lut[index].time_at_offset_change())
            time = common::addIgnoreOverflow(time, lut[index].amount_of_offset_change());

        unsigned res = static_cast<unsigned>(time / 3600);

        /// In case time was changed backwards at the start of next day, we will repeat the hour 23.
        return res <= 23 ? res : 23;
    }

    /// The offset from UTC at the instant `t`.
    [[nodiscard]] Time timezoneOffset(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return timezoneOffsetOutOfRange(t);

        const LUTIndex index = findIndexInRange(t);

        /// The offset at the start of the day: local midnight is `day_number * 86400` seconds of local
        /// time from the epoch, while `date` is the UTC instant of that same midnight.
        Time res = (static_cast<Int64>(index.toUnderType()) - daynum_offset_epoch) * 86400 - lut[index].date;

        /// Check if has a offset change during this day. Add the change when cross the line
        if (lut[index].amount_of_offset_change() != 0 && t >= lut[index].date + lut[index].time_at_offset_change())
            res += lut[index].amount_of_offset_change();

        return res;
    }

    /// The offset from UTC at the local time `t`, which is a wall clock read as seconds since the epoch, so that
    /// `t - timezoneOffsetAtLocalTime(t)` is its UTC time. A repeated or skipped local time is resolved as in `makeDateTime`.
    [[nodiscard]] Time timezoneOffsetAtLocalTime(Time t) const
    {
        Int64 day = t / 86400;
        Time time_of_day = t % 86400;
        if (time_of_day < 0)
        {
            --day;
            time_of_day += 86400;
        }

        const Int64 index = day + daynum_offset_epoch;
        if (unlikely(static_cast<UInt64>(index) >= DATE_LUT_SIZE))
            return timezoneOffsetAtLocalTimeOutOfRange(t);

        const Values & values = lut[index];
        Time res = day * 86400 - values.date;
        if (values.amount_of_offset_change() != 0 && time_of_day >= values.time_at_offset_change())
            res += values.amount_of_offset_change();
        return res;
    }


    [[nodiscard]] unsigned toSecond(Time t) const
    {
        /// Checked before the fast path: the "whole number of minutes" property holds during the epoch,
        /// but historical (pre-1900) offsets can have a sub-minute component (e.g. Moscow's +2:30:17 LMT).
        if (unlikely(isOutOfLUTRange(t)))
            return static_cast<unsigned>(toDateTimeComponentsOutOfRange(t).time.second);

        /// Each side of the epoch needs its own flag: below it the offset may have a sub-minute component,
        /// and the modular result would then answer the second of the UTC minute, not of the local one.
        if (t >= 0) [[likely]]
        {
            /// `x % 60 == (x + 4 * (x / 60)) % 64` for non-negative x, since the remainder stays below 64. That
            /// trades the multiply-and-subtract which normally follows the division for a shifted add and a mask.
            /// See https://www.benjoffe.com/fast-time-of-day
            if (offset_is_whole_number_of_minutes_during_epoch) [[likely]]
                return static_cast<unsigned>((t + 4 * (t / 60)) & 63);
        }
        else if (offset_is_whole_number_of_minutes_in_lut_range)
        {
            const Time res = t % 60;
            return static_cast<unsigned>(res >= 0 ? res : res + 60);
        }

        LUTIndex index = findIndexInRange(t);
        Time time = t - lut[index].date;

        if (time >= lut[index].time_at_offset_change())
            time = common::addIgnoreOverflow(time, lut[index].amount_of_offset_change());

        return time % 60;
    }

    [[nodiscard]] unsigned toMillisecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const;

    [[nodiscard]] unsigned toMicrosecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const;

    [[nodiscard]] unsigned toNanosecond(const DB::DateTime64 & datetime, Int64 scale_multiplier) const;

    [[nodiscard]] unsigned toMinute(Time t) const
    {
        /// Checked before the fast path: historical (pre-1900) offsets can have a sub-minute component.
        if (unlikely(isOutOfLUTRange(t)))
            return static_cast<unsigned>(toDateTimeComponentsOutOfRange(t).time.minute);

        if (t >= 0 && offset_is_whole_number_of_hours_during_epoch)
            return (t / 60) % 60;

        if (t >= 0 && offset_minute_of_hour_is_constant_during_epoch)
            return static_cast<unsigned>(((t + minute_of_hour_offset_addend) / 60) % 60);

        /// The zones reaching here are the ones whose minute-of-hour offset is not constant during the epoch,
        /// such as `Australia/Lord_Howe` (a 30-minute DST step) and `Asia/Kathmandu` (a sub-hour offset that
        /// moved in 1986), so the offset change within the day has to be applied explicitly.

        LUTIndex index = findIndexInRange(t);
        UInt32 time = static_cast<UInt32>(t - lut[index].date);

        if (time >= lut[index].time_at_offset_change())
            time = common::addIgnoreOverflow(time, lut[index].amount_of_offset_change());

        return time / 60 % 60;
    }

    /// NOTE: Assuming timezone offset is a multiple of 15 minutes.
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfMinute(DateOrTime t) const { return toStartOfMinuteInterval(t, 1); }
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfFiveMinutes(DateOrTime t) const { return toStartOfMinuteInterval(t, 5); }
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfFifteenMinutes(DateOrTime t) const { return toStartOfMinuteInterval(t, 15); }
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfTenMinutes(DateOrTime t) const { return toStartOfMinuteInterval(t, 10); }
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfHour(DateOrTime t) const
    {
        /// Most zones never change the offset by a fraction of an hour, and there the grid counted from the
        /// local midnight lines up with the clock. This branch is exactly `roundDown`, so that the per-row
        /// loop of a caller stays as tight as it is for the other rounding functions.
        if (static_cast<Time>(t) >= 0 && offset_change_is_whole_number_of_hours_during_epoch) [[likely]]
            return roundDown(t, 3600);

        /// On a day when the offset changes by a fraction of an hour (Lord Howe shifts by 30 minutes), the
        /// grid counted from the local midnight does not line up with the clock after the change, so
        /// `roundDown` would return a `:30` boundary.
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(t)))
            {
                /// The values of a day outside the lookup table have no offset change, so it is looked up with cctz.
                return static_cast<DateOrTime>(toStartOfHourOutOfRange(static_cast<Time>(t)));
            }

        return toStartOfHourWithOffsetChange(t);
    }

private:
    /// `toStartOfHour` inside the lookup table for the times that may be on a day with an offset change by a
    /// fraction of an hour. It is out of line and only reads memory (`pure`), so that a caller can keep the
    /// flags checked by `toStartOfHour` in registers and out of its per-row loop: an inlined body, or a call
    /// that may write memory, slowed down `toStartOfHour` in zones such as `Asia/Kolkata` by a quarter.
    template <typename DateOrTime>
    [[nodiscard]] __attribute__((pure)) NO_INLINE DateOrTime toStartOfHourWithOffsetChange(DateOrTime t) const
    {
        const Values & values = find(t);

        /// The amount is stored in quarters of an hour, so it is a whole number of hours when it is a multiple of 4.
        if (values.amount_of_offset_change_value % static_cast<Int8>(3600 / Values::OffsetChangeFactor) != 0)
            return roundDownToWallClockHour(t, values);

        return roundDownFromDateAs(t, values.date, 3600);
    }

public:
    /// The start of a window of `hours` hours that is a fixed number of seconds long. Unlike `toStartOfHourInterval`,
    /// a one hour window stays on the grid counted from the local midnight on a day when the offset changes by a
    /// fraction of an hour, so that adding the window length to the start still gives the end of the same window.
    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfHourWindow(DateOrTime t, UInt64 hours) const
    {
        return hours == 1 ? roundDown(t, 3600) : toStartOfHourInterval(t, hours);
    }

    /** Number of calendar day since the beginning of UNIX epoch (1970-01-01 is zero)
      * We use just two bytes for it. It covers the range up to 2105 and slightly more.
      *
      * This is "calendar" day, it itself is independent of time zone
      * (conversion from/to unix timestamp will depend on time zone,
      *  because the same calendar day starts/ends at different timestamps in different time zones)
      */

    [[nodiscard]] Time fromDayNum(DayNum d) const { return saturated(lut[toLUTIndex(d)].date); }
    [[nodiscard]] Time fromDayNum(ExtendedDayNum d) const
    {
        if (unlikely(isOutOfLUTRange(d)))
            return outOfRangeValues(d).date;
        return lut[toLUTIndex(d)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] Time toDate(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
                return outOfRangeValues(v).date;

        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return saturated(lut[toLUTIndex(v)].date);
        else
            return lut[toLUTIndex(v)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt8 toMonth(DateOrTime v) const { return getValues(v).month; }

    template <typename DateOrTime>
    [[nodiscard]] UInt8 toQuarter(DateOrTime v) const { return (getValues(v).month - 1) / 3 + 1; }

    template <typename DateOrTime>
    [[nodiscard]] Int16 toYear(DateOrTime v) const { return getValues(v).year; }

    template <typename DateOrTime>
    [[nodiscard]] Int16 toYearSinceEpoch(DateOrTime v) const { return getValues(v).year - 1970; }

    /// 1-based, starts on Monday
    template <typename DateOrTime>
    [[nodiscard]] UInt8 toDayOfWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
        {
            if (unlikely(isOutOfLUTRange(v)))
                return dayOfWeekOfOutOfRangeDayIndex(outOfRangeDayIndex(v));
            /// Already gated: skip the redundant bound clamp that `findIndex` would repeat.
            if constexpr (std::is_same_v<DateOrTime, Time>)
                return dayOfWeekFromDayIndex(findIndexInRange(v).toUnderType());
        }
        return dayOfWeekFromDayIndex(toLUTIndex(v).toUnderType());
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt8 toDayOfWeek(DateOrTime v, UInt8 week_day_mode) const
    {
        WeekDayMode mode = check_week_day_mode(week_day_mode);

        UInt8 res = toDayOfWeek(v);
        using enum WeekDayMode;
        bool start_from_sunday = (mode == WeekStartsSunday0 || mode == WeekStartsSunday1);
        bool zero_based = (mode == WeekStartsMonday0 || mode == WeekStartsSunday0);

        if (start_from_sunday)
            res = res % 7 + 1;
        if (zero_based)
            --res;

        return res;
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt8 toDayOfMonth(DateOrTime v) const { return getValues(v).day_of_month; }

    template <typename DateOrTime>
    [[nodiscard]] UInt16 toDayOfYear(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Values values = outOfRangeValues(v);
                const Int64 day_index = outOfRangeDayIndex(v);
                const Int64 first_day_of_year_index = static_cast<Int64>(makeDayNumOutOfRange(values.year, 1, 1)) + daynum_offset_epoch;
                return static_cast<UInt16>(day_index - first_day_of_year_index + 1);
            }

        // TODO: different overload for ExtendedDayNum
        /// The first day of the year of `i` is in the LUT and is not after `i`, so plain arithmetic on the underlying index
        /// cannot overflow: the saturating operators of `LUTIndex` make this hot function measurably slower.
        const UInt32 i = toLUTIndex(v).toUnderType();
        return static_cast<UInt16>(i + 1 - years_lut[lut[i].year - DATE_LUT_MIN_YEAR].toUnderType());
    }

    /// Number of week from some fixed moment in the past. Week begins at monday.
    /// (round down to monday and divide DayNum by 7; we made an assumption,
    ///  that in domain of the function there was no weeks with any other number of days than 7)
    template <typename DateOrTime>
    [[nodiscard]] Int32 toRelativeWeekNum(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                /// Mirror the in-range formula in day-number space (toDayNum(i + (8 - dow)) / 7), using floor
                /// division so a pre-epoch week number rounds towards -inf; otherwise dateDiff('week', ...) undercounts.
                const Int64 day_index = outOfRangeDayIndex(v);
                const UInt8 day_of_week = dayOfWeekOfOutOfRangeDayIndex(day_index);
                const Int64 shifted = day_index + (8 - day_of_week) - daynum_offset_epoch;
                return static_cast<Int32>(shifted >= 0 ? shifted / 7 : -((-shifted + 6) / 7));
            }

        const LUTIndex i = toLUTIndex(v);
        /// We add 8 to avoid underflow at beginning of unix epoch.
        return toDayNum(i + (8 - toDayOfWeek(i))) / 7;
    }

    /// Get year that contains most of the current week. Week begins at monday.
    template <typename DateOrTime>
    [[nodiscard]] Int16 toISOYear(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                Int32 cycles = 0;
                const ExtendedDayNum shifted = shiftIntoLUTRange(toDayNum(v), cycles);
                /// The ISO year can fall just outside [0000, 9999] at the boundaries (e.g. 0000-01-01 belongs
                /// to ISO year -1); clamp it so the returned year stays within the representable range.
                Int32 iso_year = toISOYear(shifted) - cycles * 400;
                if (iso_year < DATE_LUT_MIN_REPRESENTABLE_YEAR)
                    iso_year = DATE_LUT_MIN_REPRESENTABLE_YEAR;
                else if (iso_year > DATE_LUT_MAX_REPRESENTABLE_YEAR)
                    iso_year = DATE_LUT_MAX_REPRESENTABLE_YEAR;
                return static_cast<Int16>(iso_year);
            }

        const LUTIndex i = toLUTIndex(v);
        /// That's effectively the year of thursday of current week.
        return toYear(toLUTIndex(i + (4 - toDayOfWeek(i))));
    }

    /// ISO year begins with a monday of the week that is contained more than by half in the corresponding calendar year.
    /// Example: ISO year 2019 begins at 2018-12-31. And ISO year 2017 begins at 2017-01-02.
    /// https://en.wikipedia.org/wiki/ISO_week_date
    template <typename DateOrTime>
    [[nodiscard]] LUTIndex toFirstDayNumOfISOYearIndex(DateOrTime v) const
    {
        const LUTIndex i = toLUTIndex(v);
        auto iso_year = toISOYear(i);

        const auto first_day_of_year = years_lut[iso_year - DATE_LUT_MIN_YEAR];
        auto first_day_of_week_of_year = dayOfWeekFromDayIndex(first_day_of_year.toUnderType());

        return LUTIndex{first_day_of_week_of_year <= 4
            ? first_day_of_year + (1 - first_day_of_week_of_year)
            : first_day_of_year + (8 - first_day_of_week_of_year)};
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfISOYear(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                Int32 cycles = 0;
                const ExtendedDayNum shifted = shiftIntoLUTRange(toDayNum(v), cycles);
                /// Not recursing into toFirstDayNumOfISOYear (it has a deduced return type); use the index helper directly.
                const ExtendedDayNum first = toDayNum(toFirstDayNumOfISOYearIndex(shifted));
                return ExtendedDayNum{static_cast<ExtendedDayNum::UnderlyingType>(first.toUnderType() - cycles * days_in_400_years)};
            }

        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(toFirstDayNumOfISOYearIndex(v)));
        else
            return toDayNum(LUTIndex(toFirstDayNumOfISOYearIndex(v)));
    }

    [[nodiscard]] Time toFirstDayOfISOYear(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
        {
            const ExtendedDayNum first = toFirstDayNumOfISOYear(t);
            return dateOfDayIndex(static_cast<Int64>(first.toUnderType()) + daynum_offset_epoch);
        }

        return lut[toFirstDayNumOfISOYearIndex(t)].date;
    }

    /// ISO 8601 week number. Week begins at monday.
    /// The week number 1 is the first week in year that contains 4 or more days (that's more than half).
    template <typename DateOrTime>
    [[nodiscard]] UInt8 toISOWeek(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                /// The ISO week number is timezone-independent and repeats every 400 years.
                Int32 cycles = 0;
                return toISOWeek(shiftIntoLUTRange(toDayNum(v), cycles));
            }

        return static_cast<UInt8>(1 + (toFirstDayNumOfWeek(v) - toDayNum(toFirstDayNumOfISOYearIndex(v))) / 7);
    }

    /// The week number together with its week-year, which is returned as a signed number, because it can
    /// fall outside of the representable [0000, 9999] range at the boundaries of the `Date32` range: the
    /// last days of 9999 can belong to the week-year 10000, and 0000-01-01 is a Saturday belonging to the
    /// week-year -1. See `toYearWeek` and `toYearWeekPacked` for how each of them handles that.
    template <typename DateOrTime>
    [[nodiscard]] std::pair<Int32, UInt8> toSignedYearWeek(DateOrTime v, UInt8 week_mode) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                /// A raw `Date32` day number can be arbitrarily far outside the representable
                /// [0000-01-01, 9999-12-31] window (`DataTypeDate32` is just an `Int32`, and e.g.
                /// `toDate32('9999-12-31') + 146097` stays a valid column value). Saturate it first, the same
                /// way every other out-of-range helper does through `outOfRangeDayIndex`, so that the
                /// week-year cannot run away from the calendar and overflow the four-digit year.
                /// The clamp is a no-op for every representable day, so it does not affect the boundary
                /// values. It is needed exactly for a day number, because `toDayNum` is the identity
                /// for an `ExtendedDayNum`, while for a `Time` it already saturates the same way.
                const ExtendedDayNum saturated = dayNumOfDayIndex(outOfRangeDayIndex(toDayNum(v)));
                /// Year/week numbering is timezone-independent and repeats every 400 years.
                Int32 cycles = 0;
                const ExtendedDayNum shifted = shiftIntoLUTRange(saturated, cycles);
                const YearWeek yw = toYearWeek(shifted, week_mode);
                return {static_cast<Int32>(yw.first) - cycles * 400, yw.second};
            }

        const YearWeek yw = toYearWeek(v, week_mode);
        return {static_cast<Int32>(yw.first), yw.second};
    }

    /// The result of `toYearWeek` packed into the `YYYYWW` number, as the `toYearWeek` function returns it.
    /// `ToYearWeekImpl::hasMonotonicity` is `true` and `KeyCondition` relies on it, so a week-year below the
    /// representable range saturates to zero - the value that sorts before every other one - instead of
    /// wrapping around. The week-year 10000 of the last days of 9999 fits `UInt32` and is kept as is.
    template <typename DateOrTime>
    [[nodiscard]] UInt32 toYearWeekPacked(DateOrTime v, UInt8 week_mode) const
    {
        const auto [year, week] = toSignedYearWeek(v, week_mode);
        if (year < DATE_LUT_MIN_REPRESENTABLE_YEAR)
            return 0;
        return static_cast<UInt32>(year) * 100 + week;
    }

    /*
      The bits in week_mode has the following meaning:
       WeekModeFlag::MONDAY_FIRST (0)  If not set Sunday is first day of week
                      If set Monday is first day of week
       WeekModeFlag::YEAR (1) If not set Week is in range 0-53

        Week 0 is returned for the the last week of the previous year (for
        a date at start of january) In this case one can get 53 for the
        first week of next year.  This flag ensures that the week is
        relevant for the given year. Note that this flag is only
        relevant if WeekModeFlag::JANUARY is not set.

                  If set Week is in range 1-53.

        In this case one may get week 53 for a date in January (when
        the week is that last week of previous year) and week 1 for a
        date in December.

      WeekModeFlag::FIRST_WEEKDAY (2) If not set Weeks are numbered according
                        to ISO 8601:1988
                  If set The week that contains the first
                        'first-day-of-week' is week 1.

      WeekModeFlag::NEWYEAR_DAY (3) If not set no meaning
                  If set The week that contains the January 1 is week 1.
                            Week is in range 1-53.
                            And ignore WeekModeFlag::YEAR, WeekModeFlag::FIRST_WEEKDAY

        ISO 8601:1988 means that if the week containing January 1 has
        four or more days in the new year, then it is week 1;
        Otherwise it is the last week of the previous year, and the
        next week is week 1.
    */
    template <typename DateOrTime>
    [[nodiscard]] YearWeek toYearWeek(DateOrTime v, UInt8 week_mode) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const auto [year, week] = toSignedYearWeek(v, week_mode);
                /// Only the week-year can be unrepresentable here, the week number itself is always
                /// correct, and it is shared with `toWeek`, so it must be returned as is: mode 3 is
                /// documented to return a number in the `1-53` range, and `toWeek(date, 3)` has to agree
                /// with `toISOWeek`. The monotonic saturation of the whole `YYYYWW` number lives in
                /// `toYearWeekPacked` instead.
                return YearWeek(static_cast<UInt16>(std::max<Int32>(year, DATE_LUT_MIN_REPRESENTABLE_YEAR)), week);
            }

        const bool newyear_day_mode = week_mode & static_cast<UInt8>(WeekModeFlag::NEWYEAR_DAY);
        week_mode = check_week_mode(week_mode);
        const bool monday_first_mode = week_mode & static_cast<UInt8>(WeekModeFlag::MONDAY_FIRST);
        bool week_year_mode = week_mode & static_cast<UInt8>(WeekModeFlag::YEAR);
        const bool first_weekday_mode = week_mode & static_cast<UInt8>(WeekModeFlag::FIRST_WEEKDAY);

        const LUTIndex i = toLUTIndex(v);

        // Calculate week number of WeekModeFlag::NEWYEAR_DAY mode
        if (newyear_day_mode)
        {
            return toYearWeekOfNewyearMode(i, monday_first_mode);
        }

        YearWeek yw(toYear(i), 0);
        UInt16 days = 0;
        const auto day_number = makeDayNum(yw.first, toMonth(i), toDayOfMonth(i));
        auto first_day_number = makeDayNum(yw.first, 1, 1);

        // 0 for monday, 1 for tuesday ...
        // get weekday from first day in year.
        UInt8 weekday = calc_weekday(first_day_number, !monday_first_mode);

        if (toMonth(i) == 1 && toDayOfMonth(i) <= static_cast<UInt32>(7 - weekday))
        {
            if (!week_year_mode && ((first_weekday_mode && weekday != 0) || (!first_weekday_mode && weekday >= 4)))
                return yw;
            week_year_mode = true;
            --yw.first;
            days = calc_days_in_year(yw.first);
            first_day_number -= days;
            weekday = (weekday + 53 * 7 - days) % 7;
        }

        if ((first_weekday_mode && weekday != 0) || (!first_weekday_mode && weekday >= 4))
            days = static_cast<UInt16>(day_number - (first_day_number + (7 - weekday)));
        else
            days = static_cast<UInt16>(day_number - (first_day_number - weekday));

        if (week_year_mode && days >= 52 * 7)
        {
            weekday = (weekday + calc_days_in_year(yw.first)) % 7;
            if ((!first_weekday_mode && weekday < 4) || (first_weekday_mode && weekday == 0))
            {
                ++yw.first;
                yw.second = 1;
                return yw;
            }
        }

        yw.second = static_cast<UInt8>(days / 7 + 1);
        return yw;
    }

    /// Calculate week number of WeekModeFlag::NEWYEAR_DAY mode
    /// The week number 1 is the first week in year that contains January 1,
    template <typename DateOrTime>
    [[nodiscard]] YearWeek toYearWeekOfNewyearMode(DateOrTime v, bool monday_first_mode) const
    {
        YearWeek yw(0, 0);

        const LUTIndex i = LUTIndex(v);

        /// Everything below is calculated on day indexes - the number of days since the beginning of the
        /// lookup table - and not on `LUTIndex`, whose arithmetic saturates at the ends of the table, because
        /// both ends of a week can lie outside of it: the Sunday that starts the first week of 1900 is
        /// 1899-12-31, and the Saturday that ends the week of 2299-12-31 is 2300-01-06.
        /// `toDayOfWeek` numbers the days 1 for Monday to 7 for Sunday.
        auto days_since_start_of_week = [this, monday_first_mode](LUTIndex index) -> Int64
        {
            const UInt8 day_of_week = toDayOfWeek(index);
            return monday_first_mode ? day_of_week - 1 : day_of_week % 7;
        };

        /// The day the week of the queried day starts on, and the day it ends on.
        const Int64 this_day = static_cast<Int64>(i.toUnderType()) - days_since_start_of_week(i);
        const Int64 last_day_of_week = this_day + 6;

        /// The week belongs to the year of its last day. The calendar repeats every 400 years, which is
        /// exactly the size of the lookup table, so a day past its end is looked up 400 years earlier.
        const bool crosses_end_of_lut = last_day_of_week >= days_in_400_years;
        const Int64 last_day_of_week_in_lut = crosses_end_of_lut ? last_day_of_week - days_in_400_years : last_day_of_week;
        yw.first = static_cast<UInt16>(toYear(LUTIndex(static_cast<UInt32>(last_day_of_week_in_lut))) + (crosses_end_of_lut ? 400 : 0));

        /// Week 1 is the week containing January 1 of that year, which is out of the table's range as well
        /// when the week of the queried day is.
        const LUTIndex first_january = makeLUTIndex(crosses_end_of_lut ? yw.first - 400 : yw.first, 1, 1);
        const Int64 first_day = static_cast<Int64>(first_january.toUnderType())
            + (crosses_end_of_lut ? days_in_400_years : 0)
            - days_since_start_of_week(first_january);

        yw.second = static_cast<UInt8>((this_day - first_day) / 7 + 1);
        return yw;
    }

    /// Get first day of week with week_mode, return Sunday or Monday
    template <typename DateOrTime>
    [[nodiscard]] auto toFirstDayNumOfWeek(DateOrTime v, UInt8 week_mode) const
    {
        bool monday_first_mode = week_mode & static_cast<UInt8>(WeekModeFlag::MONDAY_FIRST);
        if (monday_first_mode)
        {
            return toFirstDayNumOfWeek(v);
        }

        /// Out of LUT range the day number must be clamped before any arithmetic, otherwise the subtraction below
        /// overflows a signed day number. `% 7` maps Sunday (7) to 0, since the week starts on Sunday here.
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dayNumOfDayIndex(day_index - (dayOfWeekOfOutOfRangeDayIndex(day_index) % 7));
            }

        const auto day_of_week = toDayOfWeek(v);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return (day_of_week != 7) ? DayNum(static_cast<UInt16>(saturateMinus(v, day_of_week))) : toDayNum(v);
        else
            return (day_of_week != 7) ? ExtendedDayNum(v - day_of_week) : toDayNum(v);
    }

    /// Get last day of week with week_mode, return Saturday or Sunday
    template <typename DateOrTime>
    [[nodiscard]] auto toLastDayNumOfWeek(DateOrTime v, UInt8 week_mode) const
    {
        bool monday_first_mode = week_mode & static_cast<UInt8>(WeekModeFlag::MONDAY_FIRST);
        if (monday_first_mode)
        {
            return toLastDayNumOfWeek(v);
        }

        /// Out of LUT range the day number must be clamped before any arithmetic, otherwise `v += 6` below
        /// overflows a signed day number. `% 7` maps Sunday (7) to 0, since the week starts on Sunday here.
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 day_index = outOfRangeDayIndex(v);
                return dayNumOfDayIndex(day_index + 6 - (dayOfWeekOfOutOfRangeDayIndex(day_index) % 7));
            }

        const auto day_of_week = toDayOfWeek(v);
        v += 6;
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return (day_of_week != 7) ? DayNum(static_cast<UInt16>(saturateMinus(v, day_of_week))) : toDayNum(v);
        else
            return (day_of_week != 7) ? ExtendedDayNum(v - day_of_week) : toDayNum(v);
    }

    /// Check and change mode to effective.
    UInt8 check_week_mode(UInt8 mode) const /// NOLINT
    {
        UInt8 week_format = (mode & 7);
        if (!(week_format & static_cast<UInt8>(WeekModeFlag::MONDAY_FIRST)))
            week_format ^= static_cast<UInt8>(WeekModeFlag::FIRST_WEEKDAY);
        return week_format;
    }

    /// Check and change mode to effective.
    WeekDayMode check_week_day_mode(UInt8 mode) const /// NOLINT
    {
        return static_cast<WeekDayMode>(mode & 3);
    }

    /** Calculate weekday from d.
      * Returns 0 for monday, 1 for tuesday...
      */
    template <typename DateOrTime>
    UInt8 calc_weekday(DateOrTime v, bool sunday_first_day_of_week) const /// NOLINT
    {
        const LUTIndex i = toLUTIndex(v);
        if (!sunday_first_day_of_week)
            return toDayOfWeek(i) - 1;
        return toDayOfWeek(i + 1) - 1;
    }

    /// Calculate days in one year.
    UInt16 calc_days_in_year(Int32 year) const /// NOLINT
    {
        return ((year & 3) == 0 && (year % 100 || (year % 400 == 0 && year)) ? 366 : 365);
    }

    /// Number of month from some fixed moment in the past (year * 12 + month)
    template <typename DateOrTime>
    [[nodiscard]] Int32 toRelativeMonthNum(DateOrTime v) const
    {
        const Values values = getValues(v);
        return values.year * 12 + values.month;
    }

    template <typename DateOrTime>
    [[nodiscard]] Int32 toMonthNumSinceEpoch(DateOrTime v) const
    {
        const Values values = getValues(v);
        return (values.year - 1970) * 12 + values.month - 1;
    }

    template <typename DateOrTime>
    [[nodiscard]] Int32 toRelativeQuarterNum(DateOrTime v) const
    {
        const Values values = getValues(v);
        return values.year * 4 + (values.month - 1) / 3;
    }

    /// We count all hour-length intervals, unrelated to offset changes.
    /// `NO_SANITIZE_UNDEFINED` because the addition can overflow `Time` for out-of-range arguments
    /// (e.g. a `DateTime64` close to the limits of `Int64`); the wrapped-around result is meaningless
    /// but harmless, like for the `add*` functions below.
    [[nodiscard]] NO_SANITIZE_UNDEFINED ALWAYS_INLINE Time toRelativeHourNum(Time t) const
    {
        if (t >= 0 && offset_is_whole_number_of_hours_during_epoch)
            return t / 3600;

        /// Assume that if offset was fractional, then the fraction is the same as at the beginning of epoch.
        /// NOTE This assumption is false for "Pacific/Pitcairn" and "Pacific/Kiritimati" time zones.
        /// Sum in UInt64 to avoid signed overflow UB on extreme t; non-negative for any representable time, so the result is unchanged.
        return static_cast<Time>(static_cast<UInt64>(t) + DATE_LUT_ADD + 86400 - offset_at_start_of_epoch) / 3600 - (DATE_LUT_ADD / 3600);
    }

    template <typename DateOrTime>
    [[nodiscard]] ALWAYS_INLINE Time toRelativeHourNum(DateOrTime v) const
    {
        return toRelativeHourNum(getValues(v).date);
    }

    /// The same formula is used for positive time (after Unix epoch) and negative time (before Unix epoch).
    /// It's needed for correct work of dateDiff function.
    [[nodiscard]] NO_SANITIZE_UNDEFINED Time toStableRelativeHourNum(Time t) const
    {
        /// Sum in UInt64 to avoid signed overflow UB on extreme t; non-negative for any representable time, so the result is unchanged.
        return static_cast<Time>(static_cast<UInt64>(t) + DATE_LUT_ADD + 86400 - offset_at_start_of_epoch) / 3600 - (DATE_LUT_ADD / 3600);
    }

    template <typename DateOrTime>
    [[nodiscard]] Time toStableRelativeHourNum(DateOrTime v) const
    {
        return toStableRelativeHourNum(getValues(v).date);
    }

    NO_SANITIZE_UNDEFINED Time toRelativeMinuteNum(Time t) const /// NOLINT
    {
        /// Sum in UInt64 to avoid signed overflow UB on extreme t; non-negative for any representable time, so the result is unchanged.
        return static_cast<Time>(static_cast<UInt64>(t) + DATE_LUT_ADD) / 60 - (DATE_LUT_ADD / 60);
    }

    template <typename DateOrTime>
    [[nodiscard]] Time toRelativeMinuteNum(DateOrTime v) const
    {
        return toRelativeMinuteNum(getValues(v).date);
    }

    template <typename DateOrTime>
    [[nodiscard]] auto toStartOfYearInterval(DateOrTime v, UInt64 years) const
    {
        if (years == 1)
            return toFirstDayNumOfYear(v);

        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(v)))
            {
                const Int64 rounded_year = static_cast<Int64>(outOfRangeValues(v).year) / static_cast<Int64>(years) * static_cast<Int64>(years);
                return makeDayNumOutOfRange(rounded_year, 1, 1);
            }

        const LUTIndex i = toLUTIndex(v);

        UInt16 year = static_cast<UInt16>(static_cast<UInt64>(lut[i].year) / years * years);

        /// For example, rounding down 1925 to 100 years will be 1900, but it's less than min supported year.
        if (unlikely(year < DATE_LUT_MIN_YEAR))
            year = DATE_LUT_MIN_YEAR;

        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
            return toDayNum(LUTIndexWithSaturation(years_lut[year - DATE_LUT_MIN_YEAR]));
        else
            return toDayNum(years_lut[year - DATE_LUT_MIN_YEAR]);
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] auto toStartOfQuarterInterval(Date d, UInt64 quarters) const
    {
        if (quarters == 1)
            return toFirstDayNumOfQuarter(d);
        /// `quarters` is only validated to be positive, so `quarters * 3` can wrap in UInt64 and turn a huge
        /// interval count into a small month count that rounds to the wrong boundary. Saturate the product so
        /// toStartOfMonthInterval still sees an extreme (out-of-Int64-range) month count and rounds it down.
        UInt64 months = 0;
        if (unlikely(__builtin_mul_overflow(quarters, static_cast<UInt64>(3), &months)))
            months = std::numeric_limits<UInt64>::max();
        return toStartOfMonthInterval(d, months);
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] auto toStartOfMonthInterval(Date d, UInt64 months) const
    {
        if (months == 1)
            return toFirstDayNumOfMonth(d);

        if constexpr (std::is_same_v<Date, ExtendedDayNum>)
            if (unlikely(isOutOfLUTRange(d)))
            {
                /// Number of months since DATE_LUT_MIN_YEAR-01, rounded down to a multiple of `months`.
                const Values values = outOfRangeValues(d);
                const Int64 rel = (static_cast<Int64>(values.year) - DATE_LUT_MIN_YEAR) * 12 + (values.month - 1);
                /// `months` is only validated to be positive, so it may exceed the Int64 range; saturate to
                /// keep the divisor positive. roundDownToMultiple then rounds down without the `-rel + div`
                /// overflow that a hand-rolled ceiling division has for an extreme interval count.
                const Int64 div = months > static_cast<UInt64>(std::numeric_limits<Int64>::max())
                    ? std::numeric_limits<Int64>::max() : static_cast<Int64>(months);
                const Int64 rounded = roundDownToMultiple(rel, div);
                const Int64 absolute_month = static_cast<Int64>(DATE_LUT_MIN_YEAR) * 12 + rounded;
                /// Floor-divide so the month stays in [1, 12] for a negative absolute month (the year is saturated
                /// in makeDayNumOutOfRange); a plain `% 12` would be negative and wrap when cast to UInt8.
                const Int64 abs_year = absolute_month >= 0 ? absolute_month / 12 : -((-absolute_month + 11) / 12);
                const Int64 abs_month = absolute_month - abs_year * 12;
                return makeDayNumOutOfRange(abs_year, static_cast<UInt8>(abs_month) + 1, 1);
            }

        const Values & values = lut[toLUTIndex(d)];
        UInt32 month_total_index = (values.year - DATE_LUT_MIN_YEAR) * 12 + values.month - 1;
        if constexpr (std::is_same_v<Date, DayNum>)
            return toDayNum(LUTIndexWithSaturation(years_months_lut[month_total_index / months * months]));
        else
            return toDayNum(years_months_lut[month_total_index / months * months]);
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] auto toStartOfWeekInterval(Date d, UInt64 weeks) const
    {
        if (weeks == 1)
            return toFirstDayNumOfWeek(d);
        /// `weeks` is only validated to be positive, so `weeks * 7` can wrap; saturate to a positive Int64
        /// divisor. The rounding result for such a meaningless interval count is discarded anyway.
        UInt64 product = 0;
        if (unlikely(__builtin_mul_overflow(weeks, static_cast<UInt64>(7), &product)
                     || product > static_cast<UInt64>(std::numeric_limits<Int64>::max())))
            product = static_cast<UInt64>(std::numeric_limits<Int64>::max());
        // January 1st 1970 was Thursday so we need this 4-days offset to make weeks start on Monday.
        // Floor towards -inf so a pre-epoch day rounds to the start of its interval, not forward in time.
        // roundDownToMultiple avoids the `shifted + 1 - idays` overflow for an extreme `weeks` interval count.
        const Int64 idays = static_cast<Int64>(product);
        const Int64 shifted = static_cast<Int64>(d.toUnderType()) - 4;
        const Int64 day = 4 + roundDownToMultiple(shifted, idays);
        // Clamp the reconstructed day number back into the representable range. For an extreme `weeks` count
        // the floored boundary is far below any representable day, so it must saturate to the earliest one
        // (not wrap through the narrow cast, which would round forward past the start of the interval).
        // Week boundaries lie on the `4 + 7 * n` (Monday) lattice, so both clamp bounds must themselves be
        // representable start-of-week days, not the raw minimum/maximum day number (0000-01-01 is a Saturday
        // and 9999-12-31 is a Friday). Snap the minimum up to the first Monday >= the minimum representable
        // day and the maximum down to the last Monday <= the maximum representable day. Otherwise an
        // out-of-range input (e.g. a Date32 pushed past the range by arithmetic) would return a boundary off
        // the lattice, breaking the function's own invariant and disagreeing with toFirstDayNumOfWeek.
        if constexpr (std::is_same_v<Date, DayNum>)
            return DayNum(static_cast<UInt16>(std::clamp<Int64>(day, 0, DATE_LUT_MAX_DAY_NUM)));
        else
        {
            const Int64 min_daynum = min_representable_day_index - static_cast<Int64>(daynum_offset_epoch);
            const Int64 max_daynum = max_representable_day_index - static_cast<Int64>(daynum_offset_epoch);
            const Int64 lattice_min = min_daynum + ((4 - min_daynum) % 7 + 7) % 7;
            const Int64 lattice_max = max_daynum - ((max_daynum - 4) % 7 + 7) % 7;
            return ExtendedDayNum(static_cast<Int32>(std::clamp(day, lattice_min, lattice_max)));
        }
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] Time toStartOfDayInterval(Date d, UInt64 days) const
    {
        if (days == 1)
            return toDate(d);

        /// `days` is only validated to be positive, so it may exceed the Int64 range; saturate to keep the
        /// divisor positive. The rounding result for such a meaningless interval count is discarded anyway.
        const Int64 idays = days > static_cast<UInt64>(std::numeric_limits<Int64>::max())
            ? std::numeric_limits<Int64>::max() : static_cast<Int64>(days);

        if constexpr (std::is_same_v<Date, ExtendedDayNum>)
            if (unlikely(isOutOfLUTRange(d)))
            {
                /// Floor division towards -inf: truncating division would round a pre-epoch day number
                /// towards zero, i.e. forward in time, past the start of the interval.
                /// roundDownToMultiple avoids the `day_num + 1 - idays` overflow for an extreme `days` interval count.
                const Int64 day_num = static_cast<Int64>(d.toUnderType());
                const Int64 rounded_day_num = roundDownToMultiple(day_num, idays);
                return dateOfDayIndex(rounded_day_num + daynum_offset_epoch);
            }

        // Floor towards -inf so a pre-epoch in-range day rounds to the start of its interval, not forward in
        // time. Truncating division (`d / idays * idays`) would round a negative day number towards zero.
        // Clamp the reconstructed index into the representable range so an extreme `days` count saturates to
        // the earliest boundary instead of wrapping through the narrow cast.
        const Int64 rounded_day_num = roundDownToMultiple(static_cast<Int64>(d.toUnderType()), idays);
        const Int64 min_daynum = min_representable_day_index - static_cast<Int64>(daynum_offset_epoch);
        const Int64 max_daynum = max_representable_day_index - static_cast<Int64>(daynum_offset_epoch);
        const auto index = ExtendedDayNum(static_cast<Int32>(std::clamp(rounded_day_num, min_daynum, max_daynum)));
        if constexpr (std::is_same_v<Date, DayNum>)
            return saturated(lut[toLUTIndex(index)].date);
        else
            return lut[toLUTIndex(index)].date;
    }

    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfHourInterval(DateOrTime t, UInt64 hours) const
    {
        if (hours == 1)
            return toStartOfHour(t);

        /** We will round the hour number since the midnight.
          * It may split the day into non-equal intervals.
          * For example, if we will round to 11-hour interval,
          * the day will be split to the intervals 00:00:00..10:59:59, 11:00:00..21:59:59, 22:00:00..23:59:59.
          * In case of daylight saving time or other transitions,
          * the intervals can be shortened or prolonged to the amount of transition.
          */

        /// `hours` is only validated to be positive by the caller, so an extreme interval count can make
        /// `hours * 3600` wrap. When it wraps to exactly zero (e.g. `toIntervalHour(4611686018427387904)`),
        /// the division by `seconds` below would be undefined behaviour. Saturate the divisor instead; the
        /// rounding result for such meaningless interval counts is discarded anyway.
        UInt64 seconds = 0;
        if (unlikely(__builtin_mul_overflow(hours, static_cast<UInt64>(3600), &seconds)))
            seconds = std::numeric_limits<UInt64>::max();

        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(t)))
            {
                /// In the out-of-range years we ignore the (extrapolated) intra-day offset changes.
                const Values values = outOfRangeValues(t);
                const Time time = (static_cast<Time>(t) - values.date) / static_cast<Time>(seconds) * static_cast<Time>(seconds);
                return static_cast<DateOrTime>(values.date + time);
            }

        const LUTIndex index = findIndexInRange(t);
        const Values & values = lut[index];

        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
        {
            /// Align to new hour numbers before rounding.
            time += values.amount_of_offset_change();
            time = time / seconds * seconds;

            /// Should subtract the shift back but only if rounded time is not before shift.
            if (time >= values.time_at_offset_change())
            {
                time -= values.amount_of_offset_change();

                /// With cutoff at the time of the shift. Otherwise we may end up with something like 23:00 previous day.
                time = std::max<Time>(time, values.time_at_offset_change());
            }
        }
        else
        {
            time = time / seconds * seconds;
        }

        Time res = addSaturating(values.date, time);
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
        {
            if (unlikely(res < 0))
                return 0;
            return static_cast<DateOrTime>(res);
        }
        else
            return res;
    }

    /// The rounding divisor of a `minutes`-long interval, in seconds. An extreme interval count (e.g.
    /// `INTERVAL 4611686018427387904 MINUTE`) wraps `60 * minutes` to exactly zero, which would then divide
    /// by zero; saturate instead - the result for such meaningless interval counts is discarded anyway.
    static Int64 minuteIntervalDivisor(UInt64 minutes)
    {
        UInt64 product = 0;
        if (unlikely(__builtin_mul_overflow(minutes, static_cast<UInt64>(60), &product)
                     || product > static_cast<UInt64>(std::numeric_limits<Int64>::max())))
            product = static_cast<UInt64>(std::numeric_limits<Int64>::max());
        return static_cast<Int64>(product);
    }

    /// `divisor` in seconds if the corresponding `toStartOf*Interval` method equals
    /// `roundDownToMultiple(t, divisor)` from the epoch onward in this time zone. `valid_before_epoch` says
    /// whether it also holds below the epoch: the historical offset of a zone such as `Europe/Amsterdam`
    /// (+00:19:32 until 1937) or `Asia/Kolkata` (+05:21:10 until 1906) has a sub-minute component, and the
    /// modular result would land on a UTC-aligned boundary there. A zone whose whole lookup table has whole
    /// minutes (or hours) - UTC and most zones - answers `true` and keeps the fast path for every row.
    struct ModularDivisor
    {
        Int64 divisor;
        bool valid_before_epoch;
    };

    /// The divisor if the fast path applies in this time zone at all, nothing if the method needs the LUT for
    /// every value. Must mirror the dispatch of the corresponding methods. Callers must keep `t` outside the
    /// LUT range, and a negative `t` unless `valid_before_epoch`, on the generic path.
    [[nodiscard]] std::optional<ModularDivisor> minuteIntervalModularDivisor(UInt64 minutes) const
    {
        if (!offset_is_whole_number_of_minutes_during_epoch)
            return std::nullopt;

        const Int64 divisor = minuteIntervalDivisor(minutes);

        /// Before the epoch the dedicated functions (`toStartOfFifteenMinutes` and the like) round relative to the
        /// local midnight, which equals the modular result only if every offset in the LUT range is a multiple of
        /// the divisor. Whole minutes are enough for a one-minute divisor; for a longer one that divides an hour,
        /// whole hours are. An interval that does not divide an hour has no such function and keeps the fixed grid
        /// counted from the epoch, as it does after the epoch, so it only needs whole minutes.
        const bool valid_before_epoch = (divisor == 60 || 3600 % divisor != 0)
            ? offset_is_whole_number_of_minutes_in_lut_range
            : offset_is_whole_number_of_hours_in_lut_range;

        return ModularDivisor{divisor, valid_before_epoch};
    }

    [[nodiscard]] std::optional<ModularDivisor> secondIntervalModularDivisor(UInt64 seconds) const
    {
        if (seconds == 1)
            return ModularDivisor{Int64(1), true};
        if (seconds % 60 == 0)
            return minuteIntervalModularDivisor(seconds / 60);
        if (offset_is_whole_number_of_hours_during_epoch)
            return ModularDivisor{static_cast<Int64>(seconds), offset_is_whole_number_of_hours_in_lut_range};
        return std::nullopt;
    }

    [[nodiscard]] std::optional<ModularDivisor> hourIntervalModularDivisor(UInt64 hours) const
    {
        /// Multi-hour intervals are aligned to the start of the day, not to the epoch, so in general they
        /// cannot be computed by modular arithmetic (the alignment differs on days with an offset change).
        if (hours == 1 && offset_is_whole_number_of_hours_during_epoch)
            return ModularDivisor{Int64(3600), offset_is_whole_number_of_hours_in_lut_range};
        return std::nullopt;
    }

    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfMinuteInterval(DateOrTime t, UInt64 minutes) const
    {
        Int64 divisor = minuteIntervalDivisor(minutes);

        /// Checked before the fast path below: historical (pre-1900) offsets can have a sub-minute component,
        /// so for out-of-range values the fast path would round to a UTC boundary instead of the local one.
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
            if (unlikely(isOutOfLUTRange(t)))
            {
                const Time date = outOfRangeValues(t).date;
                return static_cast<DateOrTime>(date + (static_cast<Time>(t) - date) / divisor * divisor);
            }

        /// From the epoch onward only, for the same reason as in `roundDown` above.
        if (static_cast<Time>(t) >= 0 && offset_is_whole_number_of_minutes_during_epoch) [[likely]]
            return roundDownToMultiple(t, divisor);

        const Time date = find(t).date;
        Time res = date + (t - date) / divisor * divisor;
        if constexpr (std::is_unsigned_v<DateOrTime> || std::is_same_v<DateOrTime, DayNum>)
        {
            if (unlikely(res < 0))
                return 0;
            return static_cast<UInt32>(res);
        }
        else
            return res;
    }

    template <typename DateOrTime>
    [[nodiscard]] DateOrTime toStartOfSecondInterval(DateOrTime t, UInt64 seconds) const
    {
        if (seconds == 1)
            return t;
        if (seconds % 60 == 0)
            return toStartOfMinuteInterval(t, seconds / 60);

        return static_cast<DateOrTime>(roundDown(t, seconds));
    }

    [[nodiscard]] LUTIndex makeLUTIndex(Int16 year, UInt8 month, UInt8 day_of_month) const
    {
        if (unlikely(year < DATE_LUT_MIN_YEAR || month < 1 || month > 12 || day_of_month < 1 || day_of_month > 31))
            return LUTIndex(0);

        if (unlikely(year > DATE_LUT_MAX_YEAR))
            return LUTIndex(DATE_LUT_SIZE - 1);

        auto year_lut_index = (year - DATE_LUT_MIN_YEAR) * 12 + month - 1;
        UInt32 index = years_months_lut[year_lut_index].toUnderType() + day_of_month - 1;
        /// When date is out of range, default value is DATE_LUT_SIZE - 1 (2299-12-31)
        return LUTIndex{std::min(index, static_cast<UInt32>(DATE_LUT_SIZE - 1))};
    }

    [[nodiscard]] std::optional<LUTIndex> tryToMakeLUTIndex(Int16 year, UInt8 month, UInt8 day_of_month) const
    {
        if (unlikely(year < DATE_LUT_MIN_YEAR || year > DATE_LUT_MAX_YEAR || month < 1 || month > 12 || day_of_month < 1 || day_of_month > 31))
            return std::nullopt;

        auto year_lut_index = (year - DATE_LUT_MIN_YEAR) * 12 + month - 1;
        UInt32 index = years_months_lut[year_lut_index].toUnderType() + day_of_month - 1;

        if (index >= DATE_LUT_SIZE)
            return std::nullopt;

        return LUTIndex(index);
    }

    /// Create DayNum from year, month, day of month.
    [[nodiscard]] ExtendedDayNum makeDayNum(Int16 year, UInt8 month, UInt8 day_of_month, Int32 default_error_day_num = 0) const
    {
        if (unlikely(isMakeDateOutOfRange(year, month, day_of_month)))
            return makeDayNumOutOfRange(year, month, day_of_month);

        if (unlikely(year < DATE_LUT_MIN_YEAR || month < 1 || month > 12 || day_of_month < 1 || day_of_month > 31))
            return ExtendedDayNum(default_error_day_num);

        return toDayNum(makeLUTIndex(year, month, day_of_month));
    }

    [[nodiscard]] std::optional<ExtendedDayNum> tryToMakeDayNum(Int16 year, UInt8 month, UInt8 day_of_month) const
    {
        if (unlikely(isMakeDateOutOfRange(year, month, day_of_month)))
            return makeDayNumOutOfRange(year, month, day_of_month);

        if (unlikely(year < DATE_LUT_MIN_YEAR || month < 1 || month > 12 || day_of_month < 1 || day_of_month > 31))
            return std::nullopt;

        auto index = tryToMakeLUTIndex(year, month, day_of_month);
        if (!index)
            return std::nullopt;

        return toDayNum(*index);
    }

    [[nodiscard]] Time makeDate(Int16 year, UInt8 month, UInt8 day_of_month) const
    {
        return lut[makeLUTIndex(year, month, day_of_month)].date;
    }

    /// Whether the given year/month/day fall outside of the lookup table but still form a valid calendar date.
    static bool isMakeDateOutOfRange(Int16 year, UInt8 month, UInt8 day_of_month)
    {
        return (year < DATE_LUT_MIN_YEAR || year > DATE_LUT_MAX_YEAR)
            && month >= 1 && month <= 12 && day_of_month >= 1 && day_of_month <= 31;
    }

    /** Does not accept daylight saving time as argument: in case of ambiguity, it choose greater timestamp.
      */
    [[nodiscard]] Time makeDateTime(Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second) const
    {
        if (unlikely(isMakeDateOutOfRange(year, month, day_of_month)))
            return makeDateTimeOutOfRange(year, month, day_of_month, hour, minute, second);

        size_t index = makeLUTIndex(year, month, day_of_month);
        Time time_offset = hour * 3600 + minute * 60 + second;

        if (time_offset >= lut[index].time_at_offset_change())
            time_offset -= lut[index].amount_of_offset_change();

        return lut[index].date + time_offset;
    }

    [[nodiscard]] std::optional<Time> tryToMakeDateTime(Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second) const
    {
        if (unlikely(isMakeDateOutOfRange(year, month, day_of_month)))
            return makeDateTimeOutOfRange(year, month, day_of_month, hour, minute, second);

        auto index = tryToMakeLUTIndex(year, month, day_of_month);
        if (!index)
            return std::nullopt;

        Time time_offset = hour * 3600 + minute * 60 + second;

        if (time_offset >= lut[*index].time_at_offset_change())
            time_offset -= lut[*index].amount_of_offset_change();

        return lut[*index].date + time_offset;
    }

    [[nodiscard]] Time makeTime(int64_t hour, UInt8 minute, UInt8 second) const
    {
        Time time_offset = hour * 3600 + minute * 60 + second;

        if (time_offset >= lut[1].time_at_offset_change())
            time_offset -= lut[0].amount_of_offset_change();

        return time_offset;
    }

    /// Returns the Values of the day the argument belongs to. Returns by value so the out-of-range escape path
    /// (which computes the Values with cctz) can be used; for in-range values the copy is elided by the optimizer.
    template <typename DateOrTime>
    [[nodiscard]] Values getValues(DateOrTime v) const
    {
        if constexpr (may_be_out_of_lut_range<DateOrTime>)
        {
            if (unlikely(isOutOfLUTRange(v)))
                return outOfRangeValues(v);
            /// Already gated: skip the redundant bound clamp that findIndex would repeat.
            if constexpr (std::is_same_v<DateOrTime, Time>)
                return lut[findIndexInRange(v)];
        }
        return lut[toLUTIndex(v)];
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt32 toNumYYYYMM(DateOrTime v) const
    {
        const Values & values = getValues(v);
        return values.year * 100 + values.month;
    }

    template <typename DateOrTime>
    [[nodiscard]] UInt32 toNumYYYYMMDD(DateOrTime v) const
    {
        const Values & values = getValues(v);
        return values.year * 10000 + values.month * 100 + values.day_of_month;
    }

    Time YYYYMMDDToDate(UInt32 num) const /// NOLINT
    {
        return makeDate(static_cast<Int16>(num / 10000), static_cast<UInt8>(num / 100 % 100), static_cast<UInt8>(num % 100));
    }

    ExtendedDayNum YYYYMMDDToDayNum(UInt32 num) const /// NOLINT
    {
        return makeDayNum(static_cast<Int16>(num / 10000), static_cast<UInt8>(num / 100 % 100), static_cast<UInt8>(num % 100));
    }


    struct DateComponents
    {
        uint16_t year;
        uint8_t month;
        uint8_t day;
    };

    struct TimeComponents
    {
        bool is_negative = false;
        uint64_t hour{};
        uint8_t minute{};
        uint8_t second{};
    };

    struct DateTimeComponents
    {
        DateComponents date{};
        TimeComponents time;
    };

private:
    /// Escape paths implemented with cctz (defined in DateLUTImpl.cpp). All of them are only reached for
    /// values outside of [DATE_LUT_MIN_YEAR, DATE_LUT_MAX_YEAR] and are guarded by `unlikely` at the call sites.
    [[nodiscard]] Int64 findDayIndexOutOfRange(Time t) const;
    [[nodiscard]] Values valuesForOutOfRangeDayIndex(Int64 day_index) const;
    [[nodiscard]] DateTimeComponents toDateTimeComponentsOutOfRange(Time t) const;
    [[nodiscard]] Time toTimeOutOfRange(Time t) const;
    [[nodiscard]] Time timezoneOffsetOutOfRange(Time t) const;
    [[nodiscard]] Time timezoneOffsetAtLocalTimeOutOfRange(Time t) const;
    [[nodiscard]] Time toStartOfHourOutOfRange(Time t) const;
    [[nodiscard]] Time addDaysOutOfRange(Time t, Int64 delta) const;
    [[nodiscard]] Time addMonthsOutOfRange(Time t, Int64 delta) const;
    [[nodiscard]] Time addYearsOutOfRange(Time t, Int64 delta) const;
    [[nodiscard]] ExtendedDayNum addMonthsOutOfRange(ExtendedDayNum d, Int64 delta) const;
    [[nodiscard]] ExtendedDayNum addYearsOutOfRange(ExtendedDayNum d, Int64 delta) const;
    [[nodiscard]] Time makeDateOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month) const;
    [[nodiscard]] Time makeDateTimeOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second) const;
    [[nodiscard]] ExtendedDayNum makeDayNumOutOfRange(Int64 year, UInt8 month, UInt8 day_of_month) const;

public:
    [[nodiscard]] DateComponents toDateComponents(Time t) const
    {
        const Values & values = getValues(t);
        return { .year = values.year, .month = values.month, .day = values.day_of_month };
    }

    [[nodiscard]] DateTimeComponents toDateTimeComponents(Time t) const
    {
        if (unlikely(isOutOfLUTRange(t)))
            return toDateTimeComponentsOutOfRange(t);

        const LUTIndex index = findIndexInRange(t);
        const Values & values = lut[index];

        DateTimeComponents res;

        res.date.year = values.year;
        res.date.month = values.month;
        res.date.day = values.day_of_month;

        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
            time += values.amount_of_offset_change();

        if (unlikely(time < 0))
        {
            res.time.second = 0;
            res.time.minute = 0;
            res.time.hour = 0;
        }
        else
        {
            const HoursMinutesSeconds hms = toHoursMinutesSeconds(static_cast<UInt32>(time));
            res.time.second = hms.second;
            res.time.minute = hms.minute;
            res.time.hour = hms.hour;
        }

        /// In case time was changed backwards at the start of next day, we will repeat the hour 23.
        if (unlikely(res.time.hour > 23))
            res.time.hour = 23;

        return res;
    }

    [[nodiscard]] TimeComponents toTimeComponents(Time t) const
    {
        constexpr Time max_time = 1000 * 3600 - 1;

        TimeComponents res;
        res.is_negative = t < 0;

        t = std::clamp(t, -max_time, max_time);
        if (res.is_negative)
            t = -t;

        const HoursMinutesSeconds hms = toHoursMinutesSeconds(static_cast<UInt32>(t));
        res.hour = hms.hour;
        res.minute = hms.minute;
        res.second = hms.second;
        return res;
    }

    template <typename DateOrTime>
    [[nodiscard]] DateTimeComponents toDateTimeComponents(DateOrTime v) const
    {
        return toDateTimeComponents(getValues(v).date);
    }

    [[nodiscard]] UInt64 toNumYYYYMMDDhhmmss(Time t) const
    {
        DateTimeComponents components = toDateTimeComponents(t);

        return
              components.time.second
            + components.time.minute * 100
            + components.time.hour * 10000
            + UInt64(components.date.day) * 1000000
            + UInt64(components.date.month) * 100000000
            + UInt64(components.date.year) * 10000000000;
    }

    Time YYYYMMDDhhmmssToTime(UInt64 num) const /// NOLINT
    {
        return makeDateTime(
            static_cast<Int16>(num / 10000000000),
            num / 100000000 % 100,
            num / 1000000 % 100,
            num / 10000 % 100,
            num / 100 % 100,
            num % 100);
    }

    /// Adding calendar intervals.
    /// Implementation specific behaviour when delta is too big.

    template <typename DateTime>
    requires std::is_same_v<DateTime, UInt32> || std::is_same_v<DateTime, Int64> || std::is_same_v<DateTime, time_t>
    [[nodiscard]] NO_SANITIZE_UNDEFINED Time addDays(DateTime t, Int64 delta) const
    {
        /// The wall-clock round trip below maps an instant in a repeated hour to the hour's first occurrence.
        if (delta == 0)
            return t;

        /// A `DateTime` (`UInt32`) cannot denote a value outside the lookup table, so only the wide
        /// timestamp types take the escape path.
        if constexpr (!std::is_same_v<DateTime, UInt32>)
            if (unlikely(isOutOfLUTRange(static_cast<Time>(t))))
                return addDaysOutOfRange(t, delta);

        const LUTIndex index = findIndexInRange(t);

        /// If the destination day falls outside of the lookup table, recompute everything with cctz.
        /// Compare delta against the valid window so the bound check itself cannot overflow for huge delta.
        const Int64 index_value = static_cast<Int64>(index.toUnderType());
        if (unlikely(delta < -index_value || delta >= static_cast<Int64>(DATE_LUT_SIZE) - index_value))
            return addDaysOutOfRange(t, delta);

        const Values & values = lut[index];

        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
            time += values.amount_of_offset_change();

        const LUTIndex new_index = index + delta;

        if (time >= lut[new_index].time_at_offset_change())
            time -= lut[new_index].amount_of_offset_change();

        return lut[new_index].date + time;
    }

    [[nodiscard]] NO_SANITIZE_UNDEFINED Time addWeeks(Time t, Int64 delta) const
    {
        /// Compute delta * 7 in the UInt64 domain so it wraps by construction. FillingRow::doLongJump
        /// (WITH FILL) passes deltas from the whole Int64 range and relies on the wraparound; a signed
        /// multiply is UB on overflow even under NO_SANITIZE_UNDEFINED. Bit-identical two's complement.
        return addDays(t, static_cast<Int64>(static_cast<UInt64>(delta) * 7ULL));
    }

    [[nodiscard]] UInt8 saturateDayOfMonth(Int16 year, UInt8 month, UInt8 day_of_month) const
    {
        if (day_of_month <= 28) [[likely]]
            return day_of_month;

        UInt8 days_in_month = daysInMonth(year, month);

        return std::min(day_of_month, days_in_month);
    }

    template <typename DateOrTime>
    [[nodiscard]] LUTIndex NO_SANITIZE_UNDEFINED addMonthsIndex(DateOrTime v, Int64 delta) const
    {
        const Values & values = lut[toLUTIndex(v)];

        /// Clamp delta to a window wide enough to reach any representable calendar month but narrow enough
        /// that values.month + delta cannot overflow Int64. WITH FILL passes deltas from the whole Int64
        /// range and a plain values.month + delta would be UB on overflow; the calendar saturates far
        /// inside this window anyway, so clamping does not change any representable result.
        static constexpr Int64 max_month_delta = 12 * (DATE_LUT_MAX_REPRESENTABLE_YEAR + 1);
        Int64 month = values.month + std::clamp<Int64>(delta, -max_month_delta, max_month_delta);

        if (month > 0)
        {
            auto year = values.year + (month - 1) / 12;
            month = ((month - 1) % 12) + 1;
            auto day_of_month = saturateDayOfMonth(static_cast<Int16>(year), static_cast<UInt8>(month), values.day_of_month);

            return makeLUTIndex(static_cast<Int16>(year), static_cast<UInt8>(month), day_of_month);
        }

        auto year = values.year - (12 - month) / 12;
        month = 12 - (-month % 12);
        auto day_of_month = saturateDayOfMonth(static_cast<Int16>(year), static_cast<UInt8>(month), values.day_of_month);

        return makeLUTIndex(static_cast<Int16>(year), static_cast<UInt8>(month), day_of_month);
    }

    /// If resulting month has less days than source month, then saturation can happen.
    /// Example: 31 Aug + 1 month = 30 Sep.
    template <typename DateTime>
    requires std::is_same_v<DateTime, UInt32> || std::is_same_v<DateTime, Int64> || std::is_same_v<DateTime, time_t>
    [[nodiscard]] Time NO_SANITIZE_UNDEFINED addMonths(DateTime t, Int64 delta) const
    {
        /// See addDays.
        if (delta == 0)
            return t;

        /// DateTime (UInt32) cannot represent values outside of the lookup table, so only DateTime64 takes the escape path.
        if constexpr (!std::is_same_v<DateTime, UInt32>)
            if (unlikely(isOutOfLUTRange(static_cast<Time>(t))))
                return addMonthsOutOfRange(t, delta);

        const LUTIndex index = findIndexInRange(t);
        const Values & values = lut[index];

        if constexpr (!std::is_same_v<DateTime, UInt32>)
        {
            /// If the destination month falls outside of the lookup table, recompute everything with cctz.
            /// Compare delta against the valid window so the bound check itself cannot overflow for huge delta.
            const Int64 base_month_index = static_cast<Int64>(values.year) * 12 + (values.month - 1);
            if (unlikely(delta < static_cast<Int64>(DATE_LUT_MIN_YEAR) * 12 - base_month_index
                      || delta > static_cast<Int64>(DATE_LUT_MAX_YEAR) * 12 + 11 - base_month_index))
                return addMonthsOutOfRange(t, delta);
        }

        const auto result_day = addMonthsIndex(t, delta);

        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
            time += values.amount_of_offset_change();

        if (time >= lut[result_day].time_at_offset_change())
            time -= lut[result_day].amount_of_offset_change();

        auto res = lut[result_day].date + time;
        if constexpr (std::is_same_v<DateTime, UInt32>)
        {
            /// Common compiler should generate branchless code for this saturation operation.
            return res <= 0 ? 0 : res;
        }
        else
            return res;
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] auto NO_SANITIZE_UNDEFINED addMonths(Date d, Int64 delta) const
    {
        if constexpr (std::is_same_v<Date, DayNum>)
            return toDayNum(LUTIndexWithSaturation(addMonthsIndex(d, delta)));
        else
        {
            if (unlikely(isOutOfLUTRange(d)))
                return addMonthsOutOfRange(d, delta);

            const Values & values = lut[toLUTIndex(d)];
            /// Compare delta against the valid window so the bound check itself cannot overflow for huge delta.
            const Int64 base_month_index = static_cast<Int64>(values.year) * 12 + (values.month - 1);
            if (unlikely(delta < static_cast<Int64>(DATE_LUT_MIN_YEAR) * 12 - base_month_index
                      || delta > static_cast<Int64>(DATE_LUT_MAX_YEAR) * 12 + 11 - base_month_index))
                return addMonthsOutOfRange(d, delta);

            return toDayNum(addMonthsIndex(d, delta));
        }
    }

    template <typename DateOrTime>
    [[nodiscard]] auto NO_SANITIZE_UNDEFINED addQuarters(DateOrTime d, Int64 delta) const
    {
        /// UInt64 domain for defined wraparound (see addWeeks); addMonths itself has no further multiply.
        return addMonths(d, static_cast<Int64>(static_cast<UInt64>(delta) * 3ULL));
    }

    template <typename DateOrTime>
    [[nodiscard]] LUTIndex NO_SANITIZE_UNDEFINED addYearsIndex(DateOrTime v, Int64 delta) const
    {
        const Values & values = lut[toLUTIndex(v)];

        /// Clamp delta to a window wide enough to reach any representable year but narrow enough that
        /// values.year + delta stays within Int16 (makeLUTIndex saturates out-of-range years). WITH FILL
        /// passes deltas from the whole Int64 range and the UInt32 (DateTime) / DayNum (Date) carriers
        /// reach here without a window check; the previous static_cast<Int16>(delta) narrowed e.g. 32768
        /// to -32768 and ran the calendar backward. The calendar saturates far inside this window anyway,
        /// so clamping does not change any representable result.
        static constexpr Int64 max_year_delta = DATE_LUT_MAX_REPRESENTABLE_YEAR + 1;
        Int64 year = values.year + std::clamp<Int64>(delta, -max_year_delta, max_year_delta);
        auto month = values.month;
        auto day_of_month = values.day_of_month;

        /// Saturation to 28 Feb can happen.
        if (unlikely(day_of_month == 29 && month == 2))
            day_of_month = saturateDayOfMonth(static_cast<Int16>(year), month, day_of_month);

        return makeLUTIndex(static_cast<Int16>(year), month, day_of_month);
    }

    /// Saturation can occur if 29 Feb is mapped to non-leap year.
    template <typename DateTime>
    requires std::is_same_v<DateTime, UInt32> || std::is_same_v<DateTime, Int64> || std::is_same_v<DateTime, time_t>
    [[nodiscard]] Time addYears(DateTime t, Int64 delta) const
    {
        /// See addDays.
        if (delta == 0)
            return t;

        /// DateTime (UInt32) cannot represent values outside of the lookup table, so only DateTime64 takes the escape path.
        if constexpr (!std::is_same_v<DateTime, UInt32>)
            if (unlikely(isOutOfLUTRange(static_cast<Time>(t))))
                return addYearsOutOfRange(t, delta);

        const LUTIndex index = findIndexInRange(t);
        const Values & values = lut[index];

        if constexpr (!std::is_same_v<DateTime, UInt32>)
        {
            /// Compare delta against the valid window so the bound check itself cannot overflow for huge delta.
            if (unlikely(delta < static_cast<Int64>(DATE_LUT_MIN_YEAR) - values.year
                      || delta > static_cast<Int64>(DATE_LUT_MAX_YEAR) - values.year))
                return addYearsOutOfRange(t, delta);
        }

        auto result_day = addYearsIndex(t, delta);

        Time time = t - values.date;
        if (time >= values.time_at_offset_change())
            time += values.amount_of_offset_change();

        if (time >= lut[result_day].time_at_offset_change())
            time -= lut[result_day].amount_of_offset_change();

        auto res = lut[result_day].date + time;
        if constexpr (std::is_same_v<DateTime, UInt32>)
        {
            /// Common compiler should generate branchless code for this saturation operation.
            return res <= 0 ? 0 : res;
        }
        else
            return res;
    }

    template <typename Date>
    requires std::is_same_v<Date, DayNum> || std::is_same_v<Date, ExtendedDayNum>
    [[nodiscard]] auto addYears(Date d, Int64 delta) const
    {
        if constexpr (std::is_same_v<Date, DayNum>)
            return toDayNum(LUTIndexWithSaturation(addYearsIndex(d, delta)));
        else
        {
            if (unlikely(isOutOfLUTRange(d)))
                return addYearsOutOfRange(d, delta);

            const Values & values = lut[toLUTIndex(d)];
            /// Compare delta against the valid window so the bound check itself cannot overflow for huge delta.
            if (unlikely(delta < static_cast<Int64>(DATE_LUT_MIN_YEAR) - values.year
                      || delta > static_cast<Int64>(DATE_LUT_MAX_YEAR) - values.year))
                return addYearsOutOfRange(d, delta);

            return toDayNum(addYearsIndex(d, delta));
        }
    }


    [[nodiscard]] std::string timeToString(Time t) const
    {
        DateTimeComponents components = toDateTimeComponents(t);

        std::string s {"0000-00-00 00:00:00"};

        s[0] += components.date.year / 1000;
        s[1] += (components.date.year / 100) % 10;
        s[2] += (components.date.year / 10) % 10;
        s[3] += components.date.year % 10;
        s[5] += components.date.month / 10;
        s[6] += components.date.month % 10;
        s[8] += components.date.day / 10;
        s[9] += components.date.day % 10;

        s[11] += components.time.hour / 10;
        s[12] += components.time.hour % 10;
        s[14] += components.time.minute / 10;
        s[15] += components.time.minute % 10;
        s[17] += components.time.second / 10;
        s[18] += components.time.second % 10;

        return s;
    }

    [[nodiscard]] std::string dateToString(Time t) const
    {
        const Values & values = getValues(t);

        std::string s {"0000-00-00"};

        s[0] += values.year / 1000;
        s[1] += (values.year / 100) % 10;
        s[2] += (values.year / 10) % 10;
        s[3] += values.year % 10;
        s[5] += values.month / 10;
        s[6] += values.month % 10;
        s[8] += values.day_of_month / 10;
        s[9] += values.day_of_month % 10;

        return s;
    }

    [[nodiscard]] std::string dateToString(ExtendedDayNum d) const
    {
        const Values & values = getValues(d);

        std::string s {"0000-00-00"};

        s[0] += values.year / 1000;
        s[1] += (values.year / 100) % 10;
        s[2] += (values.year / 10) % 10;
        s[3] += values.year % 10;
        s[5] += values.month / 10;
        s[6] += values.month % 10;
        s[8] += values.day_of_month / 10;
        s[9] += values.day_of_month % 10;

        return s;
    }
};
