#include <Client/BuzzHouse/Generator/RandomGenerator.h>

#include <algorithm>

#include <fmt/format.h>

namespace BuzzHouse
{

uint64_t RandomGenerator::getSeed() const
{
    return seed;
}

uint32_t RandomGenerator::nextSmallNumber()
{
    return dist1(generator);
}

uint32_t RandomGenerator::nextMediumNumber()
{
    return dist2(generator);
}

uint32_t RandomGenerator::nextLargeNumber()
{
    return dist3(generator);
}

/// Values at the edges of the integer widths and huge sizes, where overflows happen
static constexpr uint64_t boundary_values[]
    = {0,
       1,
       2,
       3,
       7,
       127,
       128,
       255,
       256,
       32767,
       32768,
       65535,
       65536,
       (UINT64_C(1) << 20), /// 1 MiB
       (UINT64_C(1) << 30), /// 1 GiB
       (UINT64_C(1) << 31) - 1,
       (UINT64_C(1) << 31),
       (UINT64_C(1) << 32) - 1,
       (UINT64_C(1) << 32),
       (UINT64_C(1) << 32) + 1,
       (UINT64_C(1) << 40), /// 1 TiB
       (UINT64_C(1) << 53),
       (UINT64_C(1) << 53) + 1,
       (UINT64_C(1) << 62),
       (UINT64_C(1) << 63) - 1,
       (UINT64_C(1) << 63),
       (UINT64_C(1) << 63) + 1,
       std::numeric_limits<uint64_t>::max() - 1,
       std::numeric_limits<uint64_t>::max()};

/// A pool value cast to T: the truncation lands on the edges of the narrower widths, e.g. 2^32 - 1 on 255 for UInt8,
/// and the unsigned values wrap to the negative ones, e.g. 2^63 on INT64_MIN and UINT64_MAX on -1
template <typename T>
static T boundaryValue(RandomGenerator & rg)
{
    const T res = static_cast<T>(boundary_values[rg.randomInt<size_t>(0, std::size(boundary_values) - 1)]);

    if constexpr (std::is_signed_v<T>)
    {
        return (res != std::numeric_limits<T>::min() && rg.nextBool()) ? static_cast<T>(-res) : res;
    }
    return res;
}

uint8_t RandomGenerator::nextRandomUInt8()
{
    return nextMediumNumber() < 6 ? boundaryValue<uint8_t>(*this) : uints8(generator);
}

int8_t RandomGenerator::nextRandomInt8()
{
    return nextMediumNumber() < 6 ? boundaryValue<int8_t>(*this) : ints8(generator);
}

uint16_t RandomGenerator::nextRandomUInt16()
{
    return nextMediumNumber() < 6 ? boundaryValue<uint16_t>(*this) : uints16(generator);
}

int16_t RandomGenerator::nextRandomInt16()
{
    return nextMediumNumber() < 6 ? boundaryValue<int16_t>(*this) : ints16(generator);
}

uint32_t RandomGenerator::nextRandomUInt32()
{
    return nextMediumNumber() < 6 ? boundaryValue<uint32_t>(*this) : uints32(generator);
}

int32_t RandomGenerator::nextRandomInt32()
{
    return nextMediumNumber() < 6 ? boundaryValue<int32_t>(*this) : ints32(generator);
}

uint64_t RandomGenerator::nextRandomUInt64()
{
    return nextMediumNumber() < 6 ? boundaryValue<uint64_t>(*this) : uints64(generator);
}

int64_t RandomGenerator::nextRandomInt64()
{
    return nextMediumNumber() < 6 ? boundaryValue<int64_t>(*this) : ints64(generator);
}

uint64_t RandomGenerator::nextInFullRange()
{
    return full_range(generator);
}

uint32_t RandomGenerator::nextStrlen()
{
    return strlens(generator);
}

char RandomGenerator::nextDigit()
{
    return static_cast<char>(digits(generator));
}

bool RandomGenerator::nextBool()
{
    return dist4(generator) == 2;
}

uint32_t RandomGenerator::daysInMonth(const uint32_t year, const uint32_t month)
{
    static constexpr uint32_t month_days[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;

    return month == 2 && leap ? 29 : month_days[month - 1];
}

std::pair<uint32_t, uint32_t> RandomGenerator::nextMonthDay(const uint32_t year, const uint32_t max_month, const uint32_t max_day)
{
    const uint32_t month = randomInt<uint32_t>(1, max_month);
    const uint32_t last_day = daysInMonth(year, month);

    return {month, randomInt<uint32_t>(1, month == max_month ? std::min(max_day, last_day) : last_day)};
}

String RandomGenerator::nextDate(const String & separator, const bool allow_func)
{
    if (allow_func && this->nextMediumNumber() < 16)
    {
        return "today()";
    }
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 1))
        {
            case 0: return separator + "1970-01-01" + separator; /// Epoch / min Date
            case 1: return separator + "2149-06-06" + separator; /// Max Date
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 100 days
        return fmt::format("{}2000-{:02}-{:02}{}", separator, randomInt<uint32_t>(1, 4), randomInt<uint32_t>(1, 25), separator);
    }
    /// The last year stops at the max Date 2149-06-06.
    const uint32_t year = date_years(generator);
    const auto [month, day] = year == 2149 ? nextMonthDay(year, 6, 6) : nextMonthDay(year);
    return fmt::format("{}{}-{:02}-{:02}{}", separator, year, month, day, separator);
}

String RandomGenerator::nextDate32(const String & separator, const bool allow_func)
{
    if (allow_func && this->nextMediumNumber() < 16)
    {
        return "today()";
    }
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 4))
        {
            case 0: return separator + "0000-01-01" + separator; /// Min Date32
            case 1: return separator + "9999-12-31" + separator; /// Max Date32
            case 2: return separator + "1970-01-01" + separator; /// Epoch
            /// The date LUT only covers [1900, 2299]; anything outside it takes the cctz
            /// escape path instead, so both edges of that window are worth hitting.
            case 3: return separator + "1900-01-01" + separator;
            case 4: return separator + "2299-12-31" + separator;
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 100 days
        return fmt::format("{}2000-{:02}-{:02}{}", separator, randomInt<uint32_t>(1, 4), randomInt<uint32_t>(1, 25), separator);
    }
    const uint32_t year = this->nextBool() ? date32_lut_years(generator) : date32_years(generator);
    const auto [month, day] = nextMonthDay(year);
    /// A year below 1000 has to keep its leading zeros - `7-03-05` is not parsable.
    return fmt::format("{}{:04}-{:02}-{:02}{}", separator, year, month, day, separator);
}

String RandomGenerator::nextTime(const String & separator, const bool allow_func)
{
    if (allow_func && this->nextMediumNumber() < 21)
    {
        const int32_t offset_seconds = second_offsets(generator);

        return fmt::format("addSeconds(now(), {})", offset_seconds);
    }
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 3))
        {
            case 0: return separator + "00:00:00" + separator; /// Midnight
            case 1: return separator + "23:59:59" + separator; /// End of day
            case 2: return separator + "-999:59:59" + separator; /// Min Time
            case 3: return separator + "999:59:59" + separator; /// Max Time
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 96 times
        return fmt::format("{}{}:{:02}:00{}", separator, hours(generator), 15 * randomInt<uint32_t>(0, 3), separator);
    }
    const int32_t hour = time_hours(generator);
    const uint32_t minute = minutes(generator);
    const uint32_t second = minutes(generator);
    return fmt::format("{}{}:{:02}:{:02}{}", separator, hour, minute, second, separator);
}

String RandomGenerator::nextTime64(const String & separator, const bool allow_func, const bool has_subseconds)
{
    if (allow_func && this->nextMediumNumber() < 21)
    {
        const int32_t offset_seconds = second_offsets(generator);

        return fmt::format("addSeconds(now(), {})", offset_seconds);
    }
    if (this->nextMediumNumber() < 16)
    {
        const String sub = has_subseconds ? ".999999999" : "";
        const String sub0 = has_subseconds ? ".000000000" : "";
        switch (this->randomInt<uint32_t>(0, 3))
        {
            case 0: return separator + "00:00:00" + sub0 + separator; /// Midnight
            case 1: return separator + "23:59:59" + sub + separator; /// End of day (with max subseconds)
            case 2: return separator + "-999:59:59" + sub0 + separator; /// Min Time64
            case 3: return separator + "999:59:59" + sub + separator; /// Max Time64
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 96 times
        return fmt::format(
            "{}{}:{:02}:00{}{}", separator, hours(generator), 15 * randomInt<uint32_t>(0, 3), nextSubseconds(has_subseconds), separator);
    }
    const int32_t hour = time_hours(generator);
    const uint32_t minute = minutes(generator);
    const uint32_t second = minutes(generator);
    return fmt::format("{}{}:{:02}:{:02}{}{}", separator, hour, minute, second, nextSubseconds(has_subseconds), separator);
}

String RandomGenerator::nextDateTime(const String & separator, const bool allow_func, const bool has_subseconds)
{
    if (allow_func && this->nextMediumNumber() < 21)
    {
        const int32_t offset_seconds = second_offsets(generator);

        return fmt::format("addSeconds(now(), {})", offset_seconds);
    }
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 2))
        {
            case 0: return separator + "1970-01-01 00:00:00" + separator; /// Epoch / min DateTime
            case 1: return separator + "2106-02-07 06:28:15" + separator; /// Max DateTime (2^32-1 seconds)
            case 2: return separator + "1970-01-01 00:00:01" + separator; /// One second after epoch
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 96 values: four days, on the hour
        return fmt::format(
            "{}2000-01-{:02} {:02}:00:00{}{}",
            separator,
            randomInt<uint32_t>(1, 4),
            hours(generator),
            nextSubseconds(has_subseconds),
            separator);
    }
    /// The last year stops at the max DateTime 2106-02-07 06:28:15.
    const uint32_t year = datetime_years(generator);
    const auto [month, day] = year == 2106 ? nextMonthDay(year, 2, 7) : nextMonthDay(year);
    const bool last_day = year == 2106 && month == 2 && day == 7;
    const uint32_t hour = randomInt<uint32_t>(0, last_day ? 6 : 23);
    const uint32_t minute = randomInt<uint32_t>(0, last_day && hour == 6 ? 28 : 59);
    const uint32_t second = randomInt<uint32_t>(0, last_day && hour == 6 && minute == 28 ? 15 : 59);
    return fmt::format(
        "{}{}-{:02}-{:02} {:02}:{:02}:{:02}{}{}",
        separator,
        year,
        month,
        day,
        hour,
        minute,
        second,
        nextSubseconds(has_subseconds),
        separator);
}

String RandomGenerator::nextDateTime64(const String & separator, const bool allow_func, const uint32_t scale)
{
    /// DateTime64 stores ticks as Int64 in units of 10^-scale seconds, so the representable
    /// year range shrinks as the scale grows. Interior bounds so any random month/day/time fits.
    uint32_t min_year = 1;
    uint32_t max_year = 9999;
    if (scale == 8)
    {
        max_year = 4880;
    }
    else if (scale >= 9)
    {
        min_year = 1678;
        max_year = 2261;
    }
    const bool has_subseconds = scale > 0;

    if (allow_func && this->nextMediumNumber() < 21)
    {
        const int32_t offset_seconds = second_offsets(generator);

        return fmt::format("addSeconds(now(), {})", offset_seconds);
    }
    if (this->nextMediumNumber() < 16)
    {
        const String sub = has_subseconds ? ".999999999" : "";
        const String sub0 = has_subseconds ? ".000000000" : "";
        switch (this->randomInt<uint32_t>(0, 2))
        {
            case 0: return fmt::format("{}{:04}-01-01 00:00:00{}{}", separator, min_year, sub0, separator); /// Min DateTime64
            case 1: return fmt::format("{}{:04}-12-31 23:59:59{}{}", separator, max_year, sub, separator); /// Max DateTime64
            case 2: return separator + "1970-01-01 00:00:00" + sub0 + separator; /// Epoch
            default: UNREACHABLE();
        }
    }
    if (limited_values)
    {
        /// One of 96 values: four days, on the hour
        return fmt::format(
            "{}2000-01-{:02} {:02}:00:00{}{}",
            separator,
            randomInt<uint32_t>(1, 4),
            hours(generator),
            nextSubseconds(has_subseconds),
            separator);
    }
    const uint32_t year = randomInt<uint32_t>(min_year, max_year);
    const auto [month, day] = nextMonthDay(year);
    const uint32_t hour = hours(generator);
    const uint32_t minute = minutes(generator);
    const uint32_t second = minutes(generator);
    return fmt::format(
        "{}{:04}-{:02}-{:02} {:02}:{:02}:{:02}{}{}",
        separator,
        year,
        month,
        day,
        hour,
        minute,
        second,
        nextSubseconds(has_subseconds),
        separator);
}

String RandomGenerator::nextSubseconds(const bool has_subseconds)
{
    /// Nine digits with leading zeros, otherwise 5 would print as `.5` and values below 0.1 never appear.
    return has_subseconds ? fmt::format(".{:09}", limited_values ? UINT32_C(0) : subseconds(generator)) : "";
}

double RandomGenerator::randomGauss(const double mean, const double stddev)
{
    std::normal_distribution<double> d{mean, stddev};
    return d(generator);
}

double RandomGenerator::randomZeroOne()
{
    return zero_one(generator);
}

String RandomGenerator::nextJSONCol()
{
    return pickRandomly(jcols);
}

String RandomGenerator::nextTokenString()
{
    return pickRandomly(this->nextSmallNumber() < 3 ? nasty_strings : (this->nextBool() ? common_english : common_chinese));
}

/// Returns a backtick-safe identifier string.
/// When allow_nasty is true, embeds spaces, special characters, unicode, or SQL keywords.
/// Callers must backtick-quote the result in SQL output.
String RandomGenerator::nextIdentifier(const String & prefix, const uint32_t counter, const bool allow_nasty)
{
    if (!allow_nasty || nextMediumNumber() < 6)
        return prefix + std::to_string(counter);

    /// SQL keyword or nasty identifier as leading part
    String res = pickRandomly(nextSmallNumber() < 3 ? nasty_identifier_keywords : nasty_identifiers);

    /// ~20% chance: build a long identifier by concatenating more parts
    if (nextSmallNumber() < 3)
    {
        const uint32_t extra = randomInt<uint32_t>(1, 5);

        for (uint32_t i = 0; i < extra; i++)
        {
            /// Occasionally insert a separator between parts
            if (nextSmallNumber() < 3)
                res += pickRandomly(DB::Strings{" ", "_", "-", "."});
            res += pickRandomly(nasty_identifiers);
        }
    }
    if (nextSmallNumber() < 9)
    {
        /// Add suffix most of the time, to increase variability and uniqueness
        res += std::to_string(counter);
    }
    return res;
}

static const constexpr char hexDigits[] = "0123456789abcdef";

String RandomGenerator::nextHexBytes(const uint32_t nbytes)
{
    String ret;

    ret.reserve(nbytes * 2);
    for (uint32_t i = 0; i < nbytes; i++)
    {
        ret += hexDigits[hex_digits_dist(generator)];
        ret += hexDigits[hex_digits_dist(generator)];
    }
    return ret;
}

String RandomGenerator::nextString(const String & delimiter, const bool allow_nasty, const uint32_t limit)
{
    String ret;
    bool use_bad_utf8 = false;

    if (delimiter == "'" && this->nextMediumNumber() < 4)
    {
        ret += "x";
        use_bad_utf8 = true;
    }
    ret += delimiter;
    /* A few times generate empty strings */
    if (this->nextMediumNumber() > 2)
    {
        if (use_bad_utf8 && this->nextBool())
        {
            /// Random hex bytes: variable length from 1 to limit bytes
            const uint32_t max_bytes = std::min(limit, this->nextBool() ? UINT32_C(64) : UINT32_C(4096));
            if (max_bytes > 0)
                ret += nextHexBytes(this->randomInt<uint32_t>(1, max_bytes));
        }
        /// ~3% chance: repeated single character (stresses compression, string functions like repeat/position/like)
        else if (!use_bad_utf8 && this->nextMediumNumber() < 4)
        {
            static const std::vector<char> repeat_chars = {'a', '0', ' ', '\t', '%', '_', '\\', '"', '/', '-'};
            char c = this->pickRandomly(repeat_chars);

            if (delimiter.size() == 1 && c == delimiter[0])
                c = delimiter[0] == 'a' ? 'b' : 'a';
            const uint32_t count = this->randomInt<uint32_t>(0, std::min(limit, UINT32_C(65536)));
            /// A backslash escapes the char that follows it, so an odd-length raw run swallows
            /// the closing delimiter. Emit `\\` pairs, keeping the decoded run length at `count`
            ret += String(c == '\\' ? count * 2 : count, c);
        }
        else
        {
            const String & pick = pickRandomly(
                use_bad_utf8
                    ? bad_utf8
                    : (allow_nasty && this->nextSmallNumber() < 3 ? nasty_strings : (this->nextBool() ? common_english : common_chinese)));
            if ((pick.length() >> (use_bad_utf8 ? 1 : 0)) < limit)
            {
                ret += pick;
                /// A few times, generate a large string
                if (this->nextMediumNumber() < 16)
                {
                    uint32_t i = 0;
                    uint32_t len = static_cast<uint32_t>(pick.size());
                    const bool use_space = this->nextBool();
                    const uint32_t max_iterations = this->nextBool() ? 10000 : this->nextMediumNumber();

                    while (i < max_iterations)
                    {
                        const String & npick = pickRandomly(
                            use_bad_utf8
                                ? bad_utf8
                                : (allow_nasty && this->nextSmallNumber() < 3 ? nasty_strings
                                                                              : (this->nextBool() ? common_english : common_chinese)));

                        len += (((use_space && !use_bad_utf8) ? 1 : 0) + (npick.length() >> (use_bad_utf8 ? 1 : 0)));
                        if (len < limit)
                        {
                            if (use_space && !use_bad_utf8)
                                ret += " ";
                            ret += npick;
                        }
                        else
                        {
                            break;
                        }
                        i++;
                    }
                }
            }
            else
            {
                ret += use_bad_utf8 ? "00" : "a";
            }
        }
    }
    ret += delimiter;
    return ret;
}

String RandomGenerator::nextUUID()
{
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 2))
        {
            case 0: return "00000000-0000-0000-0000-000000000000"; /// Nil UUID
            case 1: return "ffffffff-ffff-ffff-ffff-ffffffffffff"; /// Max UUID
            case 2: return "00000000-0000-0000-0000-000000000001"; /// Near-nil
            default: UNREACHABLE();
        }
    }
    /// 8-4-4-4-12 hex digits.
    String res = nextHexBytes(16);
    for (size_t pos = 20; pos >= 8; pos -= 4)
        res.insert(pos, 1, '-');
    return res;
}

String RandomGenerator::nextIPv4()
{
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 4))
        {
            case 0: return "0.0.0.0"; /// Unspecified
            case 1: return "127.0.0.1"; /// Loopback
            case 2: return "255.255.255.255"; /// Broadcast / max
            case 3: return "192.168.1.1"; /// Private (class C)
            case 4: return "10.0.0.1"; /// Private (class A)
            default: UNREACHABLE();
        }
    }
    return fmt::format(
        "{}.{}.{}.{}",
        this->randomInt<uint32_t>(0, 255),
        this->randomInt<uint32_t>(0, 255),
        this->randomInt<uint32_t>(0, 255),
        this->randomInt<uint32_t>(0, 255));
}

String RandomGenerator::nextIPv6()
{
    if (this->nextMediumNumber() < 16)
    {
        switch (this->randomInt<uint32_t>(0, 4))
        {
            case 0: return "::"; /// Unspecified
            case 1: return "::1"; /// Loopback
            case 2: return "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"; /// Max
            case 3: return "fe80::1"; /// Link-local
            case 4: return "::ffff:127.0.0.1"; /// IPv4-mapped loopback
            default: UNREACHABLE();
        }
    }
    /// Eight groups of four hex digits.
    String res = nextHexBytes(16);
    for (size_t pos = 28; pos > 0; pos -= 4)
        res.insert(pos, 1, ':');
    return res;
}

void RandomGenerator::pickWeighted(std::initializer_list<std::pair<uint32_t, std::function<void()>>> options)
{
    uint32_t prob_space = 0;
    for (const auto & [w, f] : options)
        prob_space += w;
    chassert(prob_space > 0, "At least one option must have a non-zero weight");
    std::uniform_int_distribution<uint32_t> dist(1, prob_space);
    const uint32_t nopt = dist(generator);
    uint32_t cumulative = 0;
    for (const auto & [w, f] : options)
    {
        cumulative += w;
        if (w != 0 && nopt <= cumulative)
        {
            f();
            return;
        }
    }
    UNREACHABLE();
}

}
