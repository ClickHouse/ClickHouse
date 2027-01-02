#include <IO/AWS/DateTime.h>

#if USE_AWS_S3

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/parseDateTimeBestEffort.h>

#include <fmt/format.h>


namespace DB::AWS
{

namespace
{

struct Components
{
    int year;
    unsigned month;
    unsigned day;
    Int64 hours;
    Int64 minutes;
    Int64 seconds;
};

Components toComponents(TimePoint time)
{
    auto days = std::chrono::floor<std::chrono::days>(time);
    std::chrono::year_month_day date{days};
    std::chrono::hh_mm_ss time_of_day{std::chrono::floor<std::chrono::seconds>(time - days)};
    return Components{
        .year = static_cast<int>(date.year()),
        .month = static_cast<unsigned>(date.month()),
        .day = static_cast<unsigned>(date.day()),
        .hours = time_of_day.hours().count(),
        .minutes = time_of_day.minutes().count(),
        .seconds = time_of_day.seconds().count()};
}

}

String formatISO8601Basic(TimePoint time)
{
    auto c = toComponents(time);
    return fmt::format("{:04}{:02}{:02}T{:02}{:02}{:02}Z", c.year, c.month, c.day, c.hours, c.minutes, c.seconds);
}

String formatDateBasic(TimePoint time)
{
    auto c = toComponents(time);
    return fmt::format("{:04}{:02}{:02}", c.year, c.month, c.day);
}

String formatISO8601(TimePoint time)
{
    auto c = toComponents(time);
    return fmt::format("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", c.year, c.month, c.day, c.hours, c.minutes, c.seconds);
}

std::optional<TimePoint> tryParseDateTime(std::string_view text)
{
    if (text.empty())
        return {};

    const auto & utc = DateLUT::instance("UTC");
    ReadBufferFromMemory in(text.data(), text.size());
    DateTime64 milliseconds;
    if (!tryParseDateTime64BestEffort(milliseconds, 3, in, utc, utc) || !in.eof())
        return {};

    return TimePoint(std::chrono::duration_cast<TimePoint::duration>(std::chrono::milliseconds(milliseconds.value)));
}

TimePoint fromEpochSeconds(double seconds)
{
    return TimePoint(std::chrono::duration_cast<TimePoint::duration>(std::chrono::milliseconds(static_cast<Int64>(seconds * 1000))));
}

}

#endif
