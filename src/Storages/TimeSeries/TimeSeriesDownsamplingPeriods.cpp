#include <Storages/TimeSeries/TimeSeriesDownsamplingPeriods.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Parsers/Prometheus/PrometheusQueryParsingUtil.h>

#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
}

namespace
{

UInt64 parseDurationSeconds(std::string_view text, std::string_view level_text)
{
    /// Parsed in milliseconds, the precision of the durations in PromQL and VictoriaMetrics, so that a duration with
    /// milliseconds is rejected instead of truncated to whole seconds.
    constexpr UInt32 milliseconds_scale = 3;
    constexpr Int64 milliseconds_per_second = 1000;

    PrometheusQueryParsingUtil::DurationType duration;
    String error;
    if (!PrometheusQueryParsingUtil::tryParseDuration(text, milliseconds_scale, duration, &error))
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Cannot parse duration '{}' in level '{}' of `samples_downsampling_periods`: {}", text, level_text, error);

    if (duration.value % milliseconds_per_second != 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Duration '{}' in level '{}' of `samples_downsampling_periods` must be a whole number of seconds", text, level_text);

    const Int64 seconds = duration.value / milliseconds_per_second;
    if (seconds > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Duration '{}' in level '{}' of `samples_downsampling_periods` is too long, the maximum is {}s",
            text, level_text, std::numeric_limits<UInt32>::max());

    return static_cast<UInt64>(seconds);
}

}

TimeSeriesDownsamplingPeriods TimeSeriesDownsamplingPeriods::parse(std::string_view text)
{
    TimeSeriesDownsamplingPeriods result;
    if (trimWhitespace(text).empty())
        return result;

    if (text.contains('{') || text.contains('}'))
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "`samples_downsampling_periods` does not accept a series filter, got '{}'", text);

    for (size_t pos = 0; pos != std::string_view::npos;)
    {
        const auto comma = text.find(',', pos);
        const auto level_text = trimWhitespace(text.substr(pos, comma - pos));
        pos = (comma == std::string_view::npos) ? comma : (comma + 1);
        if (level_text.empty())
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "`samples_downsampling_periods` contains an empty level");

        const auto colon = level_text.find(':');
        if (colon == std::string_view::npos || level_text.find(':', colon + 1) != std::string_view::npos)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                "Level '{}' of `samples_downsampling_periods` must have the form offset:interval", level_text);

        TimeSeriesDownsamplingLevel level;
        level.offset_seconds = parseDurationSeconds(level_text.substr(0, colon), level_text);
        level.interval_seconds = parseDurationSeconds(level_text.substr(colon + 1), level_text);

        if (!result.levels.empty())
        {
            const auto & previous = result.levels.back();
            if (level.offset_seconds <= previous.offset_seconds)
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                    "Offsets in `samples_downsampling_periods` must increase, but {}s follows {}s",
                    level.offset_seconds, previous.offset_seconds);
            if (level.interval_seconds % previous.interval_seconds != 0)
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                    "Interval {}s in `samples_downsampling_periods` must be a multiple of the previous interval {}s",
                    level.interval_seconds, previous.interval_seconds);
        }

        result.levels.push_back(level);
    }

    return result;
}

void TimeSeriesDownsamplingPeriods::validateForTable(UInt64 bucket_step_seconds, UInt64 min_offset_seconds) const
{
    if (levels.empty())
        return;

    if (levels.front().offset_seconds < min_offset_seconds)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "The first offset in `samples_downsampling_periods` must be at least {}s, the retention plus the bucket step of the recent samples table, got {}s",
            min_offset_seconds, levels.front().offset_seconds);

    for (const auto & level : levels)
    {
        if (bucket_step_seconds % level.interval_seconds != 0)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                "Interval {}s in `samples_downsampling_periods` must divide `samples_bucket_step_seconds` ({}s)",
                level.interval_seconds, bucket_step_seconds);
    }
}

}
