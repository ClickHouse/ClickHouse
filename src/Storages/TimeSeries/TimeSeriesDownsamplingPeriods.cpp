#include <Storages/TimeSeries/TimeSeriesDownsamplingPeriods.h>

#include <Common/Exception.h>
#include <Parsers/Prometheus/PrometheusQueryParsingUtil.h>

#include <algorithm>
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
    /// Parsed in milliseconds, so that a duration with milliseconds is rejected instead of truncated to whole seconds.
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

TimeSeriesDownsamplingPeriods TimeSeriesDownsamplingPeriods::fromMap(const Map & map)
{
    TimeSeriesDownsamplingPeriods result;
    result.levels.reserve(map.size());
    for (const auto & element : map)
    {
        const auto & key_and_value = element.safeGet<Tuple>();
        Level level;
        level.offset = key_and_value.at(0).safeGet<String>();
        level.interval = key_and_value.at(1).safeGet<String>();

        const String level_text = fmt::format("{}:{}", level.offset, level.interval);
        level.offset_seconds = parseDurationSeconds(level.offset, level_text);
        level.interval_seconds = parseDurationSeconds(level.interval, level_text);
        result.levels.push_back(std::move(level));
    }

    /// A map has no order, so the levels are sorted.
    std::ranges::stable_sort(result.levels, {}, &Level::offset_seconds);

    for (size_t i = 1; i < result.levels.size(); ++i)
    {
        const auto & previous = result.levels[i - 1];
        const auto & level = result.levels[i];
        if (level.offset_seconds == previous.offset_seconds)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                "Offsets '{}' and '{}' in `samples_downsampling_periods` are the same {}s",
                previous.offset, level.offset, level.offset_seconds);
        if (level.interval_seconds % previous.interval_seconds != 0)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                "Interval {}s in `samples_downsampling_periods` must be a multiple of the interval {}s of the smaller offset",
                level.interval_seconds, previous.interval_seconds);
    }

    return result;
}

Map TimeSeriesDownsamplingPeriods::toMap() const
{
    Map map;
    map.reserve(levels.size());
    for (const auto & level : levels)
        map.push_back(Tuple{Field{level.offset}, Field{level.interval}});
    return map;
}

}
