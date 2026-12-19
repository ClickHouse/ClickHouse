#include <Processors/QueryPlan/numbersLikeUtils.h>

#include <algorithm>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/SizeLimits.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/MergeTree/KeyCondition.h>

namespace DB
{

namespace Setting
{
extern const SettingsUInt64 max_rows_to_read;
extern const SettingsUInt64 max_rows_to_read_leaf;
extern const SettingsOverflowMode read_overflow_mode;
extern const SettingsOverflowMode read_overflow_mode_leaf;
}

namespace ErrorCodes
{
extern const int TOO_MANY_ROWS;
}

namespace NumbersLikeUtils
{

ExtractedRanges extractRanges(const KeyCondition & condition)
{
    ExtractedRanges result;

    if (condition.extractPlainRanges(result.ranges))
    {
        result.kind = ExtractedRanges::Kind::ExactRanges;
        return result;
    }

    result.kind = ExtractedRanges::Kind::ConservativeRanges;
    result.ranges = condition.extractBounds();
    return result;
}

void applyQueryLimit(std::optional<UInt64> & effective_limit, const std::optional<size_t> & query_limit)
{
    if (!query_limit)
        return;

    const UInt64 query_limit_64 = static_cast<UInt64>(*query_limit);
    effective_limit = std::min(effective_limit.value_or(query_limit_64), query_limit_64);
}

void addNullSource(Pipe & pipe, SharedHeader header)
{
    pipe.addSource(std::make_shared<NullSource>(std::move(header)));
}

void checkLimits(const Context & context, size_t rows)
{
    const auto & settings = context.getSettingsRef();
    if (settings[Setting::read_overflow_mode] == OverflowMode::THROW && settings[Setting::max_rows_to_read])
    {
        const auto limits = SizeLimits(settings[Setting::max_rows_to_read], 0, settings[Setting::read_overflow_mode]);
        limits.check(rows, 0, "rows (controlled by 'max_rows_to_read' setting)", ErrorCodes::TOO_MANY_ROWS);
    }

    if (context.getClientInfo().distributed_depth > 0
        && settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW && settings[Setting::max_rows_to_read_leaf])
    {
        const auto leaf_limits = SizeLimits(settings[Setting::max_rows_to_read_leaf], 0, settings[Setting::read_overflow_mode_leaf]);
        leaf_limits.check(rows, 0, "rows (controlled by 'max_rows_to_read_leaf' setting)", ErrorCodes::TOO_MANY_ROWS);
    }
}

}

}
