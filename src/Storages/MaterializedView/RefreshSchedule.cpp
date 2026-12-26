#include <Storages/MaterializedView/RefreshSchedule.h>

#include <Common/thread_local_rng.h>

#include <algorithm>

namespace DB
{

/// `RANDOMIZE FOR` is unbounded, so the random offset is capped at about 95 years.
static constexpr Int64 max_random_offset_ms = 3'000'000'000'000;

RefreshSchedule::RefreshSchedule(const ASTRefreshStrategy & strategy)
{
    kind = strategy.schedule_kind;
    chassert(kind != RefreshScheduleKind::UNKNOWN);
    if (strategy.period)
        period = strategy.period->interval;
    if (strategy.offset)
        offset = strategy.offset->interval;
    if (strategy.spread)
        spread = strategy.spread->interval;
}

bool RefreshSchedule::operator!=(const RefreshSchedule & rhs) const
{
    static_assert(sizeof(*this) == 7*8, "If fields were added or removed in RefreshSchedule, please update this comparator.");
    return std::tie(kind, period, offset, spread) != std::tie(rhs.kind, rhs.period, rhs.offset, rhs.spread);
}

static std::chrono::sys_seconds floorEvery(std::chrono::sys_seconds prev, CalendarTimeInterval period, CalendarTimeInterval offset)
{
    auto period_start = period.floor(prev);
    auto t = offset.advance(period_start);
    if (t <= prev)
        return t;
    period_start = period.floor(period_start - std::chrono::seconds(1));
    t = offset.advance(period_start);
    chassert(t <= prev);
    return t;
}

static std::chrono::sys_seconds advanceEvery(std::chrono::system_clock::time_point prev, CalendarTimeInterval period, CalendarTimeInterval offset)
{
    auto period_start = period.floor(prev);
    auto t = offset.advance(period_start);
    if (t > prev)
        return t;
    t = offset.advance(period.advance(period_start));
    chassert(t > prev);
    return t;
}

std::chrono::sys_seconds RefreshSchedule::timeslotForCompletedRefresh(std::chrono::sys_seconds last_completed_timeslot, std::chrono::sys_seconds start_time, std::chrono::sys_seconds end_time, bool out_of_schedule) const
{
    if (kind == RefreshScheduleKind::AFTER)
        return end_time;
    /// The first refresh does not wait for a timeslot. If the first one after 1970 is still ahead, there is
    /// no timeslot to complete, so store the start time, like `CREATE ... EMPTY`.
    if (last_completed_timeslot == std::chrono::sys_seconds{} && advanceEvery(last_completed_timeslot, period, offset) > start_time)
        return start_time;
    /// Timeslot based on when the refresh actually happened. Useful if we fell behind and missed
    /// some timeslots.
    auto res = floorEvery(start_time, period, offset);
    if (out_of_schedule)
    {
        /// A scheduled refresh can complete the next timeslot early, by at most half of the random spread
        /// (see `addRandomSpread`), so a manual refresh soon after it must not move the timeslot back.
        /// A completed timeslot further ahead, e.g. after the clock went backwards, is reset to the current one.
        /// Computed in `Int128` with the cap of `addRandomSpread`, because the spread is unbounded.
        const Int128 max_early_seconds = std::min<Int128>(Int128(spread.minSeconds()) / 2, max_random_offset_ms / 1000) + 1;
        const Int128 early_seconds = Int128(last_completed_timeslot.time_since_epoch().count()) - start_time.time_since_epoch().count();
        if (last_completed_timeslot > res && early_seconds <= max_early_seconds)
            return last_completed_timeslot;
        return res;
    }
    /// Next timeslot after the last completed one. Useful in case we did a refresh a little early
    /// because of random spread.
    res = std::max(res, advanceEvery(last_completed_timeslot, period, offset));
    return res;
}

std::chrono::sys_seconds RefreshSchedule::advance(std::chrono::sys_seconds last_completed_timeslot) const
{
    /// No refresh has completed yet, so one is due right away, however long the period is.
    if (last_completed_timeslot == std::chrono::sys_seconds{})
        return {};
    if (kind == RefreshScheduleKind::AFTER)
        return period.advance(last_completed_timeslot);
    return advanceEvery(last_completed_timeslot, period, offset);
}

std::chrono::system_clock::time_point RefreshSchedule::addRandomSpread(std::chrono::system_clock::time_point when, Int64 randomness) const
{
    /// Computed in `Int128`, because the spread is unbounded.
    const Int128 offset_ms = Int128(spread.minSeconds()) * randomness / 2'000'000;
    return when + std::chrono::milliseconds(Int64(std::clamp<Int128>(offset_ms, -max_random_offset_ms, max_random_offset_ms)));
}

}
