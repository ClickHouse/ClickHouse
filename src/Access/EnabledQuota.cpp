#include <Access/EnabledQuota.h>
#include <Access/QuotaUsage.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/thread_local_rng.h>
#include <base/arithmeticOverflow.h>
#include <base/chrono_io.h>
#include <base/range.h>
#include <boost/smart_ptr/make_shared.hpp>
#include <boost/range/algorithm/fill.hpp>
#include <algorithm>
#include <functional>
#include <limits>
#include <optional>
#include <vector>


namespace DB
{
namespace ErrorCodes
{
    extern const int QUOTA_EXCEEDED;
    extern const int QUOTA_REQUIRES_CLIENT_KEY;
}


struct EnabledQuota::Impl
{
    /// Part of the usage is reported by remote servers and can be arbitrarily large, so counters saturate instead of wrapping.
    static QuotaValue addSaturating(std::atomic<QuotaValue> & counter, QuotaValue value)
    {
        QuotaValue old_value = counter.load();
        QuotaValue new_value = 0;
        do
        {
            if (common::addOverflow(old_value, value, new_value))
                new_value = std::numeric_limits<QuotaValue>::max();
        }
        while (!counter.compare_exchange_weak(old_value, new_value));
        return new_value;
    }

    [[noreturn]] static void throwQuotaExceed(
        const String & user_name,
        const String & quota_name,
        QuotaType quota_type,
        QuotaValue used,
        QuotaValue max,
        std::chrono::seconds duration,
        std::chrono::system_clock::time_point end_of_interval)
    {
        const auto & type_info = QuotaTypeInfo::get(quota_type);
        throw Exception(ErrorCodes::QUOTA_EXCEEDED, "Quota for user {} for {} has been exceeded: {}/{}. "
                        "Interval will end at {}. Name of quota template: {}",
                        backQuote(user_name), to_string(duration),
                        type_info.valueToStringWithName(used),
                        type_info.valueToString(max), to_string(end_of_interval), backQuote(quota_name));
    }


    [[noreturn]] static void throwQuotaExceedForProfileEvent(
        const String & user_name,
        const String & quota_name,
        ProfileEvents::Event event,
        QuotaValue used,
        QuotaValue max,
        std::chrono::seconds duration,
        std::chrono::system_clock::time_point end_of_interval)
    {
        throw Exception(ErrorCodes::QUOTA_EXCEEDED, "Quota for user {} for {} has been exceeded: {} = {}/{}. "
                        "Interval will end at {}. Name of quota template: {}",
                        backQuote(user_name), to_string(duration),
                        ProfileEvents::getName(event), used, max,
                        to_string(end_of_interval), backQuote(quota_name));
    }


    static void usedProfileEvents(
        const String & user_name,
        const Intervals & intervals,
        std::initializer_list<const ProfileEvents::Counters::Snapshot *> counters,
        std::chrono::system_clock::time_point current_time,
        bool check_exceeded)
    {
        struct Exceeded
        {
            const Interval * interval;
            ProfileEvents::Event event;
            QuotaValue used;
            QuotaValue max;
            std::chrono::system_clock::time_point end_of_interval;
        };
        std::optional<Exceeded> exceeded;

        for (const auto & interval : intervals.intervals)
        {
            bool interval_checked = false;
            std::chrono::system_clock::time_point end_of_interval;
            for (const auto & limit : interval.profile_event_limits)
            {
                QuotaValue value = 0;
                for (const auto * snapshot : counters)
                    if (snapshot && common::addOverflow(value, (*snapshot)[limit.event], value))
                        value = std::numeric_limits<QuotaValue>::max();
                if (!value)
                    continue;

                /// Start a new interval (resetting its counters) before accounting, if the previous one has ended,
                /// the same as in `used`.
                if (!interval_checked)
                {
                    end_of_interval = interval.getEndOfInterval(current_time);
                    interval_checked = true;
                }

                QuotaValue used = addSaturating(limit.used, value);
                QuotaValue max = limit.max;
                if (check_exceeded && max && (used > max) && !exceeded)
                    exceeded = {&interval, limit.event, used, max, end_of_interval};
            }
        }

        /// All the counters are accounted before any of them is checked, the same as in `usedForQuery`.
        if (exceeded)
            throwQuotaExceedForProfileEvent(
                user_name, intervals.quota_name, exceeded->event, exceeded->used, exceeded->max, exceeded->interval->duration, exceeded->end_of_interval);
    }


    static void checkExceededProfileEvents(
        const String & user_name,
        const Intervals & intervals,
        std::chrono::system_clock::time_point current_time)
    {
        for (const auto & interval : intervals.intervals)
        {
            for (const auto & limit : interval.profile_event_limits)
            {
                QuotaValue max = limit.max;
                if (!max)
                    continue;

                /// Start a new interval first, so that the stale usage of an ended interval is not reported as exceeded.
                auto end_of_interval = interval.getEndOfInterval(current_time);
                QuotaValue used = limit.used;
                if (used > max)
                    throwQuotaExceedForProfileEvent(user_name, intervals.quota_name, limit.event, used, max, interval.duration, end_of_interval);
            }
        }
    }


    static void used(
        const String & user_name,
        const Intervals & intervals,
        QuotaType quota_type,
        QuotaValue value,
        std::chrono::system_clock::time_point current_time,
        bool check_exceeded)
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        for (const auto & interval : intervals.intervals)
        {
            /// Start a new interval (resetting its counters) before accounting, if the previous one has ended.
            /// Otherwise the usage at the beginning of the new interval would be added to the stale value of
            /// the ended interval and would be lost when an overflow finally triggers the reset.
            auto end_of_interval = interval.getEndOfInterval(current_time);

            QuotaValue used = addSaturating(interval.used[quota_type_i], value);
            QuotaValue max = interval.max[quota_type_i];
            if (!max)
                continue;

            if (check_exceeded && (used > max))
                throwQuotaExceed(user_name, intervals.quota_name, quota_type, used, max, interval.duration, end_of_interval);
        }
    }

    static void usedPerNormalizedHash(
        const String & user_name,
        const Intervals & intervals,
        UInt64 normalized_query_hash,
        std::chrono::system_clock::time_point current_time)
    {
        constexpr auto quota_type = QuotaType::QUERIES_PER_NORMALIZED_HASH;
        constexpr auto quota_type_i = static_cast<size_t>(quota_type);

        for (const auto & interval : intervals.intervals)
        {
            QuotaValue max = interval.max[quota_type_i];
            if (!max)
                continue;

            /// Ensure the interval is current (may reset counters).
            interval.getEndOfInterval(current_time);

            QuotaValue current_count = 0;
            {
                std::lock_guard lock(interval.per_hash_mutex);
                auto & hash_used = interval.per_hash_used[normalized_query_hash];
                ++hash_used;
                current_count = hash_used;
            }

            /// Update the atomic `used` counter with the max across all hashes for reporting.
            QuotaValue old_used = interval.used[quota_type_i].load();
            while (current_count > old_used)
            {
                if (interval.used[quota_type_i].compare_exchange_weak(old_used, current_count))
                    break;
            }

            if (current_count > max)
            {
                auto end_of_interval = interval.getEndOfInterval(current_time);
                throwQuotaExceed(user_name, intervals.quota_name, quota_type, current_count, max, interval.duration, end_of_interval);
            }
        }
    }

    static void checkExceeded(
        const String & user_name,
        const Intervals & intervals,
        QuotaType quota_type,
        std::chrono::system_clock::time_point current_time)
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        for (const auto & interval : intervals.intervals)
        {
            QuotaValue max = interval.max[quota_type_i];
            if (!max)
                continue;

            /// Start a new interval first, so that the stale usage of an ended interval is not reported as exceeded.
            auto end_of_interval = interval.getEndOfInterval(current_time);
            QuotaValue used = interval.used[quota_type_i];
            if (used > max)
                throwQuotaExceed(user_name, intervals.quota_name, quota_type, used, max, interval.duration, end_of_interval);
        }
    }

    static void checkExceeded(
        const String & user_name,
        const Intervals & intervals,
        std::chrono::system_clock::time_point current_time)
    {
        for (auto quota_type : collections::range(QuotaType::MAX))
            checkExceeded(user_name, intervals, quota_type, current_time);
        checkExceededProfileEvents(user_name, intervals, current_time);
    }

    static void used(
        const String & user_name,
        const Intervals & intervals,
        std::initializer_list<std::pair<QuotaType, QuotaValue>> usages,
        std::chrono::system_clock::time_point current_time,
        bool check_exceeded)
    {
        /// Account every counter first and check for overflow only afterwards: the usages of one call
        /// describe the same chunk of work (e.g. `WRITTEN_ROWS` and `WRITTEN_BYTES` of one inserted
        /// block), so if the first counter throws before the rest are added, the other counters
        /// underreport the attempted usage and stop being independent of each other.
        for (const auto & usage : usages)
            used(user_name, intervals, usage.first, usage.second, current_time, /* check_exceeded = */ false);

        if (check_exceeded)
        {
            for (const auto & usage : usages)
                checkExceeded(user_name, intervals, usage.first, current_time);
        }
    }

    static std::chrono::system_clock::duration randomDuration(std::chrono::seconds max)
    {
        auto count = std::chrono::duration_cast<std::chrono::system_clock::duration>(max).count();
        std::uniform_int_distribution<Int64> distribution{0, count - 1};
        return std::chrono::system_clock::duration(distribution(thread_local_rng));
    }

    static void resetQuotaValue(const Intervals & intervals, QuotaType quota_type, QuotaValue value, std::chrono::system_clock::time_point current_time)
    {
        const auto quota_type_i = static_cast<size_t>(quota_type);
        for (const auto & interval : intervals.intervals)
        {
            interval.used[quota_type_i] = value;
            interval.getEndOfInterval(current_time);
        }
    }
};


EnabledQuota::Interval::Interval(std::chrono::seconds duration_, bool randomize_interval_, std::chrono::system_clock::time_point current_time_)
    : duration(duration_) , randomize_interval(randomize_interval_)
{
    std::chrono::system_clock::time_point initial_end{};
    if (randomize_interval_)
        initial_end += Impl::randomDuration(duration_);
    end_of_interval = initial_end.time_since_epoch();

    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        used[quota_type_i].store(0);
        max[quota_type_i] = 0;
    }

    getEndOfInterval(current_time_); /// Force updating the end of the interval for the first time.
}


EnabledQuota::Interval & EnabledQuota::Interval::operator =(const Interval & src)
{
    if (this == &src)
        return *this;

    randomize_interval = src.randomize_interval;
    duration = src.duration;
    end_of_interval.store(src.end_of_interval.load());
    for (auto quota_type : collections::range(QuotaType::MAX))
    {
        auto quota_type_i = static_cast<size_t>(quota_type);
        max[quota_type_i] = src.max[quota_type_i];
        used[quota_type_i].store(src.used[quota_type_i].load());
    }
    profile_event_limits = src.profile_event_limits;

    /// Copy per-hash map.
    /// Use std::scoped_lock to acquire both mutexes with deadlock avoidance,
    /// because std::swap (used in sort) calls operator= in both directions.
    {
        std::scoped_lock both_locks(src.per_hash_mutex, per_hash_mutex);
        per_hash_used = src.per_hash_used;
    }

    return *this;
}


/// Returns the end of the current interval. If the passed `current_time` is greater than that end,
/// the function automatically recalculates the interval's end by adding the interval's duration
/// one or more times until the interval's end is greater than `current_time`.
/// If that recalculation occurs the function also resets amounts of resources used and sets the variable
/// `counters_were_reset`.
std::chrono::system_clock::time_point EnabledQuota::Interval::getEndOfInterval(std::chrono::system_clock::time_point current_time) const
{
    bool counters_were_reset = false;
    return getEndOfInterval(current_time, counters_were_reset);
}

std::chrono::system_clock::time_point EnabledQuota::Interval::getEndOfInterval(std::chrono::system_clock::time_point current_time, bool & counters_were_reset) const
{
    counters_were_reset = false;

    auto end = std::chrono::system_clock::time_point{end_of_interval.load()};
    if (current_time < end)
        return end;

    /// The rollover is serialized, and the counters are reset before the new end of the interval is published.
    /// So a thread which observes the new interval (on the fast path above, or after waiting for the mutex here)
    /// always accounts its usage after the reset, and the usage at the beginning of the new interval is not lost.
    std::lock_guard lock(rollover_mutex);

    end = std::chrono::system_clock::time_point{end_of_interval.load()};
    if (current_time < end)
        return end;

    /// Calculate the end of the next interval:
    ///  |                     X                                 |
    /// end               current_time                next_end = end + duration * n
    /// where n is an integer number, n >= 1.
    UInt64 n = static_cast<UInt64>((current_time - end + duration) / duration);
    end = end + duration * n;

    std::ranges::fill(used, 0);

    for (const auto & limit : profile_event_limits)
        limit.used.store(0);

    /// Also clear per-hash counters.
    {
        std::lock_guard per_hash_lock(per_hash_mutex);
        per_hash_used.clear();
    }

    end_of_interval.store(end.time_since_epoch());
    counters_were_reset = true;
    return end;
}


std::optional<QuotaUsage> EnabledQuota::Intervals::getUsage(std::chrono::system_clock::time_point current_time) const
{
    if (!quota_id)
        return {};
    QuotaUsage usage;
    usage.quota_id = *quota_id;
    usage.quota_name = quota_name;
    usage.quota_key = quota_key;
    usage.intervals.reserve(intervals.size());
    for (const auto & in : intervals)
    {
        usage.intervals.push_back({});
        auto & out = usage.intervals.back();
        out.duration = in.duration;
        out.randomize_interval = in.randomize_interval;
        out.end_of_interval = in.getEndOfInterval(current_time);
        for (auto quota_type : collections::range(QuotaType::MAX))
        {
            auto quota_type_i = static_cast<size_t>(quota_type);
            if (in.max[quota_type_i])
                out.max[quota_type_i] = in.max[quota_type_i];
            out.used[quota_type_i] = in.used[quota_type_i];
        }
        out.profile_events.reserve(in.profile_event_limits.size());
        for (const auto & limit : in.profile_event_limits)
            out.profile_events.push_back({.event = limit.event, .used = limit.used.load(), .max = limit.max});
    }
    return usage;
}


EnabledQuota::EnabledQuota(const Params & params_) : params(params_)
{
    quotas.store(boost::make_shared<const Quotas>());
}

EnabledQuota::~EnabledQuota() = default;


void EnabledQuota::used(QuotaType quota_type, QuotaValue value, bool check_exceeded) const
{
    used({quota_type, value}, check_exceeded);
}


void EnabledQuota::used(const std::pair<QuotaType, QuotaValue> & usage1, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        Impl::used(getUserName(), *quota->intervals, usage1.first, usage1.second, current_time, check_exceeded);
}


void EnabledQuota::used(const std::pair<QuotaType, QuotaValue> & usage1, const std::pair<QuotaType, QuotaValue> & usage2, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        Impl::used(getUserName(), *quota->intervals, usage1.first, usage1.second, current_time, check_exceeded);
        Impl::used(getUserName(), *quota->intervals, usage2.first, usage2.second, current_time, check_exceeded);
    }
}


void EnabledQuota::used(const std::pair<QuotaType, QuotaValue> & usage1, const std::pair<QuotaType, QuotaValue> & usage2, const std::pair<QuotaType, QuotaValue> & usage3, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        Impl::used(getUserName(), *quota->intervals, usage1.first, usage1.second, current_time, check_exceeded);
        Impl::used(getUserName(), *quota->intervals, usage2.first, usage2.second, current_time, check_exceeded);
        Impl::used(getUserName(), *quota->intervals, usage3.first, usage3.second, current_time, check_exceeded);
    }
}


void EnabledQuota::used(const std::vector<std::pair<QuotaType, QuotaValue>> & usages, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        for (const auto & usage : usages)
            Impl::used(getUserName(), *quota->intervals, usage.first, usage.second, current_time, check_exceeded);
}


void EnabledQuota::usedPerNormalizedHash(UInt64 normalized_query_hash) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        Impl::usedPerNormalizedHash(getUserName(), *quota->intervals, normalized_query_hash, current_time);
}


boost::shared_ptr<const EnabledQuota::Intervals> EnabledQuota::resolveIntervalsForHash(const SingleQuota & quota, UInt64 normalized_query_hash)
{
    /// Fast path: the intervals for this hash are already cached.
    {
        std::lock_guard lock(quota.resolved_intervals_mutex);
        auto * it = quota.resolved_intervals_cache.find(normalized_query_hash);
        if (it != quota.resolved_intervals_cache.end())
            return it->getMapped();
    }

    /// Cache miss: resolve outside the lock, then store the result.
    String key = std::to_string(normalized_query_hash);
    auto resolved = quota.interval_resolver(key);
    if (resolved)
    {
        std::lock_guard lock(quota.resolved_intervals_mutex);
        quota.resolved_intervals_cache[normalized_query_hash] = resolved;
    }
    return resolved;
}


/// Resolves the intervals a per-query counter must be accounted against for `quota`: the per-hash
/// intervals for `NORMALIZED_QUERY_HASH` quotas, or the shared session intervals for all others.
boost::shared_ptr<const EnabledQuota::Intervals> EnabledQuota::resolveTargetIntervals(const SingleQuota & quota, UInt64 normalized_query_hash)
{
    if (quota.interval_resolver)
        return resolveIntervalsForHash(quota, normalized_query_hash);
    return quota.intervals;
}


void EnabledQuota::usedForQuery(UInt64 normalized_query_hash, QuotaType quota_type, QuotaValue value, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target)
            Impl::used(getUserName(), *target, quota_type, value, current_time, check_exceeded);
    }
}


void EnabledQuota::usedForQuery(UInt64 normalized_query_hash, std::initializer_list<std::pair<QuotaType, QuotaValue>> usages, bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target)
            Impl::used(getUserName(), *target, usages, current_time, check_exceeded);
    }
}


void EnabledQuota::usedProfileEvents(
    UInt64 normalized_query_hash,
    std::initializer_list<const ProfileEvents::Counters::Snapshot *> counters,
    bool check_exceeded) const
{
    /// Gate on the conservative `has_profile_event_limits` hint rather than on `empty`: the hint is
    /// raised before a set with profile-event limits is published, while `empty` is lowered only after,
    /// so trusting `empty` here would let a query that has already seen the hint skip the charge.
    if (!hasProfileEventLimits())
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target)
            Impl::usedProfileEvents(getUserName(), *target, counters, current_time, check_exceeded);
    }
}


void EnabledQuota::checkExceededProfileEvents(UInt64 normalized_query_hash) const
{
    if (!hasProfileEventLimits())
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target)
            Impl::checkExceededProfileEvents(getUserName(), *target, current_time);
    }
}


void EnabledQuota::checkExceeded() const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        Impl::checkExceeded(getUserName(), *quota->intervals, current_time);
}


void EnabledQuota::checkExceeded(QuotaType quota_type) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        Impl::checkExceeded(getUserName(), *quota->intervals, quota_type, current_time);
}


void EnabledQuota::checkClientKeySupplied() const
{
    auto loaded = quotas.load();
    for (const auto & quota : *loaded)
    {
        if (!quota->requires_client_key)
            continue;
        throw Exception(
            ErrorCodes::QUOTA_REQUIRES_CLIENT_KEY,
            "Quota {} (for user {}) requires a client supplied key.",
            quota->intervals->quota_name,
            getUserName());
    }
}


bool EnabledQuota::isKeyedByClientAddress() const
{
    if (empty)
        return false;
    auto loaded = quotas.load();
    for (const auto & quota : *loaded)
    {
        if (quota->keyed_by_client_address)
            return true;
    }
    return false;
}


bool EnabledQuota::isKeyedByNormalizedQueryHash() const
{
    if (empty)
        return false;
    auto loaded = quotas.load();
    for (const auto & quota : *loaded)
    {
        if (quota->interval_resolver)
            return true;
    }
    return false;
}


namespace
{

using BucketPtr = EnabledQuota::Buckets::value_type;

/// Orders the buckets by address (see `EnabledQuota::getBucketsForQuery`).
bool bucketLess(const BucketPtr & lhs, const BucketPtr & rhs)
{
    return std::less<>{}(lhs.get(), rhs.get());
}

}


EnabledQuota::Buckets EnabledQuota::getBucketsForQuery(UInt64 normalized_query_hash) const
{
    Buckets buckets;
    if (empty)
        return buckets;
    auto loaded = quotas.load();
    buckets.reserve(loaded->size());
    for (const auto & quota : *loaded)
    {
        if (auto target = resolveTargetIntervals(*quota, normalized_query_hash))
            buckets.push_back(std::move(target));
    }
    std::sort(buckets.begin(), buckets.end(), bucketLess);
    /// Two quotas never share a bucket, but keep the buckets unique regardless, so that none is charged twice.
    buckets.erase(std::unique(buckets.begin(), buckets.end(), [](const auto & lhs, const auto & rhs) { return lhs.get() == rhs.get(); }), buckets.end());
    return buckets;
}


void EnabledQuota::intersectBuckets(Buckets & buckets, const Buckets & other)
{
    std::erase_if(buckets, [&](const auto & bucket) { return !std::binary_search(other.begin(), other.end(), bucket, bucketLess); });
}


void EnabledQuota::usedInBuckets(const Buckets & buckets, std::initializer_list<std::pair<QuotaType, QuotaValue>> usages, bool check_exceeded) const
{
    auto current_time = std::chrono::system_clock::now();
    for (const auto & bucket : buckets)
        Impl::used(getUserName(), *bucket, usages, current_time, check_exceeded);
}


void EnabledQuota::usedForQueryOutsideBuckets(
    UInt64 normalized_query_hash,
    const Buckets & excluded_buckets,
    std::initializer_list<std::pair<QuotaType, QuotaValue>> usages,
    bool check_exceeded) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target && !std::binary_search(excluded_buckets.begin(), excluded_buckets.end(), target, bucketLess))
            Impl::used(getUserName(), *target, usages, current_time, check_exceeded);
    }
}


void EnabledQuota::checkExceededForQuery(UInt64 normalized_query_hash, QuotaType quota_type) const
{
    if (empty)
        return;
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
    {
        auto target = resolveTargetIntervals(*quota, normalized_query_hash);
        if (target)
            Impl::checkExceeded(getUserName(), *target, quota_type, current_time);
    }
}


void EnabledQuota::reset(QuotaType quota_type) const
{
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    for (const auto & quota : *loaded)
        Impl::resetQuotaValue(*quota->intervals, quota_type, 0, current_time);
}

std::vector<QuotaUsage> EnabledQuota::getAllUsage() const
{
    auto loaded = quotas.load();
    auto current_time = std::chrono::system_clock::now();
    std::vector<QuotaUsage> result;
    result.reserve(loaded->size());
    for (const auto & quota : *loaded)
    {
        auto usage = quota->intervals->getUsage(current_time);
        if (usage)
            result.push_back(std::move(usage).value());
    }
    return result;
}
}
