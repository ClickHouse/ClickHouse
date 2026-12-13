#pragma once

#include <Access/Common/QuotaDefs.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/UUID.h>
#include <Poco/Net/IPAddress.h>
#include <boost/container/flat_set.hpp>
#include <boost/noncopyable.hpp>
#include <boost/smart_ptr/atomic_shared_ptr.hpp>
#include <atomic>
#include <chrono>
#include <functional>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>


namespace DB
{
struct QuotaUsage;


/// Instances of `EnabledQuota` are used to track resource consumption.
class EnabledQuota : public boost::noncopyable
{
private:
    struct Intervals;

public:
    struct Params
    {
        UUID user_id;
        String user_name;
        boost::container::flat_set<UUID> enabled_roles;
        Poco::Net::IPAddress client_address;
        String forwarded_address;
        String client_key;

        [[nodiscard]] auto toTuple() const { return std::tie(user_id, enabled_roles, user_name, client_address, forwarded_address, client_key); }
        friend bool operator ==(const Params & lhs, const Params & rhs) { return lhs.toTuple() == rhs.toTuple(); }
        friend bool operator !=(const Params & lhs, const Params & rhs) { return !(lhs == rhs); }
        friend bool operator <(const Params & lhs, const Params & rhs) { return lhs.toTuple() < rhs.toTuple(); }
        friend bool operator >(const Params & lhs, const Params & rhs) { return rhs < lhs; }
        friend bool operator <=(const Params & lhs, const Params & rhs) { return !(rhs < lhs); }
        friend bool operator >=(const Params & lhs, const Params & rhs) { return !(lhs < rhs); }
    };

    ~EnabledQuota();

    /// Tracks resource consumption. If the quota exceeded and `check_exceeded == true`, throws an exception.
    void used(QuotaType quota_type, QuotaValue value, bool check_exceeded = true) const;
    void used(const std::pair<QuotaType, QuotaValue> & usage1, bool check_exceeded = true) const;
    void used(const std::pair<QuotaType, QuotaValue> & usage1, const std::pair<QuotaType, QuotaValue> & usage2, bool check_exceeded = true) const;
    void used(const std::pair<QuotaType, QuotaValue> & usage1, const std::pair<QuotaType, QuotaValue> & usage2, const std::pair<QuotaType, QuotaValue> & usage3, bool check_exceeded = true) const;
    void used(const std::vector<std::pair<QuotaType, QuotaValue>> & usages, bool check_exceeded = true) const;

    /// Tracks per-normalized-query-hash quota. Increments the per-hash counter and checks
    /// against the `QUERIES_PER_NORMALIZED_HASH` limit.
    void usedPerNormalizedHash(UInt64 normalized_query_hash) const;

    /// Tracks consumption of a per-query counter (e.g. `QUERIES`, `QUERY_SELECTS`, `ERRORS`,
    /// `READ_ROWS`, `RESULT_ROWS`, `WRITTEN_ROWS`, `WRITTEN_BYTES`) against every governing quota. For
    /// `NORMALIZED_QUERY_HASH` quotas the consumption is accounted against the intervals resolved
    /// for `normalized_query_hash`; for all other quotas it is accounted against the shared session
    /// intervals. For each quota the target intervals are resolved once, so passing several usages
    /// together is cheaper than calling this function repeatedly.
    void usedForQuery(UInt64 normalized_query_hash, QuotaType quota_type, QuotaValue value, bool check_exceeded = true) const;
    /// The multi-counter overload takes `std::initializer_list` (stack-backed, no heap allocation): the
    /// hot read/result callbacks (`ReadProgressCallback`, `LimitsCheckingTransform`) pass a braced list
    /// on every progress/result chunk. All the counters are accounted before any of them is checked, so
    /// an overflow of one counter does not leave the others underreported for the same chunk of work.
    void usedForQuery(UInt64 normalized_query_hash, std::initializer_list<std::pair<QuotaType, QuotaValue>> usages, bool check_exceeded = true) const;

    /// Returns whether no quota governs this user/context, so there is nothing to track and nothing to check.
    /// This is a single atomic flag maintained by `QuotaCache`, the one the tracking functions start with.
    [[nodiscard]] bool isEmpty() const { return empty.load(); }

    /// Returns whether any of the governing quotas defines a limit over a profile event.
    /// This is a single atomic flag maintained by `QuotaCache`, so the check is cheap; callers
    /// use it to avoid taking a snapshot of the query's profile events counters when no quota
    /// needs it, keeping the feature close to zero-cost when unused. The flag is a conservative
    /// hint: it may be `true` while the published set has no such limits (then there is nothing
    /// to account), but it is never `false` while the published set has them.
    /// The load is sequentially consistent, like the stores in `QuotaCache` and the publication of
    /// `quotas`, so the reader participates in the publication order the invariant relies on.
    bool hasProfileEventLimits() const { return has_profile_event_limits.load(); }

    /// Tracks consumption of profile events against every governing quota that defines limits
    /// over profile events. `counters` are the counters accumulated by one finished query (for a
    /// distributed query: the local counters and what the remote servers reported; null entries
    /// are skipped), so this is called once per query at its end. All of them are charged as one
    /// usage at a single point in time, so one query never straddles two quota intervals. If a
    /// quota is exceeded and `check_exceeded == true`, throws an exception.
    void usedProfileEvents(
        UInt64 normalized_query_hash,
        std::initializer_list<const ProfileEvents::Counters::Snapshot *> counters,
        bool check_exceeded) const;

    /// Checks if any of the governing quotas is exceeded for any of the profile events it
    /// defines limits over. If so, throws an exception.
    void checkExceededProfileEvents(UInt64 normalized_query_hash) const;

    /// Checks if any of the governing quotas is exceeded. If so, throws an exception.
    void checkExceeded() const;
    void checkExceeded(QuotaType quota_type) const;

    /// Throws if a governing quota is keyed by `client_key` and this context supplied none. Authentication
    /// is metered before a client key can exist, so only the query path calls this.
    void checkClientKeySupplied() const;

    /// Returns whether any of the governing quotas is keyed by the client address (`ip_address`,
    /// `forwarded_ip_address` or `client_key_or_ip_address`), i.e. whether its bucket depends on the address.
    bool isKeyedByClientAddress() const;

    /// Returns whether any of the governing quotas is keyed by `normalized_query_hash`, i.e. whether its bucket depends on the query.
    bool isKeyedByNormalizedQueryHash() const;

    /// The buckets of the governing quotas, ordered by address. A bucket holds the counters of one value of the key of
    /// a quota, and it is shared by all the quota objects that charge it (see `QuotaCache::QuotaInfo::getOrBuildIntervals`),
    /// so the buckets of the queries of different contexts can be compared: the quota objects of two contexts can differ
    /// by what none of the governing quotas is keyed by (e.g. the client key under a quota keyed by the user name), and
    /// still charge the same buckets.
    using Buckets = VectorWithMemoryTracking<boost::shared_ptr<const Intervals>>;

    /// Returns the buckets `usedForQuery` charges for the query with `normalized_query_hash`.
    Buckets getBucketsForQuery(UInt64 normalized_query_hash) const;

    /// Leaves in `buckets` only the ones that are also in `other`. Both are ordered by address, as `getBucketsForQuery` returns them.
    static void intersectBuckets(Buckets & buckets, const Buckets & other);

    /// Same as `usedForQuery`, but charges `buckets` (e.g. the buckets common to several queries, see `getBucketsForQuery`)
    /// instead of the buckets of the governing quotas. This object only provides the user name for the exception.
    void usedInBuckets(const Buckets & buckets, std::initializer_list<std::pair<QuotaType, QuotaValue>> usages, bool check_exceeded = true) const;

    /// Same as `usedForQuery`, but does not charge the buckets in `excluded_buckets` (ordered by address, see `getBucketsForQuery`).
    void usedForQueryOutsideBuckets(
        UInt64 normalized_query_hash,
        const Buckets & excluded_buckets,
        std::initializer_list<std::pair<QuotaType, QuotaValue>> usages,
        bool check_exceeded = true) const;

    /// Same as `checkExceeded(quota_type)`, but for `NORMALIZED_QUERY_HASH` quotas the check is
    /// performed against the intervals resolved for `normalized_query_hash`.
    void checkExceededForQuery(UInt64 normalized_query_hash, QuotaType quota_type) const;

    void reset(QuotaType quota_type) const;

    /// Returns the information about consumption of all governing quotas.
    std::vector<QuotaUsage> getAllUsage() const;


private:
    friend class QuotaCache;
    explicit EnabledQuota(const Params & params_);
    EnabledQuota() {} /// NOLINT

    const String & getUserName() const { return params.user_name; }

    struct Interval
    {
        /// A limit over a single profile event. Unlike the predefined counters, profile events
        /// are tracked sparsely: an interval only carries entries for the events its quota
        /// explicitly mentions, so the common case (no such limits) costs nothing.
        struct ProfileEventLimit
        {
            ProfileEvents::Event event = ProfileEvents::Event(0);
            QuotaValue max = 0; /// 0 means "no limit, track only", same as for the predefined counters.
            mutable std::atomic<QuotaValue> used{0};

            ProfileEventLimit() = default;
            ProfileEventLimit(const ProfileEventLimit & src) { *this = src; }
            ProfileEventLimit & operator =(const ProfileEventLimit & src)
            {
                if (this == &src)
                    return *this;

                event = src.event;
                max = src.max;
                used.store(src.used.load());
                return *this;
            }
        };

        mutable std::atomic<QuotaValue> used[static_cast<size_t>(QuotaType::MAX)];
        QuotaValue max[static_cast<size_t>(QuotaType::MAX)]{};

        /// Limits over profile events; empty unless the quota defines them.
        std::vector<ProfileEventLimit> profile_event_limits;

        std::chrono::seconds duration = std::chrono::seconds::zero();
        bool randomize_interval = false;
        mutable std::atomic<std::chrono::system_clock::duration> end_of_interval;

        /// Serializes the rollover to a new interval in `getEndOfInterval`.
        mutable std::mutex rollover_mutex;

        /// Per-normalized-query-hash counters for `QUERIES_PER_NORMALIZED_HASH`.
        mutable std::mutex per_hash_mutex;
        mutable HashMap<UInt64, QuotaValue> per_hash_used;

        Interval(std::chrono::seconds duration_, bool randomize_interval_, std::chrono::system_clock::time_point current_time_);

        Interval(const Interval & src) { *this = src; }
        Interval & operator =(const Interval & src);

        std::chrono::system_clock::time_point getEndOfInterval(std::chrono::system_clock::time_point current_time) const;
        std::chrono::system_clock::time_point getEndOfInterval(std::chrono::system_clock::time_point current_time, bool & counters_were_reset) const;
    };

    struct Intervals
    {
        std::vector<Interval> intervals;
        std::optional<UUID> quota_id;
        String quota_name;
        String quota_key;

        [[nodiscard]] std::optional<QuotaUsage> getUsage(std::chrono::system_clock::time_point current_time) const;
    };

    /// Callback type for resolving intervals lazily per normalized query hash.
    /// Used when the quota is keyed by `NORMALIZED_QUERY_HASH`.
    using IntervalResolver = std::function<boost::shared_ptr<const Intervals>(const String & key)>;

    /// Tracks consumption of a single quota governing this user/context. A user/context may be
    /// governed by several quotas at once (e.g. one keyed by IP address and another by normalized
    /// query hash); each of them is represented by a `SingleQuota` and all of them are enforced.
    struct SingleQuota
    {
        /// Session-level intervals. For most key types these hold the counters directly.
        /// For `NORMALIZED_QUERY_HASH` quotas the actual counters are resolved lazily per query
        /// hash (see `interval_resolver`); these intervals then only carry the shared
        /// `QUERIES_PER_NORMALIZED_HASH` bookkeeping.
        boost::shared_ptr<const Intervals> intervals;

        /// Non-null only for `NORMALIZED_QUERY_HASH` quotas: resolves intervals per query hash.
        IntervalResolver interval_resolver;

        /// This quota is keyed by `client_key` and the context supplied none, so it cannot be metered.
        /// Published with the set, so it is refreshed in place whenever quota definitions change;
        /// see `checkClientKeySupplied`.
        bool requires_client_key = false;

        /// This quota is keyed by the client address; see `isKeyedByClientAddress`.
        bool keyed_by_client_address = false;

        /// Cache of resolved intervals per normalized query hash.
        mutable std::mutex resolved_intervals_mutex;
        mutable HashMap<UInt64, boost::shared_ptr<const Intervals>> resolved_intervals_cache;
    };

    /// All quotas governing this user/context. Swapped atomically by `QuotaCache` whenever quota
    /// definitions change.
    using Quotas = std::vector<std::unique_ptr<SingleQuota>>;

    /// Resolves (and caches) the per-hash intervals of `quota` for `normalized_query_hash`.
    /// `quota.interval_resolver` must be set.
    static boost::shared_ptr<const Intervals> resolveIntervalsForHash(const SingleQuota & quota, UInt64 normalized_query_hash);

    /// Resolves the intervals a per-query counter must be accounted against: the per-hash intervals
    /// for `NORMALIZED_QUERY_HASH` quotas, or the shared session intervals for all other quotas.
    static boost::shared_ptr<const Intervals> resolveTargetIntervals(const SingleQuota & quota, UInt64 normalized_query_hash);

    struct Impl;

    const Params params;
    boost::atomic_shared_ptr<const Quotas> quotas; /// atomically changed by QuotaCache when quotas change
    std::atomic<bool> empty = false; /// Use a separate flag to avoid loading `quotas`, which is way more expensive than an atomic bool
    std::atomic<bool> has_profile_event_limits = false; /// Conservative hint: whether any governing quota defines a limit over a profile event; maintained by QuotaCache, see `hasProfileEventLimits`.
};

}
