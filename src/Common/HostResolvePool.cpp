#include <Common/HostResolvePool.h>

#include <Common/DNSResolver.h>
#include <Common/NameResolutionFilter.h>
#include <Common/FailPoint.h>
#include <Common/NetException.h>
#include <Common/thread_local_rng.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/logger_useful.h>

#include <mutex>
#include <algorithm>
#include <Poco/Timespan.h>


namespace ProfileEvents
{
    extern const Event AddressesDiscovered;
    extern const Event AddressesExpired;
    extern const Event AddressesMarkedAsFailed;
}

namespace CurrentMetrics
{
    extern const Metric AddressesActive;
    extern const Metric AddressesBanned;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int DNS_ERROR;
}

namespace FailPoints
{
    extern const char host_resolvers_pool_drop_cache_during_resolve[];
}

HostResolverMetrics HostResolver::getMetrics()
{
    return HostResolverMetrics{
        .discovered = ProfileEvents::AddressesDiscovered,
        .expired = ProfileEvents::AddressesExpired,
        .failed = ProfileEvents::AddressesMarkedAsFailed,
        .active_count = CurrentMetrics::AddressesActive,
        .banned_count = CurrentMetrics::AddressesBanned,
    };
}

HostResolver::WeakPtr HostResolver::getWeakFromThis()
{
    return weak_from_this();
}

HostResolver::HostResolver(String host_, Poco::Timespan history_)
    : HostResolver(
        [](const String & host_to_resolve) { return DNSResolver::instance().resolveHostAllInOriginOrder(host_to_resolve); },
        std::move(host_),
        history_)
{}

HostResolver::HostResolver(
    ResolveFunction && resolve_function_, String host_, Poco::Timespan history_)
    : host(std::move(host_))
    , history(history_)
    , resolve_interval(history_.totalMicroseconds() / 3)
    , resolve_function(std::move(resolve_function_))
{
    update();
}

HostResolver::~HostResolver()
{
    std::lock_guard lock(mutex);

    auto banned_count = 0;
    for (const auto & rec: records)
        banned_count += rec.failed;
    CurrentMetrics::sub(metrics.banned_count, banned_count);

    CurrentMetrics::sub(metrics.active_count, records.size());
    records.clear();
}

void HostResolver::Entry::setFail(bool refresh)
{
    skip_success_callback = true;

    if (auto lock = pool.lock())
        lock->setFail(address, refresh);
}

void HostResolver::Entry::setUnused()
{
    skip_success_callback = true;
}

HostResolver::Entry::~Entry()
{
    if (!skip_success_callback)
    {
        if (auto lock = pool.lock())
            lock->setSuccess(address);
    }
}

void HostResolver::update()
{
    ServerOwnedMemoryScope server_owned;

    auto next_gen = resolve_function(host);
    if (next_gen.empty())
        throw NetException(ErrorCodes::DNS_ERROR, "no endpoints resolved for host {}", host);

    std::sort(next_gen.begin(), next_gen.end());

    Poco::Timestamp now;

    std::lock_guard lock(mutex);
    updateImpl(now, next_gen);
}

void HostResolver::reset()
{
    std::lock_guard lock(mutex);

    CurrentMetrics::sub(metrics.active_count, records.size());
    records.clear();
}

void HostResolver::updateWeights()
{
    updateWeightsImpl();

    if (getTotalWeight() == 0 && !records.empty())
    {
        CurrentMetrics::sub(metrics.banned_count, records.size());
        for (auto & rec : records)
            rec.failed = false;

        updateWeightsImpl();
    }

    chassert((getTotalWeight() > 0 && !records.empty()) || records.empty());
}

HostResolver::Entry HostResolver::resolve()
{
    /// On every connection, not only on an update: the addresses are shared by all connections to the host,
    /// including internal ones. Only the host is known here; the HTTP connection pool checks the host together with
    /// the port before it resolves, and resolves inside `NameResolutionFilter::InternalScope`.
    NameResolutionFilter::check(host);

    if (isUpdateNeeded())
        update();

    std::lock_guard lock(mutex);
    return Entry(*this, selectBest());
}

void HostResolver::setSuccess(const Poco::Net::IPAddress & address)
{
    std::lock_guard lock(mutex);

    auto it = find(address);
    if (it == records.end())
        return;

    auto old_weight = it->getWeight();
    if (it->setSuccess())
        CurrentMetrics::sub(metrics.banned_count);
    auto new_weight = it->getWeight();

    if (old_weight != new_weight)
        updateWeights();
}

void HostResolver::setFail(const Poco::Net::IPAddress & address, bool refresh)
{
    Poco::Timestamp now;

    {
        std::lock_guard lock(mutex);

        auto it = find(address);
        if (it == records.end())
            return;

        if (it->setFail(now))
        {
            CurrentMetrics::add(metrics.banned_count);

            /// The address just transitioned to failed, so its weight is now zero.
            /// Recompute `weight_prefix_sum` right here, under the lock, before the
            /// DNS refresh in `update` below - which can throw (e.g. NXDOMAIN or an
            /// empty result) and never reach `updateImpl`/`updateWeights`. Without
            /// this, the failed address would keep its stale weight in the selection
            /// table and `selectBest` could keep handing it out even though it is
            /// known-bad.
            ///
            /// Use `updateWeightsImpl` (the plain prefix-sum recomputation), not
            /// `updateWeights`: the latter also runs the "all addresses banned"
            /// fallback that un-bans every record once the total weight reaches zero.
            /// Applying that fallback here - before the refresh - would un-ban the
            /// address we just failed, so a subsequent `update` that discovers a new
            /// healthy address would still keep the bad one selectable, losing the
            /// pessimization. The fallback is applied below only if the refresh fails.
            updateWeightsImpl();
        }
    }

    ProfileEvents::increment(metrics.failed);

    if (!refresh)
    {
        /// As after a failed refresh: keep at least one address selectable.
        std::lock_guard lock(mutex);
        updateWeights();
        return;
    }

    try
    {
        update();
    }
    catch (...)
    {
        /// The refresh failed, so no new address became available. If every cached
        /// address is now banned the selection table has zero total weight, which
        /// `selectBest` cannot handle. Apply the "all addresses banned" fallback now
        /// to keep at least one address selectable, then propagate the error.
        std::lock_guard lock(mutex);
        updateWeights();
        throw;
    }
}

Poco::Net::IPAddress HostResolver::selectBest()
{
    chassert(!records.empty());

    /// Every address can be banned at once, giving a zero total weight. This happens
    /// transiently and without holding the lock continuously: `setFail` zeroes the
    /// just-failed address's weight via `updateWeightsImpl` under the lock and then
    /// releases it to run the DNS refresh in `update`, which only re-adds weight
    /// afterwards (or the "all addresses banned" fallback in `updateWeights` does).
    /// A concurrent `resolve` can therefore observe a zero total weight here. Hand out
    /// a uniformly chosen address in that case instead of computing
    /// `getTotalWeight() - 1`, which would underflow to `SIZE_MAX` and make
    /// `partition_point` return `records.end()` - tripping the assertion below in debug
    /// builds and dereferencing the end iterator in release builds.
    const size_t total_weight = getTotalWeight();
    if (total_weight == 0)
        return records[std::uniform_int_distribution<size_t>(0, records.size() - 1)(thread_local_rng)].address;

    auto random_weight_picker = std::uniform_int_distribution<size_t>(0, total_weight - 1);
    size_t weight = random_weight_picker(thread_local_rng);
    auto it = std::partition_point(records.begin(), records.end(), [&](const Record & rec) { return rec.weight_prefix_sum <= weight; });
    chassert(it != records.end());
    return it->address;
}

HostResolver::Records::iterator HostResolver::find(const Poco::Net::IPAddress & addr) TSA_REQUIRES(mutex)
{
    auto it = std::lower_bound(
        records.begin(), records.end(), addr, [](const Record & rec, const Poco::Net::IPAddress & value) { return rec.address < value; });

    if (it != records.end() && it->address != addr)
        return records.end();

    return it;
}

bool HostResolver::isUpdateNeeded()
{
    Poco::Timestamp now;

    std::lock_guard lock(mutex);
    return last_resolve_time + resolve_interval < now || records.empty();
}

void HostResolver::updateImpl(Poco::Timestamp now, std::vector<Poco::Net::IPAddress> & next_gen)
    TSA_REQUIRES(mutex)
{
    const auto last_effective_resolve = now - history;

    Records merged;
    merged.reserve(records.size() + next_gen.size());

    auto it_before = records.begin();
    auto it_next = next_gen.begin();

    while (it_before != records.end() || it_next != next_gen.end())
    {
        if (it_next == next_gen.end() || (it_before != records.end() && it_before->address < *it_next))
        {
            if (it_before->resolve_time >= last_effective_resolve)
                merged.push_back(*it_before);
            else
            {
                CurrentMetrics::sub(metrics.active_count, 1);
                ProfileEvents::increment(metrics.expired, 1);
                if (it_before->failed)
                    CurrentMetrics::sub(metrics.banned_count);
            }
            ++it_before;
        }
        else if (it_before == records.end() || (it_next != next_gen.end() && *it_next < it_before->address))
        {
            /// there are could be duplicates in next_gen vector
            if (merged.empty() || merged.back().address != *it_next)
            {
                CurrentMetrics::add(metrics.active_count, 1);
                ProfileEvents::increment(metrics.discovered, 1);
                merged.push_back(Record(*it_next, now));
            }
            ++it_next;
        }
        else
        {
            merged.push_back(*it_before);
            merged.back().resolve_time = now;

            ++it_before;
            ++it_next;
        }
    }

    for (auto & record : merged)
    {
        if (!record.failed || !record.consecutive_fail_count)
            continue;

        /// Exponential increased time for each consecutive fail
        auto banned_until = now - Poco::Timespan(history.totalMicroseconds() * (1ull << (record.consecutive_fail_count - 1)));
        if (record.fail_time < banned_until)
        {
            record.failed = false;
            CurrentMetrics::sub(metrics.banned_count);
        }
    }

    chassert(std::is_sorted(merged.begin(), merged.end()));
    // check that merged contains unuque elements
    chassert(std::adjacent_find(merged.begin(), merged.end()) == merged.end());

    last_resolve_time = now;
    records.swap(merged);

    if (records.empty())
        throw NetException(ErrorCodes::DNS_ERROR, "no endpoints resolved for host {}", host);

    updateWeights();
}


size_t HostResolver::getTotalWeight() const
{
    if (records.empty())
        return 0;
    return records.back().weight_prefix_sum;
}


void HostResolver::updateWeightsImpl()
{
    size_t total_weight_next = 0;

    for (auto & rec: records)
    {
        total_weight_next += rec.getWeight();
        rec.weight_prefix_sum = total_weight_next;
    }
}

HostResolversPool & HostResolversPool::instance()
{
    static HostResolversPool instance;
    return instance;
}

void HostResolversPool::dropCache()
{
    std::lock_guard lock(mutex);
    host_pools.clear();
    ++generation;
}

HostResolver::Ptr HostResolversPool::getResolver(const String & host)
{
    UInt64 generation_before_resolve = 0;
    {
        std::lock_guard lock(mutex);

        auto it = host_pools.find(host);
        if (it != host_pools.end())
            return it->second;

        generation_before_resolve = generation;
    }

    /// Creating a `HostResolver` resolves the host, which can take seconds when DNS is slow
    /// or unreachable. Do it outside of the pool-wide lock, otherwise one slow lookup blocks
    /// the requests to all other hosts as well as `dropCache`.
    auto resolver = HostResolver::create(host);

    /// Simulates `dropCache` called by another thread during the resolution.
    fiu_do_on(FailPoints::host_resolvers_pool_drop_cache_during_resolve, { dropCache(); });

    std::lock_guard lock(mutex);

    /// If the cache was dropped during the resolution, the result may predate the drop.
    /// Use it for this request only, so that the requests started after the drop resolve the host again.
    if (generation != generation_before_resolve)
    {
        LOG_DEBUG(getLogger("HostResolversPool"), "Not caching the resolver for host {}, because the cache was dropped during the resolution", host);
        return resolver;
    }

    /// If several threads create a resolver for the same host concurrently, the first one inserted wins.
    return host_pools.emplace(host, std::move(resolver)).first->second;
}

void HostResolversPool::injectResolverForTest(const String & host, HostResolver::Ptr resolver)
{
    std::lock_guard lock(mutex);
    host_pools[host] = std::move(resolver);
}

}
