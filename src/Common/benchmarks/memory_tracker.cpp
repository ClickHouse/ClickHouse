/// Cost of the memory accounting of queries: `CurrentMemoryTracker`, the tree of `MemoryTracker`s and `OvercommitTracker`.
///
/// The threads of a case account allocations as the threads of queries do, without running queries: a thread tracker under
/// a query, a user and a server tracker. Only the accounting runs, no memory is allocated, so the sizes can be of any
/// magnitude and the limits are artificial. All queries belong to one user.
///
/// Groups:
///   - `Unlimited`: the usage is far below the limit, as in normal operation.
///     - `batched`: `size` bytes are allocated and freed. Small sizes stay in the untracked memory of the thread.
///     - `flushed`: the same, but every call reaches the shared trackers. The worst case for their contention.
///     - `aggregation`: blocks of 1 MiB are allocated, checked against the limit and freed, while a hash table grows
///       twofold from 1 to 256 MiB, and everything is freed at the end.
///   - `Waiting`: the server is over the limit, and `waiters` queries wait in the overcommit tracker for the whole time.
///     The threads are not limited (`allocNoThrow`), as most `operator new` calls. Shows how the waiting of some queries
///     slows down the others.
///     - `over_limit`: no waiter can continue, even one that asks for zero bytes.
///     - `nothing_fits`: there is free memory, but less than any waiter asks for.
///   - `Limited`: the threads compete for memory and wait for each other. The query picked to stop never reacts, so every
///     wait ends when memory is freed.
///     - `handoff`: there is memory for `slots` allocations at a time.
///     - `check`: a quarter of the threads allocate without a limit, and the server is over the limit while more than half
///       of them hold memory. The others call `CurrentMemoryTracker::check`, which causes most of the waits in a server.
///   - `Overload`: queries grow until the limit is reached, and the picked query stops, as in an overloaded server. The
///     limit is `percent` of what all queries together need. A query allocates 1/8 of its memory at a time. When it is
///     refused memory, it frees what it has, and the next one starts. With `unchecked:1` it checks the limit and then
///     allocates without a limit, as a thread whose untracked memory is flushed.
///
/// Counters. One operation is one call that allocates, checks or frees:
///   - `ops`: operations per second.
///   - `cpu_ns`: CPU time of the process per operation.
///   - `switches`: context switches per operation.
///   - `alloc_p50`, `alloc_p99`, `alloc_max`, and the same for `free`: latency in nanoseconds, including about 25 ns for
///     reading the clock. Every 17th operation is measured in `Unlimited`, all of them in the other groups. An allocation
///     that waits includes the wait.
///   - `refused`: refused allocations per second.
///   - `queries`: queries per second that got all their memory.
///   - `usage`: the highest memory in use, sampled every 100 us, relative to the limit.
///
/// For example:
///   benchmark_memory_tracker --benchmark_filter='^Limited/' --benchmark_counters_tabular=true

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/OvercommitTracker.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/ProcessList.h>
#include <base/defines.h>
#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <functional>
#include <limits>
#include <memory>
#include <shared_mutex>
#include <thread>
#include <tuple>
#include <vector>

#include <sys/resource.h>

namespace CurrentMetrics
{
    extern const Metric ThreadsInOvercommitTracker;
}

using namespace DB;

namespace
{

constexpr Int64 KiB = 1024;
constexpr Int64 MiB = 1024 * KiB;
constexpr Int64 GiB = 1024 * MiB;

constexpr auto warmup_duration = std::chrono::milliseconds(200);
constexpr auto window_duration = std::chrono::seconds(1);

/// The server default of `memory_usage_overcommit_max_wait_microseconds`.
constexpr UInt64 default_wait_us = 5'000'000;
constexpr UInt64 endless_wait_us = 3'600'000'000;

UInt64 nowNanoseconds()
{
    return static_cast<UInt64>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

/// A histogram of latencies with 16 buckets for every power of two, so a quantile is precise to about 6%.
class Latencies
{
public:
    void add(UInt64 nanoseconds)
    {
        ++buckets[index(nanoseconds)];
        ++count;
        max_value = std::max(max_value, nanoseconds);
    }

    void merge(const Latencies & other)
    {
        for (size_t i = 0; i < buckets.size(); ++i)
            buckets[i] += other.buckets[i];
        count += other.count;
        max_value = std::max(max_value, other.max_value);
    }

    [[nodiscard]] double quantile(double level) const
    {
        const auto rank = static_cast<UInt64>(level * static_cast<double>(count));
        UInt64 seen = 0;
        for (size_t i = 0; i < buckets.size(); ++i)
        {
            seen += buckets[i];
            if (seen > rank)
                return static_cast<double>(std::min(lowerBound(i), max_value));
        }
        return static_cast<double>(max_value);
    }

    [[nodiscard]] double max() const { return static_cast<double>(max_value); }

private:
    static constexpr size_t precision_bits = 4;
    static constexpr size_t sub_buckets = 1 << precision_bits;

    static size_t index(UInt64 value)
    {
        if (value < sub_buckets)
            return value;
        const size_t shift = std::bit_width(value) - precision_bits - 1;
        return (shift + 1) * sub_buckets + ((value >> shift) - sub_buckets);
    }

    static UInt64 lowerBound(size_t index)
    {
        if (index < sub_buckets)
            return index;
        return (sub_buckets + index % sub_buckets) << (index / sub_buckets - 1);
    }

    std::array<UInt64, 64 * sub_buckets> buckets{};
    UInt64 count = 0;
    UInt64 max_value = 0;
};

/// Picks the query with the most memory, or a query that never reacts if there is one.
struct OvercommitTrackerForBenchmark final : GlobalOvercommitTracker
{
    using GlobalOvercommitTracker::GlobalOvercommitTracker;

    void addQuery(MemoryTracker * query) { queries.push_back(query); }

    void setIdleVictim(MemoryTracker * query) { idle_victim = query; }

    void stopWaiting()
    {
        MemoryTracker * picked = nullptr;
        {
            std::shared_lock lock(overcommit_m);
            picked = picked_tracker;
        }
        if (picked)
            onQueryStop(picked);
    }

protected:
    void pickQueryToExcludeImpl() override
    {
        picked_tracker = idle_victim;
        if (idle_victim)
            return;
        Int64 max_usage = -1;
        for (auto * query : queries)
        {
            if (query->get() > max_usage)
            {
                max_usage = query->get();
                picked_tracker = query;
            }
        }
    }

private:
    std::vector<MemoryTracker *> queries;
    MemoryTracker * idle_victim = nullptr;
};

/// The trackers of a server with one user and a number of queries.
struct Server
{
    Server(Int64 limit_, size_t num_queries, UInt64 wait_us = default_wait_us)
        : limit(limit_)
    {
        server.setHardLimit(limit);
        server.setOvercommitTracker(&overcommit);
        for (size_t i = 0; i < num_queries; ++i)
        {
            auto & query = *queries.emplace_back(std::make_unique<MemoryTracker>(&user, VariableContext::Process, false));
            query.setOvercommitWaitingTime(wait_us);
            overcommit.addQuery(&query);
        }
    }

    ~Server() { server.resetOvercommitTracker(); }

    /// Memory that stays in use for the whole time.
    void occupy(Int64 size)
    {
        occupied += size;
        server.adjustWithUntrackedMemory(size);
    }

    /// Lets every thread leave the overcommit tracker.
    void unblock()
    {
        server.setHardLimit(0);
        overcommit.stopWaiting();
    }

    const Int64 limit;
    Int64 occupied = 0;
    ProcessList process_list;
    OvercommitTrackerForBenchmark overcommit{&process_list};
    MemoryTracker server{nullptr, VariableContext::Global, false};
    MemoryTracker user{&server, VariableContext::User, false};
    MemoryTracker idle_victim{&user, VariableContext::Process, false};
    std::vector<std::unique_ptr<MemoryTracker>> queries;
};

/// What a thread has done. Only the operations inside the measured window are counted.
class alignas(128) Client
{
public:
    Client(const std::atomic<bool> & measuring_, size_t sample_period_)
        : measuring(measuring_)
        , sample_period(sample_period_)
    {
    }

    /// Calls `CurrentMemoryTracker::alloc`. Returns false if the memory is refused.
    bool alloc(Int64 size)
    {
        const bool allowed = measureLimited([&] { std::ignore = CurrentMemoryTracker::alloc(size); });
        if (allowed)
            in_use.store(in_use.load(std::memory_order_relaxed) + size, std::memory_order_relaxed);
        return allowed;
    }

    /// Calls `CurrentMemoryTracker::check`. Returns false if the usage is over the limit.
    bool check()
    {
        return measureLimited([] { CurrentMemoryTracker::check(); });
    }

    void allocWithoutLimit(Int64 size)
    {
        measure(alloc_latencies, [&] { std::ignore = CurrentMemoryTracker::allocNoThrow(size); });
        in_use.store(in_use.load(std::memory_order_relaxed) + size, std::memory_order_relaxed);
    }

    void free(Int64 size)
    {
        in_use.store(in_use.load(std::memory_order_relaxed) - size, std::memory_order_relaxed);
        measure(free_latencies, [&] { std::ignore = CurrentMemoryTracker::free(size); });
    }

    void queryFinished()
    {
        if (measuring.load(std::memory_order_relaxed))
            ++queries;
    }

    Latencies alloc_latencies;
    Latencies free_latencies;
    UInt64 operations = 0;
    UInt64 refused = 0;
    UInt64 queries = 0;
    std::atomic<Int64> in_use{0};

private:
    template <typename F>
    ALWAYS_INLINE bool measureLimited(F && f)
    {
        bool allowed = true;
        measure(alloc_latencies, [&]
        {
            try
            {
                f();
            }
            catch (const Exception &)
            {
                allowed = false;
            }
        });
        if (!allowed && measuring.load(std::memory_order_relaxed))
            ++refused;
        return allowed;
    }

    template <typename F>
    ALWAYS_INLINE void measure(Latencies & latencies, F && f)
    {
        ++sequence;
        if (sequence % sample_period != 0)
        {
            f();
            operations += measuring.load(std::memory_order_relaxed);
            return;
        }
        const UInt64 start = nowNanoseconds();
        f();
        const UInt64 elapsed = nowNanoseconds() - start;
        if (measuring.load(std::memory_order_relaxed))
        {
            ++operations;
            latencies.add(elapsed);
        }
    }

    const std::atomic<bool> & measuring;
    const size_t sample_period;
    size_t sequence = 0;
};

/// Runs in a thread of a query until `stop`. `thread` is the index of the thread.
using Body = std::function<void(Client & client, size_t thread, const std::atomic<bool> & stop)>;

struct Options
{
    size_t threads = 1;
    /// Threads that run `waiter`, their operations do not count.
    size_t waiters = 0;
    size_t sample_period = 1;
    bool every_call_is_flushed = false;
    bool report_usage = false;
};

/// The process-wide counters that are compared over the window.
struct Usage
{
    double cpu_ns = 0;
    double switches = 0;

    static Usage now()
    {
        rusage usage{};
        getrusage(RUSAGE_SELF, &usage);
        auto nanoseconds = [](const timeval & time) { return static_cast<double>(time.tv_sec) * 1e9 + static_cast<double>(time.tv_usec) * 1e3; };
        return {nanoseconds(usage.ru_utime) + nanoseconds(usage.ru_stime), static_cast<double>(usage.ru_nvcsw + usage.ru_nivcsw)};
    }
};

/// Thread `i` belongs to query `i % queries`, and the waiters take the queries after the ones of the threads.
void run(benchmark::State & state, Server & server, const Options & options, const Body & body, const Body & waiter = {})
{
    MainThreadStatus::getInstance();

    for (auto _ [[maybe_unused]] : state)
    {
        std::atomic<bool> measuring{false};
        std::atomic<bool> stop{false};
        std::atomic<size_t> finished{0};

        const size_t total = options.threads + options.waiters;
        std::vector<std::unique_ptr<Client>> clients;
        for (size_t i = 0; i < total; ++i)
            clients.push_back(std::make_unique<Client>(measuring, options.sample_period));

        auto start_thread = [&](size_t i, const Body & thread_body)
        {
            return std::thread([&, i]
            {
                {
                    ThreadStatus thread_status;
                    thread_status.memory_tracker.setParent(server.queries[i % server.queries.size()].get());
                    if (options.every_call_is_flushed)
                        thread_status.untracked_memory_limit = 0;
                    thread_body(*clients[i], i, stop);
                }
                ++finished;
            });
        };

        std::vector<std::thread> threads;
        for (size_t i = options.threads; i < total; ++i)
            threads.push_back(start_thread(i, waiter));
        if (options.waiters)
        {
            while (CurrentMetrics::get(CurrentMetrics::ThreadsInOvercommitTracker) < static_cast<Int64>(options.waiters))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        for (size_t i = 0; i < options.threads; ++i)
            threads.push_back(start_thread(i, body));

        std::this_thread::sleep_for(warmup_duration);

        const Usage usage_before = Usage::now();
        measuring = true;
        const auto window_start = std::chrono::steady_clock::now();
        Int64 max_in_use = 0;
        if (options.report_usage)
        {
            while (std::chrono::steady_clock::now() - window_start < window_duration)
            {
                Int64 in_use = server.occupied;
                for (const auto & client : clients)
                    in_use += client->in_use.load(std::memory_order_relaxed);
                max_in_use = std::max(max_in_use, in_use);
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
        }
        else
            std::this_thread::sleep_for(window_duration);
        measuring = false;
        const auto window_end = std::chrono::steady_clock::now();
        const Usage usage_after = Usage::now();

        stop = true;
        while (finished < total)
        {
            server.unblock();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        for (auto & thread : threads)
            thread.join();

        Latencies alloc_latencies;
        Latencies free_latencies;
        double operations = 0;
        double refused = 0;
        double queries = 0;
        for (size_t i = 0; i < options.threads; ++i)
        {
            alloc_latencies.merge(clients[i]->alloc_latencies);
            free_latencies.merge(clients[i]->free_latencies);
            operations += static_cast<double>(clients[i]->operations);
            refused += static_cast<double>(clients[i]->refused);
            queries += static_cast<double>(clients[i]->queries);
        }

        const double seconds = std::chrono::duration<double>(window_end - window_start).count();
        state.SetIterationTime(seconds);
        state.counters["ops"] = operations / seconds;
        state.counters["cpu_ns"] = (usage_after.cpu_ns - usage_before.cpu_ns) / std::max(operations, 1.0);
        state.counters["switches"] = (usage_after.switches - usage_before.switches) / std::max(operations, 1.0);
        state.counters["alloc_p50"] = alloc_latencies.quantile(0.5);
        state.counters["alloc_p99"] = alloc_latencies.quantile(0.99);
        state.counters["alloc_max"] = alloc_latencies.max();
        state.counters["free_p50"] = free_latencies.quantile(0.5);
        state.counters["free_p99"] = free_latencies.quantile(0.99);
        state.counters["free_max"] = free_latencies.max();
        state.counters["refused"] = refused / seconds;
        if (options.report_usage)
        {
            state.counters["queries"] = queries / seconds;
            state.counters["usage"] = static_cast<double>(max_in_use) / static_cast<double>(server.limit);
        }
    }
}

/// Odd, so that both allocations and frees are measured.
constexpr size_t unlimited_sample_period = 17;

constexpr Int64 far_limit = std::numeric_limits<Int64>::max() / 2;

/// Args: size, threads, shared_query.
void unlimited(benchmark::State & state, bool flushed)
{
    const Int64 size = state.range(0);
    const auto threads = static_cast<size_t>(state.range(1));
    Server server(far_limit, state.range(2) ? 1 : threads);
    run(state, server, {.threads = threads, .sample_period = unlimited_sample_period, .every_call_is_flushed = flushed},
        [&](Client & client, size_t, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                client.alloc(size);
                client.free(size);
            }
        });
}

/// Args: threads, shared_query.
void unlimitedAggregation(benchmark::State & state)
{
    const auto threads = static_cast<size_t>(state.range(0));
    Server server(far_limit, state.range(1) ? 1 : threads);
    run(state, server, {.threads = threads, .sample_period = unlimited_sample_period},
        [&](Client & client, size_t, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                Int64 hash_table = 1 * MiB;
                client.alloc(hash_table);
                while (hash_table < 256 * MiB)
                {
                    for (size_t block = 0; block < 16; ++block)
                    {
                        client.alloc(1 * MiB);
                        client.check();
                        client.free(1 * MiB);
                    }
                    client.alloc(2 * hash_table);
                    client.free(hash_table);
                    hash_table *= 2;
                }
                client.free(hash_table);
            }
        });
}

/// Args: waiters, threads.
void waiting(benchmark::State & state, bool something_is_free)
{
    const auto waiters = static_cast<size_t>(state.range(0));
    const auto threads = static_cast<size_t>(state.range(1));
    constexpr Int64 waiter_size = 1 * GiB;
    constexpr Int64 size = 1 * MiB;
    constexpr Int64 limit = 1024 * GiB;

    Server server(limit, threads + waiters, endless_wait_us);
    server.overcommit.setIdleVictim(&server.idle_victim);
    server.occupy(something_is_free ? limit - waiter_size / 2 : limit + 1 * GiB);
    run(state, server, {.threads = threads, .waiters = waiters, .every_call_is_flushed = true},
        [&](Client & client, size_t, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                client.allocWithoutLimit(size);
                client.free(size);
            }
        },
        [&](Client & client, size_t, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                if (client.alloc(waiter_size))
                    client.free(waiter_size);
            }
        });
}

/// Args: slots, threads.
void limitedHandoff(benchmark::State & state)
{
    const auto slots = state.range(0);
    const auto threads = static_cast<size_t>(state.range(1));
    constexpr Int64 size = 1 * GiB;

    Server server(slots * size, threads);
    server.overcommit.setIdleVictim(&server.idle_victim);
    run(state, server, {.threads = threads, .every_call_is_flushed = true},
        [&](Client & client, size_t, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                if (client.alloc(size))
                    client.free(size);
            }
        });
}

/// Args: threads.
void limitedCheck(benchmark::State & state)
{
    const auto threads = static_cast<size_t>(state.range(0));
    const size_t allocating_threads = threads / 4;
    constexpr Int64 size = 1 * GiB;

    Server server(static_cast<Int64>(allocating_threads / 2) * size, threads);
    server.overcommit.setIdleVictim(&server.idle_victim);
    run(state, server, {.threads = threads, .every_call_is_flushed = true},
        [&](Client & client, size_t thread, const std::atomic<bool> & stop)
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                if (thread < allocating_threads)
                {
                    client.allocWithoutLimit(size);
                    client.free(size);
                }
                else
                    client.check();
            }
        });
}

/// Args: threads, percent, unchecked.
void overload(benchmark::State & state)
{
    const auto threads = static_cast<size_t>(state.range(0));
    const auto percent = state.range(1);
    const bool unchecked = state.range(2) != 0;
    constexpr Int64 steps = 8;
    constexpr Int64 step_size = 128 * MiB;

    Server server(static_cast<Int64>(threads) * steps * step_size * percent / 100, threads);
    run(state, server, {.threads = threads, .every_call_is_flushed = true, .report_usage = true},
        [&](Client & client, size_t thread, const std::atomic<bool> & stop)
        {
            auto allocate = [&]
            {
                if (!unchecked)
                    return client.alloc(step_size);
                if (!client.check())
                    return false;
                client.allocWithoutLimit(step_size);
                return true;
            };

            while (!stop.load(std::memory_order_relaxed))
            {
                Int64 allocated = 0;
                while (allocated < steps && allocate())
                    ++allocated;
                for (Int64 i = 0; i < allocated; ++i)
                    client.free(step_size);
                server.overcommit.onQueryStop(server.queries[thread].get());
                if (allocated == steps)
                    client.queryFinished();
            }
        });
}

[[maybe_unused]] const bool registered = []
{
    auto add = [](const char * name, auto function)
    {
        return benchmark::RegisterBenchmark(name, function)->Iterations(1)->UseManualTime();
    };

    add("Unlimited/batched", [](benchmark::State & state) { unlimited(state, false); })
        ->ArgNames({"size", "threads", "shared_query"})->ArgsProduct({{64, 64 * KiB, 1 * MiB}, {1, 16, 64}, {0, 1}});
    add("Unlimited/flushed", [](benchmark::State & state) { unlimited(state, true); })
        ->ArgNames({"size", "threads", "shared_query"})->ArgsProduct({{1 * MiB}, {1, 4, 16, 64}, {0, 1}});
    add("Unlimited/aggregation", unlimitedAggregation)
        ->ArgNames({"threads", "shared_query"})->ArgsProduct({{1, 16, 64}, {0, 1}});
    add("Waiting/over_limit", [](benchmark::State & state) { waiting(state, false); })
        ->ArgNames({"waiters", "threads"})->ArgsProduct({{1, 64, 1024}, {1, 16}});
    add("Waiting/nothing_fits", [](benchmark::State & state) { waiting(state, true); })
        ->ArgNames({"waiters", "threads"})->ArgsProduct({{1, 64, 1024}, {1, 16}});
    add("Limited/handoff", limitedHandoff)
        ->ArgNames({"slots", "threads"})->ArgsProduct({{1, 8}, {16, 64, 1024}});
    add("Limited/check", limitedCheck)
        ->ArgNames({"threads"})->ArgsProduct({{16, 64, 1024}});
    add("Overload", overload)
        ->ArgNames({"threads", "percent", "unchecked"})->ArgsProduct({{16, 64, 1024}, {10, 50}, {0, 1}});
    return true;
}();

}
