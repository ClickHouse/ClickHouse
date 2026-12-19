#include <Processors/Executors/Runtime/benchmarks/Shapes.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/Engine/Metrics.h>
#include <Functions/registerFunctions.h>
#include <Interpreters/Context.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>

#include <benchmark/benchmark.h>

#include <Poco/Util/MapConfiguration.h>

#include <fmt/format.h>

#include <memory>
#include <string>

#include <sys/resource.h>

using namespace DB;
using namespace DB::Runtime::Bench;

namespace
{

enum class ExecutorVersion
{
    V1,
    V2,
};

using Build = std::shared_ptr<Processors> (*)(ContextPtr context, size_t threads);

struct Shape
{
    std::string name;
    Build build;
};

struct Usage
{
    UInt64 time_ns = 0;
    UInt64 cpu_ns = 0;
    UInt64 switches = 0;
};

Usage currentUsage()
{
    rusage current{};
    getrusage(RUSAGE_SELF, &current);

    return Usage{
        .time_ns = clock_gettime_ns(CLOCK_MONOTONIC),
        .cpu_ns = clock_gettime_ns(CLOCK_PROCESS_CPUTIME_ID),
        .switches = UInt64(current.ru_nvcsw + current.ru_nivcsw),
    };
}

benchmark::Counter average(double value)
{
    return benchmark::Counter(value, benchmark::Counter::kAvgIterations);
}

ContextMutablePtr global_context;

void runShapeV1(benchmark::State & state, Build build)
{
    const size_t threads = state.range(0);
    UInt64 time_ns = 0;
    UInt64 cpu_ns = 0;
    UInt64 switches = 0;

    for ([[maybe_unused]] auto _ : state)
    {
        auto processors = build(global_context, threads);
        Runtime::V1::PipelineExecutor executor(processors, nullptr);

        const Usage before = currentUsage();
        executor.execute(threads, false);
        const Usage after = currentUsage();

        state.SetIterationTime(double(after.time_ns - before.time_ns) / 1e9);
        time_ns += after.time_ns - before.time_ns;
        cpu_ns += after.cpu_ns - before.cpu_ns;
        switches += after.switches - before.switches;
    }

    state.counters["executor_real_ms"] = average(double(time_ns) / 1e6);
    state.counters["executor_cpu_ms"] = average(double(cpu_ns) / 1e6);
    state.counters["switches"] = average(double(switches));
}

void runShapeV2(benchmark::State & state, Build build)
{
    const size_t threads = state.range(0);
    UInt64 time_ns = 0;
    UInt64 cpu_ns = 0;
    UInt64 switches = 0;
    Runtime::V2::Metrics metrics;

    for ([[maybe_unused]] auto _ : state)
    {
        auto processors = build(global_context, threads);
        Runtime::V2::PipelineExecutor executor(processors, nullptr);

        const Usage before = currentUsage();
        executor.execute(threads, false);
        const Usage after = currentUsage();

        state.SetIterationTime(double(after.time_ns - before.time_ns) / 1e9);
        time_ns += after.time_ns - before.time_ns;
        cpu_ns += after.cpu_ns - before.cpu_ns;
        switches += after.switches - before.switches;

        const auto run = executor.getMetrics();
        addCounters(metrics, run);
    }

    state.counters["executor_real_ms"] = average(double(time_ns) / 1e6);
    state.counters["executor_cpu_ms"] = average(double(cpu_ns) / 1e6);
    state.counters["switches"] = average(double(switches));
    state.counters["async_picks"] = average(double(metrics.async_picks));
    state.counters["local_picks"] = average(double(metrics.local_picks));
    state.counters["global_picks"] = average(double(metrics.global_picks));
    state.counters["lifo_picks"] = average(double(metrics.lifo_picks));
    state.counters["fifo_picks"] = average(double(metrics.fifo_picks));
    state.counters["steal_picks"] = average(double(metrics.steal_picks));
    state.counters["stolen_records"] = average(double(metrics.stolen_records));
    state.counters["steal_misses"] = average(double(metrics.steal_misses));
    state.counters["offloads"] = average(double(metrics.offloads));
    state.counters["parks"] = average(double(metrics.parks));
    state.counters["wakes"] = average(double(metrics.wakes));
    state.counters["wake_skips"] = average(double(metrics.wake_skips));
    state.counters["spawns"] = average(double(metrics.spawns));
    state.counters["no_op_wakes"] = average(double(metrics.no_op_wakes));
    state.counters["polls"] = average(double(metrics.polls));
    state.counters["fired"] = average(double(metrics.fired));
}

void runShape(benchmark::State & state, ExecutorVersion executor_version, Build build)
{
    switch (executor_version)
    {
        case ExecutorVersion::V1:
            runShapeV1(state, build);
            break;
        case ExecutorVersion::V2:
            runShapeV2(state, build);
            break;
    }
}

const VectorWithMemoryTracking<Shape> shapes
{
    {"Chain", [](ContextPtr context, size_t threads) { return chain(context, threads, Load{}); }},
    {"FanOut", [](ContextPtr context, size_t threads) { return fanOut(context, threads, Load{.chunks = 40 * threads}); }},
    {"FanIn", [](ContextPtr context, size_t threads) { return fanIn(context, threads, Load{.chunks = 40 * threads}); }},
    {"Hub", [](ContextPtr context, size_t threads) { return hub(context, threads, Load{.chunks = 30}); }},
    {"ShortQuery", [](ContextPtr context, size_t threads) { return chain(context, threads, Load{.chunks = 5}); }},
    {"FanInMerge", [](ContextPtr context, size_t threads) { return fanInMerge(context, 4 * threads, Load{.chunks = 40 * 4 * threads, .rows_per_chunk = 8192}); }},
    {"ManySources", [](ContextPtr context, size_t threads) { return manySources(context, threads, Load{.chunks = 1000, .rows_per_chunk = 8192}); }},
    {"WideFanIn", [](ContextPtr context, size_t) { return fanIn(context, 64, Load{.chunks = 40 * 64}); }},
    {"Delayed", [](ContextPtr context, size_t threads) { return delayed(context, threads, Load{}); }},
    {"FanInAggregate", [](ContextPtr context, size_t threads) { return fanInAggregate(context, threads, Load{}); }},
    {"Aggregate", [](ContextPtr context, size_t threads) { return aggregate(context, threads, Load{.chunks = 40 * threads}); }},
    {"ManyPartsInOrder", [](ContextPtr context, size_t threads) { return manyPartsInOrder(context, threads, Load{.chunks = 1000, .rows_per_chunk = 8192}); }},
    {"EarlyStop", [](ContextPtr context, size_t threads) { return earlyStop(context, threads, Load{.chunks = 8 * threads}); }},
    {"DeepChain", [](ContextPtr context, size_t threads) { return deepChain(context, threads, Load{.chunks = 1000 * threads, .rows_per_chunk = 1024}); }},
    {"HashJoin", [](ContextPtr context, size_t threads) { return hashJoin(context, threads, Load{.chunks = 4 * threads}); }},
    {"FullSort", [](ContextPtr context, size_t threads) { return fullSort(context, threads, Load{.chunks = 10 * threads}); }},
    {"UnevenStreams", [](ContextPtr context, size_t threads) { return unevenStreams(context, threads, Load{.chunks = 40 * threads}); }},
    {"Repartition", [](ContextPtr context, size_t threads) { return repartition(context, threads, Load{.chunks = 40 * threads}); }},
    {"SmallBlocks", [](ContextPtr context, size_t threads) { return aggregate(context, threads, Load{.chunks = 20000 * threads, .rows_per_chunk = 16}); }},
    {"ExternalLimitBy", [](ContextPtr context, size_t threads) { return externalLimitBy(context, threads, Load{.chunks = 2000, .rows_per_chunk = 256}); }},
};

const VectorWithMemoryTracking<std::pair<std::string, ExecutorVersion>> executors
{
    {"v1", ExecutorVersion::V1},
    {"v2", ExecutorVersion::V2},
};

void registerAll()
{
    for (const auto & shape : shapes)
        for (const auto & [version, executor] : executors)
            benchmark::RegisterBenchmark(fmt::format("{}/{}", shape.name, version), runShape, executor, shape.build)
                ->ArgName("threads")
                ->Arg(1)
                ->Arg(4)
                ->Arg(16)
                ->UseManualTime()
                ->MeasureProcessCPUTime()
                ->Unit(benchmark::kMillisecond);
}

}

int main(int argc, char ** argv)
{
    SharedContextHolder shared_context = Context::createShared();
    global_context = Context::createGlobal(shared_context.get());
    global_context->makeGlobalContext();
    global_context->setPath("./");
    global_context->setConfig(new Poco::Util::MapConfiguration);
    global_context->setTemporaryStoragePath("./tmp/", 0);
    registerFunctions();
    GlobalThreadPool::initialize();

    registerAll();
    benchmark::Initialize(&argc, argv);
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();

    global_context->shutdown();
    global_context.reset();
    shared_context.reset();
    return 0;
}
