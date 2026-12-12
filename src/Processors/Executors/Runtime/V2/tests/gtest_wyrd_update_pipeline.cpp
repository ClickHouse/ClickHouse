#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Processors/ISource.h>
#include <Processors/Port.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Testing/ExclusiveScope.h>
#include <Common/Wyrd/Testing/Test.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <memory>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

namespace
{

InputPorts oneInput()
{
    InputPorts inputs;
    inputs.emplace_back(makeHeader());
    return inputs;
}

class GrowingSink : public IProcessor
{
    [[nodiscard]] bool canRemove() const
    {
        return !to_remove.empty() && to_remove.back()->getOutputs().front().getInputPort().isFinished();
    }

public:
    GrowingSink(ProcessorPtr to_add_, Processors to_remove_, std::function<void()> on_update_)
        : IProcessor(oneInput(), OutputPorts{})
        , to_add(std::move(to_add_))
        , to_remove(std::move(to_remove_))
        , on_update(std::move(on_update_))
        , scope("GrowingSink")
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "GrowingSink";
    }

    Status prepare() override
    {
        auto section = scope.enter("prepare");

        if (to_add || canRemove())
            return Status::UpdatePipeline;

        bool all_finished = true;
        for (auto & input : inputs)
        {
            if (!input.isConnected() || input.isFinished())
                continue;

            all_finished = false;
            input.setNeeded();
            if (input.hasData())
                received_values.push_back(input.pull().getColumns().front()->getUInt(0));
        }

        if (all_finished)
            return Status::Finished;
        else
            return Status::NeedData;
    }

    void updatePipeline(PipelineUpdate & update) override
    {
        auto section = scope.enter("updatePipeline");

        if (on_update)
            on_update();

        if (to_add)
        {
            update.to_add.push_back(to_add);
            connect(to_add->getOutputs().front(), inputs.emplace_back(Block(*makeHeader()), this));
            to_add.reset();
        }
        else
        {
            auto & output = to_remove.back()->getOutputs().front();
            disconnect(output, output.getInputPort());
            update.to_remove = to_remove;
            to_remove.clear();
        }
    }

    [[nodiscard]] const VectorWithMemoryTracking<UInt64> & getReceived() const
    {
        return received_values;
    }

private:
    ProcessorPtr to_add;
    Processors to_remove;
    const std::function<void()> on_update;
    VectorWithMemoryTracking<UInt64> received_values;
    Wyrd::ExclusiveScope scope;
};

class WatchedSource : public ISource
{
public:
    WatchedSource(UInt64 first_value_, size_t count_, Wyrd::Atomic<size_t> & inside_prepare_)
        : ISource(makeHeader(), /*enable_auto_progress=*/ false)
        , first_value(first_value_)
        , count(count_)
        , inside_prepare(inside_prepare_)
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "WatchedSource";
    }

    Status prepare() override
    {
        inside_prepare.fetch_add(1);
        const Status status = ISource::prepare();
        inside_prepare.fetch_sub(1);
        return status;
    }

protected:
    Chunk generate() override
    {
        if (produced == count)
            return {};

        const UInt64 value = first_value + produced;
        produced += 1;
        return makeChunk(value);
    }

private:
    const UInt64 first_value;
    const size_t count;
    Wyrd::Atomic<size_t> & inside_prepare;
    size_t produced = 0;
};

VectorWithMemoryTracking<UInt64> sorted(VectorWithMemoryTracking<UInt64> values)
{
    std::ranges::sort(values);
    return values;
}

}

WYRD_TEST(RuntimeV2, AddedSourceDeliversItsChunks, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    auto first = makeSource(1, 2);
    auto added = makeSource(10, 3);
    auto sink = std::make_shared<GrowingSink>(added, Processors{}, std::function<void()>{});
    chain({first, sink});

    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EXPECT_NO_THROW(runPipeline({first, sink}, threads));
    EXPECT_EQ(sorted(sink->getReceived()), (VectorWithMemoryTracking<UInt64>{1, 2, 10, 11, 12}));
}

WYRD_TEST(RuntimeV2, RemovalWaitsForUnfinishedProcessors, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    auto source = makeSource(1, 3);
    auto transform = makeTransform();
    auto other = makeSource(10, 3);
    auto sink = std::make_shared<GrowingSink>(other, Processors{source, transform}, std::function<void()>{});
    chain({source, transform, sink});

    std::weak_ptr<IProcessor> source_weak = source;
    std::weak_ptr<IProcessor> transform_weak = transform;
    auto processors = std::make_shared<Processors>(Processors{source, transform, sink});
    source.reset();
    transform.reset();

    const size_t threads = Wyrd::randomNumberBetween(2, 4);
    PipelineExecutor executor(processors, nullptr);
    EXPECT_NO_THROW(executor.execute(threads, /*concurrency_control=*/ false));

    EXPECT_TRUE(source_weak.expired());
    EXPECT_TRUE(transform_weak.expired());
    EXPECT_EQ(sorted(sink->getReceived()), (VectorWithMemoryTracking<UInt64>{1, 2, 3, 10, 11, 12}));
}

WYRD_TEST(RuntimeV2, UpdateRunsAlone, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    Wyrd::Atomic<size_t> inside_prepare{0};
    Wyrd::Atomic<bool> has_overlapped{false};

    auto source = makeSource(1, 3);
    auto transform = makeTransform();
    ProcessorPtr other = std::make_shared<WatchedSource>(10, 20, inside_prepare);
    auto sink = std::make_shared<GrowingSink>(other, Processors{source, transform}, [&]
    {
        if (inside_prepare.load() != 0)
            has_overlapped.store(true);
    });
    chain({source, transform, sink});

    const size_t threads = Wyrd::randomNumberBetween(2, 4);
    EXPECT_NO_THROW(runPipeline({source, transform, sink}, threads));
    EXPECT_FALSE(has_overlapped.load());
}
