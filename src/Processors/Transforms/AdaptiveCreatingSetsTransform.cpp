#include <Processors/Transforms/AdaptiveCreatingSetsTransform.h>

#include <Interpreters/AdaptiveSet/AdaptiveSetBuilder.h>
#include <Processors/Port.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/SetBuildState.h>
#include <Common/Exception.h>
#include <Common/callOnce.h>

#include <atomic>
#include <exception>
#include <ranges>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class AdaptiveCreatingSetsTransform::State
{
public:
    State(
        SetAndKeyPtr set_and_key,
        PreparedSetsCachePtr prepared_sets_cache,
        SetSpillSettings spill_settings,
        bool recoverable_build,
        size_t num_streams_,
        size_t max_build_workers_,
        bool reads_all_rows_)
        : build_state(std::move(set_and_key), prepared_sets_cache, recoverable_build, std::move(spill_settings))
        , num_streams(num_streams_)
        , max_build_workers(max_build_workers_)
        , reads_all_rows(reads_all_rows_)
    {
        /// The wait for a set that another thread builds holds the mutex of `build_state` (see
        /// `SetBuildState::start`), so a second processor would wait as well.
        chassert(!prepared_sets_cache || num_streams == 1);
    }

    /// Resolves the cache and constructs a builder only when this pipeline is responsible for the set. Returns
    /// whether this pipeline builds the set.
    bool start()
    {
        callOnce(started, [&]
        {
            build_state.start();
            if (build_state.buildsSet())
            {
                builder = createAdaptiveSetBuilder(build_state.set_and_key->set, num_streams, max_build_workers);
                spillable_builder.store(builder.get(), std::memory_order_release);
            }
        });
        return static_cast<bool>(builder);
    }

    [[nodiscard]] IAdaptiveSetBuilder & getBuilder() const
    {
        chassert(builder);
        return *builder;
    }

    /// Counts a stream as ended. Returns whether it is the last one.
    [[nodiscard]] bool recordStreamFinished() { return finished_streams.fetch_add(1) + 1 == num_streams; }

    /// Whether the streams read every row of the subquery (see `createState`).
    [[nodiscard]] bool readsAllRows() const { return reads_all_rows; }

    [[nodiscard]] ProcessorMemoryStats getMemoryStats() const
    {
        const auto * current = spillable_builder.load(std::memory_order_acquire);
        return current ? current->getMemoryStats() : ProcessorMemoryStats{};
    }

    /// The builder spills all its buffered keys, whatever size the scheduler asks for.
    size_t spill(size_t /*at_least_bytes*/)
    {
        auto * current = spillable_builder.load(std::memory_order_acquire);
        return current ? current->spill() : 0;
    }

    [[nodiscard]] const TemporaryDataOnDiskScope * getSpillScope() const
    {
        const auto * current = spillable_builder.load(std::memory_order_acquire);
        return current ? current->getSpillScope() : nullptr;
    }

    ISpillable * getSpillable() { return &spillable; }

    SetBuildState build_state;

private:
    const size_t num_streams;
    const size_t max_build_workers;
    const bool reads_all_rows;
    OnceFlag started;
    AdaptiveSetBuilderPtr builder;

    /// The builder that spill requests reach, set once `start` creates it: the pipeline registers the
    /// spillable of the state before the builder exists. `builder` owns it.
    std::atomic<IAdaptiveSetBuilder *> spillable_builder{nullptr};
    SpillableAdapter<State> spillable{*this};
    std::atomic<size_t> finished_streams{0};
};

namespace
{

/// Does the work of one stage of a parallel build on one more thread. The processor that completes the build
/// adds these processors to the pipeline for each stage. Its input from each of them carries no data: it
/// finishes when the processor is done.
///
/// One call of `work` does one part of the work (`IAdaptiveSetBuilder::buildNext`), and the processor is
/// ready again while parts are left. The executor starts a thread for a queued processor only when one of its
/// threads comes back from a task. A subquery of fewer streams than `max_threads` runs on that many threads,
/// so a `work` that went on until no part is left would keep the other threads from starting before the
/// build is over.
class AdaptiveCreatingSetsWorker final : public IProcessor
{
public:
    AdaptiveCreatingSetsWorker(SharedHeader header, AdaptiveCreatingSetsTransform::StatePtr state_, size_t stage_)
        : IProcessor(InputPorts{}, OutputPorts{std::move(header)})
        , state(std::move(state_))
        , stage(stage_)
    {
    }

    String getName() const override { return "AdaptiveCreatingSetsWorker"; }

    Status prepare() override
    {
        auto & output = outputs.front();
        if (output.isFinished())
            return Status::Finished;

        if (has_work)
            return Status::Ready;

        output.finish();
        return Status::Finished;
    }

    void work() override
    {
        try
        {
            has_work = state->getBuilder().buildNext(stage);
        }
        catch (...)
        {
            state->build_state.setException(std::current_exception());
            throw;
        }
    }

private:
    AdaptiveCreatingSetsTransform::StatePtr state;
    const size_t stage;

    /// Whether a part of the work may be left. It is false once `buildNext` has found every part taken.
    bool has_work = true;
};

}

AdaptiveCreatingSetsTransform::StatePtr AdaptiveCreatingSetsTransform::createState(
    SetAndKeyPtr set_and_key,
    PreparedSetsCachePtr prepared_sets_cache,
    SetSpillSettings spill_settings,
    bool recoverable_build,
    size_t num_streams,
    size_t max_build_workers,
    bool reads_all_rows)
{
    return std::make_shared<State>(
        std::move(set_and_key),
        std::move(prepared_sets_cache),
        std::move(spill_settings),
        recoverable_build,
        num_streams,
        max_build_workers,
        reads_all_rows);
}

AdaptiveCreatingSetsTransform::AdaptiveCreatingSetsTransform(
    SharedHeader in_header, SharedHeader out_header, StatePtr state_, size_t stream_)
    : IProcessor({std::move(in_header)}, {std::move(out_header)})
    , state(std::move(state_))
    , builder_spillable(state->getSpillable())
    , stream(stream_)
    , input(inputs.front())
    , output(outputs.front())
{
}

AdaptiveCreatingSetsTransform::~AdaptiveCreatingSetsTransform() = default;

IProcessor::Status AdaptiveCreatingSetsTransform::prepare()
{
    if (output.isFinished() || step == Step::Done)
    {
        /// The inputs from the processors of a stage are finished by then, unless the query is cancelled.
        for (auto & port : inputs)
            port.close();
        output.finish();
        return Status::Finished;
    }

    switch (step)
    {
        case Step::Read:
            break;
        case Step::Consume:
        case Step::EndStream:
        case Step::FinishInput:
        case Step::Build:
        case Step::StartNextBuildStage:
            return Status::Ready;
        case Step::AddWorkers:
            return Status::UpdatePipeline;
        case Step::WaitForWorkers:
            if (!areWorkersFinished())
                return Status::NeedData;
            step = Step::StartNextBuildStage;
            return Status::Ready;
        case Step::Done:
            break;
    }

    /// The downstream gate controls when a set subquery may start, including reads of materialized CTEs.
    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    /// Without `reads_all_rows`, a stream ends after the chunk that brought its first rows.
    if (!state->readsAllRows() && read_rows)
        input.close();

    if (input.isFinished())
    {
        if (consumed_chunk)
        {
            step = Step::EndStream;
            return Status::Ready;
        }

        /// A stream that delivered nothing ends here, without a call of `work`, unless it ends last and so
        /// completes the build. After a resize in front of the build, most streams of a small set deliver
        /// nothing, and a call of `work` for each of them would wake a thread for each.
        if (!state->recordStreamFinished())
        {
            step = Step::Done;
            output.finish();
            return Status::Finished;
        }
        step = Step::FinishInput;
        return Status::Ready;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;
    chunk = input.pull(/*set_not_needed=*/true);
    step = Step::Consume;
    return Status::Ready;
}

void AdaptiveCreatingSetsTransform::work()
{
    try
    {
        switch (step)
        {
            case Step::Consume:
                if (!consumed_chunk)
                {
                    if (!state->start())
                    {
                        chunk.clear();
                        state->build_state.logResult();
                        step = Step::Done;
                        return;
                    }
                    consumed_chunk = true;
                }
                read_rows += chunk.getNumRows();
                state->getBuilder().consume(stream, std::move(chunk));
                step = Step::Read;
                return;
            case Step::EndStream:
                if (endStream())
                    finishInput();
                else
                    step = Step::Done;
                return;
            case Step::FinishInput:
                finishInput();
                return;
            case Step::Build:
                /// One part for each call, as the other processors that build (see
                /// `AdaptiveCreatingSetsWorker`).
                if (!state->getBuilder().buildNext(build_stage))
                    step = Step::WaitForWorkers;
                return;
            case Step::StartNextBuildStage:
                ++build_stage;
                startBuildStage();
                return;
            case Step::Read:
            case Step::AddWorkers:
            case Step::WaitForWorkers:
            case Step::Done:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "AdaptiveCreatingSetsTransform has no work in step {}", static_cast<int>(step));
        }
    }
    catch (...)
    {
        state->build_state.setException(std::current_exception());
        throw;
    }
}

void AdaptiveCreatingSetsTransform::updatePipeline(PipelineUpdate & update)
{
    try
    {
        /// Each worker joins `update.to_add` and gets its input here before they are connected, so that a throw
        /// in between leaves no port pointing at a destroyed one (see `IProcessor::updatePipeline`).
        for (auto & worker : std::exchange(build_workers, {}))
        {
            update.to_add.push_back(worker);
            auto & worker_output = worker->getOutputs().front();
            inputs.emplace_back(worker_output.getHeader(), this);
            connect(worker_output, inputs.back());
        }
        step = Step::Build;
    }
    catch (...)
    {
        state->build_state.setException(std::current_exception());
        throw;
    }
}

bool AdaptiveCreatingSetsTransform::endStream()
{
    state->getBuilder().finishStream(stream);
    state->build_state.read_rows += read_rows;
    return state->recordStreamFinished();
}

void AdaptiveCreatingSetsTransform::finishInput()
{
    /// A processor whose stream delivered nothing has not started the build yet.
    if (!state->start())
    {
        state->build_state.logResult();
        step = Step::Done;
        return;
    }

    /// No spill of the builder runs now: the executor spills only inside a job of a processor of the build,
    /// before its work, and every other processor has counted its stream as ended in its last job or in
    /// `prepare`.
    state->getBuilder().finishInput();
    build_stage = 0;
    startBuildStage();
}

void AdaptiveCreatingSetsTransform::startBuildStage()
{
    auto & builder = state->getBuilder();
    for (; build_stage < builder.numBuildStages(); ++build_stage)
    {
        /// This processor is one of the threads of the stage, so a stage with work for one thread needs no
        /// other processor.
        const size_t num_workers = builder.numBuildWorkers(build_stage);
        if (num_workers)
        {
            for (size_t worker = 1; worker < num_workers; ++worker)
                build_workers.push_back(std::make_shared<AdaptiveCreatingSetsWorker>(output.getSharedHeader(), state, build_stage));
            step = build_workers.empty() ? Step::Build : Step::AddWorkers;
            return;
        }
    }

    /// Every stage has finished. A set on disk, and a set that `finishInput` found without keys, have none.
    if (state->build_state.completeSet([&] { builder.publish(); }))
        state->build_state.logResult();
    step = Step::Done;
}

bool AdaptiveCreatingSetsTransform::areWorkersFinished()
{
    bool all_finished = true;
    for (auto & worker_input : inputs | std::views::drop(1))
    {
        if (worker_input.isFinished())
            continue;
        worker_input.setNeeded();
        all_finished = false;
    }
    return all_finished;
}

}
