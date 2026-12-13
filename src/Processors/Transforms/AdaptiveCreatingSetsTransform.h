#pragma once

#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Processors/IProcessor.h>

#include <memory>


namespace DB
{

/// Builds a set from a subquery in parallel (see `IAdaptiveSetBuilder`). Each stream of the subquery has its
/// own processor, and the processors of a build share its `State`. A processor gives the chunks of its
/// stream to the builder. The processor whose stream ends last completes the build: it finishes the input,
/// does the work of each stage of the build together with as many processors as the builder has work for,
/// which it adds to the pipeline, and gives the keys to the set.
class AdaptiveCreatingSetsTransform final : public IProcessor
{
public:
    /// The state that the processors of one build share.
    class State;
    using StatePtr = std::shared_ptr<State>;

    /// Creates the state of a build for a subquery of `num_streams` streams. At most `max_build_workers`
    /// threads do the work of a stage. The caller guarantees `canCreateAdaptiveSetBuilder` for the set, which
    /// has no external table.
    ///
    /// Only the tasks of a mutation pass `prepared_sets_cache`, and the caller then guarantees one stream.
    /// For example, `ALTER TABLE t DELETE WHERE k IN (SELECT k FROM s)` mutates each part of `t` in its own
    /// task. Every task needs the set of the subquery, first in its check whether the part has rows to mutate
    /// (`isStorageTouchedByMutations`), which runs on several threads. The tasks share the set through the
    /// cache: the first task builds it, and a task that finds it being built waits for it in `work`, which
    /// blocks the thread. With a processor per stream, every thread of the task could block on that one set,
    /// and none would be left for the task's other work, such as the build of its other sets. So the subquery
    /// is read on one stream, and only one thread waits, as with `CreatingSetsTransform`. The stages of the
    /// build still run on up to `max_build_workers` threads.
    ///
    /// Without `reads_all_rows`, the caller guarantees that the set skips every row of the subquery (see
    /// `Set::skipsEveryRow`), so each stream ends after its first rows and the set stays empty. Each stream
    /// still reads its first rows, so that the set checks its size limits as a build that received rows does
    /// (see `Set::finishWithoutAdaptiveSet`).
    static StatePtr createState(
        SetAndKeyPtr set_and_key,
        PreparedSetsCachePtr prepared_sets_cache,
        SetSpillSettings spill_settings,
        bool recoverable_build,
        size_t num_streams,
        size_t max_build_workers,
        bool reads_all_rows);

    /// The processor of the stream numbered `stream_`.
    AdaptiveCreatingSetsTransform(SharedHeader in_header, SharedHeader out_header, StatePtr state_, size_t stream_);

    ~AdaptiveCreatingSetsTransform() override;

    String getName() const override { return "AdaptiveCreatingSetsTransform"; }

    std::span<ISpillable * const> getSpillables() override { return {&builder_spillable, 1}; }

    Status prepare() override;
    void work() override;
    void updatePipeline(PipelineUpdate & update) override;

private:
    /// What the processor does next.
    enum class Step : uint8_t
    {
        /// Takes the next chunk of its stream.
        Read,
        /// Gives the chunk that it took to the builder.
        Consume,
        /// Ends its stream, which delivered chunks. The processor whose stream ends last completes the build.
        EndStream,
        /// Finishes the input after the last stream ends.
        FinishInput,
        /// The processors of the other threads of the build stage are created, and `updatePipeline` adds them
        /// to the pipeline. A build stage with work for one thread skips this.
        AddWorkers,
        /// Does the work of the build stage like the others, one part for each call of `work`.
        Build,
        /// The input from each of the other processors finishes when that processor is done.
        WaitForWorkers,
        /// The work of the build stage is done, and the next one starts.
        StartNextBuildStage,
        Done,
    };

    StatePtr state;
    ISpillable * const builder_spillable;
    const size_t stream;
    InputPort & input;
    OutputPort & output;

    Step step = Step::Read;
    Chunk chunk;

    /// Whether the stream delivered a chunk.
    bool consumed_chunk = false;
    UInt64 read_rows = 0;
    size_t build_stage = 0;
    Processors build_workers;

    /// Ends the stream of this processor. Returns whether it ended last, so that this processor completes the
    /// build.
    bool endStream();

    /// Finishes the input and starts the first build stage.
    void finishInput();

    /// Starts `build_stage`: creates the processors of its other threads, or skips it when it has no work, or
    /// gives the keys to the set after the last stage.
    void startBuildStage();

    /// Whether every processor of `build_workers` is done. Asks for the inputs that are not finished.
    bool areWorkersFinished();
};

}
