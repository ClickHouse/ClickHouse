#pragma once

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/ISource.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/SetSpillable.h>

namespace DB
{

class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;

/// Count streams and check which is last.
class FinishCounter
{
public:
    explicit FinishCounter(size_t total_) : total(total_) { }

    bool isLast() { return finished.fetch_add(1) + 1 >= total; }

    /// A probe stream whose input ended before the build finished, so it does not need the build side.
    void addEmptyProbeStream() { empty_probe_streams.fetch_add(1); }
    bool allProbeStreamsEmpty() const { return empty_probe_streams.load() >= total; }

private:
    const size_t total;
    std::atomic_size_t finished{0};
    std::atomic_size_t empty_probe_streams{0};
};

using FinishCounterPtr = std::shared_ptr<FinishCounter>;

/// Sums the match totals reported by each probe stream as it drains. A stream that counted no matches
/// reports nothing, and then the sum counts no matches either.
class RightRowsMatchCounter
{
public:
    void add(std::optional<size_t> matched_right_rows_)
    {
        if (matched_right_rows_)
            matched_right_rows.fetch_add(*matched_right_rows_, std::memory_order_relaxed);
        else
            counted_every_match.store(false, std::memory_order_relaxed);
    }

    std::optional<size_t> get() const
    {
        if (!counted_every_match.load(std::memory_order_relaxed))
            return {};
        return matched_right_rows.load(std::memory_order_relaxed);
    }

private:
    std::atomic_size_t matched_right_rows{0};
    std::atomic_bool counted_every_match{true};
};

using RightRowsMatchCounterPtr = std::shared_ptr<RightRowsMatchCounter>;

/// Join rows to chunk form left table.
/// This transform usually has two input ports and one output.
/// First input is for data from left table.
/// Second input has empty header and is connected with FillingRightJoinSide.
/// We can process left table only when Join is filled. Second input is used to signal that FillingRightJoinSide is finished.
/// An optional third input carries the delayed joined blocks, forwarded after the left table and the non-joined rows.
class JoiningTransform final : public IProcessor
{
public:
    JoiningTransform(
        SharedHeader input_header,
        SharedHeader output_header,
        JoinPtr join_,
        size_t max_block_size_,
        bool on_totals_ = false,
        bool default_totals_ = false,
        FinishCounterPtr finish_counter_ = nullptr,
        RightRowsMatchCounterPtr match_counter_ = nullptr,
        bool emit_non_joined_ = true);

    ~JoiningTransform() override;

    String getName() const override { return "JoiningTransform"; }
    std::span<ISpillable * const> getSpillables() override { return set_spillables.get(); }

    const JoinPtr & getJoin() const { return join; }

    /// A set-operation join, except a RIGHT one, reads a row of its left side before it asks for the right side.
    static bool readsProbeRowFirst(const IJoin & join);

    OutputPort & getFinishedSignal();

    InputPort & addDelayedBlocksInput();

    Status prepare() override;
    void work() override;

protected:
    void transform(Chunk & chunk);

private:
    Chunk input_chunk;
    std::optional<Chunk> output_chunk;
    bool has_input = false;
    bool has_virtual_row = false;
    bool stop_reading = false;
    bool process_non_joined = true;
    bool stream_probe_empty = false;
    bool is_drained = false;
    bool is_last_drained = false;

    InputPort * build_finished_input = nullptr;
    InputPort * delayed_blocks_input = nullptr;
    bool delayed_blocks_checked = false;

    JoinPtr join;
    SetSpillables set_spillables;
    bool on_totals;
    /// The source of each column of the output. Set when `on_totals`.
    VectorWithMemoryTracking<JoinColumnSource> totals_sources;
    /// Whether this transform emits non-joined rows itself once all probe streams have drained.
    /// False when separate `NonJoinedBlocksTransform` processors own the emission.
    bool emit_non_joined;
    /// This flag means that we have manually added totals to our pipeline.
    /// It may happen in case if joined subquery has totals, but out string doesn't.
    /// We need to join default values with subquery totals if we have them, or return empty chunk is haven't.
    bool default_totals;
    bool initialized = false;

    JoinResultPtr join_result;

    FinishCounterPtr finish_counter;
    ChunksStreamPtr non_joined_chunks;
    size_t max_block_size;

    RightRowsMatchCounterPtr match_counter;
    std::optional<size_t> matched_right_rows = 0;

    /// The next part of the result of `chunk`, or nothing when its result has no more parts.
    std::optional<Chunk> readExecute(Chunk & chunk);
};

class RuntimeFilter;
using RuntimeFilterConstPtr = std::shared_ptr<const RuntimeFilter>;

/// Attached to the "seal" chunk emitted through the optional seal port of
/// FillingRightJoinSideTransform when the build side of a JOIN is complete. The seal itself is
/// a pure completion signal; the runtime filter is an optional payload for pruning the gated
/// probe-side read (see SealGatedReadTransform).
struct RuntimeFilterSealInfo : public ChunkInfoCloneable<RuntimeFilterSealInfo>
{
    RuntimeFilterSealInfo() = default;
    RuntimeFilterSealInfo(const RuntimeFilterSealInfo & other) = default;

    RuntimeFilterConstPtr filter;
};

/// Fills Join with block from right table.
/// Has the right input, an optional totals input and an optional build step input, an output port and an optional seal
/// output port (see `addSealPort`).
/// Output port has empty header. It is closed when all data is inserted in join.
class FillingRightJoinSideTransform final : public IProcessor
{
public:
    FillingRightJoinSideTransform(SharedHeader input_header, JoinPtr join_, FinishCounterPtr finish_counter_, JoinBuildContext build_context_);
    String getName() const override { return "FillingRightJoinSide"; }

    InputPort * addTotalsPort();

    /// Adds the input from `JoinBuildCoordinatorTransform`, for a join with `hasBuildSteps`.
    InputPort * addBuildStepPort();

    /// An optional payload for the seal: the completed runtime filter built from this join's
    /// build side, if there is one.
    using SealPayloadGetter = std::function<RuntimeFilterConstPtr()>;

    /// Adds an extra output port emitting a single "seal" chunk when the whole build side is
    /// complete (the hash table is ready to be probed). Only one of the concurrent transforms
    /// emits, the seal ports of the others just finish, so resizing all of them to one stream
    /// yields exactly one seal. Called by the join pipeline wiring.
    OutputPort * addSealPort(SealPayloadGetter seal_payload_getter_);

    Status prepare() override;
    void work() override;

    std::span<ISpillable * const> getSpillables() override { return {&spillable, spillable ? 1uz : 0uz}; }

private:
    /// Emits the seal if `emit`, which at most one transform of the build passes, and finishes the seal port.
    void finishSealPort(bool emit);
    Status prepareBuildStep();

    JoinPtr join;
    ISpillable * const spillable = join->getSpillable();
    FinishCounterPtr finish_counter;
    const JoinBuildContext build_context;
    InputPort * totals_input = nullptr;
    InputPort * build_step_input = nullptr;
    bool notify_build_stream_finished = false;
    bool build_stream_finished = false;
    Chunk chunk;
    bool stop_reading = false;
    bool for_totals = false;
    bool set_totals = false;

    OutputPort * seal_port = nullptr;
    SealPayloadGetter seal_payload_getter;
    bool seal_done = false;
    bool completed_the_build = false;
};

/// Drives the build steps of a join with several build streams (see `IJoin::hasBuildSteps`). Each output feeds the
/// `FillingRightJoinSideTransform` of one stream, and a build step begins only when every stream waits for one.
class JoinBuildCoordinatorTransform final : public IProcessor
{
public:
    JoinBuildCoordinatorTransform(JoinPtr join_, size_t num_streams);
    String getName() const override { return "JoinBuildCoordinator"; }

    Status prepare() override;
    void work() override;

    std::span<ISpillable * const> getSpillables() override { return {&spillable, spillable ? 1uz : 0uz}; }

private:
    JoinPtr join;
    ISpillable * const spillable = join->getSpillable();
    size_t pending_workers = 0;
    bool all_steps_done = false;
    bool cancel_build_steps = false;
};

class DelayedBlocksTask : public ChunkInfoCloneable<DelayedBlocksTask>
{
public:

    DelayedBlocksTask() = default;
    DelayedBlocksTask(const DelayedBlocksTask & other) = default;
    explicit DelayedBlocksTask(ChunksStreamPtr delayed_chunks_, FinishCounterPtr left_delayed_stream_finish_counter_)
        : delayed_chunks(std::move(delayed_chunks_)), left_delayed_stream_finish_counter(left_delayed_stream_finish_counter_)
    {
    }
    explicit DelayedBlocksTask(DelayedBlocksBuildPtr build_)
        : build(std::move(build_))
    {
    }

    /// A task is one of three: a build to take part in, the delayed blocks to join, or, with neither set, the end.
    DelayedBlocksBuildPtr build;
    ChunksStreamPtr delayed_chunks;
    FinishCounterPtr left_delayed_stream_finish_counter;
};

using DelayedBlocksTaskPtr = std::shared_ptr<const DelayedBlocksTask>;


/// Reads delayed joined blocks from Join.
///
/// It gives the same task to every `DelayedJoinedBlocksWorkerTransform` and waits until all of them are idle again
/// before the next task. When the join has a build that the workers can share (`IJoin::getDelayedBlocksBuild`), the
/// workers first get each part of that build as a task, and the delayed blocks after it. This way the build runs on
/// the threads of the pipeline, as many as the executor gives to the workers.
class DelayedJoinedBlocksTransform final : public IProcessor
{
public:
    explicit DelayedJoinedBlocksTransform(size_t num_streams, JoinPtr join_);

    String getName() const override { return "DelayedJoinedBlocksTransform"; }
    std::span<ISpillable * const> getSpillables() override { return set_spillables.get(); }
    bool requiresAllOutputsPushable() const override { return true; }

    Status prepare() override;
    void work() override;

private:
    JoinPtr join;
    SetSpillables set_spillables;

    /// The build to send to the workers.
    DelayedBlocksBuildPtr build = nullptr;
    ChunksStreamPtr delayed_chunks = nullptr;
    bool finished = false;
};

class DelayedJoinedBlocksWorkerTransform final : public IProcessor
{
public:
    using NonJoinedStreamBuilder = std::function<ChunksStreamPtr()>;
    /// `stream_` is the number of this worker among the workers of one `DelayedJoinedBlocksTransform`.
    explicit DelayedJoinedBlocksWorkerTransform(
        SharedHeader output_header_,
        NonJoinedStreamBuilder non_joined_stream_builder_,
        size_t stream_);

    String getName() const override { return "DelayedJoinedBlocksWorkerTransform"; }

    Status prepare() override;
    void work() override;

private:
    const size_t stream;
    DelayedBlocksTaskPtr task;
    Chunk output_chunk;
    /// For building a chunk stream to access the non-joined rows.
    NonJoinedStreamBuilder non_joined_stream_builder;
    ChunksStreamPtr non_joined_delayed_stream = nullptr;

    void resetTask();
    std::optional<Chunk> nextNonJoinedChunk();
};

/// Generates non-joined rows from the right table for a specific bucket partition
class NonJoinedBlocksTransform final : public ISource
{
public:
    NonJoinedBlocksTransform(
        SharedHeader output_header,
        JoinPtr join_,
        UInt64 max_block_size_,
        size_t stream_index_,
        size_t num_streams_);

    String getName() const override { return "NonJoinedBlocksTransform"; }

protected:
    /// A chunk of the stream can have no rows and no columns, which `generate` cannot tell from the end.
    std::optional<Chunk> tryGenerate() override;

private:
    JoinPtr join;
    UInt64 max_block_size;
    size_t stream_index;
    size_t num_streams;
    ChunksStreamPtr non_joined_chunks;
};

}
