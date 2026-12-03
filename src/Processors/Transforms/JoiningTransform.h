#pragma once

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/ISource.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/SetSpillable.h>

namespace DB
{

class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;

class NotJoinedBlocks;
class IBlocksStream;
using IBlocksStreamPtr = std::shared_ptr<IBlocksStream>;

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

    static Block transformHeader(Block header, const JoinPtr & join);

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
    IBlocksStreamPtr non_joined_blocks;
    size_t max_block_size;

    RightRowsMatchCounterPtr match_counter;
    std::optional<size_t> matched_right_rows = 0;

    Block readExecute(Chunk & chunk);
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
/// Has single input and single output port.
/// Output port has empty header. It is closed when all data is inserted in join.
class FillingRightJoinSideTransform final : public IProcessor
{
public:
    FillingRightJoinSideTransform(SharedHeader input_header, JoinPtr join_, FinishCounterPtr finish_counter_, JoinBuildContext build_context_);
    String getName() const override { return "FillingRightJoinSide"; }

    InputPort * addTotalsPort();

    /// Adds the input from `JoinBuildCoordinatorTransform`, for a join that builds in steps. Once its input has ended, the
    /// transform asks it for build steps instead of finishing the build itself.
    InputPort * addBuildStepPort();

    /// An optional payload for the seal: the completed runtime filter built from this join's
    /// build side, if there is one.
    using SealPayloadGetter = std::function<RuntimeFilterConstPtr()>;

    /// Adds an extra output port emitting a single "seal" chunk when the whole build side is
    /// complete (the hash table is ready to be probed). Only the transform which completes
    /// the build emits, the seal ports of the concurrent others just finish, so resizing all
    /// of them to one stream yields exactly one seal. Called by the join pipeline wiring.
    OutputPort * addSealPort(SealPayloadGetter seal_payload_getter_);

    Status prepare() override;
    void work() override;

    std::span<ISpillable * const> getSpillables() override { return {&spillable, spillable ? 1uz : 0uz}; }

private:
    /// Emit the seal (if this transform completed the build and emit is allowed) and finish
    /// the seal port.
    void finishSealPort(bool emit);
    Status prepareBuildStep();

    JoinPtr join;
    ISpillable * const spillable = join->getSpillable();
    FinishCounterPtr finish_counter;
    const JoinBuildContext build_context;
    InputPort * totals_input = nullptr;
    InputPort * build_step_input = nullptr;
    JoinBuildStepPtr step;
    /// Once its input ended, the stream helps the join once, see `IJoin::helpBuild`, then asks for steps.
    bool help_pending = false;
    bool helped = false;
    Chunk chunk;
    bool stop_reading = false;
    bool for_totals = false;
    bool set_totals = false;
    bool post_build_phase = false;

    OutputPort * seal_port = nullptr;
    SealPayloadGetter seal_payload_getter;
    bool seal_done = false;
    bool completed_the_build = false;
};

/// A build step that `JoinBuildCoordinatorTransform` sends to a build stream. A null step: the build is complete.
class JoinBuildStepInfo : public ChunkInfoCloneable<JoinBuildStepInfo>
{
public:
    JoinBuildStepInfo(const JoinBuildStepInfo & other) = default;
    JoinBuildStepInfo(JoinPtr join_, JoinBuildStepPtr step_) : join(std::move(join_)), step(std::move(step_)) {}

    /// Keeps the join alive while the step is in a port: the step refers to it.
    JoinPtr join;
    JoinBuildStepPtr step;
};

/// Ends the build of a join that builds in steps, see `IJoin::buildsInSteps`. It has one output per build stream, connected to
/// that stream's `FillingRightJoinSideTransform`. A stream asks for a step once its input has ended, and waits without a thread.
/// The serial part of a step runs here, once every stream has asked, so that the streams with a share run it together.
class JoinBuildCoordinatorTransform final : public IProcessor
{
public:
    JoinBuildCoordinatorTransform(JoinPtr join_, size_t num_streams);
    String getName() const override { return "JoinBuildCoordinator"; }

    Status prepare() override;
    void work() override;

    /// The executor refreshes the memory stats of the join before each `work`, also while the build streams wait.
    std::span<ISpillable * const> getSpillables() override { return {&spillable, spillable ? 1uz : 0uz}; }

private:
    JoinPtr join;
    ISpillable * const spillable = join->getSpillable();
    bool build_phase_finished = false;
    /// The step to send, null for the end of the build.
    std::optional<JoinBuildStepPtr> next;
    /// What `onBuildStreamsWaiting` got last.
    size_t waiting_streams = 0;
};

class DelayedBlocksTask : public ChunkInfoCloneable<DelayedBlocksTask>
{
public:

    DelayedBlocksTask() = default;
    DelayedBlocksTask(const DelayedBlocksTask & other) = default;
    explicit DelayedBlocksTask(IBlocksStreamPtr delayed_blocks_, FinishCounterPtr left_delayed_stream_finish_counter_)
        : delayed_blocks(std::move(delayed_blocks_)), left_delayed_stream_finish_counter(left_delayed_stream_finish_counter_)
    {
    }

    IBlocksStreamPtr delayed_blocks;
    FinishCounterPtr left_delayed_stream_finish_counter;
};

using DelayedBlocksTaskPtr = std::shared_ptr<const DelayedBlocksTask>;


/// Reads delayed joined blocks from Join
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

    IBlocksStreamPtr delayed_blocks = nullptr;
    bool finished = false;
};

class DelayedJoinedBlocksWorkerTransform final : public IProcessor
{
public:
    using NonJoinedStreamBuilder = std::function<IBlocksStreamPtr()>;
    explicit DelayedJoinedBlocksWorkerTransform(
        SharedHeader output_header_,
        NonJoinedStreamBuilder non_joined_stream_builder_);

    String getName() const override { return "DelayedJoinedBlocksWorkerTransform"; }

    Status prepare() override;
    void work() override;

private:
    DelayedBlocksTaskPtr task;
    Chunk output_chunk;
    /// For building a block stream to access the non-joined rows.
    NonJoinedStreamBuilder non_joined_stream_builder;
    IBlocksStreamPtr non_joined_delayed_stream = nullptr;

    void resetTask();
    Block nextNonJoinedBlock();
};

/// Generates non-joined rows from the right table for a specific bucket partition
class NonJoinedBlocksTransform final : public ISource
{
public:
    NonJoinedBlocksTransform(
        SharedHeader output_header,
        JoinPtr join_,
        Block left_sample_block_,
        UInt64 max_block_size_,
        size_t stream_index_,
        size_t num_streams_);

    String getName() const override { return "NonJoinedBlocksTransform"; }

protected:
    Chunk generate() override;

private:
    JoinPtr join;
    Block left_sample_block;
    Block result_sample_block;
    UInt64 max_block_size;
    size_t stream_index;
    size_t num_streams;
    IBlocksStreamPtr non_joined_blocks;
};

}
