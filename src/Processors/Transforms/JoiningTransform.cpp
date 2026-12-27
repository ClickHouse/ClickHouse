#include <algorithm>
#include <optional>
#include <utility>
#include <Processors/Transforms/JoiningTransform.h>

#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/Port.h>
#include <Processors/ISpillable.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
    extern const Event JoinBuildPostProcessingMicroseconds;
    extern const Event JoinBuildTableRowCount;
    extern const Event JoinProbeTableRowCount;
    extern const Event JoinResultRowCount;
    extern const Event JoinNonJoinedTransformBlockCount;
    extern const Event JoinNonJoinedTransformRowCount;
    extern const Event JoinDelayedJoinedTransformBlockCount;
    extern const Event JoinDelayedJoinedTransformRowCount;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

Block JoiningTransform::transformHeader(Block header, const JoinPtr & join)
{
    LOG_TEST(getLogger("JoiningTransform"), "Before join block: '{}'", header.dumpStructure());
    join->checkTypesOfKeys(header);
    join->initialize(header);
    header = join->joinBlock(std::move(header))->next().block;
    materializeBlockInplace(header);
    LOG_TEST(getLogger("JoiningTransform"), "After join block: '{}'", header.dumpStructure());
    return header;
}

bool JoiningTransform::readsProbeRowFirst(const IJoin & join)
{
    return join.getTableJoin().setOperation() != JoinSetOperation::None && !isRight(join.getTableJoin().kind());
}

JoiningTransform::JoiningTransform(
    SharedHeader input_header,
    SharedHeader output_header,
    JoinPtr join_,
    size_t max_block_size_,
    bool on_totals_,
    bool default_totals_,
    FinishCounterPtr finish_counter_,
    RightRowsMatchCounterPtr match_counter_,
    bool emit_non_joined_)
    : IProcessor({std::move(input_header)}, {std::move(output_header)})
    , join(std::move(join_))
    , on_totals(on_totals_)
    , emit_non_joined(emit_non_joined_)
    , default_totals(default_totals_)
    , finish_counter(std::move(finish_counter_))
    , max_block_size(max_block_size_)
    , match_counter(std::move(match_counter_))
{
    if (const auto & actions = join->getTableJoin().getMixedJoinExpression())
        set_spillables.add(actions->getActionsDAG());

    if (!join->isFilled())
        build_finished_input = &inputs.emplace_back(Block(), this); // Wait for FillingRightJoinSideTransform
}

JoiningTransform::~JoiningTransform() = default;

OutputPort & JoiningTransform::getFinishedSignal()
{
    chassert(outputs.size() == 2);
    return outputs.back();
}

InputPort & JoiningTransform::addDelayedBlocksInput()
{
    if (delayed_blocks_input)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Delayed blocks input was already added to JoiningTransform");

    delayed_blocks_input = &inputs.emplace_back(outputs.front().getHeader(), this);
    return *delayed_blocks_input;
}

IProcessor::Status JoiningTransform::prepare()
{
    /// Check if we can fully skip reading left side when right side is empty
    if (build_finished_input && build_finished_input->isFinished() && !stream_probe_empty && join->alwaysReturnsEmptySet() && !on_totals)
        stop_reading = true;

    auto & output = outputs.front();
    auto & on_finish_output = outputs.back();

    /// Check can output.
    if (output.isFinished() || stop_reading)
    {
        output.finish();
        on_finish_output.finish();
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        for (auto & input : inputs)
            input.setNotNeeded();
        return Status::PortFull;
    }

    /// Output if has data.
    if (output_chunk)
    {
        output.push(std::move(*(output_chunk)));
        output_chunk.reset();

        return Status::PortFull;
    }

    if (build_finished_input && !build_finished_input->isFinished())
    {
        /// A set-operation join reads a row of its left side before it asks for the right side. INNER and LEFT output
        /// nothing for an empty left side, so then the right side, which may be unbounded, is not read. RIGHT ANTI
        /// outputs the right rows, so it always reads them.
        const bool probe_first = readsProbeRowFirst(*join) && !on_totals;
        if (probe_first && !has_input)
        {
            auto & probe = inputs.front();
            probe.setNeeded();

            /// A chunk without rows tells nothing about the left side, so the next one is looked at. The port is not needed
            /// after `pull(true)`, and its producer is not told about it: with a return at this point nothing would wake
            /// this transform up, neither the next chunk nor the end of the left side.
            while (!has_input && !probe.isFinished())
            {
                if (!probe.hasData())
                    return Status::NeedData;
                input_chunk = probe.pull(true);
                has_virtual_row = isVirtualRow(input_chunk);
                has_input = input_chunk.hasRows() || has_virtual_row;
                if (!has_input)
                    probe.setNeeded();
            }

            if (!has_input)
            {
                build_finished_input->close();
                stream_probe_empty = true;
                /// Other streams may still need the spilled buckets, until the last one tells whether all left sides were empty.
                if (finish_counter)
                    finish_counter->addEmptyProbeStream();
                else if (delayed_blocks_input)
                    delayed_blocks_input->close();
                delayed_blocks_checked = true;
            }
        }

        if (!stream_probe_empty)
        {
            build_finished_input->setNeeded();
            if (build_finished_input->hasData())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "No data is expected from second JoiningTransform port");
            return Status::NeedData;
        }
    }

    if (delayed_blocks_input && !delayed_blocks_checked)
    {
        delayed_blocks_checked = true;
        if (!join->isDelayedBlocksProcessingEnabled())
            delayed_blocks_input->close();
    }

    if (has_input)
        return Status::Ready;

    auto & input = inputs.front();
    if (input.isFinished())
    {
        if (!is_drained && finish_counter)
        {
            is_drained = true;
            if (match_counter)
                match_counter->add(matched_right_rows);
            if (finish_counter->isLast() && !finish_counter->allProbeStreamsEmpty())
            {
                is_last_drained = true;
                join->onProbePhaseFinish(match_counter ? match_counter->get() : std::optional<size_t>(0));
            }
        }

        /// There is a big assumption here: if join supports parallel non-joined block processing, then it is
        /// assumed the query pipeline contains the appropriate `NonJoinedBlocksTransform` processors and we can
        /// safely skip processing non-joined blocks depending on `isParallelNonJoinedProcessingEnabled()`.
        if (process_non_joined && !stream_probe_empty && !(join->supportParallelNonJoinedBlocksProcessing() && join->isParallelNonJoinedProcessingEnabled()))
            return Status::Ready;

        /// When every stream abandoned the build, no spilled buckets will come.
        if (delayed_blocks_input && finish_counter && finish_counter->allProbeStreamsEmpty())
            delayed_blocks_input->close();

        if (delayed_blocks_input && !delayed_blocks_input->isFinished())
        {
            delayed_blocks_input->setNeeded();
            if (!delayed_blocks_input->hasData())
                return Status::NeedData;

            output.pushData(delayed_blocks_input->pullData(true));
            return Status::PortFull;
        }

        output.finish();
        on_finish_output.finish();
        return Status::Finished;
    }

    input.setNeeded();

    if (!input.hasData())
        return Status::NeedData;

    input_chunk = input.pull(true);

    has_virtual_row = isVirtualRow(input_chunk);
    has_input = input_chunk.hasRows() || on_totals || has_virtual_row;

    /// A chunk without rows is not the end of the left side, but `work` without input takes it as the end and clears
    /// `process_non_joined`, so the next chunk is asked for.
    if (!has_input)
    {
        input.setNeeded();
        return Status::NeedData;
    }

    return Status::Ready;
}

void JoiningTransform::work()
{
    if (has_input)
    {
        chassert(!output_chunk.has_value());
        transform(input_chunk);
        has_input = input_chunk.hasRows() || join_result != nullptr;
    }
    else
    {
        if (!non_joined_blocks)
        {
            if (!emit_non_joined || !is_last_drained)
            {
                process_non_joined = false;
                return;
            }

            non_joined_blocks = join->getNonJoinedBlocks(
                inputs.front().getHeader(), outputs.front().getHeader(), max_block_size);

            if (!non_joined_blocks)
            {
                process_non_joined = false;
                return;
            }
        }

        Block block = non_joined_blocks->next();
        if (block.empty())
        {
            process_non_joined = false;
            return;
        }

        if (block.rows())
        {
            ProfileEvents::increment(ProfileEvents::JoinResultRowCount, block.rows());
            output_chunk = Chunk(block.getColumns(), block.rows());
        }
    }
}

/// transform should consume the input chunk and set the output chunk
/// if not all data is consumed it may be set to the chunk and transform will be called again
void JoiningTransform::transform(Chunk & chunk)
{
    if (!initialized)
    {
        initialized = true;

        if (join->alwaysReturnsEmptySet() && !on_totals)
        {
            stop_reading = true;
            chunk.clear();
            return;
        }
    }

    Block res;
    if (on_totals)
    {
        const auto & left_totals = inputs.front().getHeader().cloneWithColumns(chunk.detachColumns());
        const auto & right_totals = join->getTotals();

        /// Drop totals if both out stream and joined stream doesn't have ones.
        /// See comment in ExpressionTransform.h
        if (default_totals && right_totals.empty())
            return;

        res = outputs.front().getHeader().cloneEmpty();
        JoinCommon::joinTotals(left_totals, right_totals, join->getTableJoin(), res);
    }
    else if (has_virtual_row)
    {
        res = outputs.front().getHeader().cloneEmpty();
        output_chunk = Chunk(res.getColumns(), res.rows());
        output_chunk->setChunkInfos(std::move(chunk.getChunkInfos()));
    }
    else
    {
        res = readExecute(chunk);
    }

    if (res.rows())
    {
        ProfileEvents::increment(ProfileEvents::JoinResultRowCount, res.rows());
        output_chunk = Chunk(res.getColumns(), res.rows());
    }
}

Block JoiningTransform::readExecute(Chunk & chunk)
{
    if (!join_result)
    {
        const size_t num_rows = chunk.getNumRows();
        Block block = inputs.front().getHeader().cloneWithColumns(chunk.detachColumns());
        /// A block takes its number of rows from its columns, so without them it has to be told.
        if (block.columns() == 0)
            block.setRowsWithoutColumns(num_rows);
        ProfileEvents::increment(ProfileEvents::JoinProbeTableRowCount, block.rows());
        join_result = join->joinBlock(std::move(block));
    }

    auto data = join_result->next();
    chassert(!data.next_block);

    if (data.is_last)
    {
        addMatchedRightRows(matched_right_rows, join_result->getMatchedRightRows());
        join_result.reset();
    }

    return std::move(data.block);
}

namespace
{

/// The join is ready to be probed when it returns.
void finishBuildPhase(IJoin & join)
{
    join.onBuildPhaseFinish();
    if (join.hasPostBuildPhase())
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::JoinBuildPostProcessingMicroseconds);
        join.runPostBuildPhase();
    }
}

}

FillingRightJoinSideTransform::FillingRightJoinSideTransform(
    SharedHeader input_header, JoinPtr join_, FinishCounterPtr finish_counter_, JoinBuildContext build_context_)
    : IProcessor({std::move(input_header)}, {Block()})
    , join(std::move(join_))
    , finish_counter(std::move(finish_counter_))
    , build_context(build_context_)
{
}

InputPort * FillingRightJoinSideTransform::addTotalsPort()
{
    if (totals_input)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Totals port was already added to FillingRightJoinSideTransform");

    totals_input = &inputs.emplace_back(inputs.front().getHeader(), this);
    return totals_input;
}

InputPort * FillingRightJoinSideTransform::addBuildStepPort()
{
    if (build_step_input)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Build step port was already added to FillingRightJoinSideTransform");

    build_step_input = &inputs.emplace_back(Block(), this);
    return build_step_input;
}

OutputPort * FillingRightJoinSideTransform::addSealPort(SealPayloadGetter seal_payload_getter_)
{
    if (seal_port)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Seal port was already added to FillingRightJoinSideTransform");

    seal_payload_getter = std::move(seal_payload_getter_);
    seal_port = &outputs.emplace_back(Block(), this);
    return seal_port;
}

void FillingRightJoinSideTransform::finishSealPort(bool emit)
{
    if (!seal_port || seal_done)
        return;
    seal_done = true;

    if (emit)
    {
        /// One row with no columns: the seal port header is empty, and a chunk with no rows
        /// at all would be indistinguishable from no data.
        Chunk seal(Columns{}, 1);
        auto info = std::make_shared<RuntimeFilterSealInfo>();
        if (seal_payload_getter)
            info->filter = seal_payload_getter();
        seal.getChunkInfos().add(std::move(info));
        seal_port->push(std::move(seal));
    }

    seal_port->finish();
}

IProcessor::Status FillingRightJoinSideTransform::prepare()
{
    auto & output = outputs.front();

    if (completed_the_build)
    {
        /// `work` has finished the build: the join is ready to be probed.
        finishSealPort(/*emit=*/ true);
        output.finish();
        return Status::Finished;
    }

    /// Check can output.
    if (output.isFinished())
    {
        /// Early termination: no seal is emitted, the gated consumers just see it finish.
        finishSealPort(/*emit=*/ false);
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        for (auto & input : inputs)
            input.setNotNeeded();
        return Status::PortFull;
    }

    auto & input = inputs.front();

    if (stop_reading)
    {
        input.close();
    }
    else if (!input.isFinished())
    {
        input.setNeeded();

        if (!input.hasData())
            return Status::NeedData;

        chunk = input.pull(true);
        return Status::Ready;
    }

    if (totals_input)
    {
        if (!totals_input->isFinished())
        {
            totals_input->setNeeded();

            if (!totals_input->hasData())
                return Status::NeedData;

            chunk = totals_input->pull(true);
            for_totals = true;
            return Status::Ready;
        }
    }
    else if (!set_totals)
    {
        chunk.setColumns(inputs.front().getHeader().cloneEmpty().getColumns(), 0);
        for_totals = true;
        return Status::Ready;
    }

    if (build_step_input)
    {
        if (!build_stream_finished)
        {
            build_stream_finished = true;
            notify_build_stream_finished = true;
            return Status::Ready;
        }
        return prepareBuildStep();
    }

    if (finish_counter->isLast())
    {
        completed_the_build = true;
        return Status::Ready;
    }

    /// Another transform completes the build and emits the seal.
    finishSealPort(/*emit=*/ false);
    output.finish();
    return Status::Finished;
}

IProcessor::Status FillingRightJoinSideTransform::prepareBuildStep()
{
    if (build_step_input->hasData())
    {
        /// Not needed until `runBuildStep` returns: the coordinator begins the next build step only when every port is needed.
        build_step_input->pull(/*set_not_needed=*/true);
        return Status::Ready;
    }

    if (!build_step_input->isFinished())
    {
        build_step_input->setNeeded();
        return Status::NeedData;
    }

    /// The coordinator has ended the build steps. Every stream has a build step port, so only stream 0 emits the seal.
    finishSealPort(/*emit=*/ build_context.getStream() == 0);
    outputs.front().finish();
    return Status::Finished;
}

void FillingRightJoinSideTransform::work()
{
    if (notify_build_stream_finished)
    {
        notify_build_stream_finished = false;
        join->onBuildStreamInputFinished(build_context.getStream());
        return;
    }

    /// After the notification, `prepare` returns `Ready` only for a build step.
    if (build_stream_finished)
    {
        join->runBuildStep(build_context.getStream());
        return;
    }

    if (completed_the_build)
    {
        /// Not in `prepare`: `onBuildPhaseFinish` can insert every stored right block.
        finishBuildPhase(*join);
        return;
    }

    auto & input = inputs.front();
    auto num_rows = chunk.getNumRows();
    auto block = input.getHeader().cloneWithColumns(chunk.detachColumns());

    if (for_totals)
        join->setTotals(block);
    else
    {
        ProfileEvents::increment(ProfileEvents::JoinBuildTableRowCount, num_rows);
        stop_reading = !join->addBlockToJoin(block, num_rows, build_context);
    }

    set_totals = for_totals;
}

JoinBuildCoordinatorTransform::JoinBuildCoordinatorTransform(JoinPtr join_, size_t num_streams)
    : IProcessor(InputPorts{}, OutputPorts(num_streams, Block()))
    , join(std::move(join_))
{
}

IProcessor::Status JoinBuildCoordinatorTransform::prepare()
{
    if (all_steps_done)
    {
        for (auto & output : outputs)
            output.finish();
        return Status::Finished;
    }

    if (std::ranges::any_of(outputs, &OutputPort::isFinished))
    {
        /// `cancelBuildSteps` waits for the build steps that run, so `work` calls it, not `prepare`.
        cancel_build_steps = true;
        return Status::Ready;
    }

    if (!std::ranges::all_of(outputs, &OutputPort::canPush))
        return Status::PortFull;

    if (pending_workers > 0)
    {
        auto output = outputs.begin();
        for (size_t i = 0; i < pending_workers; ++i, ++output)
            output->push(Chunk(Columns{}, 1));
        pending_workers = 0;
        return Status::PortFull;
    }

    return Status::Ready;
}

void JoinBuildCoordinatorTransform::work()
{
    if (cancel_build_steps)
    {
        join->cancelBuildSteps();
        all_steps_done = true;
        return;
    }

    const size_t workers = join->beginNextBuildStep();
    if (workers == 0)
    {
        finishBuildPhase(*join);
        all_steps_done = true;
        return;
    }

    pending_workers = std::min(workers, outputs.size());
}

DelayedJoinedBlocksWorkerTransform::DelayedJoinedBlocksWorkerTransform(
    SharedHeader output_header_,
    NonJoinedStreamBuilder non_joined_stream_builder_,
    size_t stream_)
    : IProcessor(InputPorts{Block()}, OutputPorts{std::move(output_header_)})
    , stream(stream_)
    , non_joined_stream_builder(std::move(non_joined_stream_builder_))
{
}

IProcessor::Status DelayedJoinedBlocksWorkerTransform::prepare()
{
    auto & output = outputs.front();
    auto & input = inputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    /// A worker that has taken a build does its steps whatever the state of its output port, because a build
    /// gives no output. It takes a task, a build as well, only when the output can be pushed to (see below).
    if (task && task->build)
    {
        input.setNotNeeded();
        return Status::Ready;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (inputs.size() != 1 && outputs.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "DelayedJoinedBlocksWorkerTransform must have exactly one input port");

    if (output_chunk)
    {
        input.setNotNeeded();

        if (!output.canPush())
            return Status::PortFull;

        output.push(std::move(output_chunk));
        output_chunk.clear();
        return Status::PortFull;
    }

    if (!task)
    {
        if (!input.hasData())
        {
            input.setNeeded();
            return Status::NeedData;
        }

        auto data = input.pullData(true);
        if (data.exception)
        {
            output.pushException(data.exception);
            return Status::Finished;
        }

        task = data.chunk.getChunkInfos().get<DelayedBlocksTask>();
        if (!task)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "DelayedJoinedBlocksWorkerTransform must have chunk info");
    }
    else
    {
        input.setNotNeeded();
    }

    if (task->build)
        return Status::Ready;

    // When delayed_blocks is nullptr, it means that all buckets have been joined.
    if (!task->delayed_blocks)
    {
        input.close();
        output.finish();
        return Status::Finished;
    }

    return Status::Ready;
}

void DelayedJoinedBlocksWorkerTransform::work()
{
    if (!task)
        return;

    if (task->build)
    {
        /// One step at a time, so that the executor can stop or reschedule this worker between the steps.
        /// When nothing is left for this stream, the worker is idle again: `DelayedJoinedBlocksTransform`
        /// sends the delayed blocks when every worker is.
        if (!task->build->step(stream))
            resetTask();
        return;
    }

    Block block;
    /// All joined and non-joined rows from left stream are emitted, only right non-joined rows are left
    if (!task->delayed_blocks->isFinished())
    {
        block = task->delayed_blocks->next();
        if (block.empty())
            block = nextNonJoinedBlock();
    }
    else
    {
        block = nextNonJoinedBlock();
    }
    if (block.empty())
    {
        resetTask();
        return;
    }

    // Add block to the output
    const auto rows = block.rows();
    /// This port is a first-class member of the join result stream, so these rows belong to the total.
    ProfileEvents::increment(ProfileEvents::JoinResultRowCount, rows);
    ProfileEvents::increment(ProfileEvents::JoinDelayedJoinedTransformBlockCount);
    ProfileEvents::increment(ProfileEvents::JoinDelayedJoinedTransformRowCount, rows);
    output_chunk.setColumns(block.getColumns(), rows);
}

void DelayedJoinedBlocksWorkerTransform::resetTask()
{
    task.reset();
    non_joined_delayed_stream = nullptr;
}

Block DelayedJoinedBlocksWorkerTransform::nextNonJoinedBlock()
{
    // Before read from non-joined stream, all blocks in left file reader must have been joined.
    // For example, in HashJoin, it may return invalid mismatch rows from non-joined stream before
    // the all blocks in left file reader have been finished, since the used flags are incomplete.
    // To make only one processor could read from non-joined stream seems be a easy way.
    if (!non_joined_delayed_stream && task && task->left_delayed_stream_finish_counter->isLast())
    {
        non_joined_delayed_stream = non_joined_stream_builder();
    }

    if (non_joined_delayed_stream)
    {
        return non_joined_delayed_stream->next();
    }
    return {};
}

DelayedJoinedBlocksTransform::DelayedJoinedBlocksTransform(size_t num_streams, JoinPtr join_)
    : IProcessor(InputPorts{}, OutputPorts(num_streams, Block()))
    , join(std::move(join_))
{
    if (const auto & actions = join->getTableJoin().getMixedJoinExpression())
        set_spillables.add(actions->getActionsDAG());
    if (auto * join_spillable = join->getSpillable())
        set_spillables.add(join_spillable);
}

void DelayedJoinedBlocksTransform::work()
{
    if (finished)
        return;

    /// The build of the next delayed blocks goes to the workers first, when the join has one for them to share.
    build = join->getDelayedBlocksBuild(outputs.size());
    if (build)
        return;

    delayed_blocks = join->getDelayedBlocks();
    finished = finished || delayed_blocks == nullptr;
}

IProcessor::Status DelayedJoinedBlocksTransform::prepare()
{
    for (auto & output : outputs)
    {
        if (output.isFinished())
        {
            /// If at least one output is finished, then we have read all data from buckets.
            /// Some workers can still be busy with joining the last chunk of data in memory,
            /// but after that they also will finish when they will try to get next chunk.
            finished = true;
            continue;
        }
        if (!output.canPush())
            return Status::PortFull;
    }

    if (finished)
    {
        // Since have memory limit, cannot handle all buckets parallelly by different
        // DelayedJoinedBlocksWorkerTransform. So send the same task to all outputs.
        // Wait for all DelayedJoinedBlocksWorkerTransform be idle before getting next bucket.
        for (auto & output : outputs)
        {
            if (output.isFinished())
                continue;
            Chunk chunk;
            chunk.getChunkInfos().add(std::make_shared<DelayedBlocksTask>());
            output.push(std::move(chunk));
            output.finish();
        }

        return Status::Finished;
    }

    if (build)
    {
        /// Every worker gets the build. A worker is idle again when no step of the build is left for it,
        /// so the build is complete when all the outputs can be pushed to again.
        for (auto & output : outputs)
        {
            Chunk chunk;
            chunk.getChunkInfos().add(std::make_shared<DelayedBlocksTask>(build));
            output.push(std::move(chunk));
        }
        build = nullptr;
        return Status::PortFull;
    }

    if (delayed_blocks)
    {
        // This counter is used to ensure that only the last DelayedJoinedBlocksWorkerTransform
        // could read right non-joined blocks from the join.
        auto left_delayed_stream_finished_counter = std::make_shared<FinishCounter>(outputs.size());
        for (auto & output : outputs)
        {
            Chunk chunk;
            auto task = std::make_shared<DelayedBlocksTask>(delayed_blocks, left_delayed_stream_finished_counter);
            chunk.getChunkInfos().add(std::move(task));
            output.push(std::move(chunk));
        }
        delayed_blocks = nullptr;
        return Status::PortFull;
    }

    return Status::Ready;
}

NonJoinedBlocksTransform::NonJoinedBlocksTransform(
    SharedHeader output_header,
    JoinPtr join_,
    Block left_sample_block_,
    UInt64 max_block_size_,
    size_t stream_index_,
    size_t num_streams_)
    : ISource(output_header)
    , join(std::move(join_))
    , left_sample_block(std::move(left_sample_block_))
    , result_sample_block(*output_header)
    , max_block_size(max_block_size_)
    , stream_index(stream_index_)
    , num_streams(num_streams_)
{
}

Chunk NonJoinedBlocksTransform::generate()
{
    if (!join->isParallelNonJoinedProcessingEnabled())
        return {};

    if (!non_joined_blocks)
    {
        non_joined_blocks = join->getNonJoinedBlocks(
            left_sample_block, result_sample_block, max_block_size, stream_index, num_streams);

        if (!non_joined_blocks)
            return {};
    }

    Block block = non_joined_blocks->next();
    if (block.empty())
        return {};

    const auto rows = block.rows();
    ProfileEvents::increment(ProfileEvents::JoinResultRowCount, rows);
    ProfileEvents::increment(ProfileEvents::JoinNonJoinedTransformBlockCount);
    ProfileEvents::increment(ProfileEvents::JoinNonJoinedTransformRowCount, rows);
    return Chunk(block.getColumns(), rows);
}

}
