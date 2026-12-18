#include <Storages/MergeTree/MergeTreeInOrderSliceRouter.h>

#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Storages/MergeTree/MergeTreeSliceInfo.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// A full slice per source. The slice size can be close to the maximum of `size_t`
/// (see `merge_tree_min_rows_for_concurrent_read`), so the product saturates.
static size_t maxMarksInFlight(size_t num_sources, size_t max_slice_marks)
{
    size_t marks = 0;
    if (common::mulOverflow(num_sources, max_slice_marks, marks))
        return std::numeric_limits<size_t>::max();
    return marks;
}

MergeTreeInOrderSliceRouter::MergeTreeInOrderSliceRouter(
    SharedHeader header, std::shared_ptr<MergeTreeReadPoolInOrderSliced> pool_, ExpressionActionsPtr virtual_row_conversions_)
    : IProcessor(InputPorts(pool_->numSources(), header), OutputPorts(pool_->numLanes(), header))
    , pool(std::move(pool_))
    , virtual_row_conversions(std::move(virtual_row_conversions_))
    , max_marks_in_flight(maxMarksInFlight(pool->numSources(), pool->maxSliceMarks()))
    , input_needed(pool->numSources(), false)
    , lanes(pool->numLanes())
{
    if (!virtual_row_conversions)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The sliced pool is read without virtual rows");

    for (auto & input : inputs)
    {
        source_of_port[&input] = source_inputs.size();
        source_inputs.push_back(&input);
    }
    for (auto & output : outputs)
    {
        lane_of_port[&output] = lane_outputs.size();
        lane_outputs.push_back(&output);
    }
    demand.lane_in_flight.resize(lanes.size(), false);
}

void MergeTreeInOrderSliceRouter::serveLater(size_t lane)
{
    if (std::exchange(lanes[lane].to_serve, true))
        return;
    lanes_to_serve.push_back(lane);
}

void MergeTreeInOrderSliceRouter::setBlocked(size_t lane, bool blocked)
{
    auto & lane_state = lanes[lane];
    if (lane_state.blocked != blocked)
    {
        lane_state.blocked = blocked;
        if (blocked)
            ++num_blocked_lanes;
        else
            --num_blocked_lanes;
    }

    if (blocked && lane_state.slices.empty())
        waiting_lanes.insert(lane);
    else
        waiting_lanes.erase(lane);
}

void MergeTreeInOrderSliceRouter::setInputNeeded(size_t source, bool needed)
{
    if (input_needed[source] == needed)
        return;
    input_needed[source] = needed;
    if (needed)
        ++num_needed_inputs;
    else
        --num_needed_inputs;
}

void MergeTreeInOrderSliceRouter::dropSlice(size_t lane, Slices::iterator slice)
{
    marks_in_flight -= slice->second.marks;
    if (slice->second.rows == 0)
        empty_marks += slice->second.marks;
    else
        lanes[lane].taken_marks += slice->second.marks;
    lanes[lane].slices.erase(slice);
    demand.lane_in_flight[lane] = !lanes[lane].slices.empty();
}

void MergeTreeInOrderSliceRouter::finishLane(size_t lane)
{
    auto & lane_state = lanes[lane];
    if (lane_state.finished)
        return;
    lane_state.finished = true;
    ++num_finished_lanes;

    for (const auto & [seq, slice] : lane_state.slices)
        marks_in_flight -= slice.marks;
    lane_state.slices.clear();
    demand.lane_in_flight[lane] = false;
    setBlocked(lane, false);
    pool->finishLane(lane);
}

void MergeTreeInOrderSliceRouter::pullSource(size_t source)
{
    auto & input = *source_inputs[source];
    if (input.isFinished())
    {
        source_ended = true;
        return;
    }
    if (!input.hasData())
        return;

    /// Chunks of a finished lane are dropped: nothing waits for their rows.
    auto find_slice = [&](const MergeTreeSliceTag & tag)
    {
        auto it = lanes[tag.lane].slices.find(tag.seq);
        if (it == lanes[tag.lane].slices.end() && !lane_outputs[tag.lane]->isFinished())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Slice {} of lane {} is not cut", tag.seq, tag.lane);
        return it;
    };

    /// Pulled with the port set not needed in the same atomic step, so that the source cannot push
    /// again before the router decides whether to park it: a chunk pushed in between would sit in a
    /// port that is not needed, which the next pull rejects. The port is set needed again below
    /// unless the source is parked.
    Chunk chunk = input.pull(/*set_not_needed=*/ true);
    /// A cancelled source pushes its last chunk and ends its stream in one step. The port reports the end
    /// only after the pull, and no update comes for it afterwards.
    if (input.isFinished())
    {
        source_ended = true;
        return;
    }

    const auto info = chunk.getChunkInfos().extract<MergeTreeSliceInfo>();
    if (!info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got a chunk without slice info from a source of the sliced pool");

    if (info->ended)
    {
        auto it = find_slice(*info->ended);
        if (it != lanes[info->ended->lane].slices.end())
        {
            it->second.complete = true;
            if (it->second.chunks.empty())
                dropSlice(info->ended->lane, it);
            serveLater(info->ended->lane);
        }
    }

    if (info->slice)
    {
        auto it = find_slice(*info->slice);
        if (it != lanes[info->slice->lane].slices.end())
        {
            it->second.rows += chunk.getNumRows();
            /// A chunk without rows is progress, not data, unless it is a virtual row of the source.
            if (chunk.getNumRows() > 0 || isVirtualRow(chunk))
            {
                it->second.chunks.push_back(std::move(chunk));
                serveLater(info->slice->lane);
            }
        }
    }

    /// An idle source is parked, unless slices were cut since it looked: then it stays needed and
    /// takes one when it asks again.
    if (info->idle && pool->fifoSize() == 0)
    {
        setInputNeeded(source, false);
    }
    else
    {
        input.setNeeded();
        setInputNeeded(source, true);
    }
}

void MergeTreeInOrderSliceRouter::serveLane(size_t lane)
{
    auto & lane_state = lanes[lane];
    lane_state.to_serve = false;
    if (lane_state.finished)
        return;

    auto & output = *lane_outputs[lane];
    if (output.isFinished())
    {
        finishLane(lane);
        return;
    }

    if (!output.canPush())
        return;

    /// The merge asks for the lane: whatever it took in full before this, it went through and wants
    /// more. A merge that stops after a chunk never comes back, and its slices never count.
    if (!lane_state.blocked)
        merge_asked = true;
    consumed_marks += std::exchange(lane_state.taken_marks, 0);

    /// Rows leave a lane through its first slice only, so the lane stays in reading order.
    auto head = lane_state.slices.begin();
    if (head != lane_state.slices.end() && !head->second.chunks.empty())
    {
        output.push(std::move(head->second.chunks.front()));
        head->second.chunks.pop_front();
        if (head->second.complete && head->second.chunks.empty())
            dropSlice(lane, head);
        setBlocked(lane, false);
        return;
    }

    /// Nothing is ready: the rows of the slice in flight start at its boundary mark, else the lane's
    /// rows start at its next unread mark, and the lane is done when there is none.
    std::optional<size_t> next_mark;
    if (head != lane_state.slices.end())
        next_mark = head->second.boundary_mark;
    else
        next_mark = pool->nextUnreadMark(lane);

    if (!next_mark)
    {
        spans_lanes = true;
        output.finish();
        finishLane(lane);
        return;
    }

    if (next_mark != lane_state.announced_mark)
    {
        lane_state.announced_mark = next_mark;
        Block key = pool->keyAtMark(lane, *next_mark);
        if (key.columns() != 0 && pool->compareKeys(key, lane_state.announced_key) != 0)
        {
            Chunk announcement(output.getHeader().cloneEmptyColumns(), 0);
            announcement.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(/*part_level=*/ 0, key, virtual_row_conversions));
            lane_state.announced_key = std::move(key);
            output.push(std::move(announcement));
            setBlocked(lane, false);
            return;
        }
    }

    setBlocked(lane, true);
}

IProcessor::Status MergeTreeInOrderSliceRouter::prepare()
{
    UpdatedInputPorts all_inputs(source_inputs.begin(), source_inputs.end());
    UpdatedOutputPorts all_outputs(lane_outputs.begin(), lane_outputs.end());
    return prepare(all_inputs, all_outputs);
}

IProcessor::Status MergeTreeInOrderSliceRouter::prepare(const UpdatedInputPorts & updated_inputs, const UpdatedOutputPorts & updated_outputs)
{
    merge_asked = false;

    for (const auto * port : updated_inputs)
        pullSource(source_of_port.at(port));

    /// The refiner shrank these slices after they were cut: fewer marks are in flight, and a slice it left
    /// nothing of is never read, so it leaves its lane without being evidence of anything.
    for (const auto & refinement : pool->takeRefinedSlices())
    {
        const size_t lane = refinement.slice.lane;
        auto & slices = lanes[lane].slices;
        auto it = slices.find(refinement.slice.seq);
        if (it == slices.end())
            continue;
        marks_in_flight -= it->second.marks - refinement.marks;
        it->second.marks = refinement.marks;
        if (refinement.marks == 0)
        {
            slices.erase(it);
            demand.lane_in_flight[lane] = !slices.empty();
            serveLater(lane);
        }
    }

    for (const auto * port : updated_outputs)
        serveLater(lane_of_port.at(port));

    /// Serving a lane queues no other lane.
    for (size_t lane : lanes_to_serve)
        serveLane(lane);
    lanes_to_serve.clear();

    if (num_finished_lanes == lanes.size())
        return finish();

    /// A source ends its stream on its own only when reading was cancelled for a partial result. The
    /// rows of its slice are not coming, so no lane can be completed in order anymore: end them all,
    /// the way a cancelled source ends its stream.
    if (source_ended)
    {
        for (auto & output : outputs)
            output.finish();
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    /// Read-ahead only on the merge's demand, a lane asked for anew or waited for: a merge that stops
    /// after the chunk it just took (a LIMIT) must not trigger reads it never needs.
    const bool read_ahead = merge_asked || num_blocked_lanes > 0;
    const size_t evidence_marks = 4 * consumed_marks + 16 * empty_marks;
    const size_t budget = std::min(max_marks_in_flight, evidence_marks);
    demand.read_ahead_marks = read_ahead && budget > marks_in_flight ? budget - marks_in_flight : 0;
    demand.read_ahead_at_limit = evidence_marks >= max_marks_in_flight;
    demand.spans_lanes = spans_lanes;

    parked_sources.clear();
    for (size_t source = 0; source < source_inputs.size(); ++source)
        if (!input_needed[source])
            parked_sources.push_back(source);

    /// The pool cuts slices only for parked sources.
    if (!parked_sources.empty())
    {
        demand.blocked_lanes.assign(waiting_lanes.begin(), waiting_lanes.end());
        auto scheduled = pool->schedule(demand, parked_sources);
        for (const auto & cut : scheduled.cut)
        {
            lanes[cut.slice.lane].slices.emplace(cut.slice.seq, Slice{.marks = cut.marks, .boundary_mark = cut.boundary_mark});
            marks_in_flight += cut.marks;
            demand.lane_in_flight[cut.slice.lane] = true;
            waiting_lanes.erase(cut.slice.lane);
        }
        for (size_t source : scheduled.sources_to_wake)
        {
            source_inputs[source]->setNeeded();
            setInputNeeded(source, true);
        }
    }

    return num_needed_inputs > 0 ? Status::NeedData : Status::PortFull;
}

IProcessor::Status MergeTreeInOrderSliceRouter::finish()
{
    if (!finishing)
    {
        /// Sources still reading are cut short: no lane wants their rows anymore.
        for (bool needed : input_needed)
        {
            if (needed)
            {
                for (auto & input : inputs)
                    input.close();
                return Status::Finished;
            }
        }

        /// Idle sources end their streams themselves once the pool has nothing more for them, so that
        /// they finish the way every source does (onFinish: statistics and logs).
        finishing = true;
        pool->finish();
        for (auto & input : inputs)
            if (!input.isFinished())
                input.setNeeded();
    }

    for (const auto & input : inputs)
        if (!input.isFinished())
            return Status::NeedData;
    return Status::Finished;
}

}
