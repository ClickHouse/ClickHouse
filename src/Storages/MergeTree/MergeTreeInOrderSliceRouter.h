#pragma once

#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Storages/MergeTree/MergeTreeReadPoolInOrderSliced.h>

#include <deque>
#include <map>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

/// The processor between the sources of MergeTreeReadPoolInOrderSliced and the merge that reads in
/// order. Input i is source i; output l is lane l, one part, whose chunks come out in mark order as
/// if one source read that part alone (in reverse order, from the last mark down).
///
/// The router owns the chunks and the demand; the pool owns marks, keys and readers.
///
/// Chunks. A chunk carries its slice (MergeTreeSliceInfo) and is buffered in it. A lane's chunks
/// leave through its first unconsumed slice only, so the lane is in mark order whichever sources
/// read it. A slice is complete when its source reports it ended, in the marker it emits after
/// asking for the next slice. When a lane can take a chunk and none is ready, a virtual row
/// announces the key its next rows start at, so the merge moves on to other lanes up to that key.
///
/// Demand. Every round the pool is told what to cut (MergeTreeReadPoolInOrderSliced::Demand):
/// - the lanes the merge waits for with nothing in flight: one slice each, always;
/// - a read-ahead allowance in marks: budget minus marks in flight, where
///   budget = min(sources x full slice, 4 x consumed + 16 x empty),
///   consumed = marks of slices the merge took in full and then asked past,
///   empty = marks of slices that came back without rows;
/// - whether the budget is at its limit: then the query is a long scan, and the pool stops reading the
///   ramp of a remote lane with one source.
/// The allowance is zero in a round where no lane asked anew or waits, so a LIMIT met by the last
/// chunk triggers no reads.
///
/// Sources. An input is set needed when the pool names its source to wake for a slice in the FIFO,
/// and set not needed again when the source reports idle while the FIFO is empty.
class MergeTreeInOrderSliceRouter final : public IProcessor
{
public:
    MergeTreeInOrderSliceRouter(
        SharedHeader header, std::shared_ptr<MergeTreeReadPoolInOrderSliced> pool_, ExpressionActionsPtr virtual_row_conversions_);

    String getName() const override { return "MergeTreeInOrderSliceRouter"; }
    Status prepare() override;
    /// Works only on the ports that changed. It is called for every chunk, so a pass over all lanes in
    /// each call would be quadratic in the number of parts.
    Status prepare(const UpdatedInputPorts & updated_inputs, const UpdatedOutputPorts & updated_outputs) override;

private:
    /// A slice from the cut until the merge consumed it.
    struct Slice
    {
        /// Marks when cut, in flight until the slice is consumed or dropped.
        size_t marks = 0;
        /// The mark the rows of the slice start at in reading order; announced while they are in flight.
        size_t boundary_mark = 0;
        std::deque<Chunk> chunks = {};
        size_t rows = 0;
        bool complete = false;
    };

    using Slices = std::map<size_t, Slice>;

    struct Lane
    {
        /// Slices cut and not yet consumed, by their number in reading order.
        Slices slices;
        /// Marks of the slices with rows the merge took in full since it last asked for the lane. They
        /// become consumed when it asks again: then it went through them and wanted more.
        size_t taken_marks = 0;
        /// The primary key announced to the merge last; empty before the first announcement.
        Block announced_key;
        /// The mark whose key was compared with `announced_key` last.
        std::optional<size_t> announced_mark;
        /// The merge waits for this lane right now and nothing is ready for it.
        bool blocked = false;
        bool finished = false;
        /// Queued in `lanes_to_serve`.
        bool to_serve = false;
    };

    /// Takes what the source sent: a chunk of a slice, or the marker of an ended slice or of an idle source.
    void pullSource(size_t source);
    /// Gives the merge what the lane has for it: a chunk, an announcement or the end of the lane.
    void serveLane(size_t lane);
    void serveLater(size_t lane);
    void setBlocked(size_t lane, bool blocked);
    void setInputNeeded(size_t source, bool needed);
    /// The slice leaves the lane and the read-ahead, and counts as evidence.
    void dropSlice(size_t lane, Slices::iterator slice);
    void finishLane(size_t lane);
    /// Called once every lane is finished; ends the sources.
    Status finish();

    const std::shared_ptr<MergeTreeReadPoolInOrderSliced> pool;
    /// Never empty: the pool is used only with virtual rows, see ReadFromMergeTree::slicedPoolRequested.
    const ExpressionActionsPtr virtual_row_conversions;
    /// A full slice per source.
    const size_t max_marks_in_flight;

    std::vector<InputPort *> source_inputs;
    std::vector<OutputPort *> lane_outputs;
    UnorderedMapWithMemoryTracking<const Port *, size_t> source_of_port;
    UnorderedMapWithMemoryTracking<const Port *, size_t> lane_of_port;
    /// Whether each input is set needed; InputPort does not tell.
    std::vector<bool> input_needed;
    size_t num_needed_inputs = 0;
    /// The sources that are not needed, rebuilt for every call of the pool.
    std::vector<size_t> parked_sources;
    std::vector<Lane> lanes;
    /// Lanes whose output or slices changed since they were served.
    VectorWithMemoryTracking<size_t> lanes_to_serve;
    /// Blocked lanes with no slice in flight, in lane order: each gets a slice whatever the read-ahead.
    SetWithMemoryTracking<size_t> waiting_lanes;
    size_t num_blocked_lanes = 0;
    size_t num_finished_lanes = 0;
    /// What the pool is told to cut; `lane_in_flight` is kept up to date between the calls.
    MergeTreeReadPoolInOrderSliced::Demand demand;
    /// In this call the merge asked for a lane it was not already waiting for.
    bool merge_asked = false;
    /// A source ended its stream, which it does on its own only when reading was cancelled.
    bool source_ended = false;
    /// Marks of the slices cut and not yet consumed by the merge in full.
    size_t marks_in_flight = 0;
    /// Marks of the slices the merge went through and asked past, and of the slices that came back
    /// without any rows: the evidence the read-ahead follows.
    size_t consumed_marks = 0;
    size_t empty_marks = 0;
    /// Some lane was read to its end and the merge asked for more.
    bool spans_lanes = false;
    /// The pool is finished and the idle sources were woken up to end their streams.
    bool finishing = false;
};

}
