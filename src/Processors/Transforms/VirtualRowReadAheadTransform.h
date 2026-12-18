#pragma once

#include <Core/SortDescription.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/BufferChunksTransform.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// N-in / N-out processor between the in-order `MergeTree` streams (or their preliminary
/// merges) and the final `MergingSortedTransform` of a read-in-order query. Lane i connects
/// input i to output i. It owns the buffering and the read-ahead of the lanes, so the merge
/// consumes them strictly on demand; the merge's own input read-ahead is off (`disableInputReadAhead`).
///
/// Buffering: a lane keeps its next chunk ready, plus up to `max_rows_to_buffer` / `max_bytes_to_buffer`
/// more. After it delivers a virtual row it reads nothing until the merge asks for it again.
///
/// Read-ahead: a lane whose first chunk is a virtual row is deferred and ranked by that key. Each time
/// the merge asks for a lane, the first `read_ahead_window` deferred lanes in key order are woken to
/// read their next chunk; a woken lane holds its slot until it delivers data or the merge finds it
/// exhausted. With a `LIMIT` the window opens only after the merge has moved past a lane: until then
/// the front lane alone may answer the query. The window is refilled on the merge's requests only,
/// never on a source event, so the merge never waits for the sources it wakes.
///
/// Limit: with a `ReadInOrderReadAheadTracker`, a lane the merge has not started to consume keeps one
/// chunk ready and buffers no more once the lanes that sort before it cover the limit of the sort.
class VirtualRowReadAheadTransform final : public IProcessor
{
public:
    VirtualRowReadAheadTransform(
        SharedHeader header_,
        size_t num_lanes,
        SortDescription description_,
        bool apply_virtual_row_conversions_,
        UInt64 limit_,
        size_t max_rows_to_buffer_,
        size_t max_bytes_to_buffer_,
        size_t read_ahead_window_,
        std::shared_ptr<ReadInOrderReadAheadTracker> read_ahead_tracker_ = nullptr);

    String getName() const override { return "VirtualRowReadAhead"; }

    Status prepare() override;
    Status prepare(const UpdatedInputPorts & updated_inputs, const UpdatedOutputPorts & updated_outputs) override;

private:
    /// A lane's standing with the read-ahead window. Independent of `Lane::parked`, which is
    /// the merge's flow control: an announcement was delivered and the merge has not asked
    /// for the lane since. A deferred lane the merge asks for stays deferred until it delivers
    /// data: with per-block announcements it may answer with another virtual row, and the
    /// window must still be able to wake it.
    enum class Stage
    {
        Fresh,      /// no chunk seen yet
        Deferred,   /// announced itself, no data delivered yet; not woken by the window
        Prefetched, /// woken by the window; holds a slot until it delivers data or the merge finds it exhausted
        Active,     /// delivered data: resident for the merge's sake, not the window's
        Finished,
    };

    struct Lane
    {
        InputPort * input = nullptr;
        OutputPort * output = nullptr;
        DequeWithMemoryTracking<Chunk> chunks;
        size_t buffered_rows = 0;
        size_t buffered_bytes = 0;
        UInt64 rows_read = 0;
        /// Sort key of the initial virtual row; empty for a lane that started with data.
        Columns key;
        Stage stage = Stage::Fresh;
        bool parked = false;
        bool delivered_data = false;
        /// The merge took data from the lane after it initialized: it reads the lane now.
        bool consumed = false;
        ReadInOrderReadAheadTracker::InputsBefore inputs_before;
        UInt64 visited_pass = 0;
    };

    /// Pulls, pushes and finishes as far as the lane's ports allow. `asked` is true when the
    /// merge has just made the lane's output port ready for data.
    void processLane(size_t i, bool asked);
    /// Records the chunk in the lane's state; returns false for an empty chunk to drop.
    bool accept(size_t lane_index, const Chunk & chunk);
    /// True if the lanes that sort before the lane, and the rows it has read, cover the limit of the sort.
    bool limitCoveredBefore(size_t lane_index);
    Columns extractKey(const Chunk & virtual_row) const;
    void setStage(Lane & lane, Stage stage);
    void finishLane(Lane & lane);
    /// Wakes deferred lanes in key order while fewer than `read_ahead_window` hold a slot.
    void wakeDeferredLanes();

    const SharedHeader header;
    const SortDescription description;
    const bool apply_virtual_row_conversions;
    const UInt64 limit;
    const size_t max_rows_to_buffer;
    const size_t max_bytes_to_buffer;
    const size_t read_ahead_window;
    const std::shared_ptr<ReadInOrderReadAheadTracker> read_ahead_tracker;
    VectorWithMemoryTracking<size_t> sort_positions;

    VectorWithMemoryTracking<Lane> lanes;
    UnorderedMapWithMemoryTracking<const Port *, size_t> lane_of_port;
    size_t num_fresh;
    size_t num_finished = 0;
    size_t num_prefetching = 0;
    UInt64 pass = 0;

    /// Deferred lanes in the order the merge will reach them, fixed once every lane has
    /// announced itself; `next_deferred` walks it, so each lane is woken at most once.
    VectorWithMemoryTracking<size_t> deferred_order;
    bool deferred_order_built = false;
    size_t next_deferred = 0;
    /// The merge asked for a lane other than the one whose data it was consuming, or found
    /// the lane it asked for exhausted: with a `LIMIT`, this is what justifies reading ahead.
    bool merge_advanced = false;
    ssize_t last_lane_with_data = -1;
};

}
