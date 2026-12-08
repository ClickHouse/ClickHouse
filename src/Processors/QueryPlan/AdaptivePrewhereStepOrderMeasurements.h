#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <mutex>
#include <span>

namespace DB
{

/// Element `i` is the index of the PREWHERE step that runs `i`-th.
using PrewhereStepOrder = VectorWithMemoryTracking<size_t>;

/// The measurements of one PREWHERE step, summed over its calls. A call runs the step on one block.
struct PrewhereStepMeasurement
{
    Float64 calls = 0;
    Float64 read_ns = 0;

    Float64 granules_in = 0;
    Float64 granules_out = 0;
    Float64 rows_in = 0;
    Float64 rows_out = 0;

    /// Summed over the large calls only, see `min_rows_in_large_call` in the `.cpp`.
    Float64 large_calls = 0;
    Float64 large_calls_rows_in = 0;
    Float64 large_calls_rows_in_calls_passing_none = 0;
    Float64 large_calls_evaluate_ns = 0;

    void addCall(
        UInt64 granules_in_, UInt64 granules_out_, UInt64 rows_in_, UInt64 rows_out_, UInt64 read_ns_, UInt64 evaluate_ns);

    PrewhereStepMeasurement & operator+=(const PrewhereStepMeasurement & other);
};

/// The measurements of a segment run in one order: what entered the segment, and the time its steps took.
struct PrewhereOrderMeasurement
{
    Float64 granules_in = 0;
    Float64 rows_in = 0;
    Float64 ns = 0;

    PrewhereOrderMeasurement & operator+=(const PrewhereOrderMeasurement & other);
};

/// The order to run the steps of one segment in. `steps` are in the planned order.
PrewhereStepOrder orderPrewhereSteps(std::span<const PrewhereStepMeasurement> steps);

/// The measurements of the PREWHERE steps of one read, summed over its streams, and the order chosen for each segment. A step's key is
/// a hash of the names of its conditions, so it doesn't depend on the step's position.
class PrewhereStepMeasurementStore
{
public:
    struct Segment;

    /// The segment of the steps with the keys `planned_keys`, given in the planned order. Made on first use; the reference stays valid
    /// as long as the store.
    Segment & getSegment(std::span<const UInt64> planned_keys);

    /// Adds one call of a step. If the call also ends its segment's call, `segment` is set: `segment_call` is that call and `order` the
    /// order it ran in.
    void add(
        UInt64 measurement_key,
        const PrewhereStepMeasurement & step_call,
        Segment * segment = nullptr,
        const PrewhereStepOrder & order = {},
        const PrewhereOrderMeasurement & segment_call = {});

    /// The order to run `segment` in on one row subgroup: the model's proposal while it is on trial, else the current order. See the
    /// `.cpp`.
    PrewhereStepOrder chooseOrder(Segment & segment);

    /// The state of one segment. Callers hold it only as a handle: its fields are read and written under the store's `mutex`.
    struct Segment
    {
        /// What one order of the segment has cost.
        struct OrderCost
        {
            /// The sum of the segment's calls in that order, decayed as a step's measurements are.
            PrewhereOrderMeasurement calls;
            /// `rows_in` of the segment at the last of them.
            Float64 segment_rows_in_at_last_call = 0;
        };

        /// The measurement keys of its steps in the planned order. The orders below are indices into it.
        std::span<const UInt64> planned_keys;
        /// The order that runs when the model's proposal isn't on trial; the planned one until another passes a trial.
        PrewhereStepOrder current;
        /// The rows that entered the segment so far.
        Float64 rows_in = 0;
        /// By order: the orders proposed or run so far.
        MapWithMemoryTracking<PrewhereStepOrder, OrderCost> costs;

        /// See `chooseOrder` in the `.cpp`.
        [[nodiscard]] bool isStale(const OrderCost & cost) const;
        [[nodiscard]] bool isOnTrial(const OrderCost & cost) const;
    };

private:
    std::mutex mutex;
    /// By measurement key.
    UnorderedMapWithMemoryTracking<UInt64, PrewhereStepMeasurement> step_measurements TSA_GUARDED_BY(mutex);
    /// By the segment's measurement keys in the planned order.
    MapWithMemoryTracking<VectorWithMemoryTracking<UInt64>, Segment> segments TSA_GUARDED_BY(mutex);
};

}
