#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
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

/// Held by the `MergeTree` read task that runs a proposal on trial, until the task is destroyed: see `chooseOrder`.
using PrewhereOrderTrial = std::shared_ptr<void>;

/// The order to run the steps of one segment in. `steps` are in the planned order.
PrewhereStepOrder orderPrewhereSteps(std::span<const PrewhereStepMeasurement> steps);

/// The measurements of the PREWHERE steps, summed over the files that share the `AdaptivePrewhereStepOrder`, and the order chosen for
/// each segment. A step is addressed by its index among the planned steps, a segment by its index in the order the segments were added.
class PrewhereStepMeasurementStore
{
public:
    /// Adds a segment of the planned steps `[first_step, first_step + size)`, and returns its index.
    size_t addSegment(size_t first_step, size_t size);

    /// Adds one call of a step.
    void add(size_t step_idx, const PrewhereStepMeasurement & step_call);
    /// Adds one call of a segment, run in `order`.
    void addSegmentCall(size_t segment_idx, const PrewhereStepOrder & order, const PrewhereOrderMeasurement & segment_call);

    /// The order to run the segment in on one row subgroup: the model's proposal while it is on trial, else the current order, which
    /// gives way to a clearly cheaper measured order.
    /// With `trial`, one caller at a time runs a proposal on trial: it gets `*trial` to hold, and the others get the current order.
    PrewhereStepOrder chooseOrder(size_t segment_idx, PrewhereOrderTrial * trial = nullptr);

private:
    struct Segment
    {
        /// Its steps are the planned steps from `first_step` on, as many as `current` holds. The orders below are indices among them.
        size_t first_step = 0;
        /// The order that runs when the model's proposal isn't on trial; the planned one until another passes a trial.
        PrewhereStepOrder current;
        /// By order, for the orders proposed or run so far: the sum of the segment's calls in that order, decayed as a step's
        /// measurements are.
        MapWithMemoryTracking<PrewhereStepOrder, PrewhereOrderMeasurement> costs;
    };

    std::mutex mutex;
    VectorWithMemoryTracking<PrewhereStepMeasurement> step_measurements TSA_GUARDED_BY(mutex);
    VectorWithMemoryTracking<Segment> segments TSA_GUARDED_BY(mutex);
    /// The `PrewhereOrderTrial` of the caller that runs a proposal on trial now, in any segment. Expired if none does.
    std::weak_ptr<void> trial_holder TSA_GUARDED_BY(mutex);
};

}
