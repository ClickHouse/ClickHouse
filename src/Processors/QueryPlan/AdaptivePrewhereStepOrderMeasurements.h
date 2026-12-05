#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <span>

namespace DB
{

struct Settings;
class PrewhereStepMeasurementStore;

/// Element `i` is the index of the PREWHERE step that runs `i`-th.
using PrewhereStepOrder = VectorWithMemoryTracking<size_t>;

/// What the readers measured of a PREWHERE step over its calls, a block each.
struct PrewhereStepMeasurement
{
    Float64 calls = 0;
    Float64 read_ns = 0;

    Float64 granules_in = 0;
    Float64 granules_out = 0;
    Float64 rows_in = 0;
    Float64 rows_out = 0;

    Float64 large_calls = 0;
    Float64 large_calls_rows_in = 0;
    Float64 large_calls_rows_in_calls_passing_none = 0;
    Float64 large_calls_evaluate_ns = 0;

    void addCall(
        UInt64 granules_in_, UInt64 granules_out_, UInt64 rows_in_, UInt64 rows_out_, UInt64 read_ns_, UInt64 evaluate_ns);
    [[nodiscard]] bool hasEnoughGranules() const;
    [[nodiscard]] bool hasLargeCalls(Float64 min_average_rows_per_large_call = 0) const;
    [[nodiscard]] Float64 readCostPerGranule() const;
    [[nodiscard]] Float64 evaluateCostPerRow() const;
    /// The shares of the granules and rows reaching the step that it passes.
    [[nodiscard]] Float64 passedGranules() const;
    [[nodiscard]] Float64 passedRows() const;
    /// The share of rows in the large calls (blocks) passing no row, which the next step is not called on; 0 without enough large
    /// calls, as small ones pass no row far more often.
    [[nodiscard]] Float64 shareInCallsPassingNone() const;

    PrewhereStepMeasurement & operator+=(const PrewhereStepMeasurement & other);
    PrewhereStepMeasurement & operator*=(Float64 weight);
};

/// What the readers measured of a segment run in one order, over the blocks entering it.
struct PrewhereOrderMeasurement
{
    Float64 granules_in = 0;
    Float64 rows_in = 0;
    Float64 ns = 0;

    [[nodiscard]] bool hasEnoughGranules() const;
    [[nodiscard]] Float64 costPerRow() const;

    PrewhereOrderMeasurement & operator+=(const PrewhereOrderMeasurement & other);
    PrewhereOrderMeasurement & operator*=(Float64 weight);
};

/// The order in which to run the adjacent steps of one segment, as indices into `steps`, which are in the planned order.
PrewhereStepOrder orderPrewhereSteps(std::span<const PrewhereStepMeasurement> steps);

std::shared_ptr<PrewhereStepMeasurementStore> makePrewhereStepMeasurementStore(const Settings & settings);

/// The measurements of the PREWHERE steps of one read, added up over its streams. Keyed by a hash of the names of a step's conditions,
/// wherever the split puts them.
class PrewhereStepMeasurementStore
{
public:
    void add(
        UInt64 measurement_key,
        const PrewhereStepMeasurement & step_call,
        std::span<const UInt64> segment_keys = {},
        const PrewhereOrderMeasurement & order_call = {});

    /// The order to run the segment of the steps `segment_keys`, in the planned order, in: `orderPrewhereSteps` by their
    /// measurements, unless measured dearer than another order of the segment, see `chooseOrderByTrial` in the `.cpp`.
    PrewhereStepOrder chooseOrder(std::span<const UInt64> segment_keys);

private:
    /// A segment run in one order: its steps' read and evaluation time on what enters it.
    struct SegmentOrder
    {
        /// The steps' measurement keys in the order.
        VectorWithMemoryTracking<UInt64> segment_keys;
        PrewhereOrderMeasurement measurement;
        /// `Segment::decays` at the last add.
        size_t decays_at_add = 0;

        /// The order as indices into `planned_keys`, the segment's in the planned order; `proposed` if not each step once.
        [[nodiscard]] PrewhereStepOrder stepOrder(std::span<const UInt64> planned_keys, const PrewhereStepOrder & proposed) const;
    };

    struct Segment
    {
        size_t decays = 0;
        UnorderedMapWithMemoryTracking<UInt64, SegmentOrder> orders;
        /// The measured order the last decision ran, if any.
        const SegmentOrder * last_run = nullptr;

        [[nodiscard]] bool needsNewTrial(const SegmentOrder & order) const;
        /// In trial: fewer than `min_granules_to_compare` granules entered the order, or its cost is stale.
        [[nodiscard]] bool isInTrial(const SegmentOrder & order) const;
        [[nodiscard]] const SegmentOrder * cheapestMeasured() const;
    };

    void addSegment(std::span<const UInt64> segment_keys, const PrewhereOrderMeasurement & call) TSA_REQUIRES(mutex);
    PrewhereStepOrder chooseOrderByTrial(std::span<const UInt64> segment_keys, PrewhereStepOrder proposed) TSA_REQUIRES(mutex);

    std::mutex mutex;
    /// By measurement key. Lives as long as the read: for Parquet across its files, whose readers live for one file each.
    UnorderedMapWithMemoryTracking<UInt64, PrewhereStepMeasurement> step_measurements TSA_GUARDED_BY(mutex);
    /// By a hash of the segment's measurement keys in any order.
    UnorderedMapWithMemoryTracking<UInt64, Segment> segments TSA_GUARDED_BY(mutex);
};

}
