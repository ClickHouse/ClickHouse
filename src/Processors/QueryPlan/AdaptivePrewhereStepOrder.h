#pragma once

#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

struct Settings;
struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

/// Chooses the order of the PREWHERE steps of a Parquet read, per row subgroup, from what each step has cost and rejected so far.
/// One object per read, shared by the readers of its files; a file whose PREWHERE differs from the read's has its own, see `create`.
/// - The planned steps are the steps that `tryBuildPrewhereSteps` (the split) makes of the read's PREWHERE; their order is the
///   planned order.
/// - A step is movable if running it on rows that another step would have removed can't throw or change the result, see
///   `isConditionMovable` in the `.cpp`. That depends on which columns a file reads as stored
///   (`Parquet::Reader::outputColumnIsReadAsStored`), so it is decided for the set of such columns of the first file. A file with
///   another set runs the planned order and isn't measured: `getPlannedPlan`.
/// - A segment is two or more adjacent movable steps. Steps reorder only within their segment.
/// - `store` holds the measurements of each step and picks the order of each segment: `PrewhereStepMeasurementStore::chooseOrder`.
/// - `choose` returns the `Plan` of the picked order. A plan is made once per order and shared by the files of the read.
/// - `Parquet::Reader::applyPrewhereAndMeasure` runs a plan's steps and adds what it measures to `store`.
class AdaptivePrewhereStepOrder
{
public:
    /// What the reader needs to measure one step of a segment.
    struct MeasuredStep
    {
        UInt64 measurement_key = 0;
        /// Index in `Plan::segments`.
        size_t segment_idx = 0;
        /// Whether it runs first / last in its segment, in this plan's order.
        bool first = false;
        bool last = false;
        /// The number of `__applyFilter` calls in the step.
        size_t runtime_filter_lookups = 0;
    };
    /// A segment: two or more adjacent movable steps, which reorder only among themselves.
    struct MeasuredSegment
    {
        /// Index of its first step in `Plan::prewhere.steps`.
        size_t first_step = 0;
        PrewhereStepMeasurementStore::Segment * store_segment = nullptr;
        /// The order its steps run in, in this plan: `order[i]` is the index within the segment, in the planned order, of the step
        /// that runs `i`-th.
        PrewhereStepOrder order;
    };
    using MeasuredSegments = VectorWithMemoryTracking<MeasuredSegment>;
    /// The PREWHERE steps in one order, and what the reader measures of them. Immutable, shared by the files of the read.
    struct Plan
    {
        PrewhereExprInfo prewhere;
        MeasuredSegments segments;
        /// For each step of `prewhere`: set if the step is in a segment.
        VectorWithMemoryTracking<std::optional<MeasuredStep>> measured_steps;
    };
    using PlanPtr = std::shared_ptr<const Plan>;

    /// For a read, with a new store. Null if `adaptive_prewhere_step_order` or `allow_reorder_prewhere_conditions` is off, and in the
    /// cases of the overload below.
    static std::shared_ptr<AdaptivePrewhereStepOrder> create(const PrewhereInfoPtr & prewhere_info, const Settings & settings);
    /// For a file whose `PrewhereInfo` differs from the read's, on the read's `store`. Null if there is no PREWHERE, it doesn't filter,
    /// or it doesn't split into steps.
    static std::shared_ptr<AdaptivePrewhereStepOrder>
    create(const PrewhereInfoPtr & prewhere_info, std::shared_ptr<PrewhereStepMeasurementStore> store);

    /// The `PrewhereInfo` this object was created from. A file with another one can't use these plans.
    [[nodiscard]] const PrewhereInfoPtr & getPrewhereInfo() const { return read_prewhere_info; }
    [[nodiscard]] const std::shared_ptr<PrewhereStepMeasurementStore> & getStore() const { return store; }

    /// The plan in the planned order if the file reads exactly the read's set of PREWHERE columns as stored, null if not. The first
    /// call sets the read's set to `file_columns_read_as_stored`. Thread-safe.
    [[nodiscard]] PlanPtr getPlannedPlan(const NameSet & file_columns_read_as_stored);

    /// The plan for a row subgroup, in the order `store` chooses now. Thread-safe.
    [[nodiscard]] PlanPtr choose();

private:
    AdaptivePrewhereStepOrder(
        PrewhereInfoPtr read_prewhere_info_,
        PrewhereInfoPtr split_prewhere_info_,
        PrewhereExprInfo planned_prewhere_,
        VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps_,
        std::shared_ptr<PrewhereStepMeasurementStore> store_);

    /// The PREWHERE split again with the planned steps in `order`. None if that split doesn't give exactly the planned steps, in `order`.
    [[nodiscard]] std::optional<PrewhereExprInfo> splitInOrder(const PrewhereStepOrder & order) const;
    /// The plan of the steps `prewhere`; `segments` give the order each segment runs in.
    [[nodiscard]] PlanPtr makePlan(PrewhereExprInfo prewhere, MeasuredSegments segments) const;

    /// The `PrewhereInfo` given to `create`.
    const PrewhereInfoPtr read_prewhere_info;
    /// A copy of it, which the planned steps were split from.
    const PrewhereInfoPtr split_prewhere_info;
    const PrewhereExprInfo planned_prewhere;
    /// For each planned step: its conditions, nodes of the DAG of `split_prewhere_info`. A hash of their names is the step's key in
    /// `store`. `a < 90 AND a >= 5 AND b < 10` gives two steps: {a < 90, a >= 5} and {b < 10}.
    const VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps;
    const std::shared_ptr<PrewhereStepMeasurementStore> store;

    std::mutex mutex;
    /// The PREWHERE columns that the first file to call `getPlannedPlan` reads as stored.
    NameSet columns_read_as_stored TSA_GUARDED_BY(mutex);
    /// The plan in the planned order; its `segments` are empty if no step can move. Written once, by the first `getPlannedPlan`, which
    /// every reader calls before `choose`: so `choose` reads it without `mutex`.
    PlanPtr planned;
    /// The plan of each other order chosen so far, keyed by the order of all the steps. `planned` for an order that `splitInOrder`
    /// can't make.
    MapWithMemoryTracking<PrewhereStepOrder, PlanPtr> plans TSA_GUARDED_BY(mutex);
};

}
