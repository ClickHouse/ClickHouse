#pragma once

#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActionsSettings.h>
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
/// One object per `FormatFilterInfo` (`getPrewhereStepOrder`), shared by the readers of the files that share it. A per-file copy of
/// the `FormatFilterInfo` with the same PREWHERE shares the object too (`sharePrewhereStepOrder`).
/// - The planned steps are the steps that `tryBuildPrewhereSteps` (the split) makes of the PREWHERE; their order is the planned order.
/// - A step is movable if running it on rows that another step would have removed can't throw or change the result, see
///   `isConditionMovable` in the `.cpp`. That depends on which columns a file reads as stored
///   (`Parquet::Reader::outputColumnIsReadAsStored`), so it is decided for the set of such columns of the first file. A file with
///   another set runs the planned order and isn't measured: `getPlannedPlan`.
/// - A segment is two or more adjacent movable steps. Steps reorder only within their segment.
/// - `store` holds the measurements of each step and picks the order of each segment: `PrewhereStepMeasurementStore::chooseOrder`.
/// - `choosePlan` returns the `Plan` of the picked order. A plan is made once per order and shared by those files.
/// - `Parquet::Reader::applyPrewhereAndMeasure` runs a plan's steps and adds what it measures to `store`.
///
/// A `MergeTree` read uses it the same way, per read task: one object per `ReadFromMergeTree`, shared by its
/// `MergeTreeSelectProcessor`s, and `MergeTreeReadersChain::read` measures. There a step moves together with the reader of its
/// columns, so the columns read as stored are those that only one step reads.
class AdaptivePrewhereStepOrder
{
public:
    /// What the reader needs to measure one step of a segment.
    struct MeasuredStep
    {
        /// Index among the planned steps.
        size_t planned_step_idx = 0;
        /// Index in `Plan::segments`, and of the segment in `store`.
        size_t segment_idx = 0;
        /// Whether it runs first / last in its segment, in this plan's order.
        bool first = false;
        bool last = false;
        /// The number of `__applyFilter` calls in the step.
        size_t runtime_filter_lookups = 0;
    };
    /// A segment in one order of a plan.
    struct MeasuredSegment
    {
        /// Index of its first step in `Plan::prewhere.steps`.
        size_t first_step = 0;
        /// The order its steps run in, in this plan: `order[i]` is the index within the segment, in the planned order, of the step
        /// that runs `i`-th.
        PrewhereStepOrder order;
    };
    using MeasuredSegments = VectorWithMemoryTracking<MeasuredSegment>;
    /// The PREWHERE steps in one order, and what the reader measures of them.
    struct Plan
    {
        PrewhereExprInfo prewhere;
        MeasuredSegments segments;
        /// For each step of `prewhere`: set if the step is in a segment.
        VectorWithMemoryTracking<std::optional<MeasuredStep>> measured_steps;
    };
    using PlanPtr = std::shared_ptr<const Plan>;
    /// What the reader's own split of the PREWHERE gives `tryBuildPrewhereSteps`, so that the planned steps are the reader's.
    struct SplitArguments
    {
        /// The query's: the split, and how the steps evaluate short-circuit functions, depend on them.
        ExpressionActionsSettings actions_settings;
        bool force_short_circuit_execution = false;
        bool read_ahead_columns = false;
    };

    /// Null if `allow_reorder_prewhere_conditions` is off, there is no PREWHERE, it doesn't filter,
    /// it holds an alias of an `and`, or it doesn't split into steps.
    static std::shared_ptr<AdaptivePrewhereStepOrder> create(
        const PrewhereInfoPtr & prewhere_info, const Settings & settings, const SplitArguments & split_arguments);

    [[nodiscard]] PrewhereStepMeasurementStore & getStore() { return store; }

    /// The plan in the planned order if the file reads exactly the shared set of PREWHERE columns as stored, null if not. The first
    /// call sets that set to `file_columns_read_as_stored`. Thread-safe.
    [[nodiscard]] PlanPtr getPlannedPlan(const NameSet & file_columns_read_as_stored);

    /// The plan for a row subgroup, in the order `store` chooses now. Thread-safe.
    /// `trial` as in `PrewhereStepMeasurementStore::chooseOrder`, one for all the segments.
    [[nodiscard]] PlanPtr choosePlan(PrewhereOrderTrial * trial = nullptr);

private:
    AdaptivePrewhereStepOrder(
        PrewhereInfoPtr split_prewhere_info_,
        SplitArguments split_arguments_,
        PrewhereExprInfo planned_prewhere_,
        VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps_);

    /// The PREWHERE split again with the planned steps in `order`. None if that split doesn't give exactly the planned steps, in `order`.
    [[nodiscard]] std::optional<PrewhereExprInfo> splitInOrder(const PrewhereStepOrder & order) const;
    /// The plan of the steps `prewhere`; `segments` give the order each segment runs in.
    [[nodiscard]] PlanPtr makePlan(PrewhereExprInfo prewhere, MeasuredSegments segments) const;

    /// A copy of the `PrewhereInfo` given to `create`, which the planned steps were split from.
    const PrewhereInfoPtr split_prewhere_info;
    const SplitArguments split_arguments;
    const PrewhereExprInfo planned_prewhere;
    /// For each planned step: its conditions, nodes of the DAG of `split_prewhere_info`. `a < 90 AND a >= 5 AND b < 10` gives two
    /// steps: {a < 90, a >= 5} and {b < 10}.
    const VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps;
    PrewhereStepMeasurementStore store;

    std::mutex mutex;
    /// The PREWHERE columns that the first file to call `getPlannedPlan` reads as stored.
    NameSet columns_read_as_stored TSA_GUARDED_BY(mutex);
    /// The plan in the planned order; its `segments` are empty if no step can move. Written once, by the first `getPlannedPlan`, which
    /// every reader calls before `choosePlan`: so `choosePlan` reads it without `mutex`.
    PlanPtr planned;
    /// The plan of each other order chosen so far, keyed by the order of all the steps. `planned` for an order that `splitInOrder`
    /// can't make.
    MapWithMemoryTracking<PrewhereStepOrder, PlanPtr> plans TSA_GUARDED_BY(mutex);
};

/// The number of blocks this thread's runtime filter lookups have processed with their filter, or skipped because the filter is
/// disabled. A lookup whose filter isn't ready counts neither.
UInt64 countRuntimeFilterBlocks();

/// Measures the steps of a segment of `plan` on one block, for `store`: `start` before a step is evaluated, `finish` after.
struct PrewhereSegmentCall
{
    /// What entered the segment, and the time of its steps run so far.
    PrewhereOrderMeasurement call;
    /// Whether every runtime filter lookup of the segment's steps run so far processed or skipped the block. A lookup whose filter
    /// isn't built yet does neither and passes every row: its step's call isn't added, nor is the segment's.
    bool filters_ready = true;
    UInt64 runtime_filter_blocks_at_start = 0;

    void start() { runtime_filter_blocks_at_start = countRuntimeFilterBlocks(); }
    void finish(
        PrewhereStepMeasurementStore & store, const AdaptivePrewhereStepOrder::Plan & plan,
        const AdaptivePrewhereStepOrder::MeasuredStep & measured,
        UInt64 granules_in, UInt64 granules_out, UInt64 rows_in, UInt64 rows_out, UInt64 read_ns, UInt64 evaluate_ns);
};

}
