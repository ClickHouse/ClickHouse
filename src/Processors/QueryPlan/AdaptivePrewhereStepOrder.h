#pragma once

#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <memory>
#include <optional>
#include <span>

namespace DB
{

struct ExpressionActionsSettings;
struct PrewhereExprInfo;
struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

/// Orders the PREWHERE steps of a Parquet read per file, from what each step has cost and rejected so far in the read, as
/// measured in `store`, which the streams of the read share. The parts:
/// - which steps of the split of the conditions can move without changing the result, as segments of adjacent movable steps:
///   `forConditions`;
/// - the split of the conditions in a new order, starting a step at each planned step, and run only if it runs the planned steps:
///   `splitInOrder`. In `a < 90 AND b < 10 AND a != rowNumberInBlock()`, `a < 90` moved last would else join the last step,
///   which would then number the rows `a < 90` removes;
/// - the order of a segment by the cost of each pair of its steps: `orderPrewhereSteps`, `AdaptivePrewhereStepOrderMeasurements.cpp`;
/// - what a step and an order of a segment measure, their decay, and the trial before accept of a proposed order against the order
///   last run: `chooseOrderByTrial`, `AdaptivePrewhereStepOrderMeasurements.cpp`;
/// - the calls the reader measures: `Parquet::Reader::applyPrewhereAndMeasure`.
class AdaptivePrewhereStepOrder
{
public:
    /// The conditions the split runs as one step.
    /// Example:
    ///   PREWHERE a < 90 AND a >= 5 AND b < 10
    ///   tryBuildPrewhereSteps → step 1: a < 90 AND a >= 5   (reads a) → Step{condition = 0, num_conditions = 2, key(a < 90, a >= 5)},
    ///                           step 2: b < 10              (reads b) → Step{condition = 2, num_conditions = 1, key(b < 10)}
    struct Step
    {
        size_t condition = 0;
        size_t num_conditions = 1;
        UInt64 measurement_key = 0;
    };
    /// A run of at least two adjacent movable steps, which reorder among themselves, in the planned order.
    using MovableSegment = VectorWithMemoryTracking<Step>;
    /// The conditions of each step of a split, by index.
    using StepConditions = VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>>;
    using SegmentKeys = VectorWithMemoryTracking<UInt64>;
    using MeasurementSegments = VectorWithMemoryTracking<SegmentKeys>;

    /// A step of a segment as the reader measures it: its key, the keys of its segment in the order they run, and whether it runs first
    /// in the segment, which counts what enters it.
    struct MeasuredStep
    {
        UInt64 measurement_key = 0;
        std::span<const UInt64> segment_keys;
        bool first = false;
    };
    /// The order of the conditions `chooseOrder` chose, and the measurement keys of each segment in the order its steps run.
    struct ChosenOrder
    {
        VectorWithMemoryTracking<size_t> order;
        MeasurementSegments segment_keys;
    };

    static std::optional<AdaptivePrewhereStepOrder> forConditions(
        const ActionsDAG::NodeRawConstPtrs & conditions,
        const StepConditions & step_conditions,
        const NameSet & columns_read_as_stored,
        std::shared_ptr<PrewhereStepMeasurementStore> store);

    /// `step_starts` are the first condition of each planned step, by index.
    AdaptivePrewhereStepOrder(
        VectorWithMemoryTracking<MovableSegment> segments_,
        VectorWithMemoryTracking<size_t> step_starts_,
        std::shared_ptr<PrewhereStepMeasurementStore> store_);

    /// The order of all `num_conditions` conditions, each segment in the order `store` chooses, a step's conditions together, the
    /// others in place; empty if the planned order stays.
    [[nodiscard]] ChosenOrder chooseOrder(size_t num_conditions) const;

    /// Puts the `conditions` of a copy of `prewhere_info` in `order`, the order of the conditions by index, and splits them again with
    /// `actions_settings`, as the Parquet reader does, into `prewhere` and `step_conditions`, which hold the planned split. False,
    /// leaving the planned split, if the new one doesn't run the planned steps.
    bool splitInOrder(
        const PrewhereInfoPtr & prewhere_info,
        const ExpressionActionsSettings & actions_settings,
        const ActionsDAG::NodeRawConstPtrs & conditions,
        const VectorWithMemoryTracking<size_t> & order,
        PrewhereExprInfo & prewhere,
        StepConditions & step_conditions) const;

    /// The step of the condition `condition`, by its index, its segment in the order of `chosen_order`, else in the planned order; none if
    /// it isn't in a segment. Its `segment_keys` view `chosen_order`'s keys if set, else this object's.
    [[nodiscard]] std::optional<MeasuredStep> getMeasuredStep(size_t condition, const std::optional<ChosenOrder> & chosen_order) const;

private:
    VectorWithMemoryTracking<MovableSegment> segments;
    MeasurementSegments planned_keys;
    VectorWithMemoryTracking<size_t> step_starts;
    std::shared_ptr<PrewhereStepMeasurementStore> store;
};

}
