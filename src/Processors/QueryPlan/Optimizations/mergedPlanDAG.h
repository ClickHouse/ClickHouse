#pragma once

#include <Interpreters/JoinExpressionActions.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

/// One ActionsDAG for a whole `Expression`/`Filter`/`JoinStepLogical` subtree, with the per-node facts
/// needed to decide where a column can be computed.
///
/// Splitting each step's DAG on its own, as lazy materialization used to, leaks intermediate results
/// across the steps between: a value the filter needs and the result also needs becomes a column that
/// has to be carried through every join above it. Merged into one DAG, such a value is just a node, and
/// a caller is free to recompute it from the source columns instead of carrying it.
///
/// A step that passes its input through unchanged and only reads a column of it, such as
/// `BuildRuntimeFilter`, is looked through: it adds nothing to the DAG but the column it reads.
///
/// An `ARRAY JOIN` is looked through as well: it repeats the rows as a join does, and its elements are values of the DAG.
///
/// A window is looked through if the caller asks for it: it passes its input through, and its results are values that only
/// the window computes, see `step_only_outputs`.
///
/// The walk stops at any step whose expressions the DAG cannot represent - an aggregation, an
/// exchange, but also an `arrayJoin` in an expression, which changes the number of rows. Such a step becomes a source:
/// its output header turns into the DAG's inputs and the subtree below it is left alone, so the columns
/// above it can still be deferred even though nothing below it can. That is also what keeps a caller
/// inside one distributed fragment.
struct MergedPlanDAG
{
    struct Source
    {
        /// The plan node whose output header the inputs below stand for.
        QueryPlan::Node * plan_node = nullptr;
        /// One input node per column of that header, in header order.
        ActionsDAG::NodeRawConstPtrs inputs;
    };

    /// One per side of a join that the join can leave unmatched, where it stands the side's columns at
    /// their defaults or NULLs for the rows that matched nothing on that side.
    struct PaddedSide
    {
        QueryPlan::Node * join_node = nullptr;
        /// 0 for the left side of that join, 1 for the right one.
        size_t side = 0;
    };

    /// A list rather than a vector so that joining two of these is a splice and the pointers below stay
    /// put, which saves renumbering every value's padded side on the way up.
    using PaddedSides = ListWithMemoryTracking<PaddedSide>;

    /// Where a value comes from in the plan: the plan node whose step computes it, and the node of that
    /// step's own DAG it is a copy of. A source's columns have the source's plan node and no step node,
    /// since a source has no DAG of its own here.
    struct Origin
    {
        QueryPlan::Node * plan_node = nullptr;
        const ActionsDAG::Node * step_node = nullptr;
    };

    /// The DAG, plus the sources every node reads. See `getSources`.
    JoinExpressionActions expression_actions;

    /// Filter conditions met on the way up, bottom-up, a join's residual filter included. These decide
    /// which rows survive, so they are computed early wherever a caller draws its frontier.
    ActionsDAG::NodeRawConstPtrs filter_nodes;

    /// Conditions the joins match rows on. A join computes them itself, so they are computed early too.
    ActionsDAG::NodeRawConstPtrs join_condition_nodes;

    /// Values a step reads by name rather than through expressions of its own - the key a
    /// `BuildRuntimeFilter` step builds its filter from. The step reads them where it is, so they are
    /// computed early as well.
    ActionsDAG::NodeRawConstPtrs step_read_nodes;

    /// A position in this vector is the source index reported by `getSources`, which is how the sources
    /// of a value are read off a `BitSet`, so this one has to stay indexable.
    VectorWithMemoryTracking<Source> sources;
    PaddedSides padded_sides;

    /// The values with a join above their own computation point, whatever its kind, an `ARRAY JOIN` included. Letting one
    /// of these cross the `LIMIT` means a column every join above it replicates, and a hash join copies into its build
    /// side, over every row that reaches there.
    NodeSet nodes_with_join_above;

    /// The nearest padded side above a node's own computation point, for the nodes that have one. Kept
    /// because it cannot be recovered from the DAG afterwards, and it is the only one such a node needs:
    /// a mask column emitted at a join's unmatched side is carried through the joins above it and
    /// padded by them in turn, so it already answers "did every join above this point match".
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const PaddedSide *> nearest_padded_side;

    /// Every value, mapped to where it comes from. Needed to rebuild the plan step by step: the steps are
    /// not interchangeable - a filter decides which rows the steps above it see, so moving something it
    /// sits below to beneath it can throw where the query does not - so whatever is decided about a value
    /// has to be carried out in the step that computes it.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, Origin> origins;

    /// Per plan node of the subtree, sources included: the value of each column of its output header, in
    /// order. What a step passes through without reading is only here.
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, ActionsDAG::NodeRawConstPtrs> step_outputs;

    /// Outputs that only their step can produce: the results of a window, and the join outputs with a name clash, see
    /// `JoinStepLogical::getOutputPositionsWithNameClash`. They are not touched: each crosses the `LIMIT` as its step
    /// outputs it, and is never read lazily or computed again above it. The result of a window is an input of the DAG
    /// that no source has.
    NodeSet step_only_outputs;

    /// The windows the walk went through.
    VectorWithMemoryTracking<const QueryPlan::Node *> windows;

    [[nodiscard]] const ActionsDAG & getDAG() const { return *expression_actions.getActionsDAG(); }

    /// Nodes for the columns of the subtree's output header, in order.
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getOutputs() const { return getDAG().getOutputs(); }

    /// Which sources the node reads. Empty for a constant.
    const BitSet & getSources(const ActionsDAG::Node * node) const;

    /// The source an input of this DAG is a column of: every input is a column of exactly one source, but the result of a window.
    size_t getSourceOfInput(const ActionsDAG::Node * input) const;

    /// The nearest padded side of the columns of a source, which is the same for all of them, or null.
    [[nodiscard]] const PaddedSide * getNearestPaddedSideOfSource(size_t source) const;

    /// The padded side that decides whether this node has a value of its own at all. Where it is set, a
    /// join above this node replaced the node's value by a default or a NULL for the rows that matched
    /// nothing, so the value only means anything where that side matched.
    ///
    /// This cannot be read off the sources a node reads. A node computed *above* a join is not gated by
    /// that join - it ran on the padded rows as well, and reproducing it means running it on them again
    /// - while the sources it reads are gated by it. In
    /// `(select k, c + 1 as y from C left join D) r`, joined again from the left, `y` is gated by the
    /// outer join only: at a row where the outer join matched but the inner one did not, `y` is a proper
    /// value computed from a padded `d`, and gating it on D's mask as well would throw it away.
    const PaddedSide * getNearestPaddedSide(const ActionsDAG::Node * node) const;

    /// Whether a join sits above this value's own computation point. Not derivable from the padded sides: an
    /// `INNER JOIN` pads neither side and replicates all the same.
    bool hasJoinAbove(const ActionsDAG::Node * node) const { return nodes_with_join_above.contains(node); }

    const Origin & getOrigin(const ActionsDAG::Node * node) const;
};

/// Whether the walk of `buildMergedPlanDAG` can go through the step of this node, as far as the step alone tells: an
/// expression, a filter, a runtime filter, an `ARRAY JOIN` or a join of two inputs, which can prune its columns and
/// computes no `arrayJoin` in an expression. The walk can still stop at such a step, where the DAG built for it does not reproduce its header, so
/// this is what a cheap check of the plan before the walk can rely on, not what the walk does. A window is entered only with
/// `enter_windows`.
bool canEnterStep(const QueryPlan::Node & node, bool enter_windows);

/// Always succeeds: where a step cannot be represented the walk stops and that step becomes a source, so
/// the worst answer is a DAG of one source and no expressions, which a caller finds nothing to defer in.
MergedPlanDAG buildMergedPlanDAG(QueryPlan::Node & root, bool enter_windows = false);

}
