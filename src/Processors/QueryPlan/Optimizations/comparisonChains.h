#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>

namespace DB::QueryPlanOptimizations
{

/// A chain of comparisons bounds every expression in it: `a < b AND b < 5` gives `a < 5`.

/// `lower < upper`, `lower <= upper` or `lower = upper`. A smaller value is a stronger relation.
enum class ComparisonRelation : uint8_t
{
    Less,
    LessOrEquals,
    Equals,
};

struct Comparison
{
    const ActionsDAG::Node * lower;
    const ActionsDAG::Node * upper;
    ComparisonRelation relation;
    /// The comparison of the filter whose function compares the sides.
    const ActionsDAG::Node * atom;
};

/// Whether a node below `roots` compares two expressions. There is no chain without one.
bool hasComparisonOfExpressions(const ActionsDAG::NodeRawConstPtrs & roots);

/// The comparisons of an expression with a constant that follow from the chains of the conjuncts `atoms`
/// and are not among them. Expressions are the same when they are one node, so the DAG must have no equal subtrees.
VectorWithMemoryTracking<Comparison> deriveBoundsFromComparisonChains(const ActionsDAG::NodeRawConstPtrs & atoms);

/// Adds a derived comparison to the DAG of its sides.
const ActionsDAG::Node & addComparison(ActionsDAG & dag, const Comparison & comparison);

}
