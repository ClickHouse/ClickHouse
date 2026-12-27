#pragma once

#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>

namespace DB
{

struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;
class ReadFromMergeTree;
class SourceStepWithFilterBase;
struct RangesInDataParts;

namespace QueryPlanOptimizations
{

/// Splits a filter expression into PREWHERE and WHERE parts, and fills the given PrewhereInfo.
///
/// This function analyzes the given filter expression and identifies parts that can be evaluated
/// early during the PREWHERE stage, based on the provided set of nodes. It modifies the
/// `PrewhereInfo` object by populating it with a corresponding PREWHERE expression and column name.
///
/// It also handles edge cases where default values may depend on columns used in PREWHERE,
/// ensuring such dependencies are preserved to avoid incorrect results.
///
/// If multiple conditions are used for PREWHERE, they will be combined using `AND`.
/// The remaining part of the filter expression is returned as a new ActionsDAG.
ActionsDAG splitAndFillPrewhereInfo(
    PrewhereInfoPtr & prewhere_info,
    bool remove_prewhere_column,
    ActionsDAG filter_expression,
    const String & filter_column_name,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & prewhere_nodes,
    const ListWithMemoryTracking<const ActionsDAG::Node *> & prewhere_nodes_list);

/// Whether the DAG has a stateful function, so it gives other values if a filter below it is moved to PREWHERE.
bool hasRowDependentFunctions(const ActionsDAG & dag);

/// Whether the reader fills a stateful default after PREWHERE for one of the columns, because it is missing in some part.
bool hasStatefulDefaultOfMissingColumns(const ReadFromMergeTree & reading, const RangesInDataParts & parts, const Names & columns);

/// The names of the conditions of the filter above the read in the order in which `optimizePrewhere` would run them. The conditions
/// that it would leave in WHERE are the last ones. Empty if there is nothing to order, or the order must not be changed.
Names getOrderOfPrewhereConditions(const ReadFromMergeTree & reading, const ActionsDAG & filter_dag, const String & filter_column_name);

/// Whether the row-level filter or PREWHERE of the read calculates a stateful function, so no index may skip rows of the read.
bool hasRowDependentFilters(const SourceStepWithFilterBase & read);

}

}
