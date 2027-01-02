#pragma once

#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/ExpressionActions.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <map>

namespace DB
{

struct IndexReadTask;
using IndexReadTasks = std::map<String, IndexReadTask>;

bool isCacheCondition(const ActionsDAG::Node & node);
bool hasCacheCondition(const SelectQueryInfo & query_info);
/// Return the unique marked leading user conjunct, ignoring injected runtime filters.
const ActionsDAG::Node * getLeadingCacheCondition(const PrewhereInfo & prewhere, const ActionsDAG * full_filter = nullptr);

/// `step_conditions`, if set, receives for each step the conditions it runs: conditions of the flattened conjunction, or conjuncts
/// of an alias of an `and` that the split expanded. A condition in `step_starts` always starts a new step. Both hold nodes of the
/// DAG of `prewhere_info`.
bool tryBuildPrewhereSteps(
    PrewhereInfoPtr prewhere_info,
    const ExpressionActionsSettings & actions_settings,
    PrewhereExprInfo & prewhere,
    bool force_short_circuit_execution,
    bool read_ahead_columns = false,
    const IndexReadTasks * index_read_tasks = nullptr,
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> * step_conditions = nullptr,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> * step_starts = nullptr,
    bool populate_condition_cache_hint = false);

/// A PREWHERE condition an optimizer synthesizes as a dynamic/runtime filter, as opposed to a part of the
/// user's query predicate: the `__topKFilter` of `ORDER BY ... LIMIT` dynamic filtering, and the
/// `__applyFilter` join runtime filter (alone, or inside the `OR isNull(key)` an ANTI join adds). The
/// PREWHERE-effectiveness ProfileEvents exclude these so a query without a user `PREWHERE`/`WHERE`
/// predicate reports nothing; see `PrewhereExprStep::is_query_prewhere`.
bool isDynamicRuntimePrewhereFilter(const ActionsDAG::Node * node);

/// Whether no function in the condition can throw or is expensive, so it may run on rows a preceding condition rejects.
bool prewhereConditionCannotThrow(const ActionsDAG::Node * condition);

/// Whether every conjunct of the PREWHERE actions is a user query predicate, i.e. none is a synthesized
/// dynamic filter. `filter_column_name` is the PREWHERE result column (the conjunction root). A single fused
/// step (used when the step splitter is disabled or inapplicable) evaluates all its conjuncts together, so a
/// step mixing a user predicate with a dynamic filter cannot separate their rejections and is not attributed
/// to PREWHERE; only an entirely user-predicate step is.
bool prewhereIsEntirelyQueryPredicate(const ActionsDAG & prewhere_actions, const String & filter_column_name);

}
