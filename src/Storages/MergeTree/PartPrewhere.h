#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/StringValueFilter.h>

#include <optional>

namespace DB
{

struct PrewhereExprInfo;

/// The PREWHERE that a part is read with when it differs from the PREWHERE of the query.
struct PartPrewhere
{
    /// Null when nothing is left of the PREWHERE.
    PrewhereInfoPtr prewhere_info;
    /// The columns to read from the part, including those of the PREWHERE.
    Names column_names;
    /// The virtual columns that are filled by the indexes of the part.
    IndexReadTasks index_read_tasks;
    /// The virtual columns of text indexes that are computed by the predicates which they replaced in the query.
    NameSet computed_text_index_columns;
    /// The removed conjuncts of the query's PREWHERE that are true for all rows (`AlwaysTrueConditionsAnalyzer::Mask`).
    UInt64 always_true_conditions = 0;
    std::shared_ptr<const PrewhereExprInfo> steps;
    StringValueFiltersPtr string_value_filters;
};

using PartPrewherePtr = std::shared_ptr<const PartPrewhere>;

/// The conjuncts of the `and` at the root of a PREWHERE condition (through aliases, nested `and`s flattened)
/// in the order of evaluation, or the root itself.
ActionsDAG::NodeRawConstPtrs getPrewhereConjuncts(const ActionsDAG::Node & root);

/// Computes the input `name` of `dag` by `expression`, which has one output with the same name and type.
/// Keeps the other nodes and the outputs of `dag`, except for the returned inputs, which are mapped to the nodes that replace them.
ActionsDAG::NodeMapping replaceInput(ActionsDAG & dag, const String & name, const ActionsDAG & expression);

/// Rewrites a copy of the PREWHERE of a query for one part. The caller edits the conjuncts, then calls `build`.
class PartPrewhereRewriter
{
public:
    explicit PartPrewhereRewriter(const PrewhereInfo & query_prewhere_info_);

    /// The rewritten copy of the PREWHERE actions, where the nodes of the new conjuncts are added.
    ActionsDAG & getActionsDAG() { return actions; }
    /// Initially the nodes of `getActionsDAG` that correspond to `getPrewhereConjuncts` of the query's PREWHERE, one to one.
    /// They can be removed, replaced and reordered as long as `and` of them filters the rows of the part the same way.
    ActionsDAG::NodeRawConstPtrs & getConjuncts() { return conjuncts; }

    /// Computes the input `name` by `expression`, see the function above.
    void replaceInput(const String & name, const ActionsDAG & expression);

    struct Result
    {
        /// Null when no conjunct is left.
        PrewhereInfoPtr prewhere_info;
        /// The inputs of the query's PREWHERE that the rewritten one does not have, and the other way around.
        NameSet removed_inputs;
        Names added_inputs;
    };

    /// Returns nullopt when no conjunct is left, but other outputs of the PREWHERE still have to be computed.
    std::optional<Result> build(const ContextPtr & context) &&;

private:
    const PrewhereInfo & query_prewhere_info;
    ActionsDAG actions;
    const ActionsDAG::Node * root = nullptr;
    ActionsDAG::NodeRawConstPtrs conjuncts;
};

}
