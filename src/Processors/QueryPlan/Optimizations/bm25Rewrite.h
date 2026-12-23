#pragma once

#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizeDirectReadFromTextIndex.h>
#include <Storages/MergeTree/BM25Params.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>

#include <optional>
#include <string_view>

namespace DB
{

class ReadFromMergeTree;
struct TextSearchQuery;

}

namespace DB::QueryPlanOptimizations
{

/// Whether the predicate of the search query can be scored by BM25: only the three scoring functions can.
bool isScoringSearchQuery(const TextSearchQuery & search_query);

/// Whether the index is a text index created with `scoring = 'bm25'`.
bool isScoringTextIndex(const IMergeTreeIndex * index);

bool isFunction(const ActionsDAG::Node & node, std::string_view name);

/// The scoring predicates (`hasToken`, `hasAnyTokens`, `hasAllTokens` on a text index created with `scoring = 'bm25'`)
/// of the filters of a read. Only a predicate replaced by its exact match column alone is read directly with the
/// term frequencies of its tokens. Any other is evaluated row-wise and would add nothing to the score.
struct ScoringPredicates
{
    /// The scoring text indexes searched by the predicates.
    NameSet indexes;
    /// The first predicate evaluated row-wise and its scoring text index.
    String row_wise_predicate;
    String row_wise_index;
};

/// Rewrites the `bm25()` calls of the plan fragment of a read step: its PREWHERE and the steps of the walk above it.
/// The filter rewritten for the direct read (the PREWHERE or the WHERE filter) assembles the score from the score
/// columns of its scoring predicates and outputs it as `score_column_name`, and the DAGs above take that column as
/// an input. If the PREWHERE needs the score of the WHERE filter, a copy of the filter condition computes the
/// score ahead of the PREWHERE instead, and the WHERE filter takes it as an input as well.
class BM25Rewrite
{
public:
    /// The DAGs of the fragment are numbered bottom-up: the PREWHERE, then the steps of the walk (the WHERE filter is the first).
    static constexpr size_t PREWHERE = 0;
    static constexpr size_t WHERE = 1;

    /// Collects the calls of the fragment, which must share one parameter pair. Returns `std::nullopt` if there is
    /// none. A call beyond the walk (above an aggregation, a join, ...) is rejected.
    static std::optional<BM25Rewrite> tryCreate(
        const ReadFromMergeTree & read_step,
        const Stack & stack,
        Stack::const_reverse_iterator walk_begin,
        Stack::const_reverse_iterator walk_end);

    /// `ORDER BY bm25() LIMIT n`: `tryOptimizeTopK` requested the dynamic top-k filter on the score (see
    /// `ReadFromMergeTree::computesSortColumnForTopK`). Only this pass can build it, as a PREWHERE of its own that
    /// computes the score, so `installTopKDynamicFilter` must not try. A read step with a PREWHERE gets no filter.
    void claimTopKDynamicFilter(ReadFromMergeTree & read_step);

    /// Assembles the score over `filter_node`, the filter condition of `dag` (the DAG at `position`) rewritten for
    /// the direct read, and adds the score columns to `index_read_tasks`. Does nothing without a scoring predicate.
    void assembleScore(
        ActionsDAG & dag,
        const ActionsDAG::Node * filter_node,
        size_t position,
        IndexReadTasks & index_read_tasks,
        const TextIndexReadInfos & text_index_read_infos,
        const ContextPtr & context);

    /// Finishes the rewrite once the filters are rewritten for the direct read: attaches the scoring to the read step,
    /// makes the DAGs that do not compute the score take it as an input, and updates the headers of the steps.
    void apply(
        ReadFromMergeTree & read_step,
        const ScoringPredicates & scoring_predicates,
        const Stack & stack,
        Stack::const_reverse_iterator walk_begin,
        Stack::const_reverse_iterator walk_end);

private:
    /// The actions that compute the score ahead of the PREWHERE, and the node of the score in them.
    struct ScoreActions
    {
        ActionsDAG dag;
        const ActionsDAG::Node * score = nullptr;
    };

    BM25Params params;
    /// The name of the column that carries the score: `BM25_SCORE_COLUMN`, with a suffix if the fragment has a column of that name.
    String score_column_name;
    /// The result names of the calls.
    NameSet call_names;
    /// The position of the topmost DAG with a call: the score is passed up to it.
    size_t last_position = 0;
    /// A filter condition (of the PREWHERE or of a filter step) calls the function.
    bool is_in_filter_condition = false;
    /// The PREWHERE takes the score as an input: it calls the function, or it is the dynamic top-k filter on the score.
    bool is_needed_in_prewhere = false;

    /// The text index of the assembled score, empty until `assembleScore` finds a scoring predicate.
    String index_name;
    std::optional<ScoreActions> score_for_prewhere;

    [[nodiscard]] bool isUsedAbove(size_t position) const { return position < last_position; }

    /// Computes the score ahead of the PREWHERE of the read step, which takes it as an input in place of its calls.
    /// A read step without a PREWHERE gets the dynamic top-k filter as one: it filters the score by the threshold
    /// of the sorting (see `tryOptimizeTopK`) and outputs it.
    void computeScoreInPrewhere(ReadFromMergeTree & read_step);
};

}
