#pragma once

#include <Core/Field.h>
#include <Core/Types.h>
#include <Interpreters/Cache/VectorQueryPlanCache.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Common/SettingsChanges.h>

#include <string_view>
#include <optional>
#include <vector>
#include <string>

namespace DB
{

class QueryPlan;

/// Enumeration of vector/search function names recognized by the query parameterizer.
/// These functions are the primary targets for vector query plan caching.
enum class FunctionNames
{
    COSINEDISTANCE,  ///< cosinedistance(vector1, vector2) — cosine similarity distance
    L2DISTANCE,      ///< l2distance(vector1, vector2) — Euclidean (L2) distance
    DOTPRODUCT,      ///< dotProduct(vector1, vector2) — Euclidean (Dot) distance
    HASTOKEN,        ///< hastoken(column, token) — text search token matching
    CAST,            ///< cast(expr, type) — explicit type cast, used to wrap vector literals
    REINTERPRET,
    UNHEX
};

/// Offsets into AST/DAG path names for extracting metadata.
/// The path names follow a format where certain positions contain encoded information.
/// Offset::StepType points to the step type character in the path:
/// - 'E': Expression step (used in filter expressions)
/// - 'F': Filter step
/// - 'T': TextSearch step
/// The position 28 is derived from the standard ClickHouse DAG node naming format:
/// [20-char-node-id].StepType[additional-info]
/// where the prefix before StepType is typically 28 characters total.
enum class Offset : size_t { StepType = 28 };

/// Intermediate candidate collected from a QueryPlan ActionsDAG during constant scanning.
/// Each candidate represents one mutable constant node found in an ExpressionStep or FilterStep.
/// After collection, candidates are matched against AST literal positions to produce
/// the final PlanConstantBinding list used for plan cache reuse.
struct PlanConstantCandidate
{
    VectorQueryPlanCache::PlanConstantBinding binding;  ///< Plan-level binding metadata (path, scope, node index)
    Field value;                                        ///< Current runtime value of the constant
    String identifier_names;                            ///< Column/identifier name from the parent function's INPUT child
    std::vector<String> function_names;                 ///< Chain of enclosing function names (innermost last)
    String plan_function_name;                          ///< Function name at the plan level (unused currently)
    Int32 step_type = -1;                               ///< Step type: 1=Expression, 2=Filter, 4=VectorExpression

    // Position information for fast constant replacement in expression strings
    size_t constant_start_pos = 0;  ///< Start position in the original expression string
    size_t constant_end_pos = 0;    ///< End position (exclusive) in the original expression string
};

/** Unified query parameterizer for the two-level (query plan + query tree) cache.
  *
  * Literal collection is split into two passes so that the cache-hit path stays cheap:
  *
  * 1. `normalizedAST` walks the AST a single time, temporarily replaces every collected literal
  *    with a `__VQPH_index_type__` placeholder, returns the normalized key, and produces everything
  *    the query-tree level needs: the literal values, their anchors in the original AST, the
  *    encoding form, and the cheap position metadata (child-index path, function chain, field type,
  *    identifier, step type, target type NAME). It runs before the cache key is built, so it runs on
  *    every hit as well, and it restores the AST on the way out.
  *
  * 2. `collectPlanMatchInfo` supplements the SAME `ASTLiteralPosition` entries with the expensive
  *    data only the physical plan matcher needs: the resolved `target_type` and the literal part of
  *    `ast_path_name`. It runs when the plan level is enabled and the key missed, i.e. a small
  *    fraction of the time.
  *
  * Both cache levels read that one array:
  *
  * - **Tree side** (`collectConstantSlots` / `restoreTree`): works on pass-1 data only.
  *
  * - **Plan side** (`CollectQueryPlanConstants` / `replaceConstantsInQueryPlan`): patches a cached
  *   `QueryPlan`, and `CollectQueryPlanConstants` additionally wants the pass-2 data.
  *
  * The normalized key is produced from the AST (whitespace/comment independent), NOT from the raw SQL
  * text, so semantically identical queries map to the same key. Queries whose literals cannot be
  * collected without cloning (subqueries, unsupported functions) yield an empty result.
  */
class VectorQueryParameters
{
public:
    /// Result of normalizing an AST. Contains the cache key (hash + normalized_sql), the extracted
    /// literal values, and the positions used to re-inject them into a cached AST, QueryPlan or tree.
    struct NormalizedQueryResult
    {
        /// SipHash of normalized_sql. A value of zero means normalization was skipped
        /// or the query was not eligible for cache-oriented normalization.
        UInt64 hash = 0;
        /// Normalized query text used as the cache key payload.
        /// Every replaceable literal is collapsed to a `__VQPH_&lt;index&gt;_&lt;type&gt;__` placeholder, so the
        /// index and the type of each slot are part of the key and no post-substitution is needed.
        String normalized_sql;
        /// Typed literal values, in traversal order, aligned with `ast_literal_position_list`.
        std::vector<Field> parsed_params;
        /// Ordered list of AST literal positions collected during normalization.
        /// Each entry records the AST path, enclosing function chain, identifier name, step type,
        /// the anchors into the original AST, and the type hints needed to re-inject runtime values.
        std::vector<VectorQueryPlanCache::ASTLiteralPosition> ast_literal_position_list;
        /// Set by `collectPlanMatchInfo`; keeps that second pass idempotent.
        bool plan_metadata_ready = false;
    };

    // =====================================================================
    // Query-tree level (the analyzed-tree cache fallback)
    // =====================================================================

    using ConstantSlot = VectorQueryPlanCache::ConstantSlot;
    using LiteralKind = VectorQueryPlanCache::LiteralKind;
    using ArrayStringForm = VectorQueryPlanCache::ArrayStringForm;

    /// Find, for each collected literal position, the unique `ConstantNode` in `tree` whose original
    /// AST is that position's anchor. Matching falls back from the literal node itself to its
    /// enclosing expression and finally to the literal value, because `QueryAnalysisPass` folds
    /// `cast('[...]', 'Array(Float32)')` into a new `ConstantNode` whose `original_ast` is the
    /// enclosing function rather than the literal.
    ///
    /// Returns false when any position cannot be mapped one-to-one; such a query is not tree-cacheable.
    static bool collectConstantSlots(
        const QueryTreeNodePtr & tree,
        const std::vector<VectorQueryPlanCache::ASTLiteralPosition> & positions,
        std::vector<ConstantSlot> & out_slots);

    /// Record the positions used by a hit: a child-index path for every constant slot, one path
    /// per table node (whose storage is detached here), and every `ColumnNode` that references
    /// one of those table nodes.
    static void collectTreeRestoreMetadata(
        const QueryTreeNodePtr & tree,
        std::vector<ConstantSlot> & slots,
        std::vector<std::vector<UInt32>> & table_paths,
        std::vector<VectorQueryPlanCache::TreeColumnReference> & column_references);

    enum class TreeRestoreStatus
    {
        Ok,
        BindFailed,            ///< A runtime value no longer fits its recorded slot type.
        StorageRefreshFailed,  ///< A referenced table no longer resolves to a storage.
    };

    /// Restore a cached analyzed tree in one pass over the recorded positions: rebind the constant
    /// slots, re-resolve each table once, refresh its storage snapshot, and re-point the column
    /// sources at the refreshed table clones. Only the branches leading to a recorded position are
    /// copied; all other subtrees are shared with the template.
    static TreeRestoreStatus restoreTree(
        const QueryTreeNodePtr & tree,
        const std::vector<ConstantSlot> & slots,
        const std::vector<std::vector<UInt32>> & table_paths,
        const std::vector<VectorQueryPlanCache::TreeColumnReference> & column_references,
        const std::vector<Field> & values,
        std::vector<Field> * converted_values,
        const ContextPtr & context,
        QueryTreeNodePtr & restored_tree);

    /// Materialize the `Array` form of every reference-vector literal exactly once, using only pass-1
    /// data (target type + encoding form). The result is aligned with `parsed_params` and shared by
    /// plan and tree restoration. Returns nullopt when no literal needs a conversion, so callers keep
    /// reading `parsed_params` instead of paying for a copy of every literal.
    static std::optional<std::vector<Field>> buildConvertedParams(
        const std::vector<Field> & parsed_params,
        const std::vector<VectorQueryPlanCache::ASTLiteralPosition> & positions);

    /** Pass 1: normalize an AST into the cache key and extract its literals, fully enough to rebind
      * a cached query tree.
      *
      * Literals are replaced by `__VQPH_&lt;index&gt;_&lt;type&gt;__` placeholders on the AST that is serialized
      * and then restored, so the AST the caller keeps is unchanged. An empty `normalized_sql` means
      * the query is not cacheable (an unsupported function, or a literal order that a plan cannot be
      * rebound to).
      *
      * `only_vector = true`  : collect only the reference-vector arguments of vector distance
      *                         functions. Other literals keep their real value in the key, so a
      *                         scalar change yields a different entry and no scalar rebinding is
      *                         needed on a hit.
      * `only_vector = false` : collect every cacheable Array and scalar literal.
      */
    NormalizedQueryResult normalizedAST(const ASTPtr & query_ast, bool only_vector = false) const;

    /** Pass 2: add the information used to match a built QueryPlan's constants back onto the
      * positions, i.e. the resolved `target_type` and the literal part of `ast_path_name`.
      *
      * Call it only when the physical plan is cached and the key missed; it is purely additive and a
      * second call is a no-op.
      */
    static void collectPlanMatchInfo(const ASTPtr & query_ast, NormalizedQueryResult & result, bool only_vector);

    /// Rewrite every constant slot in the cached QueryPlan with the current runtime
    /// parameter values.  Each binding in `plan_constant_bindings` points to a specific
    /// COLUMN node inside an ActionsDAG; the method replaces that node's const column
    /// with a new ColumnConst holding the parsed runtime Field value.
    /// `converted_values`, when provided, carries the already materialized Array form of each value,
    /// shared with the query-tree restoration so a reference vector is converted at most once.
    /// Returns false if any replacement fails (type mismatch, missing node, etc.).
    bool replaceConstantsInQueryPlan(
        QueryPlan & plan,
        NormalizedQueryResult & parameters,
        const std::vector<VectorQueryPlanCache::PlanConstantBinding> & plan_constant_bindings,
        const std::vector<Field> * converted_values = nullptr);

    /// Scan a built QueryPlan and match every mutable constant slot back to the
    /// ordered AST literal metadata collected earlier for the same query.
    ///
    /// Unlike the older value-only collector, this version uses:
    /// - AST literal metadata (`function_list`, `ast_path_name`, `identifier_name`, `step_type`)
    /// - normalized runtime parameters (`parsed_params`)
    /// - plan-side structure (step scope, DAG node index, QueryInfo payload type)
    ///
    /// A binding is emitted only when one AST literal maps to exactly one plan-side
    /// constant location. If any literal cannot be matched, or matches multiple
    /// locations, the function logs the mismatch and returns an empty binding list.
    std::vector<VectorQueryPlanCache::PlanConstantBinding> CollectQueryPlanConstants(
        QueryPlan & query_plan,
        const NormalizedQueryResult & parameters, bool only_vector = false);
};

}
