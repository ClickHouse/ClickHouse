#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>

#include <limits>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Find the `__applyFilter(<key>, key_column)` conjuncts planted by tryAddJoinRuntimeFilter
/// among the top-level AND conjuncts of the given filter predicate. One descriptor per
/// bare-column conjunct (aliases and CASTs on the key are looked through); an `__applyFilter`
/// outside the conjunction — under an OR or a NOT, or in an unrelated expression of the same
/// DAG — is not applied to every row and is not reported. The overload takes the filter
/// column of a FilterStep by name.
VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> findAppliedRuntimeFilters(const ActionsDAG::Node * predicate);
VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> findAppliedRuntimeFilters(const ActionsDAG & dag, const String & filter_column_name);

/// Every `__applyFilter` call anywhere in `dag`, paired with the value of its constant label: the key of its runtime filter.
VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, std::string_view>> findApplyFilterCalls(const ActionsDAG & dag);

using NodeSet = UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>;
using NodeMap = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, bool>;

/// Describes how one `ActionsDAG` output can be traced to one input.
/// `ValuePreserving` is deliberately restricted to operations explicitly known
/// to retain the input value. `DistinctValuesBound` is weaker: it only proves
/// that output NDV is bounded by input NDV (plus `ndv_delta`).
enum class ActionsDAGLineageKind : UInt8
{
    Identity,
    ValuePreserving,
    DistinctValuesBound,
};

struct ActionsDAGLineageHop
{
    ActionsDAGLineageKind kind;
    UInt64 ndv_delta;
    /// Whether the input column's average value width remains applicable after this hop.
    bool preserves_width;
};

struct ActionsDAGInputLineage
{
    size_t input_position;
    ActionsDAGLineageKind kind;
    UInt64 ndv_delta;
    /// True only when every hop from the input preserves the average value width.
    bool preserves_width;
};

struct ActionsDAGOutputLineage
{
    size_t output_position;
    /// Absence means that this output cannot be traced to an input through supported hops.
    std::optional<ActionsDAGInputLineage> input;
};

/// Classify a single node relative to its first child. This does not recursively
/// establish that the child itself reaches an input. Absence means the hop is unsupported.
std::optional<ActionsDAGLineageHop> describeActionsDAGLineageHop(const ActionsDAG::Node & node);

/// Whether `node` holds the values of an input column, up to `Nullable` and `LowCardinality`: an input under aliases, `CAST`,
/// `materialize` and `toNullable`. A lineage hop keeps the width of a column through any function that returns the type of its
/// argument, such as `hex`, but the values it changed have another width.
bool holdsInputValues(const ActionsDAG::Node & node);

/// Trace every output to at most one input using iterative, memoized traversal.
/// The returned vector is ordered by output position and remains unambiguous even
/// when input or output names are duplicated.
VectorWithMemoryTracking<ActionsDAGOutputLineage> traceActionsDAGLineage(const ActionsDAG & actions);

/// This structure stores a node mapping from one DAG to another.
/// The rule is following:
/// * Input nodes are mapped by name.
/// * Function is mapped to function if all children are mapped, function names are same, and
///   result types are equal. The two DAGs can be built under different settings, and the same
///   expression can then have different result types in each.
/// * Alias is mapped to it's children mapping.
/// * Monotonic function can be mapped to it's children mapping if direct mapping does not exist.
///   In this case, information about monotonicity is filled.
/// * Mapped node is nullptr if there is no mapping found.
///
/// Overall, directly mapped nodes represent equal calculations.
/// Notes:
/// * Mapped DAG can contain many nodes which represent the same calculation.
///   In this case mapping is ambiguous and only one node is mapped.
/// * Aliases for mapped DAG are not supported.
/// DAG for PK does not contain aliases and ambiguous nodes.
struct MatchedTrees
{
    struct Match;

    /// Monotonicity is calculated for monotonic functions chain.
    /// Chain is not strict if there is any non-strict monotonic function.
    struct Monotonicity
    {
        int direction = 1;
        bool strict = true;
        const Match * child_match = nullptr;
        const ActionsDAG::Node * child_node = nullptr;
    };

    struct Match
    {
        const ActionsDAG::Node * node = nullptr;
        std::optional<Monotonicity> monotonicity;
    };

    using Matches = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, Match>;
};

/// an alias has the value of its child
const ActionsDAG::Node * skipAliases(const ActionsDAG::Node * node);

/// `max_size_for_sets_from_tuple_to_compare` bounds the cost of comparing `IN`-clause sets
/// (`ColumnSet` wrapping a `FutureSetFromTuple`) by content hash. Zero disables content-hash
/// comparison for such sets entirely — two sets are never considered equal. A non-zero value
/// is the row-count limit above which both sets are treated as non-matching without hashing.
MatchedTrees::Matches matchTrees(
    const ActionsDAG::NodeRawConstPtrs & inner_dag,
    const ActionsDAG & outer_dag,
    bool check_monotonicity = true,
    size_t max_size_for_sets_from_tuple_to_compare = 0);

/// Update SortDescription (inplace) by applying ActionsDAG.
///
/// Assuming that sorting properties are fulfilled for inputs, calculate sorting properties for the outputs.
/// If SortColumnDescription does not match any input, we keep it unchanged (the column was not affected by DAG).
///
/// Monotonic functions are supported.
/// There could be many possible results, e.g. for a DAG
/// (ts, value) -> (ts AS timestamp, -identity(ts), toStartOfHour(ts), -value)
/// with SortDescription (ts, value) possible results are
/// * (timestamp, -value DESC)           : the best one, cause no monotonic function is applied to 'ts'
/// * (-identity(ts) DESC, -value DESC)  : second, cause strict monotonic chain is applied to 'ts'
/// * (toStartOfHour(ts))                : third, cause non-strict monotonic function is applied to 'ts'
/// Only one "best" result is returned for now.
void applyActionsToSortDescription(
    SortDescription & description,
    const ActionsDAG & dag,
    /// Ignore this one output of DAG. Used for FilterStep where filter column is removed.
    const ActionsDAG::Node * output_to_skip = nullptr);

/// Traverses a set of root nodes (`nodes`) and attempts to replace them (and their subtrees)
/// with matched input nodes from the `matches` map, under the condition that:
/// - The match is non-monotonic (`!match.monotonicity`)
/// - The matched node is allowed (present in `allowed_inputs`)
///
/// This function performs a depth-first traversal to ensure all nodes and their dependencies
/// can be substituted by valid inputs. If any node ultimately resolves to an INPUT node that
/// has no valid match in `matches`, the function returns `std::nullopt` to indicate that
/// a consistent input substitution map cannot be constructed.
///
/// The primary use case is to construct the input substitution map required by `ActionsDAG::foldActionsByProjection`.
///
/// A node found in `substitutions` needs no match: the caller computes it another way and passes the same map to
/// `ActionsDAG::foldActionsByProjection`. A match of the node itself still takes precedence.
std::optional<UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *>> resolveMatchedInputs(
    const MatchedTrees::Matches & matches,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & allowed_inputs,
    const ActionsDAG::NodeRawConstPtrs & nodes,
    const UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> * substitutions = nullptr);

/// The arguments of a function node in the shape `IFunctionBase` methods expect: the result type of
/// every child, and its constant column where the child has one. Whether a function is injective or
/// monotonic can depend on them, so a caller that has a node has no reason to pass nothing.
ColumnsWithTypeAndName getFunctionArgumentColumns(const ActionsDAG::Node & node);

/// What each column of a header is to a DAG's inputs: one entry per header column, in header order,
/// holding the position in `inputs` of the input reading it, or `passes_through` when no input reads it
/// and the column goes past the DAG untouched.
///
/// Names can repeat in both, so the n-th input named `x` reads the n-th header column named `x`, which
/// is the rule `ActionsDAG::updateHeader` follows to build the block a step runs on. A caller holding
/// some of the inputs can therefore ask where exactly those read from, which
/// `ActionsDAG::matchInputPositionsToHeader` cannot answer: it returns a plain list of the positions
/// something reads, with no way back to which input reads which.
struct HeaderColumnsToInputs
{
    static constexpr size_t passes_through = std::numeric_limits<size_t>::max();

    VectorWithMemoryTracking<size_t> read_by;

    [[nodiscard]] size_t size() const { return read_by.size(); }
    [[nodiscard]] bool passesThrough(size_t header_position) const { return read_by[header_position] == passes_through; }
};

HeaderColumnsToInputs mapHeaderColumnsToInputs(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header);

bool isInjectiveFunction(const ActionsDAG::Node * node);

/// Whether `dag` uses the values that `atom` of the AND chain of `conjunction` computes only to compute `conjunction`: no other
/// node uses its computed nodes (an input or a constant may be shared) or the `and` nodes between `conjunction` and `atom`,
/// except these `and` nodes, and none of them is an output, except `conjunction` if `conjunction_may_be_output`. Then
/// removing `atom` from the AND chain does not leave a part of its computation to do anyway.
bool isComputedOnlyForConjunction(
    const ActionsDAG & dag, const ActionsDAG::Node * atom, const ActionsDAG::Node * conjunction, bool conjunction_may_be_output);

/// Adds the actions of `other` to `dag`, both over the same block: an input of `other` becomes the input of `dag` with the same name
/// (added if there is none), and no other node is matched by name, unlike `mergeNodes`, which would take a column named `2_UInt8`
/// for the constant 2. Returns the nodes of `dag` for the outputs of `other`. The outputs of `dag` do not change.
ActionsDAG::NodeRawConstPtrs addActionsOverSameBlock(ActionsDAG & dag, ActionsDAG other);

/// Our objective is to replace injective function nodes in `actions` results with its children
/// until only the irreducible subset of nodes remains. Against these set of nodes we will match partition key expression
/// to determine if it maps all rows with the same value of group by key to the same partition.
NodeSet removeInjectiveFunctionsFromResultsRecursively(const ActionsDAG & actions);
void removeInjectiveFunctionsFromResultsRecursively(const ActionsDAG::Node * node, NodeSet & irreducible, NodeSet & visited);

/// Here we check that partition key expression is a deterministic function of the reduced set of group by key nodes.
/// No need to explicitly check that each function is deterministic, because it is a guaranteed property of partition key expression (checked on table creation).
/// So it is left only to check that each key node depends only on the allowed set of nodes (`irreducible_nodes`).
/// `key_nodes` are the actual partition/sharding key output nodes — those produced by `findInOutputs` on the key's
/// `column_names`, not the raw `partition_actions.getOutputs()`. The storage-level DAG keeps source columns in `getOutputs()`,
/// but they're not key values and shouldn't be checked here. For example:
///   - `PARTITION BY toYYYYMM(date)`:   `getOutputs() = [toYYYYMM(date), date]` but `key_nodes = [toYYYYMM(date)]`. The `date` INPUT is excluded — it is a source column the key reads, not a key value.
///   - `PARTITION BY date`:             `getOutputs() = [date]` but `key_nodes = [date]`. The `date` INPUT *is* the key.
/// In both cases, `key_nodes` comes from `findInOutputs(column_names)`.
bool allOutputsDependsOnlyOnAllowedNodes(
    const ActionsDAG::NodeRawConstPtrs & key_nodes, const NodeSet & irreducible_nodes, const MatchedTrees::Matches & matches);
bool allOutputsDependsOnlyOnAllowedNodes(
    const NodeSet & irreducible_nodes, const MatchedTrees::Matches & matches, const ActionsDAG::Node * node, NodeMap & visited);

/// Names of the outputs computed with a JIT-compiled function. The pipeline can have a full column for such an output
/// where the output header of the step, computed before compilation, has a constant.
/// An input named in `compiled_inputs` counts as computed with a JIT-compiled function.
NameSet getColumnsContainCompiledFunction(const ActionsDAG & actions_dag, const NameSet * compiled_inputs = nullptr);

}
