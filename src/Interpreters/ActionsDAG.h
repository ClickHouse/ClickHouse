#pragma once

#include <functional>
#include <optional>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/NamesAndTypes.h>
#include <Core/Names.h>
#include <Core/SerializationVersions.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Interpreters/Context_fwd.h>

#include "config.h"

namespace DB
{

class IExecutableFunction;
using ExecutableFunctionPtr = std::shared_ptr<IExecutableFunction>;

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

class FunctionNode;

class IDataType;

class ColumnConst;
using ColumnConstPtr = COW<IColumn>::immutable_ptr<ColumnConst>;

namespace QueryPlanOptimizations
{
    class TextIndexDAGReplacer;
}

namespace JSONBuilder
{
    class JSONMap;

    class IItem;
    using ItemPtr = std::unique_ptr<IItem>;
}

class SortDescription;

struct SerializedSetsRegistry;
class QueryFoldedConstantsCache;
struct DeserializedSetsRegistry;

struct PartialEvaluationParameters
{
    bool throw_on_error = false;
    bool skip_materialize = false;
    bool allow_unknown_function_arguments = false;
};

/// Directed acyclic graph of expressions.
/// This is an intermediate representation of actions which is usually built from expression list AST.
/// Node of DAG describe calculation of a single column with known type, name, and constant value (if applicable).
///
/// DAG representation is useful in case we need to know explicit dependencies between actions.
/// It is helpful when it is needed to optimize actions, remove unused expressions, compile subexpressions,
/// split or merge parts of graph, calculate expressions on partial input.
///
/// Built DAG is used by ExpressionActions, which calculates expressions on block.
class ActionsDAG
{
public:

    enum class ActionType : uint8_t
    {
        /// Column which must be in input.
        INPUT,
        /// Constant column with known value.
        COLUMN,
        /// Another one name for column.
        ALIAS,
        /// Function arrayJoin. Specially separated because it changes the number of rows.
        ARRAY_JOIN,
        FUNCTION,
        /// Placeholder node for correlated column
        PLACEHOLDER,
    };

    struct Node;
    using NodeRawPtrs = std::vector<Node *>;
    using NodeRawConstPtrs = std::vector<const Node *>;

    struct Node
    {
        NodeRawConstPtrs children;

        ActionType type{};

        std::string result_name;
        DataTypePtr result_type;

        /// Can be used to get function signature or properties like monotonicity.
        FunctionBasePtr function_base;
        /// Prepared function which is used in function execution.
        ExecutableFunctionPtr function;
        /// If function is a compiled statement.
        bool is_function_compiled = false;

        /// It is a constant calculated from deterministic functions (See IFunction::isDeterministic).
        /// This property is kept after constant folding of non-deterministic functions like 'now', 'today'.
        bool is_deterministic_constant = true;
        /// Marks the const column that carries a join runtime-filter id (added by `tryAddJoinRuntimeFilter`).
        bool is_runtime_filter_id = false;
        /// Display-only: this constant holds a secret (e.g. an `encrypt` key). The value stays in
        /// `column` so the query still executes, but plan dumps must render `[HIDDEN]` instead of it.
        /// Not part of the node identity, so it is intentionally excluded from `updateHash`.
        bool is_masked_secret = false;
        /// For COLUMN node and propagated constants. Always ColumnConst of size 0.
        ColumnConstPtr column;

        /// If result of this not is deterministic. Checks only this node, not a subtree.
        [[nodiscard]] bool isDeterministic() const;
        /// an arrayJoin call, or the action that a plan of an older server has for it
        [[nodiscard]] bool isArrayJoin() const;
        /// Follows alias nodes to the expression they name.
        [[nodiscard]] const Node * getWithoutAlias() const;
        void toTree(JSONBuilder::JSONMap & map) const;
        [[nodiscard]] UInt64 getHash() const;
        /// `build_independent` leaves out what differs between two builds of the same query: the composed
        /// names of derived nodes and prepared-set values, and the index of the analyzer-generated table
        /// qualifier in an INPUT name. See the comment on the definition.
        /// `input_header`, when given, is the header the DAG reads: an INPUT found in it is then identified by
        /// where it sits there instead of by its name, which tells `__table1.id` and `__table2.id` apart
        /// although the qualifier index is erased. See `writeCacheKeyColumnName`.
        /// See `ActionsDAG::updateHash` for `with_variable_size_constant_values`, `for_autopr_plan_matching` and
        /// `folded_constants`.
        void updateHash(
            SipHash & hash_state,
            bool build_independent = false,
            const Block * input_header = nullptr,
            bool with_variable_size_constant_values = true,
            bool for_autopr_plan_matching = false,
            const QueryFoldedConstantsCache * folded_constants = nullptr) const;
        /// What `updateHash` mixes in for this node itself, without its children.
        void updateOwnHash(
            SipHash & hash_state,
            bool build_independent,
            const Block * input_header,
            bool with_variable_size_constant_values,
            bool for_autopr_plan_matching = false,
            const QueryFoldedConstantsCache * folded_constants = nullptr) const;
    };

    /// NOTE: the list is an implementation detail.
    /// It allows to add and remove new nodes inplace without reallocation.
    /// Raw pointers to nodes remain valid.
    using Nodes = ListWithMemoryTracking<Node>;

private:
    Nodes nodes;
    NodeRawConstPtrs inputs;
    NodeRawConstPtrs outputs;

public:
    ActionsDAG();
    ActionsDAG(ActionsDAG &&) noexcept;
    ActionsDAG(const ActionsDAG &) = delete;
    ActionsDAG & operator=(ActionsDAG &&) noexcept;
    ActionsDAG & operator=(const ActionsDAG &) = delete;
    ~ActionsDAG();
    explicit ActionsDAG(const NamesAndTypesList & inputs_);
    explicit ActionsDAG(const ColumnsWithTypeAndName & inputs_, bool duplicate_const_columns = true);

    [[nodiscard]] const Nodes & getNodes() const { return nodes; }
    [[nodiscard]] NodeRawConstPtrs getNodesPointers() const;
    static Nodes detachNodes(ActionsDAG && dag);
    [[nodiscard]] const NodeRawConstPtrs & getInputs() const { return inputs; }
    [[nodiscard]] const NodeRawConstPtrs & getOutputs() const { return outputs; }

    /// Build-independent identity of the output named `name` - what that output computes, with the
    /// names this plan build composed left out (see `Node::updateHash`). A step that refers to one of
    /// its DAG's outputs by name (a filter column, say) writes this instead of the name when
    /// serializing for a cache key: the name reads `greater(__table1.x, 5_UInt8)` in a shipped fragment
    /// and `greater(__table2.x, 5_UInt8)` in the plan enclosing it, while this is equal in both. Output
    /// position is not usable here - the same expression can sit at a different index in the two builds.
    /// `for_autopr_plan_matching` is as for `updateHash`, and `folded_constants` is that serialization's
    /// (`SerializedSetsRegistry::folded_constants`).
    UInt64 getOutputIdentity(
        const std::string & name,
        const Block * input_header = nullptr,
        bool for_autopr_plan_matching = false,
        const QueryFoldedConstantsCache * folded_constants = nullptr) const;
    /// Build-independent hash of what the outputs compute, in order: `ALIAS` nodes are looked through, and an `INPUT` is
    /// identified as `writeCacheKeyColumnName` identifies a column of `input_header`. `for_autopr_plan_matching` and
    /// `folded_constants` are as for `updateHash`.
    [[nodiscard]] UInt64 getComputedOutputsHash(
        const Block & input_header,
        bool for_autopr_plan_matching = false,
        const QueryFoldedConstantsCache * folded_constants = nullptr) const;
    /// Output nodes can contain any column returned from DAG. You may manually change it if needed.
    NodeRawConstPtrs & getOutputs() { return outputs; }

    [[nodiscard]] NamesAndTypesList getRequiredColumns() const;
    [[nodiscard]] Names getRequiredColumnsNames() const;
    [[nodiscard]] ColumnsWithTypeAndName getResultColumns() const;
    [[nodiscard]] NamesAndTypesList getNamesAndTypesList() const;

    [[nodiscard]] Names getNames() const;
    [[nodiscard]] std::string dumpNames() const;
    [[nodiscard]] std::string dumpDAG() const;

    /// The nodes by their index in the node list. For a DAG that `deserialize` returned, the index of a node
    /// is its id in the serialized form.
    [[nodiscard]] std::vector<const Node *> getIdToNode() const;
    /// The id of each node in the serialized form. `serialize` writes each node after its children, so the id
    /// can differ from the index in the node list.
    [[nodiscard]] UnorderedMapWithMemoryTracking<const Node *, size_t> getNodeToIdMap() const;

    /// The version 0 means unversioned: the version is not written. Other versions are written at the start of the stream.
    void serialize(
        WriteBuffer & out, ActionsDAGSerializationVersion version, SerializedSetsRegistry & registry, const Block * input_header = nullptr) const;
    /// The version 0 means unversioned: the version is not read. Else the version in the stream is from 1 to `version`.
    /// max_type_complexity guards binary type decoding (0 == unlimited). Callers pass the effective
    /// input_format_binary_max_type_complexity for client-reachable QueryPlan packets, or leave it at the
    /// default 0 for trusted internal metadata (e.g. data-lake schema transforms).
    static ActionsDAG deserialize(
        ReadBuffer & in,
        ActionsDAGSerializationVersion version,
        DeserializedSetsRegistry & registry,
        const ContextPtr & context,
        size_t max_type_complexity = 0);

    /// The nodes of a DAG without the version: for a DAG inside another DAG (a lambda), which has the version of the
    /// outer DAG. `nesting_depth` is the depth of lambda captures, it is used to limit the recursion.
    void serializeNodes(
        WriteBuffer & out, ActionsDAGSerializationVersion version, SerializedSetsRegistry & registry, const Block * input_header) const;
    static ActionsDAG deserializeNodes(
        ReadBuffer & in,
        ActionsDAGSerializationVersion version,
        DeserializedSetsRegistry & registry,
        const ContextPtr & context,
        size_t max_type_complexity,
        size_t nesting_depth);

    static Node createAlias(const Node & child, std::string alias);

    const Node & addInput(std::string name, DataTypePtr type);
    const Node & addInput(ColumnWithTypeAndName column);
    const Node & addColumn(
        ColumnConstPtr column,
        DataTypePtr type,
        std::string name,
        bool is_deterministic_constant = true,
        bool is_masked_secret = false,
        bool is_runtime_filter_id = false);
    const Node & addAlias(const Node & child, std::string alias);
    const Node & addArrayJoin(const Node & child, std::string result_name);
    const Node & addFunction(
            const FunctionOverloadResolverPtr & function,
            NodeRawConstPtrs children,
            std::string result_name);
    const Node & addFunction(
        const FunctionNode & function,
        NodeRawConstPtrs children,
        std::string result_name);
    const Node & addFunction(
        const FunctionBasePtr & function_base,
        NodeRawConstPtrs children,
        std::string result_name);
    const Node & addCast(const Node & node_to_cast, const DataTypePtr & cast_type, std::string result_name, ContextPtr context);
    /// Convert a node used as a condition to `result_type` keeping its truth value, e.g. 256 and 0.5
    /// stay true where a bare cast to `UInt8` would make them false. `context` is only needed to turn
    /// a NULL into false, which happens when `result_type` cannot hold a NULL.
    const Node & addBooleanCondition(const Node & node, const DataTypePtr & result_type, ContextPtr context);
    /// Same as `addCast`, but the values that cannot be represented in the destination type exactly
    /// are converted to NULL instead of being wrapped around, saturated or leading to an exception.
    /// The result type is always Nullable, so `cast_type` must be allowed inside Nullable.
    const Node & addAccurateCastOrNull(const Node & node_to_cast, const DataTypePtr & cast_type, std::string result_name, ContextPtr context);
    const Node & addPlaceholder(std::string name, DataTypePtr type);

    /// Find first column by name in output nodes. This search is linear.
    [[nodiscard]] const Node & findInOutputs(const std::string & name) const;

    /// Same, but return nullptr if node not found.
    [[nodiscard]] const Node * tryFindInOutputs(const std::string & name) const;

    /// Same, but for the list of names.
    [[nodiscard]] NodeRawConstPtrs findInOutputs(const Names & names) const;

    /// Find first node with the same name in output nodes and replace it.
    /// If was not found, add node to outputs end.
    void addOrReplaceInOutputs(const Node & node);

    /// Call addAlias several times.
    void addAliases(const NamesWithAliases & aliases);

    /// Add alias actions. Also specify result columns order in outputs.
    /// `keep_inputs` are forwarded to the internal `removeUnusedActions` as `used_inputs`: source
    /// constants get re-created as free-standing COLUMN outputs by folding, orphaning their INPUTs;
    /// keeping the INPUTs lets the columns keep flowing (needed at distributed stage boundaries).
    void project(const NamesWithAliases & projection, const UnorderedSetWithMemoryTracking<const Node *> & keep_inputs = {});

    /// The column of a header that each input reads: entry `i` belongs to `getInputs()[i]`.
    /// An input of an old plan can have no column in the header. It has no position, and nothing reads it.
    using InputPositions = VectorWithMemoryTracking<std::optional<size_t>>;

    /// Add input for every column from sample_block which is not mapped to existing input.
    /// Returns the position that each input reads: the existing inputs by the rule of names, then the new inputs.
    InputPositions appendInputsForUnusedColumns(const Block & sample_block);

    /// If column is not in outputs, try to find it in nodes and insert back into outputs.
    bool tryRestoreColumn(const std::string & column_name);

    /// Removes the output `column_name`, and the chain of nodes it is computed by - the output node, its only child, and
    /// so on, down to an input or a column - up to the first node that another node or output still uses.
    /// Returns true if the whole chain is gone, so that the DAG no longer reads the input at its end.
    /// Throws if a node on the chain has more than one child.
    bool removeUnusedResult(const std::string & column_name);

    /// Remove node with <node_name> from outputs.
    /// Remove unused actions after that.
    /// Do not remove any inputs.
    void removeFromOutputs(const std::string & node_name);

    /// Remove all outputs whose result name is in `node_names`. Unlike the single-name overload above,
    /// names not present among the outputs are ignored (no throw), and unused actions are not pruned.
    void removeFromOutputs(const NameSet & node_names);

    /// Remove actions that are not needed to compute output nodes.
    /// Returns true if any of the actions were removed.
    /// Outputs remain unchanged.
    bool removeUnusedActions(bool allow_remove_inputs = true, bool allow_constant_folding = true, bool evaluate_constants = false);

    /// Remove actions that are not needed to compute output nodes. Keep inputs from used_inputs.
    /// Returns true if any of the actions were removed.
    /// Outputs remain unchanged.
    bool removeUnusedActions(const UnorderedSetWithMemoryTracking<const Node *> & used_inputs, bool allow_constant_folding = true, bool evaluate_constants = false);

    /// Remove actions that are not needed to compute output nodes with required names.
    /// Returns true if any of the actions were removed or if the outputs are changed.
    /// The order of outputs might be changed even if actions are not removed.
    bool removeUnusedActions(const Names & required_names, bool allow_remove_inputs = true, bool allow_constant_folding = true);

    /// Remove actions that are not needed to compute output nodes with required names.
    /// Returns true if any of the actions were removed or if the outputs are changed.
    /// The order of outputs might be changed even if actions are not removed.
    bool removeUnusedActions(const NameSet & required_names, bool allow_remove_inputs = true, bool allow_constant_folding = true);

    /// Remove the given nodes, bypassing `removeUnusedActions`'s row-changing
    /// carve-out for ARRAY_JOIN. Nodes still required by any output are kept.
    /// Caller MUST ensure removed ARRAY_JOIN is recomputed elsewhere in the plan.
    /// Returns count of removed nodes.
    size_t removeNodes(const UnorderedSetWithMemoryTracking<const Node *> & to_remove);

    void removeAliasesForFilter(const Node & filter_node);

    /// Fold a filter predicate that reaches a Const through `materialize`/`alias` wrappers.
    /// Limited to value-only predicate functions (equals/and/or/comparisons) so the result
    /// is safe to re-emit as a single Const COLUMN at the filter root - other outputs and
    /// representation-observing parents elsewhere in the DAG are never touched.
    /// The filter column is the output at `filter_output`.
    /// A removed filter column is replaced by the constant. A kept one stays an output as it is, for whoever reads
    /// it, and the constant becomes a new output under a new name that clashes with no output and no column of
    /// `input_header`: the filter column from now on, which the filter removes. So the filter always reads the
    /// constant, and a kept predicate is an ordinary output that removing unused columns can drop.
    void foldFilterPredicateThroughMaterialize(size_t & filter_output, bool & remove_filter_column, const Block & input_header);

    /// The constant that `foldFilterPredicateThroughMaterialize` would fold the predicate `node` to, or nullptr.
    static ColumnConstPtr tryFoldPredicateThroughMaterialize(const Node * node);

    /// Collapse structurally equivalent subtrees (aliased duplicates, equal constants, functions with identical arguments)
    /// outputs preserve their names via aliases when needed, dead nodes are pruned
    void deduplicateSubtrees();

    /// Get an ActionsDAG in a following way:
    /// * Traverse a tree starting from required_outputs
    /// * If there is a node from new_inputs keys, replace it to INPUT
    /// * INPUT name should be taken from new_inputs mapped node name
    /// * Mapped nodes may be the same nodes, and in this case there would be a single INPUT
    /// Here want to substitute some expressions to columns from projection.
    /// This function expects that all required_outputs can be calculated from nodes in new_inputs.
    /// If not, exception will happen.
    /// This function also expects that new_inputs and required_outputs are valid nodes from the same DAG.
    /// Example:
    /// DAG:                   new_inputs:                   Result DAG
    /// a      b               c * d -> "(a + b) * d"
    /// \     /                e     -> ""
    ///  a + b
    ///     \                  required_outputs:         =>  "(a + b) * d"    e
    ///   c (alias)   d        c * d - e                              \      /
    ///       \      /                                               c * d - e
    ///        c * d       e
    ///            \      /
    ///            c * d - e
    ///
    /// A node found in `substitutions` is computed as the node it maps to, which has the same value and can belong to
    /// another DAG. The substitute is folded by the same rules, so every input it depends on must be in `new_inputs`.
    ///
    /// `folded_inputs`, when given, receives for each INPUT of the result the mapped node of `new_inputs` that it reads.
    static ActionsDAG foldActionsByProjection(
        const UnorderedMapWithMemoryTracking<const Node *, const Node *> & new_inputs,
        const NodeRawConstPtrs & required_outputs,
        const UnorderedMapWithMemoryTracking<const Node *, const Node *> & substitutions = {},
        UnorderedMapWithMemoryTracking<const Node *, const Node *> * folded_inputs = nullptr);

    [[nodiscard]] bool hasCorrelatedColumns() const noexcept;
    [[nodiscard]] bool hasArrayJoin() const noexcept;
    [[nodiscard]] bool hasStatefulFunctions() const;
    /// Returns true for stateful functions or functions non-deterministic within the query,
    /// including functions in lambda bodies.
    [[nodiscard]] bool hasNonDeterministicOrStatefulFunctions() const;
    /// Whether the result depends on the blocks the DAG is executed on, and not only on the values of each row:
    /// it has a function with `IFunctionBase::isBlockDependent` (`blockSize`, `rowNumberInBlock`, `isConstant`),
    /// also in the body of a lambda. Unlike the check above, it tells such a function from `rand`.
    [[nodiscard]] bool hasBlockDependentFunctions() const;
    [[nodiscard]] bool trivial() const noexcept; /// If actions has no functions or array join.
    void assertDeterministic() const; /// Throw if not isDeterministic.
    [[nodiscard]] bool hasNonDeterministic() const;
    /// Whether a node with a known constant result still has children. Evaluating such a node can give a full column,
    /// while constant folding turns it into a constant.
    [[nodiscard]] bool hasNodesToFold() const;
    /// A lambda keeps its body in an inner DAG that neither `getNodes()` nor a walk over `Node::children`
    /// reaches, while the node holding it reports the `IFunctionBase` determinism defaults whatever the body
    /// does. True when a body hidden below `node`, at any lambda depth, has a function `is_unsafe` accepts.
    static bool hasUnsafeHiddenLambdaBody(const Node & node, const std::function<bool(const IFunctionBase &)> & is_unsafe);
    /// Inputs below `root` (or `roots`, in one walk) read by a `!isDeterministic()` function, also through a lambda body: the result
    /// may depend on their representation (e.g. constness). `outermost_readers`, if set, receives each node where such a read starts.
    /// With `runtime_filters_read_value`, a JOIN runtime filter (`__applyFilter`) is not counted as such a function:
    /// it is `!isDeterministic()` because the filter it looks up differs between executions of the plan, not because of what it reads from its key.
    static UnorderedSetWithMemoryTracking<const Node *> getInputsReadByRepresentation(
        const Node & root, NodeRawConstPtrs * outermost_readers = nullptr, bool runtime_filters_read_value = false);
    static UnorderedSetWithMemoryTracking<const Node *> getInputsReadByRepresentation(
        const NodeRawConstPtrs & roots, NodeRawConstPtrs * outermost_readers = nullptr, bool runtime_filters_read_value = false);
    /// A computed node reuses an input's name (`CAST(x, ...) AS x`). Names then can't identify carriers.
    [[nodiscard]] bool hasInputNameShadowedByComputedNode() const;

#if USE_EMBEDDED_COMPILER
    void compileExpressions(
        size_t min_count_to_compile_expression,
        const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes = {},
        std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag = nullptr);
    /// The functions `compileExpressions` compiled into `function`, or nullptr if it is not a compiled expression.
    static const std::vector<FunctionBasePtr> * getCompiledFunctions(const IFunctionBase & function);
    /// For a node compiled by `compileExpressions`: whether its compiled `and`/`or` make it always false, given `is_always_false`
    /// for its children (`and` needs one argument, `or` all). Any other compiled function is not always false.
    static bool isCompiledAlwaysFalse(const Node & node, const std::function<bool(const Node *)> & is_always_false);
#endif

    using NodeMapping = UnorderedMapWithMemoryTracking<const Node *, const Node *>;
    ActionsDAG clone(NodeMapping & old_to_new_nodes) const;
    [[nodiscard]] ActionsDAG clone() const;

    static ActionsDAG cloneSubDAG(const NodeRawConstPtrs & outputs, bool remove_aliases);
    static ActionsDAG cloneSubDAG(const NodeRawConstPtrs & outputs, NodeMapping & copy_map, bool remove_aliases);

    /// Replace each node listed in `substitutions` (a node of this DAG) with a constant COLUMN node.
    void substitute(const std::unordered_map<const Node *, ColumnWithTypeAndName> & substitutions);

    /// turns node into an alias of source in place, so its readers read source
    void replaceWithAlias(const Node * node, const Node & source);

    /// Rewire consumers of the input named `input_name` to a constant. The input node and the output
    /// list are unchanged, so an output that IS that input keeps the value supplied for it; an output
    /// computed FROM it, including an alias, is a consumer and sees `replacement`.
    void substituteInputForConsumersOnly(const std::string & input_name, const ColumnWithTypeAndName & replacement);

    /// Clone the DAG, retaining only the subgraph computable from the specified available input columns.
    /// The result only ever widens the filter: a non-computable child of a logical AND is replaced with
    /// constant true where that AND is read with positive polarity, and a filter that cannot be expressed
    /// at all becomes constant true.
    /// Useful for evaluating boolean filters in projection indices when some input columns are missing.
    ActionsDAG restrictFilterDAGToInputs(const ActionsDAG::Node * filter_node, const NameSet & available_inputs) const;

    /// Execute actions for header. Input block must have empty columns.
    /// Result should be equal to the execution of ExpressionActions built from this DAG.
    /// Actions are not changed, no expressions are compiled.
    ///
    /// In addition, check that result constants are constants according to DAG.
    /// In case if function return constant, but arguments are not constant, materialize it.
    [[nodiscard]] Block updateHeader(const Block & header) const;

    /// The rule of names: the n-th input of a name reads the n-th column of that name.
    [[nodiscard]] static InputPositions bindInputsByNames(const NodeRawConstPtrs & inputs, const Block & header);
    [[nodiscard]] InputPositions bindInputsByNames(const Block & header) const { return bindInputsByNames(inputs, header); }

    /// The same as `updateHeader(header)`, but each input reads the column at its position, whatever the names are.
    [[nodiscard]] Block updateHeader(const Block & header, const InputPositions & input_positions) const;

    /// Match DAG inputs to header columns by name (left-to-right, handling duplicates),
    /// replicating the matching logic from updateHeader.
    /// Returns a pair:
    ///  - matched: sorted header positions consumed by a DAG input
    ///  - passthrough: header positions not consumed by any DAG input (in order)
    struct MatchedInputPositions
    {
        VectorWithMemoryTracking<size_t> matched;
        VectorWithMemoryTracking<size_t> passthrough;
    };
    [[nodiscard]] MatchedInputPositions matchInputPositionsToHeader(const Block & header) const;

    /// Same as above, but with an explicit list of input nodes instead of using the DAG's inputs.
    static MatchedInputPositions matchInputNodesToHeader(const NodeRawConstPtrs & input_nodes, const Block & header);

    using IntermediateExecutionResult = std::unordered_map<const Node *, ColumnWithTypeAndName>;
    static ColumnsWithTypeAndName evaluatePartialResult(
        IntermediateExecutionResult & node_to_column,
        const NodeRawConstPtrs & outputs,
        size_t input_rows_count,
        PartialEvaluationParameters params = {}
    );

    /// Replace all PLACEHOLDER nodes with INPUT nodes
    /// Not noexcept: appends to the inputs vector, which can throw on allocation.
    void decorrelate();

    /// For apply materialize() function for every output.
    /// Also add aliases so the result names remain unchanged.
    void addMaterializingOutputActions(bool materialize_sparse);

    /// Apply materialize() function to node. Unlike for materializeNode, result node name can be arbitrary.
    const Node & materializeNodeWithoutRename(const Node & node, bool materialize_sparse = true);
    /// Apply materialize() function to node. Unlike for materializeNodeWithoutRename, result node has the same name.
    const Node & materializeNode(const Node & node, bool materialize_sparse = true);

    /// Remove materialize() and identity() wrapper functions from the DAG.
    /// These are transparent wrappers that don't change values. Removing them helps projection matching for queries through views.
    void removeTrivialWrappers();

    enum class MatchColumnsMode : uint8_t
    {
        Position,
        /// Find columns in source by their names. Allow excessive columns in source.
        Name,
    };

    /// Create ActionsDAG which converts block structure from source to result.
    /// It is needed to convert result from different sources to the same structure, e.g. for UNION query.
    /// Conversion should be possible with only usage of CAST function and renames.
    /// @param ignore_constant_values - Do not check that constants are same. Use value from result_header.
    /// @param add_cast_columns - Create new columns with converted values instead of replacing original.
    /// @param new_names - Output parameter for new column names when add_cast_columns is used.
    /// @param nulls_from_source_only - Indexed by result column, marks the casts whose Nullable result must hold only the source NULLs.
    static ActionsDAG makeConvertingActions(
        const ColumnsWithTypeAndName & source,
        const ColumnsWithTypeAndName & result,
        MatchColumnsMode mode,
        ContextPtr context,
        bool ignore_constant_values = false,
        bool add_cast_columns = false,
        NameToNameMap * new_names = nullptr,
        NameSet * columns_contain_compiled_function = nullptr,
        bool materialize_constants=true,
        const std::vector<bool> * nulls_from_source_only = nullptr);
    /// Create expression which add const column and then materialize it.
    static ActionsDAG makeAddingColumnActions(ColumnConstPtr column, DataTypePtr type, std::string name);
    static ActionsDAG makeAddingConstantColumnActions(const std::string & name, const DataTypePtr & type, const Field & value);

    /// Create ActionsDAG which represents expression equivalent to applying first and second actions consequently.
    /// Is used to replace `(first -> second)` expression chain to single `merge(first, second)` expression.
    /// If first.settings.project_input is set, then outputs of `first` must include inputs of `second`.
    /// Otherwise, any two actions may be combined.
    static ActionsDAG merge(ActionsDAG && first, ActionsDAG && second);

    /// The result is similar to merge(*this, second);
    /// Invariant : no nodes are removed from the first (this) DAG.
    /// So that pointers to nodes are kept valid.
    void mergeInplace(ActionsDAG && second);
    void mergeInplace(ActionsDAG && second, NodeMapping & inputs_map, bool remove_dangling_inputs);

    /// Appends `second` after this DAG like `mergeInplace`, but compares no names of inputs and outputs.
    /// The exception is an implied `indexHint` of `second`: it still reads the outputs of this DAG by name.
    /// `substitutions` gives the node of this DAG that replaces an input of `second`.
    /// The other inputs of `second` become inputs of this DAG, in their order.
    /// The outputs become `new_outputs`; a replaced input there means its replacement.
    /// The nodes of both DAGs keep their addresses. The replaced inputs are removed.
    void splice(ActionsDAG && second, const NodeMapping & substitutions, NodeRawConstPtrs new_outputs);

    /// Merge current nodes with specified dag nodes.
    /// *out_outputs is filled with pointers to the nodes corresponding to second.getOutputs().
    /// A node of `second` found in `inputs_map` is bound to the node it maps to.
    void mergeNodes(ActionsDAG && second, NodeRawConstPtrs * out_outputs = nullptr, const NodeMapping * inputs_map = nullptr);

    using NodeNameToNode = std::unordered_map<std::string_view, const Node *>;
    /// `node_name_to_node` indexes this DAG's nodes by name: built if empty, extended with the merged nodes,
    /// so it can be reused for the next merge into this DAG as long as nothing else changes the DAG in between.
    void mergeNodes(
        ActionsDAG && second, NodeNameToNode & node_name_to_node, NodeRawConstPtrs * out_outputs = nullptr, const NodeMapping * inputs_map = nullptr);

    /// Union current nodes with second dag without any matching of inputs and outputs.
    void unite(ActionsDAG && second);

    struct SplitResult;

    /// Split ActionsDAG into two DAGs, where first part contains all nodes from split_nodes and their children.
    /// Execution of first then second parts on block is equivalent to execution of initial DAG.
    /// Inputs and outputs of original DAG are split between the first and the second DAGs.
    /// Intermediate result can apper in first outputs and second inputs.
    /// Example:
    ///   initial DAG    : (a, b, c, d, e) -> (w, x, y, z)  | 1 a 2 b 3 c 4 d 5 e 6      ->  1 2 3 4 5 6 w x y z
    ///   split (first)  : (a, c, d) -> (i, j, k, w, y)     | 1 a 2 b 3 c 4 d 5 e 6      ->  1 2 b 3 4 5 e 6 i j k w y
    ///   split (second) : (i, j, k, y, b, e) -> (x, y, z)  | 1 2 b 3 4 5 e 6 i j k w y  ->  1 2 3 4 5 6 w x y z
    [[nodiscard]] SplitResult split(const UnorderedSetWithMemoryTracking<const Node *> & split_nodes, bool create_split_nodes_mapping = false, bool avoid_duplicate_inputs = false) const;

    /// Splits actions into two parts. Returned first half may be swapped with ARRAY JOIN.
    [[nodiscard]] SplitResult splitActionsBeforeArrayJoin(const Names & array_joined_columns) const;

    struct SplitArrayJoinResult;

    /// Split out the first `arrayJoin` so it can become an ArrayJoinStep between `before` and `after`, nullopt if none.
    [[nodiscard]] std::optional<SplitArrayJoinResult> extractFirstArrayJoin() const;

    /// Splits actions into two parts. First part has minimal size sufficient for calculation of
    /// column_name and additional_split_nodes. Outputs of initial actions must contain column_name.
    [[nodiscard]] SplitResult splitActionsForFilter(
        const std::string & column_name,
        UnorderedSetWithMemoryTracking<const Node *> additional_split_nodes = {}) const;

    /// Splits actions into two parts. The first part contains all the calculations required to calculate sort_columns
    /// and additional_split_nodes. The second contains the rest.
    [[nodiscard]] SplitResult splitActionsBySortingDescription(
        const NameSet & sort_columns,
        UnorderedSetWithMemoryTracking<const Node *> additional_split_nodes = {}) const;

    /** Returns true if filter DAG is always false for inputs with default values.
      *
      * @param filter_name - name of filter node in current DAG.
      * @param input_stream_header - input stream header.
      */
    [[nodiscard]] bool isFilterAlwaysFalseForDefaultValueInputs(const std::string & filter_name, const Block & input_stream_header) const;

    struct ActionsForFilterPushDown;

    enum class PushDownIndexHints : uint8_t
    {
        All,
        /// For key steps like GROUP BY: a hint prunes whole granules, which can leave a key with part of its rows.
        /// An implied hint (`FunctionIndexHint::isImplied`) still passes: the rows it prunes fail the filter anyway.
        Implied,
        /// For totals: the totals row is not filtered, so it must not lose the rows a hint prunes.
        None,
    };

    /// Create actions which may calculate part of filter using only available_inputs.
    /// If nothing may be calculated, returns nullptr.
    /// Otherwise, return actions which inputs are from available_inputs.
    /// Returned actions add single column which may be used for filter. Added column will be the first one.
    /// Also, replace some nodes of current inputs to constant 1 in case they are filtered.
    ///
    /// @param all_inputs should contain inputs from previous step, which will be used for result actions.
    /// It is expected that all_inputs contain columns from available_inputs.
    /// This parameter is needed to enforce result actions save columns order in block.
    /// Otherwise for some queries, e.g. with GROUP BY, columns will be mixed.
    /// Example: SELECT sum(x), y, z FROM tab WHERE z > 0 and sum(x) > 0
    /// Pushed condition: z > 0
    /// GROUP BY step will transform columns `x, y, z` -> `sum(x), y, z`
    /// If we just add filter step with actions `z -> z > 0` before GROUP BY,
    /// columns will be transformed like `x, y, z` -> `z > 0, z, x, y` -(remove filter)-> `z, x, y`.
    /// To avoid it, add inputs from `all_inputs` list,
    /// so actions `x, y, z -> z > 0, x, y, z` -(remove filter)-> `x, y, z` will not change columns order.
    ///
    /// @param filter_output - the index of the filter column in the outputs. The filter column stays an output
    /// when the whole predicate is pushed; the caller removes it then, if its filter removes the column.
    /// @param index_hints - which `indexHint` conjuncts may be pushed.
    std::optional<ActionsForFilterPushDown> splitActionsForFilterPushDown(
        size_t filter_output,
        bool removes_filter,
        const Names & available_inputs,
        const ColumnsWithTypeAndName & all_inputs,
        bool allow_non_deterministic_functions,
        PushDownIndexHints index_hints = PushDownIndexHints::All);

    /// The same, for conjuncts the caller has chosen rather than those computable from some inputs. Each of
    /// `conjunctions_to_push` is one of the atoms `extractConjunctionAtoms` finds in the filter column.
    std::optional<ActionsForFilterPushDown> splitActionsForFilterPushDown(
        size_t filter_output,
        bool removes_filter,
        const NodeRawConstPtrs & conjunctions_to_push,
        const ColumnsWithTypeAndName & all_inputs);

    struct ActionsForJOINFilterPushDown;

    /** Split actions for JOIN filter push down.
      *
      * @param filter_output - the index of the filter column in the outputs of the current DAG.
      * @param removes_filter - if filter is removed after it is applied.
      * @param left_stream_available_columns_to_push_down - columns from left stream that are safe to use in push down conditions
      * to left stream.
      * @param left_stream_header - left stream header.
      * @param right_stream_available_columns_to_push_down - columns from right stream that are safe to use in push down conditions
      * to right stream.
      * @param right_stream_header - right stream header.
      * @param equivalent_columns_to_push_down - columns from left and right streams that are safe to use in push down conditions
      * to left and right streams.
      * @param equivalent_left_stream_column_to_right_stream_column - equivalent left stream column name to right stream column map.
      * @param equivalent_right_stream_column_to_left_stream_column - equivalent right stream column name to left stream column map.
      * @param cross_type_equivalent_columns - the equivalent columns whose replacement is a cast of the opposite side's
      * key rather than a rename of an equal-typed column.
      * @param null_rejecting_equivalent_columns - equivalent columns that are never null in a matched row
      * @param left_stream_null_rejected_columns - input columns of the left stream in which a NULL never reaches the output of the join.
      * @param right_stream_null_rejected_columns - input columns of the right stream in which a NULL never reaches the output of the join.
      * @param equivalent_expression_nodes - a JOIN key can be an expression that this DAG computes again, so no input
      * has its name. The map key is a node of this DAG that computes such a JOIN key. The map value is the name
      * that the JOIN key has in the two maps above, which go by name.
      * @param keep_runtime_filters_out_of_left_stream - the left stream is only matched against (RIGHT OUTER or ANTI join).
      * @param keep_runtime_filters_out_of_right_stream - the right stream is only matched against (LEFT OUTER or ANTI join).
      * @param filter_is_always_false - no row passes the filter, and a side whose emptiness empties the join output receives it.
      */
    ActionsForJOINFilterPushDown splitActionsForJOINFilterPushDown(
        size_t filter_output,
        bool removes_filter,
        const Names & left_stream_available_columns_to_push_down,
        const Block & left_stream_header,
        const Names & right_stream_available_columns_to_push_down,
        const Block & right_stream_header,
        const Names & equivalent_columns_to_push_down,
        const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & equivalent_left_stream_column_to_right_stream_column,
        const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & equivalent_right_stream_column_to_left_stream_column,
        const NameSet & cross_type_equivalent_columns,
        const NameSet & null_rejecting_equivalent_columns,
        const NameSet & left_stream_null_rejected_columns,
        const NameSet & right_stream_null_rejected_columns,
        const UnorderedMapWithMemoryTracking<const Node *, String> & equivalent_expression_nodes,
        bool keep_runtime_filters_out_of_left_stream,
        bool keep_runtime_filters_out_of_right_stream,
        bool filter_is_always_false);

    /// A condition pushed below a join also runs on null keys that match nothing, so check the key before an atom that can throw.
    static void skipNullKeysBeforeThrowingAtoms(ActionsDAG & filter, const NameSet & keys);

    /** Build filter dag from multiple filter dags.
      *
      * If filter nodes are empty, result is nullptr.
      *
      * If filter nodes are not empty, nodes and their children are merged into single dag.
      *
      * Additionally during dag construction if node has name that exists in node_name_to_input_column map argument
      * in final dag this node is represented as INPUT node with specified column.
      *
      * If single_output_condition_node = true, result dag has single output node:
      * 1. If there is single filter node, result dag output will contain this node.
      * 2. If there are multiple filter nodes, result dag output will contain single `and` function node
      * and children of this node will be filter nodes.
      *
      * If single_output_condition_node = false, result dag has multiple output nodes.
      */
    static std::optional<ActionsDAG> buildFilterActionsDAG(
        const NodeRawConstPtrs & filter_nodes,
        const UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & node_name_to_input_node_column = {},
        bool single_output_condition_node = true);

    /// Check if `predicate` is a combination of AND functions.
    /// Returns a list of nodes representing atomic predicates. Right to left.
    /// An `and` with several parents contributes its atoms once.
    static NodeRawConstPtrs extractConjunctionAtoms(const Node * predicate);
    /// Same, in the written order, the order `and` evaluates them.
    static NodeRawConstPtrs extractConjunctionAtomsInWrittenOrder(const Node * predicate);

    /// Whether the condition uses a join runtime filter. The mark it looks for is not serialized, so it is always `false`
    /// for the conditions of a deserialized plan.
    static bool dependsOnJoinRuntimeFilter(const Node * condition);

    /// Removes the conjuncts that use a join runtime filter from the filter column, the output `filter_output`.
    /// Returns whether there are no other conjuncts: the filter column is unchanged then, and the step must not filter anymore.
    bool removeJoinRuntimeFilterConditions(size_t filter_output, bool removes_filter);

    [[nodiscard]] UInt64 getHash() const;
    /// `build_independent` leaves out anything that differs between two builds of the same query -
    /// column names and prepared-set values - so the result identifies what the DAG computes rather
    /// than how this particular plan named it. See `Node::updateHash`.
    ///
    /// With `with_variable_size_constant_values = false` a constant value that can be large is not
    /// hashed: an aggregate function state (a folded scalar subquery can carry a `groupBitmap` state of
    /// millions of elements), or another value without a fixed size, such as a string or an array,
    /// over 1 KiB. Other values are hashed. Two constants whose values are not hashed and that share a
    /// name then collide even when their values differ, and so do any two with `build_independent`,
    /// which hashes no names of constants: e.g. a heavy scalar subquery over changed data (named
    /// `__getScalar('<hash of the subquery>')`). Meant for keys where a wrong match only costs a worse
    /// estimate, such as the hash-table-stats key.
    ///
    /// With `folded_constants` (only with `build_independent`), a constant that the query folded from a non-deterministic
    /// expression is hashed as that expression rather than by its value (see
    /// `QueryFoldedConstantsCache::recordSource`), and the names that spell the value of a constant are left out. The
    /// key is then the same in the next execution of a query filtering on `now()`, but it no longer tells apart the
    /// values the two builds of one query read, so it is not for matching them.
    ///
    /// `for_autopr_plan_matching` is only for automatic parallel replicas matching their single-node plan with their plan
    /// with parallel replicas, two plans of one query. Such a value is then identified by the column holding it, which
    /// costs nothing to hash however large the value is. Two DAGs then hash alike only if they share that column, which
    /// the two plans do for the result of a scalar subquery and not for a value each computes on its own. The address
    /// means nothing once the query is over, so a key that outlives the query, such as the statistics key, must not use
    /// it. A lambda is the exception: each plan builds its own, so one is identified by its body and by what it captures,
    /// each captured value as a constant.
    void updateHash(
        SipHash & hash_state,
        bool build_independent = false,
        const Block * input_header = nullptr,
        bool with_variable_size_constant_values = true,
        bool for_autopr_plan_matching = false,
        const QueryFoldedConstantsCache * folded_constants = nullptr) const;

    friend class QueryPlanOptimizations::TextIndexDAGReplacer;

    /* Create actions which calculate conjunction of selected nodes.
     * Conjunction nodes are assumed to be predicates that will be combined with AND if multiple.
     *
     * The resulting DAG will have:
     * - Inputs: all columns from all_inputs that are required by the conjunction
     * - Outputs: all columns from all_inputs (preserved for pipeline compatibility)
     *            plus the conjunction result (at position 0 if newly added)
     *
     * Returns nullopt if conjunction is empty, otherwise ActionsForFilterPushDown containing:
     *   - dag: the new actions
     *   - filter_pos: position of filter column in outputs
     *   - remove_filter: whether the filter column should be removed from original DAG after evaluation
     *
     * If cloned_nodes_mapping is given, it is filled with a map from every node of the conjunction to its copy in the new actions.
     *
     * If source_inputs is given, it is the inputs of the DAG of the conjunction. The copy of the n-th input of a name
     * then reads the n-th column of that name in all_inputs, also when the conjunction does not read the inputs
     * before it. Returns nullopt when all_inputs has no such column. Without source_inputs, the copies of a name
     * take the columns of that name in the order of the copies.
     */
    static std::optional<ActionsForFilterPushDown> createActionsForConjunction(
        NodeRawConstPtrs conjunction,
        const ColumnsWithTypeAndName & all_inputs,
        UnorderedMapWithMemoryTracking<const Node *, const Node *> * cloned_nodes_mapping = nullptr,
        const NodeRawConstPtrs * source_inputs = nullptr);

private:
    NodeRawConstPtrs getParents(const Node * target) const;

    /// See `restrictFilterDAGToInputs`; `walk_or` also weakens an `AND` under an `OR`, and `substitutes` receives
    /// the constants that replace a conjunct.
    ActionsDAG restrictFilterDAGToInputsImpl(
        const Node * filter_node,
        const NameSet & available_inputs,
        bool walk_or,
        std::unordered_set<const Node *> * substitutes = nullptr) const;

    Node & addNode(Node node);

    const Node & addFunctionImpl(
        const FunctionBasePtr & function_base,
        NodeRawConstPtrs children,
        ColumnsWithTypeAndName arguments,
        std::string result_name,
        DataTypePtr result_type,
        bool all_const);

#if USE_EMBEDDED_COMPILER
    void compileFunctions(
        size_t min_count_to_compile_expression,
        const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes = {},
        std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag = nullptr);
#endif

    /// Leaves `rejected_conjunctions` in the predicate. Returns true when there are none: the whole predicate was split.
    bool removeUnusedConjunctions(NodeRawConstPtrs rejected_conjunctions, Node * predicate, bool removes_filter);
};

struct ActionsDAG::SplitResult
{
    ActionsDAG first;
    ActionsDAG second;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> split_nodes_mapping;

    /// What an input of `second` reads.
    struct SecondInputOrigin
    {
        /// An output of `first` at `index`, or the input of the split DAG at `index`, which `first` does not read.
        bool is_first_output = false;
        size_t index = 0;
    };

    /// For each input of `first`: the index of the input of the split DAG that it copies.
    VectorWithMemoryTracking<size_t> first_input_origins;
    /// For each input of `second`, as `split` returns them. A caller that changes the outputs of `first`
    /// or the inputs of `second` afterwards translates the origins itself.
    VectorWithMemoryTracking<SecondInputOrigin> second_input_origins;
};

struct ActionsDAG::SplitArrayJoinResult
{
    ActionsDAG before;                 /// computes the array argument under array_join_column_name, passes columns through
    ActionsDAG after;                  /// consumes array_join_column_name (element type) as input, produces the original outputs
    std::string array_join_column_name;

    /// As in `SplitResult`, for the inputs of `before` and of `after`.
    VectorWithMemoryTracking<size_t> before_input_origins;
    VectorWithMemoryTracking<SplitResult::SecondInputOrigin> after_input_origins;
};

struct ActionsDAG::ActionsForFilterPushDown
{
    ActionsDAG dag;
    size_t filter_pos;
    bool remove_filter;
    /// Whether the whole predicate was pushed down, so that the filter column passes every row.
    bool is_filter_const_after_push_down;
};

struct ActionsDAG::ActionsForJOINFilterPushDown
{
    std::optional<ActionsDAG> left_stream_filter_to_push_down;
    bool left_stream_filter_removes_filter;
    std::optional<ActionsDAG> right_stream_filter_to_push_down;
    bool right_stream_filter_removes_filter;
    /// Whether the whole predicate was pushed down, so that the filter column passes every row.
    bool is_filter_const_after_all_push_downs;
};

class FindOriginalNodeForOutputName
{
    using NameToNodeIndex = std::unordered_map<std::string_view, const ActionsDAG::Node *>;

public:
    explicit FindOriginalNodeForOutputName(const ActionsDAG & actions);
    const ActionsDAG::Node * find(const String & output_name);

private:
    NameToNodeIndex index;
};

/// This is an ugly way to bypass impossibility to forward declare ActionDAG::Node.
struct ActionDAGNodes
{
    ActionsDAG::NodeRawConstPtrs nodes;
};

/// Helper for query analysis.
/// If project_input is set, all columns not found in inputs should be removed.
/// Now, we do it before adding a step to query plan by calling appendInputsForUnusedColumns.
struct ActionsAndProjectInputsFlag
{
    ActionsDAG dag;
    bool project_input = false;
};

using ActionsAndProjectInputsFlagPtr = std::shared_ptr<ActionsAndProjectInputsFlag>;

}
