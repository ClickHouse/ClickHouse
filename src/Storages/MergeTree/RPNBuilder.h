#pragma once

#include <string_view>

#include <Core/ColumnWithTypeAndName.h>

#include <Interpreters/Context_fwd.h>
#include <Interpreters/ActionsDAG.h>

namespace DB
{

class Field;
class FutureSet;
using FutureSetPtr = std::shared_ptr<FutureSet>;

class RPNBuilderFunctionTreeNode;

/** The name of a constant for index analysis, which matches key and index subexpressions by name. `constant` holds the value in row 0.
  * It is the literal spelling of the constant if a literal with this spelling has the type of the constant, e.g. `1` for `1_UInt8`.
  * Otherwise the spelling alone does not identify the constant: `toUInt128(1)` is spelled `'1'`, like the `String`, and `toInt64(-1)`
  * is spelled `-1`, like the `Int8`. A function such as `cityHash64` returns another value for each of them, so such a constant is
  * named `_CAST(<spelling>, '<type>')`. An array or tuple literal has the type derived from its elements, e.g. `[0, 1, 2]` for `Array(UInt8)`.
  * A map, and an array or tuple with more than 100 elements, is named `_CAST(__hash_<high>_<low>, '<type>')` by the hash of its column.
  * A type with a custom name, e.g. `SimpleAggregateFunction(any, Bool)`, is not a literal type even if it is equal to one.
  * A `DateTime` or `DateTime64` type without an explicit time zone adds its time zone, e.g. `_CAST(0, 'DateTime', 'UTC')`,
  * because `toString` writes the value in it, and `session_timezone` can differ between the key and the query. The types of
  * the values of a `Dynamic` or `JSON` constant are taken from its column. A value in their shared variant or shared data gets
  * the time zone of the session that reads it, so with `for_key` (a constant of a key) the name never matches a predicate constant.
  * The literal spelling is what the key and index column names have, as they are formatted from the AST.
  * With `remove_nullable_and_low_cardinality`, `LowCardinality`, and `Nullable` of a value that is not NULL, do not change the name,
  * e.g. `toNullable(19)` is named `19`. Otherwise it is named `_CAST(19, 'Nullable(UInt8)')`. The removal is correct only where the
  * function that reads the constant gives the same value for both, see `RPNBuilderTreeNode::getColumnName`.
  */
String getConstantNameForIndexAnalysis(const IColumn & constant, const DataTypePtr & type, bool remove_nullable_and_low_cardinality, bool for_key = false);

/** The names of the nodes of `dag` that compute a function which depends on the names of its arguments
  * (see `IFunctionBase::dependsOnArgumentNames`), or that have such a node in their arguments.
  * Index analysis must not match them by name: the same name does not give the same value,
  * e.g. `formatRow('TabSeparatedWithNames', x, toUInt8(1))` and `formatRow('TabSeparatedWithNames', x, 1)`.
  * Also the nodes with the name prefix that the predicate side gives to such a function, e.g. a column with that name, and the
  * nodes that read them.
  */
NameSet getNamesDependingOnArgumentNames(const ActionsDAG & dag);

/** The name of a node of the DAG of a key or an index, built in the same way as `RPNBuilderTreeNode::getColumnName` builds
  * the name of a predicate node, so that index analysis can match them. The DAG names its constants as the analyzer does,
  * e.g. `1_UInt8`, so the constants are named here by their values (see `getConstantNameForIndexAnalysis`).
  * A `Nullable` or `LowCardinality` constant keeps its type, because the key can compute another value for it.
  */
String getKeyNodeNameForIndexAnalysis(const ActionsDAG::Node & node, const ContextPtr & context);

/// The body of a lambda as the name of the lambda has it (after `cloneDAGWithInversionPushDown`), so that the bodies are compared
/// by structure in the same form, see `ActionsDAGStructuralClasses::Options::normalize_lambda_body`.
ActionsDAG normalizeLambdaBodyForIndexAnalysis(const ActionsDAG::Node & body, const ContextPtr & context);

/** RPNBuilderTreeNode is wrapper around an ActionsDAG node.
  * It defines unified interface for index analysis.
  */
class RPNBuilderTreeNode : public WithContext
{
public:
    /// Construct RPNBuilderTreeNode with non null dag node and the query context shared by all nodes of one tree
    explicit RPNBuilderTreeNode(const ActionsDAG::Node * dag_node_, const ContextPtr & query_context_);

    /// Get DAG node
    [[nodiscard]] const ActionsDAG::Node * getDAGNode() const { return dag_node; }

    /// Get column name. A `Nullable` constant that is not NULL, and a `LowCardinality` constant, are named like the plain constant
    /// if all functions between it and this node are transparent for them (`IExecutableFunction::isResultIndependentOfNullability`),
    /// e.g. `t % toNullable(19)` is named `modulo(t, 19)`.
    [[nodiscard]] std::string getColumnName() const;

    /** Get column name.
      * Function `modulo` is replaced with `moduloLegacy`.
      */
    [[nodiscard]] std::string getColumnNameWithModuloLegacy() const;

    /// Is node function
    [[nodiscard]] bool isFunction() const;

    /// Is node constant
    [[nodiscard]] bool isConstant() const;

    /// Whether the node's result type is Nullable
    [[nodiscard]] bool isNullable() const;

    [[nodiscard]] bool isSubqueryOrSet() const;

    /** Get constant as constant column.
      * Node must be constant before calling these method, otherwise logical exception is thrown.
      */
    [[nodiscard]] ColumnWithTypeAndName getConstantColumn() const;

    /** Try get constant from node. If node is constant returns true, and constant value and constant type output parameters are set.
      * Otherwise false is returned.
      * The output type is the type of the value: `LowCardinality` is removed, and `Nullable` is removed when the value is not NULL.
      */
    bool tryGetConstant(Field & output_value, DataTypePtr & output_type) const;

    /// Try get prepared set from node
    [[nodiscard]] FutureSetPtr tryGetPreparedSet() const;

    /** Convert node to function node.
      * Node must be function before calling these method, otherwise exception is thrown.
      */
    [[nodiscard]] RPNBuilderFunctionTreeNode toFunctionNode() const;

    /// Convert node to function node or null optional
    [[nodiscard]] std::optional<RPNBuilderFunctionTreeNode> toFunctionNodeOrNull() const;

    /// If this node is the `ARRAY_JOIN` action `arrayJoin(x)`, return its argument node `x`; otherwise std::nullopt.
    [[nodiscard]] std::optional<RPNBuilderTreeNode> getArrayJoinArgument() const;

protected:
    const ActionsDAG::Node * dag_node = nullptr;
};

/** RPNBuilderFunctionTreeNode is wrapper around RPNBuilderTreeNode with function type.
  * It provide additional functionality that is specific for function.
  */
class RPNBuilderFunctionTreeNode : public RPNBuilderTreeNode
{
public:
    using RPNBuilderTreeNode::RPNBuilderTreeNode;

    /// Get function name
    [[nodiscard]] std::string getFunctionName() const;

    [[nodiscard]] FunctionBasePtr getFunctionBase() const;

    /// Get function arguments size
    [[nodiscard]] size_t getArgumentsSize() const;

    /// Get function argument at index
    [[nodiscard]] RPNBuilderTreeNode getArgumentAt(size_t index) const;
};

/// Whether the node is `CAST`, `_CAST`, `toNullable` or `toLowCardinality` whose conversion never changes
/// a non-NULL value: `LowCardinality` or `Nullable` added or dropped, at any depth of `Array`.
/// Dropping `Nullable` throws on NULL, but an index may skip such granules and the query will not throw.
/// Pass `allow_drop_nullable = false` when the predicate is replaced and must still throw, e.g. by direct read from a text index.
bool isLosslessConversionFunction(const ActionsDAG::Node & node, bool allow_drop_nullable = true);

/// Strips lossless conversions (see above) from the node. Indexes are analyzed on the expression under them.
/// Also strips `CAST(CAST(x, 'Dynamic'), T)` when `x` converts to `T` without dropping `Nullable` and is not
/// a top-level `String` or `FixedString`, which `Dynamic` may parse into another type.
RPNBuilderTreeNode unwrapLosslessConversion(const RPNBuilderTreeNode & node, bool allow_drop_nullable = true);
const ActionsDAG::Node * unwrapLosslessConversion(const ActionsDAG::Node * node, bool allow_drop_nullable = true);

/// A filter operand, or the column read through a subcolumn such as `m.key_k`.
class IndexExpressionMatcher
{
public:
    explicit IndexExpressionMatcher(const RPNBuilderTreeNode & operand);
    explicit IndexExpressionMatcher(const String & column_name);

    /// A lookup on `m['k']` can use an index on `mapKeys(m)` only if the index actually calls `mapKeys` on `m`.
    [[nodiscard]] bool matches(const ActionsDAG::Node & output, std::string_view function = {}) const;
    [[nodiscard]] const String & getName() const { return name; }

private:
    String name;
    const ActionsDAG::Node * node = nullptr;
    ContextPtr context;
};

/** RPN Builder build stack of reverse polish notation elements (RPNElements) required for index analysis.
  *
  * RPNBuilder client must provide RPNElement type that has following interface:
  *
  * struct RPNElementInterface
  * {
  *     enum Function
  *     {
  *         FUNCTION_UNKNOWN, /// Can take any value.
  *         /// Operators of the logical expression.
  *         FUNCTION_NOT,
  *         FUNCTION_AND,
  *         FUNCTION_OR,
  *         ...
  *     };
  *
  *   RPNElementInterface();
  *
  *   Function function = FUNCTION_UNKNOWN;
  *
  * }
  *
  * RPNBuilder take care of building stack of RPNElements with `NOT`, `AND`, `OR` types.
  * In addition client must provide ExtractAtomFromTreeFunction that returns true and RPNElement as output parameter,
  * if it can convert RPNBuilderTree node to RPNElement, false otherwise.
  */
/// `indexHint` exists so that index analysis can see a condition that is never executed. A consumer
/// that analyses indexes has to descend into it - that is the whole point of the hint. A consumer
/// that estimates how selective an expression is must not: the condition removes no rows, since the
/// function evaluates to 1 for every row, so descending into it applies a selectivity the query does
/// not have. Where the hint holds a conjunct derived from its siblings (`LogicalExpressionOptimizerPass`
/// wraps those it derived from a chain of comparisons), it would also apply that conjunct's
/// selectivity twice, once for the original and once for the copy. Such a consumer specialises this
/// trait and gets an `ALWAYS_TRUE` leaf for the whole hint.
///
/// `ALWAYS_TRUE` bounds the claim to the number of rows the condition removes; a hint is not inert.
/// It takes part in index analysis and prunes the read set, so a relation under one can yield fewer
/// rows than a selectivity-based estimate suggests. That is invisible to
/// `ConditionSelectivityEstimator` for every predicate, not just hints: it estimates
/// `total_rows * selectivity`, and `total_rows` counts whole parts, mark ranges included whether the
/// index selected them or not. Pruning is carried by a separate estimate,
/// `RowEstimateSource::PrimaryIndex`, which is used only when column statistics are missing.
template <typename RPNElement>
struct RPNBuilderTraits
{
    static constexpr bool expand_index_hint = true;
};

template <typename RPNElement>
class RPNBuilder
{
public:
    using RPNElements = std::vector<RPNElement>;
    using ExtractAtomFromTreeFunction = std::function<bool (const RPNBuilderTreeNode & node, RPNElement & out)>;

    explicit RPNBuilder(
        const ActionsDAG::Node * filter_actions_dag_node,
        ContextPtr query_context_,
        const ExtractAtomFromTreeFunction & extract_atom_from_tree_function_);

    explicit RPNBuilder(const RPNBuilderTreeNode & node, const ExtractAtomFromTreeFunction & extract_atom_from_tree_function_);
    RPNElements && extractRPN() &&;

private:
    void traverseTree(const RPNBuilderTreeNode & node);
    bool extractLogicalOperatorFromTree(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out);
    const ExtractAtomFromTreeFunction & extract_atom_from_tree_function;
    RPNElements rpn_elements;
};

}
