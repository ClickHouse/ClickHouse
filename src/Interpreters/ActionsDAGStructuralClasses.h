#pragma once

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/HashTable/Hash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <functional>
#include <map>
#include <optional>

namespace DB
{

struct LambdaCapture;

/** Equivalence classes of the nodes of one or more `ActionsDAG`s: two nodes are in one class if they compute the same values, by
  * their structure and not by their names. It is the base for the matching of a predicate with a key expression in index
  * analysis, see `analyze_index_match_key_by_structure`.
  *
  * A value does not depend on `Nullable` and `LowCardinality`: `1` as `UInt8` and as `Nullable(UInt8)` is one value. So the
  * nodes of one class can have such different types, e.g. `intDiv(x, 10)` and `intDiv(x, toNullable(10))`.
  *
  * Two nodes are in one class if:
  * - they are inputs with the same name, and types that are equal without `Nullable` and `LowCardinality` (or any types, see
  *   `Options::match_inputs_by_name`): the DAGs read the same columns;
  * - they are constants (a `COLUMN` node, or a folded function) with the same value;
  * - they are aliases of nodes of one class: an alias is in the class of its argument;
  * - they are calls of functions with the same name and the same captured settings (`IFunctionBase::updateHash`, see
  *   `Options::compare_function_state`),
  *   with the non-constant arguments in the same classes, and with the same types and constants. If the types or the constants
  *   differ, both functions must confirm with `IFunctionBase::hasSameResultFor` that they give the same values: with an `Int64`
  *   column `x`, `x + toUInt8(1)` and `x + toInt32(1)` are in one class, but with a `UInt64` column they are not, because
  *   `x + toInt32(1)` is `Int64` there. A function that writes the names of its arguments into its result (`formatRow`) also
  *   needs the same argument names;
  * - they are lambdas with the same type and captured values, and bodies of the same class.
  *
  * A node that does not compute one value for the same input is in a class of its own: a non-deterministic function, an
  * `ARRAY_JOIN`, a placeholder and a set (`IN`).
  *
  * A node can also have a substitute class: the class that it has if the function names are replaced as given in
  * `Options::function_substitutions`. It is used for a partition key with `moduloLegacy` and a predicate with `modulo`.
  *
  * Only the nodes of `addNodes` (the key) make the classes. A node of `addSubtree` (the predicate) gets the class of a key node
  * that computes the same values, or a class of its own: the index analysis only needs to know which key node a predicate node
  * matches. So the classifier stores nothing for the predicate except the classes of its nodes until `clearTemporaryNodes`,
  * and a large predicate is compared only with the few calls of the key.
  *
  * Except for the inputs, the types are compared by their names (`isSameType`), because `IDataType::equals` ignores the time
  * zone of `DateTime` and the custom names, e.g. `Bool`, and a function can give other values for them, e.g. `toString`. The
  * constants are compared with `isSameValue`, not as `Field`. The types of the constants and of the results of the functions are
  * also compared by the time zones that are not in the name (`haveSameImplicitTimeZones`): the key can have `toDateTime(0)` or
  * `toStartOfDay(d)` in another time zone than the query.
  *
  * The functions are compared by their names, which the analyzer makes the same for the aliases and the case variants of a
  * function. The factory handle (`IFunctionBase::getFactoryHandle`) is another way, if a resolver gives one function two names.
  */
class ActionsDAGStructuralClasses
{
public:
    using Node = ActionsDAG::Node;
    using ClassId = size_t;

    struct Options
    {
        /// For each function name, the name of a function that the substitute class has instead.
        std::vector<std::pair<String, String>> function_substitutions;

        /// Whether the calls must have the same captured settings (`IFunctionBase::updateHash`). The index analysis does not
        /// compare them: the key DAG captures the settings of the moment the table is loaded, not the settings that computed the
        /// stored values, and a conversion function captures all format settings, so an unrelated setting stops the match.
        bool compare_function_state = true;

        /// Whether the inputs with one name are in one class whatever their types. Otherwise their types must be equal without
        /// `Nullable` and `LowCardinality`. The index analysis matches the key columns by their names: e.g. a data lake makes the
        /// partition key with the types of its schema (`Date32`), and the query can read the column with another type (`Date`),
        /// and `KeyCondition` converts the constants to the type of the key column. A function of such inputs still needs the same
        /// argument types, or `IFunctionBase::hasSameResultFor`.
        bool match_inputs_by_name = false;

        /// Rewrites the body of a lambda before it is compared, without changing its values.
        std::function<ActionsDAG(const Node &)> normalize_lambda_body = {};
    };

    explicit ActionsDAGStructuralClasses(Options options_);

    /// Compare two subtrees without classifying unrelated outputs of either DAG.
    static bool areEquivalent(const Node & lhs, const Node & rhs, Options options);

    /// Gives a class to every node of `dag` and keeps it. The nodes must live as long as this object.
    void addNodes(const ActionsDAG & dag);

    /// Gives a class to `root` and to the nodes it reads, and returns the class of `root`: the class of a node of `addNodes` that
    /// computes the same values, or a new class. The classes of the nodes are kept only until `clearTemporaryNodes`, because
    /// the nodes can be in a temporary DAG, and another node can later have the same address.
    ClassId addSubtree(const Node * root);

    /// Forgets the nodes that `addSubtree` added. Call it before the nodes can be destroyed. A node that computes the same
    /// values as a node of `addNodes` gets the same class again.
    void clearTemporaryNodes() { temporary_node_classes.clear(); }

    /// The class of a node that was added.
    [[nodiscard]] std::optional<ClassId> tryGetClass(const Node * node) const;

    /// The substitute class of a node that was added. It is empty if the node has no function to replace.
    [[nodiscard]] std::optional<ClassId> tryGetSubstituteClass(const Node * node) const;

private:
    struct NodeClasses
    {
        ClassId main;
        std::optional<ClassId> substitute;
    };

    using NodeClassMap = UnorderedMapWithMemoryTracking<const Node *, NodeClasses>;

    /// The nodes of a DAG, or of the body of a lambda. In a body, the inputs are the captured columns and the lambda arguments.
    struct Scope
    {
        /// The classes of the new nodes go here.
        NodeClassMap & node_classes;
        /// The classes of the kept nodes, if `node_classes` has the temporary nodes.
        const NodeClassMap * kept_node_classes = nullptr;
        const UnorderedMapWithMemoryTracking<String, ClassId> * input_classes = nullptr;
        /// The number of lambdas around the nodes: the arguments of an inner lambda are other values than of an outer one.
        size_t lambda_depth = 0;
        /// The nodes of `addNodes`: the new classes are stored, so that the nodes of `addSubtree` can get them.
        bool keep = false;

        const NodeClasses * tryGet(const Node * node) const
        {
            if (kept_node_classes)
                if (auto it = kept_node_classes->find(node); it != kept_node_classes->end())
                    return &it->second;
            auto it = node_classes.find(node);
            return it == node_classes.end() ? nullptr : &it->second;
        }

        const NodeClasses & get(const Node * node) const { return *tryGet(node); }
    };

    struct Input
    {
        DataTypePtr type;
        ClassId class_id;
    };

    struct Constant
    {
        /// The type and the value without `Nullable` and `LowCardinality`, if the value is not NULL.
        DataTypePtr type;
        ColumnPtr column;
        ClassId class_id;
    };

    struct FunctionCall
    {
        FunctionBasePtr function;
        UInt128 state_hash;
        ColumnsWithTypeAndName arguments;
        DataTypePtr result_type;
        std::vector<ClassId> argument_classes;
        Names argument_names;
        ClassId class_id;
    };

    struct Lambda
    {
        DataTypePtr type;
        std::vector<ClassId> captured_classes;
        ClassId class_id;
    };

    const NodeClasses * tryGetNodeClasses(const Node * node) const;
    ClassId addSubtree(const Node * root, Scope & scope);
    NodeClasses classify(const Node & node, Scope & scope);
    ClassId getInputClass(const Node & node, const Scope & scope);
    ClassId getConstantClass(const DataTypePtr & type, const IColumn & data, const Scope & scope);
    /// The class of a function call. `substitute` replaces the function name and uses the substitute classes of the arguments.
    ClassId getFunctionClass(const Node & node, const Scope & scope, bool substitute);
    ClassId getLambdaClass(
        const LambdaCapture & capture,
        const ActionsDAG & body_dag,
        std::vector<ClassId> captured_classes,
        const DataTypePtr & type,
        const Scope & scope);
    ClassId getLambdaArgumentClass(size_t depth, size_t position, const DataTypePtr & type, bool keep);
    ClassId createClass();

    Options options;
    /// The nodes of `addNodes`.
    NodeClassMap node_classes;
    /// The other nodes of `addSubtree`.
    NodeClassMap temporary_node_classes;
    /// The classes of the nodes of `addNodes`, by what a node of the same class must have.
    UnorderedMapWithMemoryTracking<String, std::vector<Input>> inputs_by_name;
    /// The constants by the hash of their type and value. Only a constant of the same type can be in the class of a constant.
    UnorderedMapWithMemoryTracking<UInt64, std::vector<Constant>> constants_by_hash;
    /// The calls by the hash of the function name and state, the result type without wrappers, the positions of the constants
    /// and the classes of the other arguments. The constants are compared in `getFunctionClass`.
    UnorderedMapWithMemoryTracking<UInt128, std::vector<FunctionCall>, UInt128TrivialHash> calls_by_hash;
    UnorderedMapWithMemoryTracking<ClassId, std::vector<Lambda>> lambdas_by_body_class;
    /// The arguments of the lambdas by their depth and position.
    std::map<std::pair<size_t, size_t>, std::vector<Input>> lambda_arguments;
    ClassId next_class = 0;
};

}
