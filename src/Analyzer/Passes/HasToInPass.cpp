#include <Analyzer/Passes/HasToInPass.h>

#include <Columns/IColumn.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Settings.h>

#include <base/unit.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_rewrite_has_to_in;
}

namespace
{

class RewriteHasToInVisitor : public InDepthQueryTreeVisitorWithContext<RewriteHasToInVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RewriteHasToInVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_rewrite_has_to_in])
            return;

        if (const auto * query_node = node->as<QueryNode>())
            collectNodesInAsofJoinExpression(*query_node);

        auto * has_function_node = node->as<FunctionNode>();
        if (!has_function_node || (has_function_node->getFunctionName() != "has" && has_function_node->getFunctionName() != "notHas"))
            return;

        auto & has_function_arguments_nodes = has_function_node->getArguments().getNodes();
        if (has_function_arguments_nodes.size() != 2)
            return;

        /// Verify that the first argument is a constant array
        const auto * first_arg_constant = has_function_arguments_nodes[0]->as<ConstantNode>();
        const ColumnPtr first_arg_column = first_arg_constant
            ? ColumnPtr(first_arg_constant->getColumn())
            : tryGetScalarConstantColumn(has_function_arguments_nodes[0], getContext());
        if (!first_arg_column)
            return;

        /// Verify that the first argument is actually an array type
        const auto & first_arg_type = has_function_arguments_nodes[0]->getResultType();
        if (!isArray(first_arg_type))
            return;

        /// The next few checks are to handle differences/quirks between has() and in()
        /// Verify that none of the values in the constant array are NULLs, because has() and in() treat NULLs differently
        const auto & element_type = (typeid_cast<const DataTypeArray *>(first_arg_type.get()))->getNestedType();
        WhichDataType data_type(element_type);
        if (isNullableOrLowCardinalityNullable(element_type) ||
                data_type.isMap() || data_type.isArray() || data_type.isTuple() || data_type.isObject() || data_type.isDynamic() || data_type.isNothing())
            return;

        /// A secondary server lowers the shipped `in` back to `has` when it does not fold the set source into a constant
        /// (1 MiB or more, or in the `ON` of an ASOF join), and may hold a LowCardinality set source in another
        /// dictionary layout, which hashes into another set name.
        if (!first_arg_constant
            && (data_type.isLowCardinality() || nodes_in_asof_join_expression.contains(node.get())
                || ConstantValue::wrapToColumnConst(first_arg_column)->byteSize() >= 1_MiB))
            return;

        const Field array_field = (*first_arg_column)[0];
        const auto & array_value = array_field.safeGet<Array>();
        if (array_value.empty())
            return;
        for (const auto & element : array_value)
        {
            if (element.isNull())
                return;
        }

        const auto second_arg_type = has_function_arguments_nodes[1]->getResultType();
        /// A `Nullable` or `LowCardinality` needle is rewritten as well (see below), so check the type of its values.
        const auto unwrapped_second_arg_type = removeLowCardinalityAndNullable(second_arg_type);
        WhichDataType expr_data_type(unwrapped_second_arg_type);
        if (expr_data_type.isMap() || expr_data_type.isArray() || expr_data_type.isTuple() || expr_data_type.isObject() || expr_data_type.isDynamic() || expr_data_type.isVariant() || expr_data_type.isNothing())
            return;

        /// has() on a constant array compares raw Field values (FunctionArrayIndex::executeConst uses
        /// accurateEquals), while in() converts the right-hand side elements to the left-hand side
        /// type via convertFieldToType. The two diverge for types where the Field representation
        /// has different semantic meaning depending on the type (e.g. Date vs DateTime store
        /// different numeric values for the same instant, Enum stores the integer code while String
        /// stores the name, IPv4 has a custom Field encoding distinct from UInt32, etc.).
        ///
        /// Floats are also excluded outright (not just on cross-width): has() uses accurateEquals
        /// where +0.0 == -0.0, while in() builds a Set keyed on raw bits where +0.0 != -0.0. So
        /// `has([0.0], -0.0)` returns 1 but `-0.0 IN (0.0)` returns 0 — even at the same width.
        ///
        /// Only allow the rewrite if the array element type and the needle type are equivalent
        /// under raw Field comparison. The two safe cases are:
        ///   - Exact same non-float type after stripping LowCardinality and Nullable.
        ///   - Both are native integers (UInt*/Int*), since they all reduce to a single numeric
        ///     Field type and accurateEquals handles mixed widths and signs correctly.
        const auto unwrapped_element_type = removeLowCardinality(element_type);

        /// A `Bool` may hold a raw byte other than 0 or 1 (e.g. from `reinterpret`), which `has` compares as is, while
        /// the set (for an element or a needle) and the cast that drops `LowCardinality` normalize it. Keep wrapped
        /// needles as they are if either side is such a type. `SimpleAggregateFunction(f, Bool)` is normalized as well.
        auto is_bool = [](const DataTypePtr & type) { return isBool(type) || isSimpleAggregateFunctionOfBool(*type); };
        const bool is_wrapped_needle = second_arg_type->isNullable() || second_arg_type->lowCardinality();
        if (is_wrapped_needle && (is_bool(unwrapped_element_type) || is_bool(unwrapped_second_arg_type)))
            return;

        /// `isFloat` covers `BFloat16` in addition to `Float32`/`Float64`; without it,
        /// `has([+0bf16], -0bf16)` would return 1 but the rewritten `in()` returns 0
        /// (the Set is keyed by raw 16-bit payload, so `+0`/`-0` and NaN bit patterns diverge).
        if (isFloat(unwrapped_element_type) || isFloat(unwrapped_second_arg_type))
            return;
        /// `equals` compares only the C++ type, so `Bool` would match `UInt8`. A raw `Bool` value such as 2
        /// is converted differently by `in()`, so never rewrite when either side is `Bool`.
        if (is_bool(unwrapped_element_type) || is_bool(unwrapped_second_arg_type))
            return;
        const bool both_native_integers = isNativeInteger(unwrapped_element_type) && isNativeInteger(unwrapped_second_arg_type);
        if (!both_native_integers && !unwrapped_element_type->equals(*unwrapped_second_arg_type))
            return;

        /// Rewrite has(const_array, elem) -> in(elem, const_array), notHas(const_array, elem) -> notIn(elem, const_array).
        /// The node must keep the `UInt8` result of `has`, because its parents are already resolved.
        /// For a NULL needle `in` returns NULL, while `has` and `nullIn` return 0, as the array holds no NULL.
        /// Otherwise `transform_null_in` renames the `in` family during resolution, which every pass runs after.
        const bool is_has = has_function_node->getFunctionName() == "has";
        const auto needle_type = removeLowCardinality(second_arg_type);
        const auto in_function_name = needle_type->isNullable()
            ? std::optional<String>(is_has ? "nullIn" : "notNullIn")
            : getInFunctionNameForPassCreatedNode(is_has ? "in" : "notIn", needle_type, getContext());
        if (!in_function_name)
            return;

        /// `in` returns `LowCardinality(UInt8)` for a `LowCardinality` needle. Index analysis looks through the cast.
        if (second_arg_type->lowCardinality())
            has_function_arguments_nodes[1]
                = foldConstantCast(buildCastFunction(has_function_arguments_nodes[1], needle_type, getContext()));

        std::swap(has_function_arguments_nodes[0], has_function_arguments_nodes[1]);
        resolveOrdinaryFunctionNodeByName(*has_function_node, *in_function_name, getContext());
    }

private:
    /// The nodes for which `QueryAnalyzer::resolveFunction` disables constant folding.
    void collectNodesInAsofJoinExpression(const QueryNode & query_node)
    {
        const auto * join_node = query_node.getJoinTreeNode()->as<JoinNode>();
        if (!join_node || join_node->getStrictness() != JoinStrictness::Asof || !join_node->hasJoinExpression())
            return;

        /// A lambda and a subquery are resolved in their own scope, where folding is enabled.
        auto is_in_query_scope = [](const QueryTreeNodePtr &, const QueryTreeNodePtr & child)
        {
            return child->getNodeType() != QueryTreeNodeType::LAMBDA && !isQueryOrUnionNode(child);
        };
        traverseQueryTree(
            join_node->getJoinExpression(),
            is_in_query_scope,
            [&](const QueryTreeNodePtr & node) { nodes_in_asof_join_expression.insert(node.get()); });
    }

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> nodes_in_asof_join_expression;
};

}

void RewriteHasToInPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    RewriteHasToInVisitor visitor(context);
    visitor.visit(query_tree_node);
}

}
