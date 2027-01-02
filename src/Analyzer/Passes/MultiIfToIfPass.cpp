#include <Analyzer/Passes/MultiIfToIfPass.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionNode.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Functions/if.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_if_transform_const_strings_to_lowcardinality;
    extern const SettingsBool optimize_if_transform_strings_to_enum;
    extern const SettingsBool optimize_multiif_to_if;
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
}

namespace
{

/// `multiIf` casts a branch to its result type, which trims the trailing zero bytes of a `FixedString` converted to
/// `String`, but `if` keeps them, also in the elements of a `Tuple`.
bool ifKeepsFixedStringPadding(const DataTypePtr & branch_type, const DataTypePtr & result_type)
{
    const auto branch = removeLowCardinalityAndNullable(branch_type);
    const auto result = removeLowCardinalityAndNullable(result_type);
    if (isFixedString(branch))
        return isString(result);

    const auto * branch_tuple = typeid_cast<const DataTypeTuple *>(branch.get());
    const auto * result_tuple = typeid_cast<const DataTypeTuple *>(result.get());
    if (!branch_tuple || !result_tuple || branch_tuple->getElements().size() != result_tuple->getElements().size())
        return false;

    for (size_t i = 0; i < branch_tuple->getElements().size(); ++i)
        if (ifKeepsFixedStringPadding(branch_tuple->getElements()[i], result_tuple->getElements()[i]))
            return true;

    return false;
}

class MultiIfToIfVisitor : public InDepthQueryTreeVisitorWithContext<MultiIfToIfVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<MultiIfToIfVisitor>;
    using Base::Base;

    explicit MultiIfToIfVisitor(FunctionOverloadResolverPtr if_function_ptr_, ContextPtr context)
        : Base(std::move(context))
        , if_function_ptr(std::move(if_function_ptr_))
    {}

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_multiif_to_if])
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || function_node->getFunctionName() != "multiIf")
            return;

        if (function_node->getArguments().getNodes().size() != 3)
            return;

        const auto & arguments = function_node->getArguments().getNodes();
        const auto & result_type = function_node->getResultType();
        if (ifKeepsFixedStringPadding(arguments[1]->getResultType(), result_type)
            || ifKeepsFixedStringPadding(arguments[2]->getResultType(), result_type))
            return;

        auto if_function_value = if_function_ptr->build(function_node->getArgumentColumns());
        /// A `group_by_use_nulls` copy of a `GROUP BY` key is the key made `Nullable`; `resolveAsFunction` keeps it `Nullable`.
        if (!if_function_value->getResultType()->equals(*function_node->getFunctionOrThrow()->getResultType()))
        {
            /** We faced some corner case, when result type of `if` and `multiIf` are different.
              * For example, currently `if(NULL`, a, b)` returns type of `a` column,
              * but multiIf(NULL, a, b) returns supertypetype of `a` and `b`.
              */
            return;
        }

        function_node->resolveAsFunction(std::move(if_function_value));
    }

private:
    FunctionOverloadResolverPtr if_function_ptr;
};

}

void MultiIfToIfPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    /// Mirror FunctionIf::create so the rewritten `if` reproduces the exact result type of a real
    /// `if`. Otherwise, with `optimize_if_transform_const_strings_to_lowcardinality` enabled, the
    /// `multiIf` returns `LowCardinality(String)` while a flag-less `if` returns `String`, the
    /// type-equality guard below fails, and the `multiIf` is never rewritten.
    const bool use_low_cardinality_optimisation = settings[Setting::optimize_if_transform_const_strings_to_lowcardinality]
        && !settings[Setting::optimize_if_transform_strings_to_enum];
    auto if_function_ptr = createInternalFunctionIfOverloadResolver(
        settings[Setting::use_variant_as_common_type], settings[Setting::allow_lossy_numeric_supertype], use_low_cardinality_optimisation);
    MultiIfToIfVisitor visitor(std::move(if_function_ptr), std::move(context));
    visitor.visit(query_tree_node);
}

}
