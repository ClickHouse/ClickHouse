#include <Analyzer/Passes/MultiIfToIfPass.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionNode.h>
#include <Core/Settings.h>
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

FunctionBasePtr tryGetIfForMultiIf(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const Settings & settings)
{
    if (!settings[Setting::optimize_multiif_to_if] || arguments.size() != 3)
        return nullptr;

    /// Mirror FunctionIf::create so the rewritten `if` reproduces the exact result type of a real
    /// `if`. Otherwise, with `optimize_if_transform_const_strings_to_lowcardinality` enabled, the
    /// `multiIf` returns `LowCardinality(String)` while a flag-less `if` returns `String`, the
    /// type-equality guard below fails, and the `multiIf` is never rewritten.
    const bool use_low_cardinality_optimisation = settings[Setting::optimize_if_transform_const_strings_to_lowcardinality]
        && !settings[Setting::optimize_if_transform_strings_to_enum];
    auto if_function_resolver = createInternalFunctionIfOverloadResolver(
        settings[Setting::use_variant_as_common_type], settings[Setting::allow_lossy_numeric_supertype], use_low_cardinality_optimisation);

    auto if_function = if_function_resolver->build(arguments);
    /// A `group_by_use_nulls` copy of a `GROUP BY` key is the key made `Nullable`; `resolveAsFunction` keeps it `Nullable`.
    if (!if_function->getResultType()->equals(*result_type))
    {
        /** We faced some corner case, when result type of `if` and `multiIf` are different.
          * For example, currently `if(NULL`, a, b)` returns type of `a` column,
          * but multiIf(NULL, a, b) returns supertypetype of `a` and `b`.
          */
        return nullptr;
    }

    return if_function;
}

namespace
{

class MultiIfToIfVisitor : public InDepthQueryTreeVisitorWithContext<MultiIfToIfVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<MultiIfToIfVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || function_node->getFunctionName() != "multiIf")
            return;

        if (auto if_function = tryGetIfForMultiIf(
                function_node->getArgumentColumns(), function_node->getFunctionOrThrow()->getResultType(), getSettings()))
            function_node->resolveAsFunction(std::move(if_function));
    }
};

}

void MultiIfToIfPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    MultiIfToIfVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
