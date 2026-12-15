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

namespace
{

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
    /// Built as by `FunctionFactory`, so that it matches only an `if` built with the same result settings, e.g. in a sorting key.
    if (const auto * registered = FunctionFactory::instance().tryGetResultSettings("if"))
        FunctionFactory::captureResultSettings(*registered, *if_function_ptr, context);
    MultiIfToIfVisitor visitor(std::move(if_function_ptr), std::move(context));
    visitor.visit(query_tree_node);
}

}
