#include <Processors/QueryPlan/Substrait/SubstraitCommon.h>

#if USE_SUBSTRAIT

namespace DB
{

UInt32 SubstraitPlanExtensions::internFunction(std::string_view urn, std::string_view signature)
{
    return functions.try_emplace({String(urn), String(signature)}, static_cast<UInt32>(functions.size() + 1)).first->second;
}

UInt32 SubstraitPlanExtensions::internType(std::string_view urn, std::string_view type_name)
{
    return types.try_emplace({String(urn), String(type_name)}, static_cast<UInt32>(types.size() + 1)).first->second;
}

void SubstraitPlanExtensions::declareIn(substrait::Plan & plan) const
{
    /// A URN gets the next anchor the first time a declaration below refers to it.
    MapWithMemoryTracking<std::string_view, UInt32> urn_anchors;
    const auto urn_anchor
        = [&](std::string_view urn) { return urn_anchors.try_emplace(urn, static_cast<UInt32>(urn_anchors.size() + 1)).first->second; };

    for (const auto & [key, anchor] : types)
    {
        auto * declaration = plan.add_extensions()->mutable_extension_type();
        declaration->set_extension_urn_reference(urn_anchor(key.first));
        declaration->set_type_anchor(anchor);
        declaration->set_name(key.second);
    }

    for (const auto & [key, anchor] : functions)
    {
        auto * declaration = plan.add_extensions()->mutable_extension_function();
        declaration->set_extension_urn_reference(urn_anchor(key.first));
        declaration->set_function_anchor(anchor);
        declaration->set_name(key.second);
    }

    for (const auto & [urn, anchor] : urn_anchors)
    {
        auto * declaration = plan.add_extension_urns();
        declaration->set_extension_urn_anchor(anchor);
        declaration->set_urn(urn);
    }
}

}

#endif
