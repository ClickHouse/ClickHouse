#include <Core/Settings.h>
#include <Common/SipHash.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Functions/FunctionsComparison.h>
#include <Functions/IFunctionAdaptors.h>

namespace DB
{

/// Instantiated in equals.cpp, notEquals.cpp, less.cpp, greater.cpp, lessOrEquals.cpp and greaterOrEquals.cpp.
extern template class FunctionComparison<EqualsOp, NameEquals>;
extern template class FunctionComparison<NotEqualsOp, NameNotEquals>;
extern template class FunctionComparison<LessOp, NameLess>;
extern template class FunctionComparison<GreaterOp, NameGreater>;
extern template class FunctionComparison<LessOrEqualsOp, NameLessOrEquals>;
extern template class FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>;

namespace Setting
{
    extern const SettingsBool validate_enum_literals_in_operators;
    extern const SettingsBool use_variant_default_implementation_for_comparisons;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

ComparisonParams::ComparisonParams(const ContextPtr & context)
    : check_decimal_overflow(decimalCheckComparisonOverflow(context))
    , validate_enum_literals_in_operators(context->getSettingsRef()[Setting::validate_enum_literals_in_operators])
    , use_variant_default_implementation(context->getSettingsRef()[Setting::use_variant_default_implementation_for_comparisons])
    , format_settings(getFormatSettings(context))
    , format_settings_hash(getFormatSettingsHash(context->getSettingsRef()))
{
    format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];
}

void ComparisonParams::updateHash(SipHash & hash) const
{
    hash.update(check_decimal_overflow);
    hash.update(validate_enum_literals_in_operators);
    hash.update(use_variant_default_implementation);
    /// Overridden from `cast_string_to_date_time_mode` above, so it is not part of `format_settings_hash`.
    hash.update(format_settings.date_time_input_format);
    hash.update(format_settings_hash);
}

template <typename Function>
static FunctionOverloadResolverPtr makeComparisonResolver(const ComparisonParams & params)
{
    return std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<Function>(params));
}

FunctionOverloadResolverPtr createComparisonResolver(std::string_view name, const ComparisonParams & params)
{
    if (name == NameEquals::name)
        return makeComparisonResolver<FunctionComparison<EqualsOp, NameEquals>>(params);
    if (name == NameNotEquals::name)
        return makeComparisonResolver<FunctionComparison<NotEqualsOp, NameNotEquals>>(params);
    if (name == NameLess::name)
        return makeComparisonResolver<FunctionComparison<LessOp, NameLess>>(params);
    if (name == NameGreater::name)
        return makeComparisonResolver<FunctionComparison<GreaterOp, NameGreater>>(params);
    if (name == NameLessOrEquals::name)
        return makeComparisonResolver<FunctionComparison<LessOrEqualsOp, NameLessOrEquals>>(params);
    if (name == NameGreaterOrEquals::name)
        return makeComparisonResolver<FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>>(params);
    return nullptr;
}

}
